package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type mockCapture struct {
	mu                             sync.Mutex
	settle, fail, verify, complete M
	calls                          []rpcRecord
}

func mkTask(id, goal, cmd string) M {
	return M{"id": id, "goal_id": goal, "title": id, "status": "pending", "payload": M{"cmd": cmd}}
}

func mkRunner(sock, goal, owner string, mod func(*Config)) (*Runner, *strings.Builder) {
	cfg := Config{Socket: sock, GoalID: goal, Owner: owner, Adapter: "cmd", LeaseTTLMs: 60000, Once: true}
	if mod != nil {
		mod(&cfg)
	}
	var sb strings.Builder
	return &Runner{Cfg: cfg, Client: &Client{Socket: sock, AuthToken: cfg.AuthToken}, Stderr: &sb}, &sb
}

func startSingleTaskMock(t *testing.T, goalID string, task M, override func(string, M) (any, *RPCError, bool)) (*mockServer, *mockCapture) {
	t.Helper()
	cap := &mockCapture{}
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		if override != nil {
			if res, err, ok := override(method, params); ok {
				return res, err
			}
		}
		cap.mu.Lock()
		cap.calls = append(cap.calls, rpcRecord{Method: method, Params: params})
		switch method {
		case "turn.settle":
			cap.settle = params
		case "task.fail":
			cap.fail = params
		case "task.complete":
			cap.complete = params
		case "verify.record_result":
			cap.verify = params
		}
		cap.mu.Unlock()
		switch method {
		case "goal.get":
			return M{"goal": M{"id": goalID, "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{task}}, nil
		case "lease.acquire":
			return M{"lease": M{"fencing_token": 1}}, nil
		case "turn.begin":
			return M{"turn": M{"id": params["id"]}}, nil
		case "budget.admit":
			return M{"admitted": true}, nil
		default:
			return M{"ok": true}, nil
		}
	})
	return ms, cap
}

func cleanupRetainedWT(repo, wt string) {
	if wt == "" {
		return
	}
	if gd, err := exec.Command("git", "-C", wt, "rev-parse", "--git-dir").Output(); err == nil {
		_ = os.Remove(filepath.Join(strings.TrimSpace(string(gd)), "index.lock"))
	}
	_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", wt).Run()
	_ = os.RemoveAll(filepath.Dir(wt))
}

type rawReqFrame struct {
	ID        string         `json:"id"`
	Method    string         `json:"method"`
	AuthToken string         `json:"auth_token"`
	Params    map[string]any `json:"params"`
}

func startRawUDS(t *testing.T, handler func(net.Conn, rawReqFrame)) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "lr-raw-*")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close(); _ = os.RemoveAll(dir) })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				line, err := bufio.NewReader(conn).ReadBytes('\n')
				if err != nil {
					return
				}
				var req rawReqFrame
				if json.Unmarshal(line, &req) == nil {
					handler(conn, req)
				}
			}(c)
		}
	}()
	return sock
}

func writeOKFrame(conn net.Conn, id string, res any) {
	b, _ := json.Marshal(M{"id": id, "ok": true, "result": res})
	_, _ = conn.Write(append(b, '\n'))
}

func TestP001PreserveFailureKeepsWorktreeAndForbidsComplete(t *testing.T) {
	t.Run("index.lock keeps file, emits recovery_required, survives second sweep", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-p0", mkTask("t-p0", "g-p0", `echo "precious-uncommitted-work" > valuable.txt && touch "$(git rev-parse --git-dir)/index.lock"`), nil)
		r, sb := mkRunner(ms.sock, "g-p0", "b-p0", func(c *Config) { c.Repo, c.ArtifactDir = repo, t.TempDir() })
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "preserve_failed") || cap.complete != nil {
			t.Fatalf("expected preserve_failed without complete, err=%v complete=%#v", err, cap.complete)
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		if cap.settle["status"] != "failed" || cap.settle["failure_class"] != "preserve_failed" || !filepath.IsAbs(recPath) {
			t.Fatalf("bad settle: %#v", cap.settle)
		}
		if cap.fail == nil || cap.fail["failure_class"] != "preserve_failed" || cap.fail["auto_requeue"] != false {
			t.Fatalf("bad fail: %#v", cap.fail)
		}
		var diag struct {
			Event        string `json:"event"`
			TaskID       string `json:"task_id"`
			FailureClass string `json:"failure_class"`
			WorktreePath string `json:"worktree_path"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(sb.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.TaskID != "t-p0" || diag.FailureClass != "preserve_failed" || diag.WorktreePath != recPath {
			t.Fatalf("bad recovery_required: %+v err=%v (%q)", diag, err, sb.String())
		}
		if got, err := os.ReadFile(filepath.Join(recPath, "valuable.txt")); err != nil || strings.TrimSpace(string(got)) != "precious-uncommitted-work" {
			t.Fatalf("valuable.txt lost: %q err=%v", string(got), err)
		}
		var marker runStateMarker
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(recPath), runStateFilename))
		if err != nil || json.Unmarshal(raw, &marker) != nil || marker.CleanupAllowed {
			t.Fatalf("expected cleanup_allowed=false: %+v err=%v", marker, err)
		}
		marker.PID = 999999999
		_ = writeRunStateMarker(filepath.Dir(recPath), marker)
		if swept, err := SweepOrphanWorktrees(context.Background(), repo, nil); err != nil || swept != 0 {
			t.Fatalf("second sweep must retain: swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(filepath.Join(recPath, "valuable.txt")); err != nil {
			t.Fatalf("valuable.txt vanished after sweep: %v", err)
		}
	})

	t.Run("unwritable artifact dir retains worktree without publishing URIs", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		block := filepath.Join(t.TempDir(), "not-a-dir")
		_ = os.WriteFile(block, []byte("x"), 0o644)
		ms, cap := startSingleTaskMock(t, "g-af", mkTask("t-af", "g-af", "echo hi > a.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-af", "b-af", func(c *Config) { c.Repo, c.ArtifactDir = repo, block })
		if err := r.Run(context.Background()); err == nil || cap.complete != nil {
			t.Fatalf("expected fail without complete: %#v", cap.complete)
		}
		if resObj, _ := cap.settle["result"].(map[string]any); resObj["artifact_refs"] != nil {
			t.Fatalf("published unconfirmed artifact_refs: %#v", resObj["artifact_refs"])
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		if recPath == "" || func() error { _, e := os.Stat(recPath); return e }() != nil {
			t.Fatalf("retained worktree missing: %q", recPath)
		}
	})

	t.Run("recovery-ref CAS collision preserves existing ref and fails", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		script := fmt.Sprintf(`python3 -c 'import hashlib,os,subprocess; k=hashlib.sha256((os.environ["LOOP_TASK_ID"]+"\x00"+os.environ["LOOP_TURN_ID"]).encode()).hexdigest(); subprocess.check_call(["git","update-ref","refs/loopd/recovery/"+k,%q])' && echo x > c.txt`, baseSHA)
		ms, cap := startSingleTaskMock(t, "g-cas", mkTask("t-cas", "g-cas", script), nil)
		r, _ := mkRunner(ms.sock, "g-cas", "b-cas", func(c *Config) { c.Repo, c.ArtifactDir = repo, t.TempDir() })
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "preserve_failed") || cap.complete != nil {
			t.Fatalf("expected preserve_failed without complete")
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		recRef := RecoveryRefName(ComputeRunKey("t-cas", fmt.Sprint(cap.settle["turn_id"])))
		if got := runGitOut(t, repo, "rev-parse", "--verify", recRef); got != baseSHA {
			t.Fatalf("CAS collision moved %s: %s -> %s", recRef, baseSHA, got)
		}
	})
}

func TestP102LeaseHeartbeatAndPostLeaseLossProtection(t *testing.T) {
	t.Run("P2-09 first renew fires when pre-exec exceeds half TTL", func(t *testing.T) {
		var renews atomic.Int32
		ms, cap := startSingleTaskMock(t, "g-p209", mkTask("t-p209", "g-p209", "sleep 0.12; echo ok"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.claim" {
				time.Sleep(130 * time.Millisecond)
				return M{"task": M{"id": "t-p209", "status": "claimed"}}, nil, true
			}
			if m == "lease.renew" {
				renews.Add(1)
				return M{"lease": M{"fencing_token": 1}}, nil, true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-p209", "w1", func(c *Config) { c.LeaseTTLMs = 220 })
		if err := r.Run(context.Background()); err != nil || renews.Load() < 1 || cap.complete == nil {
			t.Fatalf("expected renew and complete: err=%v renews=%d", err, renews.Load())
		}
	})

	t.Run("P1-02 heartbeat stays alive during slow post-exec RPCs", func(t *testing.T) {
		var renews atomic.Int32
		var inPost atomic.Bool
		ms, cap := startSingleTaskMock(t, "g-post", mkTask("t-post", "g-post", "echo fast"), func(m string, p M) (any, *RPCError, bool) {
			if m == "turn.record_event" {
				inPost.Store(true)
				time.Sleep(240 * time.Millisecond)
				inPost.Store(false)
				return M{"event": M{"seq": 1}}, nil, true
			}
			if m == "lease.renew" {
				if inPost.Load() {
					renews.Add(1)
				}
				return M{"lease": M{"fencing_token": 1}}, nil, true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-post", "w1", func(c *Config) { c.LeaseTTLMs = 160 })
		if err := r.Run(context.Background()); err != nil || renews.Load() < 1 || cap.complete == nil {
			t.Fatalf("expected post-exec renew and complete: err=%v renews=%d", err, renews.Load())
		}
	})

	t.Run("P1-02 lease loss retains worktree, leaves shared branch untouched, sends zero terminal RPCs", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		runGitOut(t, repo, "branch", "loopd-work/t-ll-a1", baseSHA)
		ms, _ := startSingleTaskMock(t, "g-ll", mkTask("t-ll", "g-ll", "echo stale-work > stale.txt && sleep 0.35"), func(m string, p M) (any, *RPCError, bool) {
			if m == "lease.renew" {
				return nil, &RPCError{Code: "LEASE_EXPIRED", Message: "superseded"}, true
			}
			return nil, nil, false
		})
		r, sb := mkRunner(ms.sock, "g-ll", "stale-w", func(c *Config) { c.Repo, c.LeaseTTLMs, c.KillGrace = repo, 160, 80*time.Millisecond })
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "lease_lost") {
			t.Fatalf("expected lease_lost, got %v", err)
		}
		if got := runGitOut(t, repo, "rev-parse", "refs/heads/loopd-work/t-ll-a1"); got != baseSHA {
			t.Fatalf("shared branch moved: %s -> %s", baseSHA, got)
		}
		for _, c := range ms.Calls() {
			if strings.Contains("|turn.settle|task.complete|task.fail|task.requeue|budget.spend|budget.release|verify.record_result|lease.release|", "|"+c.Method+"|") {
				t.Fatalf("forbidden mutation %q after lease loss", c.Method)
			}
		}
		var diag struct {
			Event        string `json:"event"`
			FailureClass string `json:"failure_class"`
			WorktreePath string `json:"worktree_path"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(sb.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.FailureClass != "lease_lost" || diag.WorktreePath == "" {
			t.Fatalf("bad recovery_required: %+v err=%v", diag, err)
		}
		t.Cleanup(func() { cleanupRetainedWT(repo, diag.WorktreePath) })
		if b, err := os.ReadFile(filepath.Join(diag.WorktreePath, "stale.txt")); err != nil || strings.TrimSpace(string(b)) != "stale-work" {
			t.Fatalf("stale.txt lost: %q err=%v", string(b), err)
		}
	})
}

func startReviewMock(t *testing.T, goalID, gateID, targetID string, targetTask, revTask M, override func(string, M) (any, *RPCError, bool)) (*mockServer, *mockCapture) {
	t.Helper()
	return startSingleTaskMock(t, goalID, revTask, func(m string, p M) (any, *RPCError, bool) {
		if override != nil {
			if res, err, ok := override(m, p); ok {
				return res, err, true
			}
		}
		if m == "task.get" {
			return M{"task": targetTask}, nil, true
		}
		if m == "turn.ledger" && p["kind"] == "verify.gate_registered" {
			return M{"events": []M{{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": gateID, "task_id": targetID}}}, "next_seq": 1}, nil, true
		}
		return nil, nil, false
	})
}

func TestP103P104P105ReviewerStrictVerification(t *testing.T) {
	t.Run("P1-03 missing subject_sha fails subject_unresolved (auto_requeue=true)", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ran := filepath.Join(t.TempDir(), "ran.txt")
		badSHA := strings.Repeat("d", 40)
		target := M{"id": "t-bmiss", "goal_id": "g-miss", "status": "completed", "result": M{"subject_sha": badSHA}}
		tk := M{"id": "t-miss", "goal_id": "g-miss", "title": "Miss", "status": "pending", "depends_on": []string{"t-bmiss"},
			"payload": M{"gate_id": "gate-1", "subject_sha": badSHA, "cmd": fmt.Sprintf(`echo ran > %q; printf '{"passed":true}'`, ran)}}
		ms, cap := startReviewMock(t, "g-miss", "gate-1", "t-bmiss", target, tk, nil)
		r, _ := mkRunner(ms.sock, "g-miss", "rev-1", func(c *Config) { c.Mode, c.Repo = "reviewer", repo })
		if err := r.Run(context.Background()); err == nil || cap.verify != nil || cap.fail["failure_class"] != "subject_unresolved" || cap.fail["auto_requeue"] != true {
			t.Fatalf("bad subject_unresolved: err=%v verify=%#v fail=%#v", err, cap.verify, cap.fail)
		}
		if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("adapter must not run on missing subject_sha")
		}
	})

	t.Run("P1-03/P0-01C post-run HEAD mutation fails subject_mismatch and retains worktree", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uri := "artifact://sha256/" + digest
		target := M{"id": "t-btamp", "goal_id": "g-tamp", "status": "completed", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
		tk := M{"id": "t-tamp", "goal_id": "g-tamp", "title": "Tamper", "status": "pending", "depends_on": []string{"t-btamp"},
			"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "artifact_refs": []string{uri},
				"cmd": `git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit --allow-empty -m tamper >/dev/null && printf '{"passed":true}'`}}
		ms, cap := startReviewMock(t, "g-tamp", "gate-1", "t-btamp", target, tk, nil)
		r, _ := mkRunner(ms.sock, "g-tamp", "rev-1", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
		if err := r.Run(context.Background()); err == nil || cap.verify != nil || cap.fail["failure_class"] != "subject_mismatch" || cap.fail["auto_requeue"] != false {
			t.Fatalf("expected subject_mismatch without verify: verify=%#v fail=%#v", cap.verify, cap.fail)
		}
		wtPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, wtPath) })
		if wtPath == "" || func() error { _, e := os.Stat(wtPath); return e }() != nil {
			t.Fatalf("P0-01C violation: reviewer worktree not retained: %q", wtPath)
		}
	})

	t.Run("P1-04 tampered diff, symlink substitution, verifier_version mismatch fail artifact_invalid", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, bdir, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uri := "artifact://sha256/" + digest
		if _, err := VerifyReviewBundle(context.Background(), repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v2"); err == nil {
			t.Fatalf("expected verifier_version mismatch")
		}
		_ = os.WriteFile(filepath.Join(bdir, "diff.patch"), []byte("tampered\n"), 0o644)
		if _, err := VerifyReviewBundle(context.Background(), repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil {
			t.Fatalf("expected tampered diff error")
		}
		symArtDir := t.TempDir()
		realTarget := filepath.Join(t.TempDir(), "real.patch")
		_ = os.WriteFile(realTarget, nil, 0o644)
		_, bdir2, _, err := publishArtifactBundle(context.Background(), repo, repo, symArtDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(filepath.Join(bdir2, "diff.patch"))
		_ = os.Symlink(realTarget, filepath.Join(bdir2, "diff.patch"))
		if _, err := VerifyReviewBundle(context.Background(), repo, symArtDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected symlink rejection, got %v", err)
		}
	})

	t.Run("P1-05 invalid verdicts fail closed; passed=false records negative verify", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uri := "artifact://sha256/" + digest
		for _, tc := range []struct {
			name, cmd, wantFC string
			wantVerify        bool
		}{
			{"empty", `true`, "invalid_verdict", false},
			{"dup_key", `printf '{"passed":false,"passed":true}'`, "invalid_verdict", false},
			{"trailing", `printf '{"passed":true} {"x":1}'`, "invalid_verdict", false},
			{"nonzero_json", `printf '{"passed":true}'; exit 1`, "review_exec_failed", false},
			{"valid_false", `printf '{"passed":false,"summary":"bug","issues":["x"]}'`, "review_rejected", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				target := M{"id": "t-bv", "goal_id": "g-v", "status": "completed", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
				tk := M{"id": "t-v", "goal_id": "g-v", "title": tc.name, "status": "pending", "depends_on": []string{"t-bv"},
					"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "artifact_refs": []string{uri}, "cmd": tc.cmd}}
				ms, cap := startReviewMock(t, "g-v", "gate-1", "t-bv", target, tk, nil)
				r, _ := mkRunner(ms.sock, "g-v", "rev-1", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
				if err := r.Run(context.Background()); err == nil || cap.complete != nil {
					t.Fatalf("%s must fail without complete", tc.name)
				}
				if tc.wantVerify {
					if cap.verify == nil || cap.verify["passed"] != false {
						t.Fatalf("%s expected verify(false), got %#v", tc.name, cap.verify)
					}
				} else if cap.verify != nil {
					t.Fatalf("%s must not call verify", tc.name)
				}
				if cap.fail == nil || cap.fail["failure_class"] != tc.wantFC || cap.fail["auto_requeue"] != false {
					t.Fatalf("%s bad fail: %#v", tc.name, cap.fail)
				}
			})
		}
	})
}

func TestV05AuthEnforcementAndCandidateManifestWiring(t *testing.T) {
	repo, baseSHA := initTestGitRepo(t)
	artDir := t.TempDir()
	t.Setenv("LOOPD_AUTH_TOKEN", "loopd_lease_"+strings.Repeat("a", 48))
	t.Setenv("LOOPD_ADMIN_TOKEN", strings.Repeat("f", 64))

	var mu sync.Mutex
	var seenAuthTokens []string
	var seenOwners []any
	var completeReq, verifyReq map[string]any
	var phase int
	sock := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
		mu.Lock()
		seenAuthTokens = append(seenAuthTokens, req.AuthToken)
		if _, has := req.Params["owner"]; has {
			seenOwners = append(seenOwners, req.Params["owner"])
		}
		var res any = M{"ok": true}
		switch req.Method {
		case "goal.get":
			res = M{"goal": M{"id": "g-auth", "status": "active"}}
		case "task.list":
			if phase == 0 {
				res = M{"tasks": []M{mkTask("t-cand", "g-auth", `test -z "${LOOPD_AUTH_TOKEN:-}" && test -z "${LOOPD_ADMIN_TOKEN:-}" && echo ok > cand.txt`)}}
			} else {
				res = M{"tasks": []M{{"id": "t-rev-cand", "goal_id": "g-auth", "title": "Rev", "status": "pending", "depends_on": []string{"t-cand"},
					"payload": M{"gate_id": "gate-c", "cmd": `printf '{"passed":true,"summary":"verified","issues":[]}'`}}}}
			}
		case "task.get":
			res = M{"task": M{"id": "t-cand", "goal_id": "g-auth", "status": "completed", "result": completeReq["result"], "candidate": completeReq["candidate"]}}
		case "turn.ledger":
			res = M{"events": []M{{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": "gate-c", "task_id": "t-cand"}}}, "next_seq": 1}
		case "lease.acquire":
			res = M{"lease": M{"fencing_token": 1}}
		case "turn.begin":
			res = M{"turn": M{"id": req.Params["id"]}}
		case "task.complete":
			if req.Params["id"] == "t-cand" {
				completeReq = req.Params
			}
		case "verify.record_result":
			verifyReq = req.Params
		}
		mu.Unlock()
		writeOKFrame(conn, req.ID, res)
	})

	tok := ResolveAuthToken("")
	rb, _ := mkRunner(sock, "g-auth", "", func(c *Config) {
		c.AuthToken, c.Repo, c.RepoID, c.VerifierVersion, c.ArtifactDir, c.Workers = tok, repo, "local/example", "tests-v1", artDir, 2
	})
	if err := rb.Run(context.Background()); err != nil {
		t.Fatalf("builder Run failed: %v", err)
	}
	mu.Lock()
	candMap, _ := completeReq["candidate"].(map[string]any)
	if candMap == nil || candMap["repo_id"] != "local/example" || candMap["base_sha"] != baseSHA || candMap["verifier_version"] != "tests-v1" || len(seenOwners) != 0 {
		mu.Unlock()
		t.Fatalf("bad candidate/owners: %#v %v", candMap, seenOwners)
	}
	for _, st := range seenAuthTokens {
		if st != tok {
			mu.Unlock()
			t.Fatalf("wrong auth_token: %q", st)
		}
	}
	phase = 1
	mu.Unlock()

	rr, _ := mkRunner(sock, "g-auth", "reviewer-1", func(c *Config) {
		c.AuthToken, c.Mode, c.Repo, c.RepoID, c.VerifierVersion, c.ArtifactDir = tok, "reviewer", repo, "local/example", "tests-v1", artDir
	})
	if err := rr.Run(context.Background()); err != nil {
		t.Fatalf("reviewer Run failed: %v", err)
	}
	mu.Lock()
	vc, _ := verifyReq["candidate"].(map[string]any)
	mu.Unlock()
	if verifyReq == nil || verifyReq["passed"] != true || vc == nil || vc["candidate_sha"] != candMap["candidate_sha"] || vc["artifact_digest"] != candMap["artifact_digest"] {
		t.Fatalf("verify candidate mismatch: %#v vs %#v", verifyReq, candMap)
	}
	t.Setenv("LOOPD_AUTH_TOKEN", "")
	if got := ResolveAuthToken(""); got != "" {
		t.Fatalf("ResolveAuthToken read LOOPD_ADMIN_TOKEN: %q", got)
	}
}

func TestP106MidFlightRPCReconciliationAndCleanup(t *testing.T) {
	t.Run("transport EOF reconciles with exact effect_id", func(t *testing.T) {
		var mu sync.Mutex
		seen, effs, completed := map[string]int{}, map[string][]string{}, false
		sock := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
			mu.Lock()
			seen[req.Method]++
			cnt := seen[req.Method]
			if ef, ok := req.Params["effect_id"].(string); ok {
				effs[req.Method] = append(effs[req.Method], ef)
			}
			if cnt == 1 && strings.Contains("|turn.begin|budget.admit|budget.spend|turn.settle|", "|"+req.Method+"|") {
				mu.Unlock()
				return
			}
			if req.Method == "task.complete" {
				completed = true
			}
			mu.Unlock()
			var res any = M{"ok": true}
			switch req.Method {
			case "goal.get":
				res = M{"goal": M{"id": "g-rec", "status": "active"}}
			case "task.list":
				res = M{"tasks": []M{mkTask("t-rec", "g-rec", "echo ok")}}
			case "lease.acquire":
				res = M{"lease": M{"fencing_token": 1}}
			case "turn.begin":
				res = M{"turn": M{"id": req.Params["id"]}}
			case "budget.admit":
				res = M{"admitted": true, "replayed": true}
			}
			writeOKFrame(conn, req.ID, res)
		})
		r, _ := mkRunner(sock, "g-rec", "w-rec", func(c *Config) { c.ReserveUnits = 5 })
		if err := r.Run(context.Background()); err != nil || !completed {
			t.Fatalf("reconciliation failed: err=%v completed=%t", err, completed)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, m := range []string{"turn.begin", "budget.admit", "budget.spend", "turn.settle"} {
			if len(effs[m]) != 2 || effs[m][0] != effs[m][1] || !strings.HasPrefix(effs[m][0], "v05:") {
				t.Fatalf("expected 2 identical v05 effect_ids for %s, got %v", m, effs[m])
			}
		}
	})

	t.Run("deterministic budget.spend rejection settles outcome_unknown/spend_rejected", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-sp", mkTask("t-sp", "g-sp", "echo ok"), func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				return nil, &RPCError{Code: "BUDGET_EXCEEDED", Message: "cap hit"}, true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-sp", "w-sp", func(c *Config) { c.ReserveUnits = 5 })
		if err := r.Run(context.Background()); err == nil || cap.settle["status"] != "outcome_unknown" || cap.settle["failure_class"] != "spend_rejected" || cap.fail["failure_class"] != "spend_rejected" || cap.fail["auto_requeue"] != false {
			t.Fatalf("bad spend_rejected: settle=%#v fail=%#v", cap.settle, cap.fail)
		}
	})
}

func TestP107P108AndP2P3Contracts(t *testing.T) {
	t.Run("P2-11 independent TaskTimeout kills hanging task", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-to", mkTask("t-to", "g-to", "sleep 30"), nil)
		start := time.Now()
		r, _ := mkRunner(ms.sock, "g-to", "w-to", func(c *Config) { c.TaskTimeout, c.KillGrace = 120*time.Millisecond, 80*time.Millisecond })
		if err := r.Run(context.Background()); err == nil || time.Since(start) > 2*time.Second || cap.fail == nil {
			t.Fatalf("timeout failed: elapsed=%v fail=%#v", time.Since(start), cap.fail)
		}
	})

	t.Run("P1-07/P1-01F SweepOrphanWorktrees enforces dead PID, run-key binding, cleanup_allowed, and clean tree", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		g, err := ResolveGitCommonDir(context.Background(), repo)
		if err != nil {
			t.Fatal(err)
		}
		deadCmd := exec.Command("true")
		_ = deadCmd.Run()
		makeRun := func(turnID string, pid int, cleanupAllowed, dirty, badRunKey bool) string {
			key := ComputeRunKey("t", turnID)
			if badRunKey {
				key = ComputeRunKey("other", turnID)
			}
			runDir := filepath.Join(g, "loopd", "runs", key)
			wt := filepath.Join(runDir, "worktree")
			_ = os.MkdirAll(runDir, 0o755)
			runGitOut(t, repo, "worktree", "add", "--detach", wt, "HEAD")
			if dirty {
				_ = os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte("unpreserved\n"), 0o644)
			}
			_ = writeRunStateMarker(runDir, runStateMarker{PID: pid, TaskID: "t", TurnID: turnID, WorktreePath: wt, CleanupAllowed: cleanupAllowed})
			return runDir
		}
		eligible := makeRun("turn_ok", deadCmd.Process.Pid, true, false, false)
		keepDirs := []string{
			makeRun("turn_unconf", deadCmd.Process.Pid, false, false, false),
			makeRun("turn_dirty", deadCmd.Process.Pid, true, true, false),
			makeRun("turn_live", os.Getpid(), true, false, false),
			makeRun("turn_badkey", deadCmd.Process.Pid, true, false, true),
		}
		t.Cleanup(func() {
			for _, d := range keepDirs {
				cleanupRetainedWT(repo, filepath.Join(d, "worktree"))
			}
		})
		if swept, err := SweepOrphanWorktrees(context.Background(), repo, nil); err != nil || swept != 1 {
			t.Fatalf("expected swept=1 err=nil, got swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(eligible); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("eligible clean dead-PID worktree was not swept")
		}
		for _, keep := range keepDirs {
			if _, err := os.Stat(keep); err != nil {
				t.Fatalf("worktree %s must NOT be swept: %v", keep, err)
			}
		}
	})

	t.Run("P2-12 streaming large diff hashes directly to disk", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()
		ws, err := prepareWorkSession(context.Background(), nil, WorkSessionOpts{Repo: repo, TaskID: "t-big", TurnID: "turn_big"})
		if err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(ws.Dir, "big.txt"), []byte(strings.Repeat("0123456789abcdef\n", 150000)), 0o644)
		ev, err := preserveWorktreeAndBundle(context.Background(), ws, nil, PreserveOpts{
			ArtifactDir: artDir, RepoID: "local/big", VerifierVersion: "v1", TaskID: "t-big", TurnID: "turn_big", Attempt: 1, IsBuilder: true,
		}, Outcome{Status: "completed"})
		if err != nil || !ev.PreserveConfirmed || ev.DiffBytes < 2*1024*1024 {
			t.Fatalf("preserve failed: err=%v ev=%+v", err, ev)
		}
		_ = ws.AllowCleanup()
		_ = ws.Cleanup()
		if _, err := VerifyReviewBundle(context.Background(), repo, artDir, ev.SubjectSHA, ev.ArtifactRefs[0], ev.Candidate, "local/big", ev.BaseSHA, "v1"); err != nil {
			t.Fatalf("VerifyReviewBundle failed: %v", err)
		}
	})

	t.Run("P1-08 shared workdir guard, P3-18 $WORKTREE, P2-15 stdout, P2-14 --once, P3-19 role", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		for _, bad := range []Config{
			{GoalID: "g1", Workers: 2}, {GoalID: "g1", Workers: 2, Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 1, RepoID: "local/ex"}, {GoalID: "g1", Workers: 1, Mode: "reviewer", Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 2, Mode: "reviewer", AllowSharedWorkdir: true},
		} {
			if err := validateConfig(bad); err == nil {
				t.Fatalf("expected validation error for %+v", bad)
			}
		}
		if err := validateConfig(Config{GoalID: "g1", Workers: 2, AllowSharedWorkdir: true}); err != nil {
			t.Fatalf("AllowSharedWorkdir failed: %v", err)
		}
		wt1, wt2 := "/repo/.git/loopd/runs/aaa/worktree", "/repo/.git/loopd/runs/bbb/worktree"
		p1 := buildProgressProbe("codex", []string{"codex", "exec", "-C", wt1}, "fix", Outcome{Status: "completed"}, EvidenceResult{BaseSHA: "a", WorktreeDir: wt1})
		p2 := buildProgressProbe("codex", []string{"codex", "exec", "-C", wt2}, "fix", Outcome{Status: "completed"}, EvidenceResult{BaseSHA: "a", WorktreeDir: wt2})
		if p1["action_key"] != p2["action_key"] || normalizeProbeArgv([]string{"-C", wt1}, wt1)[1] != "$WORKTREE" {
			t.Fatalf("$WORKTREE normalization failed")
		}
		if o := ClassifyOutcome(ProcResult{ExitCode: 1, Stdout: "fatal_host_error 401\n", Stderr: "HTTP 429 Too Many Requests\nRetry-After: 12\n"}); o.Reason != "rate_limited" || o.RetryAfterS != 12 {
			t.Fatalf("P2-15 violation: %+v", o)
		}
		if o := ClassifyOutcome(ProcResult{ExitCode: 1, Stdout: "fatal_host_error\n"}); o.Reason == "fatal_host_error" {
			t.Fatalf("stdout fatal_host_error poisoned classification: %+v", o)
		}
		var watchCalled atomic.Bool
		ms, _ := startSingleTaskMock(t, "g-once", mkTask("t1", "g-once", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "lease.acquire" {
				return nil, &RPCError{Code: "CONFLICT", Message: "taken"}, true
			}
			if m == "turn.watch" {
				watchCalled.Store(true)
				return M{"timed_out": true}, nil, true
			}
			return nil, nil, false
		})
		rOnce, _ := mkRunner(ms.sock, "g-once", "w", func(c *Config) { c.Repo, c.Workers = repo, 3 })
		if err := rOnce.Run(context.Background()); err != nil || watchCalled.Load() {
			t.Fatalf("--once multi-worker failed/watched: err=%v watch=%t", err, watchCalled.Load())
		}
		var gotRole string
		msRole := startMockUDS(t, func(m string, p map[string]any) (any, *RPCError) {
			if m == "board.register" {
				gotRole = fmt.Sprint(p["role"])
			}
			if m == "goal.get" {
				return M{"goal": M{"id": "g-r", "status": "completed"}}, nil
			}
			return M{"ok": true}, nil
		})
		rRole, _ := mkRunner(msRole.sock, "g-r", "rev", func(c *Config) { c.Mode, c.Board, c.Once = "reviewer", true, false })
		if err := rRole.Run(context.Background()); err != nil || gotRole != "reviewer" {
			t.Fatalf("expected reviewer role, got %q err=%v", gotRole, err)
		}
	})
}

func TestGate1AuditRegressions(t *testing.T) {
	t.Run("P0-01A exclusive runDir reservation and canceled setup", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ws1, err := prepareWorkSession(context.Background(), nil, WorkSessionOpts{Repo: repo, TaskID: "t-ex", TurnID: "turn-ex"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanupRetainedWT(repo, ws1.Dir) })
		if ws2, err := prepareWorkSession(context.Background(), nil, WorkSessionOpts{Repo: repo, TaskID: "t-ex", TurnID: "turn-ex"}); err == nil || ws2 != nil {
			t.Fatalf("expected exclusive runDir collision, got ws=%+v err=%v", ws2, err)
		}
		if _, err := os.Stat(ws1.Dir); err != nil {
			t.Fatalf("existing worktree deleted on collision: %v", err)
		}
		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := prepareWorkSession(cctx, nil, WorkSessionOpts{Repo: repo, TaskID: "t-can", TurnID: "turn-can"}); err == nil {
			t.Fatalf("expected canceled prepareWorkSession error")
		}
	})

	t.Run("P0-01B untracked files preserved with status.showUntrackedFiles=no", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		runGitOut(t, repo, "config", "status.showUntrackedFiles", "no")
		ms, cap := startSingleTaskMock(t, "g-ut", mkTask("t-ut", "g-ut", "echo hidden-work > brand_new.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-ut", "b-ut", func(c *Config) { c.Repo, c.ArtifactDir = repo, t.TempDir() })
		if err := r.Run(context.Background()); err != nil || cap.complete == nil {
			t.Fatalf("Run failed: err=%v complete=%#v", err, cap.complete)
		}
		recRef, _ := cap.settle["result"].(map[string]any)["recovery_ref"].(string)
		if got := runGitOut(t, repo, "show", recRef+":brand_new.txt"); got != "hidden-work" {
			t.Fatalf("untracked file lost: %q", got)
		}
	})

	t.Run("P0-01D local preserve timeout settles preserve_failed and survives spend rejection", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-pto", mkTask("t-pto", "g-pto", "echo keep > keep.txt"), func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				return nil, &RPCError{Code: "BUDGET_EXCEEDED", Message: "over cap"}, true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-pto", "b-pto", func(c *Config) {
			c.Repo, c.ArtifactDir, c.ReserveUnits, c.PreserveTimeout = repo, t.TempDir(), 5, time.Nanosecond
		})
		if err := r.Run(context.Background()); !isRecoveryError(err) || !strings.Contains(err.Error(), "preserve_failed") {
			t.Fatalf("expected RecoveryError(preserve_failed), got %v", err)
		}
		if cap.settle["status"] != "failed" || cap.settle["failure_class"] != "preserve_failed" || cap.fail["failure_class"] != "preserve_failed" || cap.complete != nil {
			t.Fatalf("bad settle/fail: %#v %#v", cap.settle, cap.fail)
		}
		wtPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, wtPath) })
		if b, err := os.ReadFile(filepath.Join(wtPath, "keep.txt")); err != nil || strings.TrimSpace(string(b)) != "keep" {
			t.Fatalf("keep.txt lost: %q err=%v", string(b), err)
		}
	})

	t.Run("P0-01E recovery error beats parent cancellation", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ctx, cancel := context.WithCancel(context.Background())
		ms, cap := startSingleTaskMock(t, "g-recp", mkTask("t-recp", "g-recp", `echo x > x.txt && touch "$(git rev-parse --git-dir)/index.lock"`), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.fail" {
				cancel()
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-recp", "b", func(c *Config) { c.Repo, c.ArtifactDir = repo, t.TempDir() })
		err := r.Run(ctx)
		if wt, _ := cap.settle["worktree_path"].(string); wt != "" {
			t.Cleanup(func() { cleanupRetainedWT(repo, wt) })
		}
		if !isRecoveryError(err) {
			t.Fatalf("expected RecoveryError under canceled ctx, got %v", err)
		}
	})

	t.Run("P1-02A genuine heartbeat failure during terminalInFlight cancels immediately", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		var inTerm atomic.Bool
		ms, _ := startSingleTaskMock(t, "g-hb", mkTask("t-hb", "g-hb", "echo ok > ok.txt"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.complete" {
				inTerm.Store(true)
				time.Sleep(300 * time.Millisecond)
				return M{"ok": true}, nil, true
			}
			if m == "lease.renew" && inTerm.Load() {
				return nil, &RPCError{Code: "PERMISSION_DENIED", Message: "revoked"}, true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-hb", "b", func(c *Config) { c.Repo, c.ArtifactDir, c.LeaseTTLMs = repo, t.TempDir(), 120 })
		var re *RecoveryError
		if err := r.Run(context.Background()); !errors.As(err, &re) || re.FailureClass != "lease_lost" {
			t.Fatalf("expected RecoveryError(lease_lost), got %v", err)
		}
		t.Cleanup(func() { cleanupRetainedWT(repo, re.WorktreePath) })
		if _, err := os.Stat(re.WorktreePath); err != nil {
			t.Fatalf("worktree not retained: %v", err)
		}
	})

	t.Run("P1-02B attached branch never advances; symbolic recovery ref rejected", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-br", mkTask("t-br", "g-br", "git checkout -b hijacked >/dev/null 2>&1 && echo isolated > iso.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-br", "b", func(c *Config) { c.Repo, c.ArtifactDir = repo, t.TempDir() })
		if err := r.Run(context.Background()); err != nil || cap.complete == nil {
			t.Fatalf("Run failed: %v", err)
		}
		if got := runGitOut(t, repo, "rev-parse", "refs/heads/hijacked"); got != baseSHA {
			t.Fatalf("attached branch moved %s -> %s", baseSHA, got)
		}
		symKey := ComputeRunKey("t-sym", "turn-sym")
		runGitOut(t, repo, "symbolic-ref", RecoveryRefName(symKey), "HEAD")
		if _, err := createPrivateRecoveryRef(context.Background(), nil, repo, symKey, baseSHA); err == nil {
			t.Fatalf("symbolic recovery ref accepted")
		}
	})

	t.Run("P1-06A UNKNOWN on claim forbids release; UNKNOWN on admit settle stops before task.fail", func(t *testing.T) {
		ms1, _ := startSingleTaskMock(t, "g-u1", mkTask("t-u1", "g-u1", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.claim" {
				return nil, &RPCError{Code: "UNAVAILABLE", Message: "busy"}, true
			}
			return nil, nil, false
		})
		r1, _ := mkRunner(ms1.sock, "g-u1", "w", nil)
		if err := r1.Run(context.Background()); !isRecoveryError(err) {
			t.Fatalf("expected RecoveryError on claim UNKNOWN, got %v", err)
		}
		for _, c := range ms1.Calls() {
			if c.Method == "lease.release" {
				t.Fatalf("lease.release called after claim UNKNOWN")
			}
		}
		ms2, cap2 := startSingleTaskMock(t, "g-u2", mkTask("t-u2", "g-u2", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.admit" {
				return M{"admitted": false}, nil, true
			}
			if m == "turn.settle" {
				return nil, &RPCError{Code: "UNAVAILABLE", Message: "lost"}, true
			}
			return nil, nil, false
		})
		r2, _ := mkRunner(ms2.sock, "g-u2", "w", func(c *Config) { c.ReserveUnits = 5 })
		if err := r2.Run(context.Background()); !isRecoveryError(err) || cap2.fail != nil {
			t.Fatalf("expected RecoveryError without task.fail: err=%v fail=%#v", err, cap2.fail)
		}
	})

	t.Run("P1-06B runner client rejects unterminated EOF, empty ID, mismatch without mutating out", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			resp func(string) string
		}{
			{"eof", func(id string) string { return fmt.Sprintf(`{"id":%q,"ok":true,"result":{"timed_out":true}}`, id) }},
			{"empty", func(string) string { return `{"id":"","ok":true,"result":{"timed_out":true}}` + "\n" }},
			{"wrong", func(string) string { return `{"id":"other","ok":true,"result":{"timed_out":true}}` + "\n" }},
			{"missing_ok", func(id string) string { return fmt.Sprintf(`{"id":%q}`+"\n", id) }},
			{"missing_err_code", func(id string) string { return fmt.Sprintf(`{"id":%q,"ok":false,"error":{}}`+"\n", id) }},
		} {
			sock := startRawUDS(t, func(conn net.Conn, req rawReqFrame) { _, _ = conn.Write([]byte(tc.resp(req.ID))) })
			var out rpcResp
			err := (&Client{Socket: sock}).Call(context.Background(), time.Second, "turn.watch", M{}, &out)
			if err == nil || out.TimedOut || !isUnknownRPCError(err) {
				t.Fatalf("%s: expected UNKNOWN err without mutating out: err=%v unknown=%t timed_out=%t", tc.name, err, isUnknownRPCError(err), out.TimedOut)
			}
		}
	})

	t.Run("P1-03A/03B/04A/04B/05/07/P2 strict review, FD security, whitespace, git env, $WORKTREE", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, bdir, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uri := "artifact://sha256/" + digest
		tkFG := M{"id": "t-rev", "goal_id": "g-fg", "title": "Rev", "depends_on": []string{"t-missing"}, "status": "pending",
			"payload": M{"gate_id": "g1", "subject_sha": baseSHA, "artifact_refs": []string{uri}, "cmd": `printf '{"passed":true}'`}}
		msFG, capFG := startSingleTaskMock(t, "g-fg", tkFG, func(m string, p M) (any, *RPCError, bool) {
			if m == "task.get" {
				return nil, &RPCError{Code: "NOT_FOUND", Message: "missing"}, true
			}
			return nil, nil, false
		})
		rFG, _ := mkRunner(msFG.sock, "g-fg", "r", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
		if err := rFG.Run(context.Background()); err == nil || capFG.fail["failure_class"] != "subject_unresolved" {
			t.Fatalf("target lookup fail must be subject_unresolved: %#v", capFG.fail)
		}
		target := &Task{ID: "t-b", GoalID: "g-fg", Status: "completed", Result: M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"gate_id": "g1", "subject_sha": strings.Repeat("a", 40)}}, "", target, false); err == nil || fc != "subject_mismatch" {
			t.Fatalf("stale payload subject_sha must fail subject_mismatch: %q %v", fc, err)
		}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}, "", target, false); err == nil || fc != "verification_rejected" {
			t.Fatalf("missing gate_id must fail verification_rejected: %q %v", fc, err)
		}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"gate_id": "g1", "base_sha": baseSHA}}, "", target, false); err == nil || fc != "artifact_invalid" {
			t.Fatalf("unverifiable payload base_sha must fail artifact_invalid: %q %v", fc, err)
		}
		if _, _, _, err := resolveReviewTargetID(Task{ID: "t-r", Payload: M{"gate_id": "g1", "subject_sha": baseSHA}}); err == nil {
			t.Fatalf("payload-only review without target task must fail closed")
		}
		if _, err := parseStrictCandidateJSON([]byte(fmt.Sprintf(`{"repo_id":"local/x","base_sha":%q,"candidate_sha":%q,"artifact_digest":%q,"verifier_version":"v1","integration_of":[]}`, baseSHA, baseSHA, digest))); err == nil {
			t.Fatalf("empty integration_of[] candidate must fail")
		}
		tDRTarget := M{"id": "t-bdr", "goal_id": "g-dr", "status": "completed", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
		tkDR := M{"id": "t-dr", "goal_id": "g-dr", "title": "DR", "status": "pending", "depends_on": []string{"t-bdr"},
			"payload": M{"gate_id": "g1", "subject_sha": baseSHA, "artifact_refs": []string{uri}, "cmd": `echo oops > oops.txt && printf '{"passed":true}'`}}
		msDR, capDR := startReviewMock(t, "g-dr", "g1", "t-bdr", tDRTarget, tkDR, nil)
		rDR, _ := mkRunner(msDR.sock, "g-dr", "r", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
		if err := rDR.Run(context.Background()); !isRecoveryError(err) || capDR.complete != nil || capDR.verify != nil {
			t.Fatalf("dirty reviewer must retain worktree: err=%v complete=%#v verify=%#v", err, capDR.complete, capDR.verify)
		}
		if wt, _ := capDR.settle["worktree_path"].(string); wt == "" {
			t.Fatalf("dirty reviewer missing worktree_path")
		} else {
			t.Cleanup(func() { cleanupRetainedWT(repo, wt) })
			if _, err := os.Stat(filepath.Join(wt, "oops.txt")); err != nil {
				t.Fatalf("dirty reviewer oops.txt lost: %v", err)
			}
		}
		// P1-03B: late parent cancellation during budget.spend must prevent verify.record_result and task.complete!
		canCtx, canRev := context.WithCancel(context.Background())
		tCRTarget := M{"id": "t-bcr", "goal_id": "g-cr", "status": "completed", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
		tkCR := M{"id": "t-cr", "goal_id": "g-cr", "title": "CR", "status": "pending", "depends_on": []string{"t-bcr"},
			"payload": M{"gate_id": "g1", "subject_sha": baseSHA, "artifact_refs": []string{uri}, "cmd": `printf '{"passed":true,"summary":"ok","issues":[]}'`}}
		msCR, capCR := startReviewMock(t, "g-cr", "g1", "t-bcr", tCRTarget, tkCR, func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				canRev()
				return M{"ok": true}, nil, true
			}
			return nil, nil, false
		})
		rCR, _ := mkRunner(msCR.sock, "g-cr", "r", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir, c.ReserveUnits = "reviewer", repo, artDir, 5 })
		_ = rCR.Run(canCtx)
		canRev()
		if capCR.complete != nil || capCR.verify != nil || capCR.settle["status"] != "outcome_unknown" {
			t.Fatalf("P1-03B violation: late cancel during budget.spend must block verify/complete: verify=%#v settle=%#v complete=%#v", capCR.verify, capCR.settle, capCR.complete)
		}
		badCfgRepo, _ := initTestGitRepo(t)
		_ = os.WriteFile(filepath.Join(badCfgRepo, ".git", "config"), []byte("[broken\n"), 0o644)
		if _, err := gitConfigGet(context.Background(), badCfgRepo, "user.name"); err == nil {
			t.Fatalf("corrupt git config must error")
		}
		for _, badArts := range []any{[]string{uri, uri}, []any{uri, 123}, []any{uri, ""}, uri} {
			if _, err := extractStrictArtifactRefs(badArts); err == nil {
				t.Fatalf("accepted bad artifact_refs %#v", badArts)
			}
		}
		intM, _ := SerializeCanonicalManifest(EvidenceManifest{
			BaseSHA: baseSHA, CandidateSHA: baseSHA, DiffBytes: 0, DiffSHA256: sha256HexBytes(nil),
			Format: 1, IntegrationOf: []IntegrationInput{{TaskID: "t1", CandidateSHA: baseSHA}}, RepoID: "local", VerifierVersion: "v1",
		})
		if _, err := parseStrictManifestBytes(intM, false); err == nil {
			t.Fatalf("integration_of accepted on leaf manifest")
		}
		if _, err := parseStrictManifestBytes(intM, true); err != nil {
			t.Fatalf("integration_of rejected on integrated manifest: %v", err)
		}
		_ = os.WriteFile(filepath.Join(bdir, "other.patch"), nil, 0o644)
		_ = os.Remove(filepath.Join(bdir, "diff.patch"))
		_ = os.Symlink("other.patch", filepath.Join(bdir, "diff.patch"))
		if _, err := VerifyReviewBundle(context.Background(), repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("in-root symlink not rejected: %v", err)
		}
		_ = os.Remove(filepath.Join(bdir, "diff.patch"))
		if err := syscall.Mkfifo(filepath.Join(bdir, "diff.patch"), 0o644); err == nil {
			if _, err := VerifyReviewBundle(context.Background(), repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
				t.Fatalf("FIFO not rejected: %v", err)
			}
		}
		for _, badWS := range []string{"\u00a0{\"passed\":true}", "\u2028{\"passed\":true}", "\ufeff{\"passed\":true}", "{\"passed\":true}\u00a0"} {
			if v := ParseReviewVerdict(Outcome{Status: "completed", ExitCode: 0, Output: badWS}); v.Valid {
				t.Fatalf("accepted non-JSON whitespace %q", badWS)
			}
		}
		t.Setenv("LOOPD_AUTH_TOKEN", "secret-auth-tok")
		t.Setenv("LOOPD_ADMIN_TOKEN", "secret-admin-tok")
		if outEnv, _, err := gitRunStdout(context.Background(), repo, "-c", `alias.envchk=!sh -c 'printf "%s|%s" "$LOOPD_AUTH_TOKEN" "$LOOPD_ADMIN_TOKEN"'`, "envchk"); err != nil || outEnv != "|" {
			t.Fatalf("git subprocess saw credential env: %q err=%v", outEnv, err)
		}
		gotNorm := normalizeProbeArgv([]string{"/tmp/wt", "/tmp/wt/a.go", "--dir=/tmp/wt/b", "/tmp/wt2/a.go", "/tmp/wt-other"}, "/tmp/wt")
		if strings.Join(gotNorm, "|") != "$WORKTREE|$WORKTREE/a.go|--dir=$WORKTREE/b|/tmp/wt2/a.go|/tmp/wt-other" {
			t.Fatalf("P2 $WORKTREE mismatch: %v", gotNorm)
		}
	})

	t.Run("real loopd target resolution: candidate-only task.get and turn.ledger task.completed result", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local/ex", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uri := "artifact://sha256/" + digest
		cand := &CandidateManifest{RepoID: "local/ex", BaseSHA: baseSHA, CandidateSHA: baseSHA, ArtifactDigest: digest, VerifierVersion: "v1"}

		// (a) task.get returns candidate with result == nil (real loopd delivery task).
		tkCand := M{"id": "t-rc", "goal_id": "g-rc", "title": "RevCand", "depends_on": []string{"t-b1"}, "status": "pending",
			"payload": M{"gate_id": "gt-1", "cmd": `printf '{"passed":true,"summary":"ok","issues":[]}'`}}
		msCand, capCand := startReviewMock(t, "g-rc", "gt-1", "t-b1", M{"id": "t-b1", "goal_id": "g-rc", "status": "completed", "candidate": cand}, tkCand, nil)
		rCand, _ := mkRunner(msCand.sock, "g-rc", "rev-c", func(c *Config) { c.Mode, c.Repo, c.RepoID, c.ArtifactDir = "reviewer", repo, "local/ex", artDir })
		if err := rCand.Run(context.Background()); err != nil || capCand.complete == nil || capCand.verify == nil || capCand.verify["passed"] != true {
			t.Fatalf("candidate-only target review failed: err=%v verify=%#v complete=%#v", err, capCand.verify, capCand.complete)
		}
		if refs, _ := capCand.verify["artifact_refs"].([]any); len(refs) != 1 || refs[0] != uri {
			t.Fatalf("expected artifact_refs=[%s], got %#v", uri, capCand.verify["artifact_refs"])
		}

		// (b) task.get returns neither candidate nor result; resolved from turn.ledger(kind="task.completed").
		digestL, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		uriL := "artifact://sha256/" + digestL
		tkLed := M{"id": "t-rl", "goal_id": "g-rl", "title": "RevLed", "depends_on": []string{"t-b2"}, "status": "pending",
			"payload": M{"gate_id": "gt-2", "cmd": `printf '{"passed":true,"summary":"ok","issues":[]}'`}}
		msLed, capLed := startReviewMock(t, "g-rl", "gt-2", "t-b2", M{"id": "t-b2", "goal_id": "g-rl", "status": "completed"}, tkLed, func(m string, p M) (any, *RPCError, bool) {
			if m == "turn.ledger" && p["kind"] == "task.completed" {
				return M{"events": []M{
					{"seq": 1, "kind": "task.completed", "payload": M{"task_id": "t-other", "result": M{"subject_sha": strings.Repeat("9", 40)}}},
					{"seq": 2, "kind": "task.completed", "payload": M{"task_id": "t-b2", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uriL}}}},
				}, "next_seq": 2}, nil, true
			}
			return nil, nil, false
		})
		rLed, _ := mkRunner(msLed.sock, "g-rl", "rev-l", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
		if err := rLed.Run(context.Background()); err != nil || capLed.complete == nil || capLed.verify == nil || capLed.verify["passed"] != true {
			t.Fatalf("ledger-resolved target review failed: err=%v verify=%#v complete=%#v", err, capLed.verify, capLed.complete)
		}

		// (c) Round 2 P1-06A/P1-01F/P1-03A surgical assertions:
		// 1. Full ledger page (500 events) with non-advancing cursor fails closed.
		fullEvs := make([]M, 500)
		for i := range fullEvs {
			fullEvs[i] = M{"seq": 1, "kind": "task.completed", "payload": M{"task_id": "other"}}
		}
		msPage := startMockUDS(t, func(m string, p map[string]any) (any, *RPCError) { return M{"events": fullEvs, "next_seq": 0}, nil })
		rPage, _ := mkRunner(msPage.sock, "g-pg", "r", nil)
		if _, err := rPage.fetchCompletedTaskResult(context.Background(), "t-x"); err == nil {
			t.Fatalf("full ledger page with non-advancing cursor must fail closed")
		}
		// 2. Gate bound to different task fails subject_mismatch.
		msWrongGate, capWG := startReviewMock(t, "g-wg", "gt-wrong", "t-other", M{"id": "t-b1", "goal_id": "g-wg", "status": "completed", "candidate": cand},
			M{"id": "t-rwg", "goal_id": "g-wg", "title": "WG", "depends_on": []string{"t-b1"}, "status": "pending", "payload": M{"gate_id": "gt-wrong", "cmd": `printf '{"passed":true}'`}}, nil)
		rWG, _ := mkRunner(msWrongGate.sock, "g-wg", "r", func(c *Config) { c.Mode, c.Repo, c.ArtifactDir = "reviewer", repo, artDir })
		if err := rWG.Run(context.Background()); err == nil || capWG.fail["failure_class"] != "subject_mismatch" {
			t.Fatalf("mismatched gate task binding must fail subject_mismatch: %#v", capWG.fail)
		}
		// 3. P1-06A: post-transmit task.claim cancel + uncertain lease.release route to RecoveryError.
		cClaimCtx, cClaimCancel := context.WithCancel(context.Background())
		msClaimCan, _ := startSingleTaskMock(t, "g-cc", mkTask("t-cc", "g-cc", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.claim" {
				cClaimCancel()
				time.Sleep(50 * time.Millisecond)
				return M{"task": M{"id": "t-cc"}}, nil, true
			}
			return nil, nil, false
		})
		rCC, _ := mkRunner(msClaimCan.sock, "g-cc", "w", nil)
		if err := rCC.Run(cClaimCtx); !isRecoveryError(err) {
			t.Fatalf("post-transmit task.claim cancel must return RecoveryError, got %v", err)
		}
		msRelUnk, _ := startSingleTaskMock(t, "g-ru", mkTask("t-ru", "g-ru", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.claim" {
				return nil, &RPCError{Code: "CONFLICT", Message: "taken"}, true
			}
			if m == "lease.release" {
				return nil, &RPCError{Code: "UNAVAILABLE", Message: "lost"}, true
			}
			return nil, nil, false
		})
		rRU, _ := mkRunner(msRelUnk.sock, "g-ru", "w", nil)
		if err := rRU.Run(context.Background()); !isRecoveryError(err) {
			t.Fatalf("uncertain lease.release must return RecoveryError, got %v", err)
		}
		// 4. P1-01F: failed AllowCleanup marker write keeps CleanupAllowed=false and returns error.
		wsRO, err := prepareWorkSession(context.Background(), nil, WorkSessionOpts{Repo: repo, TaskID: "t-ro", TurnID: "turn-ro"})
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(wsRO.RunDir, 0o555)
		t.Cleanup(func() { _ = os.Chmod(wsRO.RunDir, 0o755); cleanupRetainedWT(repo, wsRO.Dir) })
		if err := wsRO.AllowCleanup(); err == nil || wsRO.CleanupAllowed {
			t.Fatalf("failed AllowCleanup must error and keep CleanupAllowed=false: err=%v allowed=%t", err, wsRO.CleanupAllowed)
		}
	})

	t.Run("Round 3 P1-01F/P1-03A/P1-03B regressions", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local/ex", "v1")
		if err != nil {
			t.Fatal(err)
		}
		cand := &CandidateManifest{RepoID: "local/ex", BaseSHA: baseSHA, CandidateSHA: baseSHA, ArtifactDigest: digest, VerifierVersion: "v1"}

		// P1-01F: markerErr preserved when ForbidCleanup fails on turn.settle/task.complete rejection and retry succeeds inside abortRecovery.
		for _, rejM := range []string{"turn.settle", "task.complete"} {
			var runDir string
			ms, _ := startSingleTaskMock(t, "g-m1", mkTask("t-m1", "g-m1", "echo ok > ok.txt && pwd"), func(m string, p M) (any, *RPCError, bool) {
				if m == rejM {
					if res, _ := p["result"].(M); res != nil {
						runDir = filepath.Dir(strings.TrimSpace(fmt.Sprint(res["stdout"])))
						_ = os.Chmod(runDir, 0o555)
					}
					return nil, &RPCError{Code: "INVALID_ARGUMENT", Message: "rej"}, true
				}
				if m == "task.fail" {
					if runDir != "" {
						_ = os.Chmod(runDir, 0o755)
					}
					return nil, &RPCError{Code: "UNAVAILABLE", Message: "unk"}, true
				}
				return nil, nil, false
			})
			r, _ := mkRunner(ms.sock, "g-m1", "b", func(c *Config) { c.Repo, c.ArtifactDir = repo, artDir })
			var re *RecoveryError
			err := r.Run(context.Background())
			if runDir != "" {
				_ = os.Chmod(runDir, 0o755)
			}
			if !errors.As(err, &re) || re.FailureClass != "rpc_outcome_unknown" || !strings.Contains(re.Error(), "forbid cleanup marker") {
				t.Fatalf("P1-01F(%s): want RecoveryError(rpc_outcome_unknown) preserving markerErr, got %v", rejM, err)
			}
			if re.WorktreePath != "" {
				wt := re.WorktreePath
				t.Cleanup(func() { cleanupRetainedWT(repo, wt) })
			}
		}

		// P1-03A: full verify.gate_registered page without advancing next_seq -> subject_unresolved (retryable), vs empty -> verification_rejected.
		fullEvs := make([]M, 500)
		for i := range fullEvs {
			fullEvs[i] = M{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": "other"}}
		}
		for _, tc := range []struct {
			evs  []M
			want string
			auto bool
		}{{fullEvs, "subject_unresolved", true}, {[]M{}, "verification_rejected", false}} {
			tk := M{"id": "t-r3a", "goal_id": "g-r3a", "title": "R3A", "depends_on": []string{"t-b1"}, "status": "pending", "payload": M{"gate_id": "gt-1", "cmd": `printf '{"passed":true}'`}}
			ms, cap := startReviewMock(t, "g-r3a", "gt-1", "t-b1", M{"id": "t-b1", "goal_id": "g-r3a", "status": "completed", "candidate": cand}, tk, func(m string, p M) (any, *RPCError, bool) {
				if m == "turn.ledger" && p["kind"] == "verify.gate_registered" {
					return M{"events": tc.evs, "next_seq": 0}, nil, true
				}
				return nil, nil, false
			})
			r, _ := mkRunner(ms.sock, "g-r3a", "rev", func(c *Config) { c.Mode, c.Repo, c.RepoID, c.ArtifactDir = "reviewer", repo, "local/ex", artDir })
			if err := r.Run(context.Background()); err == nil || cap.fail["failure_class"] != tc.want || cap.fail["auto_requeue"] != tc.auto {
				t.Fatalf("P1-03A(%s): got fail=%#v err=%v", tc.want, cap.fail, err)
			}
		}

		// P1-03B(a): pre-canceled initCtx dispatches 0 positive RPCs; late cancel at turn.record_event/turn.settle rebuilds cleanup.
		var sawPre atomic.Int32
		msPre := startMockUDS(t, func(m string, p M) (any, *RPCError) { sawPre.Add(1); return M{"ok": true}, nil })
		cPre, canPre := context.WithCancel(context.Background())
		canPre()
		rPre, _ := mkRunner(msPre.sock, "g-pre", "rev", nil)
		if err, unk, unsent := rPre.callReconciledSplit(cPre, context.Background(), func() bool { return true }, "task.complete", M{"effect_id": "e1"}, nil); !isPreTransmitError(err) || unk || !unsent || sawPre.Load() != 0 {
			t.Fatalf("P1-03B pre-cancel leaked RPC: err=%v unk=%t unsent=%t calls=%d", err, unk, unsent, sawPre.Load())
		}
		for _, canAt := range []string{"turn.record_event", "turn.settle"} {
			cCtx, cCan := context.WithCancel(context.Background())
			tk := M{"id": "t-r3b", "goal_id": "g-r3b", "title": "R3B", "depends_on": []string{"t-b1"}, "status": "pending", "payload": M{"gate_id": "gt-1", "cmd": `printf '{"passed":true,"summary":"ok","issues":[]}'`}}
			ms, cap := startReviewMock(t, "g-r3b", "gt-1", "t-b1", M{"id": "t-b1", "goal_id": "g-r3b", "status": "completed", "candidate": cand}, tk, func(m string, p M) (any, *RPCError, bool) {
				if m == canAt {
					cCan()
					return M{"ok": true}, nil, true
				}
				return nil, nil, false
			})
			r, _ := mkRunner(ms.sock, "g-r3b", "rev", func(c *Config) { c.Mode, c.Repo, c.RepoID, c.ArtifactDir = "reviewer", repo, "local/ex", artDir })
			_ = r.Run(cCtx)
			cCan()
			if cap.complete != nil || cap.fail == nil || cap.fail["failure_class"] != "outcome_unknown" {
				t.Fatalf("P1-03B(%s): must rebuild task.fail(outcome_unknown) without task.complete: complete=%#v fail=%#v", canAt, cap.complete, cap.fail)
			}
			if canAt == "turn.record_event" && cap.settle["status"] != "outcome_unknown" {
				t.Fatalf("P1-03B(turn.record_event): settle must be outcome_unknown, got %#v", cap.settle)
			}
		}

		// P1-03B(b): potentially transmitted positive op reconciles on retryCtx with unchanged original effect_id.
		cMid, canMid := context.WithCancel(context.Background())
		var mu sync.Mutex
		var seenEff []string
		sockMid := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
			mu.Lock()
			seenEff = append(seenEff, fmt.Sprint(req.Params["effect_id"]))
			n := len(seenEff)
			mu.Unlock()
			if n == 1 {
				canMid()
				return // drop after full request read -> sentAny==true
			}
			b, _ := json.Marshal(M{"id": req.ID, "ok": true, "result": M{"replayed": true}})
			_, _ = conn.Write(append(b, '\n'))
		})
		rMid, _ := mkRunner(sockMid, "g-mid", "rev", nil)
		errMid, unkMid, unsentMid := rMid.callReconciledSplit(cMid, context.Background(), func() bool { return true }, "task.complete", M{"effect_id": "v05:t1:task.complete"}, nil)
		canMid()
		mu.Lock()
		gotEff := append([]string(nil), seenEff...)
		mu.Unlock()
		if errMid != nil || unkMid || unsentMid || len(gotEff) != 2 || gotEff[0] != "v05:t1:task.complete" || gotEff[1] != gotEff[0] {
			t.Fatalf("P1-03B(b): expected reconciliation with unchanged effect_id, err=%v unk=%t unsent=%t effs=%v", errMid, unkMid, unsentMid, gotEff)
		}

		// P1-03B(c): attempt 0 transmits & drops, retries fail pre-transmit -> UNKNOWN recovery (NOT unsent cleanup rebuild!).
		cDrop, canDrop := context.WithCancel(context.Background())
		defer canDrop()
		dropDir, err := os.MkdirTemp("", "lr-drop-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dropDir) })
		dropSock := filepath.Join(dropDir, "d.sock")
		dropLn, err := net.Listen("unix", dropSock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = dropLn.Close() })
		var dropFailCount atomic.Int32
		go func() {
			for {
				c, err := dropLn.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					line, err := bufio.NewReader(conn).ReadBytes('\n')
					if err != nil {
						return
					}
					var req rawReqFrame
					if json.Unmarshal(line, &req) != nil {
						return
					}
					switch req.Method {
					case "goal.get":
						writeOKFrame(conn, req.ID, M{"goal": M{"id": "g-drp", "status": "active"}})
					case "task.list":
						writeOKFrame(conn, req.ID, M{"tasks": []M{{"id": "t-drp", "goal_id": "g-drp", "title": "DRP", "depends_on": []string{"t-b1"}, "status": "pending", "payload": M{"gate_id": "gt-1", "cmd": `printf '{"passed":true,"summary":"ok","issues":[]}'`}}}})
					case "task.get":
						writeOKFrame(conn, req.ID, M{"task": M{"id": "t-b1", "goal_id": "g-drp", "status": "completed", "candidate": cand}})
					case "turn.ledger":
						writeOKFrame(conn, req.ID, M{"events": []M{{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": "gt-1", "task_id": "t-b1"}}}, "next_seq": 1})
					case "lease.acquire":
						writeOKFrame(conn, req.ID, M{"lease": M{"fencing_token": 1}})
					case "turn.begin":
						writeOKFrame(conn, req.ID, M{"turn": M{"id": req.Params["id"]}})
					case "task.complete":
						canDrop()
						_ = dropLn.Close()
						_ = os.Remove(dropSock)
						return // drop after transmit; retries hit PreTransmitError (ENOENT)
					case "task.fail":
						dropFailCount.Add(1)
						writeOKFrame(conn, req.ID, M{"ok": true})
					default:
						writeOKFrame(conn, req.ID, M{"ok": true})
					}
				}(c)
			}
		}()
		rDrp, _ := mkRunner(dropSock, "g-drp", "rev", func(c *Config) { c.Mode, c.Repo, c.RepoID, c.ArtifactDir = "reviewer", repo, "local/ex", artDir })
		var reDrp *RecoveryError
		if err := rDrp.Run(cDrop); !errors.As(err, &reDrp) || reDrp.Stage != "task.complete" || reDrp.FailureClass != "rpc_outcome_unknown" || !isPreTransmitError(reDrp.Err) || dropFailCount.Load() != 0 {
			t.Fatalf("P1-03B(c): must enter UNKNOWN recovery without rebuilding task.fail: err=%v fails=%d", err, dropFailCount.Load())
		}
		if reDrp.WorktreePath != "" {
			wt := reDrp.WorktreePath
			t.Cleanup(func() { cleanupRetainedWT(repo, wt) })
		}
	})
}
