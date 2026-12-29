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
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type (
	mockOv = func(string, M) (any, *RPCError, bool)
	cfgFn  = func(*Config)
)

var (
	bg  = context.Background()
	okM = M{"ok": true}
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func errM(code, msg string) *RPCError { return &RPCError{Code: code, Message: msg} }
func mustRun(t *testing.T, r *Runner) { t.Helper(); must(t, r.Run(bg)) }
func deferWT(t *testing.T, repo string, wt any) {
	t.Helper()
	if s, _ := wt.(string); s != "" {
		t.Cleanup(func() { cleanupRetainedWT(repo, s) })
	}
}
func gateEvResp(gateID, taskID string) M {
	return M{"events": []M{{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": gateID, "task_id": taskID}}}, "next_seq": 1}
}

type mockCapture struct {
	mu                                    sync.Mutex
	spend, settle, fail, verify, complete M
	calls                                 []rpcRecord
}

func mkTask(id, goal, cmd string) M {
	return M{"id": id, "goal_id": goal, "title": id, "status": "pending", "payload": M{"cmd": cmd}}
}

func mkRevTask(id, goal, dep, gate, cmd string, extra ...M) M {
	p := M{"gate_id": gate}
	if cmd != "" {
		p["cmd"] = cmd
	}
	for _, ex := range extra {
		for k, v := range ex {
			p[k] = v
		}
	}
	return M{"id": id, "goal_id": goal, "title": id, "status": "pending", "depends_on": []string{dep}, "payload": p}
}

func mkCand(repoID, sha, digest string) *CandidateManifest {
	return &CandidateManifest{RepoID: repoID, BaseSHA: sha, CandidateSHA: sha, ArtifactDigest: digest, VerifierVersion: "v1"}
}
func mkCandTarget(id, goal string, c *CandidateManifest) M {
	return M{"id": id, "goal_id": goal, "status": "completed", "candidate": c}
}
func withRepo(repo, artDir string) cfgFn {
	return func(c *Config) { c.Repo, c.ArtifactDir = repo, artDir }
}

func mkTargetRes(id, goal, sha, uri string) M {
	res := M{"subject_sha": sha}
	if uri != "" {
		res["artifact_refs"] = []string{uri}
	}
	return M{"id": id, "goal_id": goal, "status": "completed", "result": res}
}

func seedBundle(t *testing.T, repo, artDir, sha, repoID string) (string, string, string) {
	t.Helper()
	d, bdir, _, err := publishArtifactBundle(bg, repo, repo, artDir, sha, sha, repoID, "v1")
	must(t, err)
	return d, "artifact://sha256/" + d, bdir
}

func buildRunnerBin(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "loop-runner")
	c := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", bin, ".")
	c.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := c.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func mkRevRunner(sock, goal, owner, repo, artDir, repoID string, mod ...cfgFn) (*Runner, *strings.Builder) {
	return mkRunner(sock, goal, owner, func(c *Config) {
		c.Mode, c.Repo, c.ArtifactDir, c.RepoID = "reviewer", repo, artDir, repoID
		for _, fn := range mod {
			fn(c)
		}
	})
}

func rawStdReply(conn net.Conn, req rawReqFrame, goalID string, task M) {
	res := okM
	switch req.Method {
	case "goal.get":
		res = M{"goal": M{"id": goalID, "status": "active"}}
	case "task.list":
		res = M{"tasks": []M{task}}
	case "lease.acquire":
		res = M{"lease": M{"fencing_token": 1}}
	case "turn.begin":
		res = M{"turn": M{"id": req.Params["id"]}}
	case "budget.admit":
		res = M{"admitted": true, "replayed": true}
	}
	writeOKFrame(conn, req.ID, res)
}

func mkRunner(sock, goal, owner string, mod cfgFn) (*Runner, *strings.Builder) {
	cfg := Config{Socket: sock, GoalID: goal, Owner: owner, Adapter: "cmd", LeaseTTLMs: 60000, Once: true}
	if mod != nil {
		mod(&cfg)
	}
	var sb strings.Builder
	return &Runner{Cfg: cfg, Client: &Client{Socket: sock, AuthToken: cfg.AuthToken}, Stderr: &sb}, &sb
}

func startSingleTaskMock(t *testing.T, goalID string, task M, override mockOv) (*mockServer, *mockCapture) {
	t.Helper()
	cap := &mockCapture{}
	ms := startMockUDS(t, func(method string, params M) (any, *RPCError) {
		if override != nil {
			if res, err, ok := override(method, params); ok {
				return res, err
			}
		}
		cap.mu.Lock()
		cap.calls = append(cap.calls, rpcRecord{Method: method, Params: params})
		switch method {
		case "budget.spend":
			cap.spend = params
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
			return okM, nil
		}
	})
	return ms, cap
}

func startReviewMock(t *testing.T, goalID, gateID, targetID string, targetTask, revTask M, override mockOv) (*mockServer, *mockCapture) {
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
			return gateEvResp(gateID, targetID), nil, true
		}
		return nil, nil, false
	})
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
	ID        string `json:"id"`
	Method    string `json:"method"`
	AuthToken string `json:"auth_token"`
	Params    M      `json:"params"`
}

type recDiag struct {
	Event        string `json:"event"`
	TaskID       string `json:"task_id"`
	FailureClass string `json:"failure_class"`
	WorktreePath string `json:"worktree_path"`
}

func errOv(m, code, msg string) mockOv {
	return func(got string, _ M) (any, *RPCError, bool) {
		if got == m {
			return nil, errM(code, msg), true
		}
		return nil, nil, false
	}
}

func startRawUDSLn(t *testing.T, handler func(net.Conn, rawReqFrame)) (string, net.Listener) {
	t.Helper()
	dir, err := os.MkdirTemp("", "lr-raw-*")
	must(t, err)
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
				if line, err := bufio.NewReader(conn).ReadBytes('\n'); err == nil {
					var req rawReqFrame
					if json.Unmarshal(line, &req) == nil {
						handler(conn, req)
					}
				}
			}(c)
		}
	}()
	return sock, ln
}

func startRawUDS(t *testing.T, handler func(net.Conn, rawReqFrame)) string {
	sock, _ := startRawUDSLn(t, handler)
	return sock
}

func writeOKFrame(conn net.Conn, id string, res any) {
	b, _ := json.Marshal(M{"id": id, "ok": true, "result": res})
	_, _ = conn.Write(append(b, '\n'))
}

func TestP001PreserveFailureKeepsWorktreeAndForbidsComplete(t *testing.T) {
	t.Run("index_lock", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-p0", mkTask("t-p0", "g-p0", `echo "precious-uncommitted-work" > valuable.txt && touch "$(git rev-parse --git-dir)/index.lock"`), nil)
		r, sb := mkRunner(ms.sock, "g-p0", "b-p0", withRepo(repo, t.TempDir()))
		if err := r.Run(bg); err == nil || !strings.Contains(err.Error(), "preserve_failed") || cap.complete != nil {
			t.Fatalf("p0: %v %#v", err, cap.complete)
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		deferWT(t, repo, recPath)
		if cap.settle["status"] != "failed" || cap.settle["failure_class"] != "preserve_failed" || !filepath.IsAbs(recPath) || cap.fail == nil || cap.fail["failure_class"] != "preserve_failed" || cap.fail["auto_requeue"] != false {
			t.Fatalf("settle/fail: %#v %#v", cap.settle, cap.fail)
		}
		var diag recDiag
		if err := json.Unmarshal([]byte(strings.TrimSpace(sb.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.TaskID != "t-p0" || diag.FailureClass != "preserve_failed" || diag.WorktreePath != recPath {
			t.Fatalf("diag: %+v %v", diag, err)
		}
		if got, err := os.ReadFile(filepath.Join(recPath, "valuable.txt")); err != nil || strings.TrimSpace(string(got)) != "precious-uncommitted-work" {
			t.Fatalf("file: %q %v", got, err)
		}
		var marker runStateMarker
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(recPath), runStateFilename))
		if err != nil || json.Unmarshal(raw, &marker) != nil || marker.CleanupAllowed {
			t.Fatalf("marker: %+v %v", marker, err)
		}
		marker.PID = 999999999
		_ = writeRunStateMarker(filepath.Dir(recPath), marker)
		if swept, err := SweepOrphanWorktrees(bg, repo, nil); err != nil || swept != 0 {
			t.Fatalf("sweep=%d %v", swept, err)
		}
		_, err = os.Stat(filepath.Join(recPath, "valuable.txt"))
		must(t, err)
	})
	t.Run("unwritable_art", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		block := filepath.Join(t.TempDir(), "not-a-dir")
		_ = os.WriteFile(block, []byte("x"), 0o644)
		ms, cap := startSingleTaskMock(t, "g-af", mkTask("t-af", "g-af", "echo hi > a.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-af", "b-af", withRepo(repo, block))
		if err := r.Run(bg); err == nil || cap.complete != nil || cap.settle["result"].(M)["artifact_refs"] != nil {
			t.Fatalf("art: %#v", cap.settle)
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		deferWT(t, repo, recPath)
		if _, err := os.Stat(recPath); recPath == "" || err != nil {
			t.Fatalf("wt %q: %v", recPath, err)
		}
	})
	t.Run("cas_collision", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		script := fmt.Sprintf(`python3 -c 'import hashlib,os,subprocess; k=hashlib.sha256((os.environ["LOOP_TASK_ID"]+"\x00"+os.environ["LOOP_TURN_ID"]).encode()).hexdigest(); subprocess.check_call(["git","update-ref","refs/loopd/recovery/"+k,%q])' && echo x > c.txt`, baseSHA)
		ms, cap := startSingleTaskMock(t, "g-cas", mkTask("t-cas", "g-cas", script), nil)
		r, _ := mkRunner(ms.sock, "g-cas", "b-cas", withRepo(repo, t.TempDir()))
		if err := r.Run(bg); err == nil || !strings.Contains(err.Error(), "preserve_failed") || cap.complete != nil {
			t.Fatalf("cas")
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		deferWT(t, repo, recPath)
		recRef := RecoveryRefName(ComputeRunKey("t-cas", fmt.Sprint(cap.settle["turn_id"])))
		if got := runGitOut(t, repo, "rev-parse", "--verify", recRef); got != baseSHA {
			t.Fatalf("cas %s->%s", baseSHA, got)
		}
	})
}

func TestP102LeaseHeartbeatAndPostLeaseLossProtection(t *testing.T) {
	t.Run("P2_09_first_renew", func(t *testing.T) {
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
		if err := r.Run(bg); err != nil || renews.Load() < 1 || cap.complete == nil {
			t.Fatalf("err=%v renews=%d", err, renews.Load())
		}
	})

	t.Run("P1_02_post_exec_hb", func(t *testing.T) {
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
		if err := r.Run(bg); err != nil || renews.Load() < 1 || cap.complete == nil {
			t.Fatalf("err=%v renews=%d", err, renews.Load())
		}
	})

	t.Run("P1_02_lease_loss", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		runGitOut(t, repo, "branch", "loopd-work/t-ll-a1", baseSHA)
		ms, _ := startSingleTaskMock(t, "g-ll", mkTask("t-ll", "g-ll", "echo stale-work > stale.txt && sleep 0.35"), errOv("lease.renew", "LEASE_EXPIRED", "superseded"))
		r, sb := mkRunner(ms.sock, "g-ll", "stale-w", func(c *Config) { c.Repo, c.LeaseTTLMs, c.KillGrace = repo, 160, 80*time.Millisecond })
		if err := r.Run(bg); err == nil || !strings.Contains(err.Error(), "lease_lost") {
			t.Fatalf("want lease_lost, got %v", err)
		}
		if got := runGitOut(t, repo, "rev-parse", "refs/heads/loopd-work/t-ll-a1"); got != baseSHA {
			t.Fatalf("branch moved %s -> %s", baseSHA, got)
		}
		for _, c := range ms.Calls() {
			if strings.Contains("|turn.settle|task.complete|task.fail|task.requeue|budget.spend|budget.release|verify.record_result|lease.release|", "|"+c.Method+"|") {
				t.Fatalf("forbidden %q after lease loss", c.Method)
			}
		}
		var diag recDiag
		if err := json.Unmarshal([]byte(strings.TrimSpace(sb.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.FailureClass != "lease_lost" || diag.WorktreePath == "" {
			t.Fatalf("bad diag: %+v %v", diag, err)
		}
		deferWT(t, repo, diag.WorktreePath)
		if b, err := os.ReadFile(filepath.Join(diag.WorktreePath, "stale.txt")); err != nil || strings.TrimSpace(string(b)) != "stale-work" {
			t.Fatalf("stale.txt lost: %q %v", b, err)
		}
	})
}

func TestP103P104P105ReviewerStrictVerification(t *testing.T) {
	t.Run("P1_03_missing_sha", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ran := filepath.Join(t.TempDir(), "ran.txt")
		badSHA := strings.Repeat("d", 40)
		tk := mkRevTask("t-miss", "g-miss", "t-bmiss", "gate-1", fmt.Sprintf(`echo ran > %q; printf '{"passed":true}'`, ran), M{"subject_sha": badSHA})
		ms, cap := startReviewMock(t, "g-miss", "gate-1", "t-bmiss", mkTargetRes("t-bmiss", "g-miss", badSHA, ""), tk, nil)
		r, _ := mkRevRunner(ms.sock, "g-miss", "rev-1", repo, "", "")
		if err := r.Run(bg); err == nil || cap.verify != nil || cap.fail["failure_class"] != "subject_unresolved" || cap.fail["auto_requeue"] != true {
			t.Fatalf("subj: %v %#v", err, cap.fail)
		}
		if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ran")
		}
	})
	t.Run("P1_03_head_mut", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		_, uri, _ := seedBundle(t, repo, artDir, baseSHA, "local")
		tk := mkRevTask("t-tamp", "g-tamp", "t-btamp", "gate-1", `git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit --allow-empty -m tamper >/dev/null && printf '{"passed":true}'`, M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		ms, cap := startReviewMock(t, "g-tamp", "gate-1", "t-btamp", mkTargetRes("t-btamp", "g-tamp", baseSHA, uri), tk, nil)
		r, _ := mkRevRunner(ms.sock, "g-tamp", "rev-1", repo, artDir, "")
		if err := r.Run(bg); err == nil || cap.verify != nil || cap.fail["failure_class"] != "subject_mismatch" || cap.fail["auto_requeue"] != false {
			t.Fatalf("tamp: %#v %#v", cap.verify, cap.fail)
		}
		wtPath, _ := cap.settle["worktree_path"].(string)
		deferWT(t, repo, wtPath)
		if _, err := os.Stat(wtPath); wtPath == "" || err != nil {
			t.Fatalf("wt: %q %v", wtPath, err)
		}
	})

	t.Run("P1_04_bundle_checks", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		_, uri, bdir := seedBundle(t, repo, artDir, baseSHA, "local")
		if _, err := VerifyReviewBundle(bg, repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v2"); err == nil {
			t.Fatalf("expected verifier_version mismatch")
		}
		_ = os.WriteFile(filepath.Join(bdir, "diff.patch"), []byte("tampered\n"), 0o644)
		if _, err := VerifyReviewBundle(bg, repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil {
			t.Fatalf("expected tampered diff error")
		}
		symArtDir, realTarget := t.TempDir(), filepath.Join(t.TempDir(), "real.patch")
		_ = os.WriteFile(realTarget, nil, 0o644)
		_, _, bdir2 := seedBundle(t, repo, symArtDir, baseSHA, "local")
		_ = os.Remove(filepath.Join(bdir2, "diff.patch"))
		_ = os.Symlink(realTarget, filepath.Join(bdir2, "diff.patch"))
		if _, err := VerifyReviewBundle(bg, repo, symArtDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected symlink rejection: %v", err)
		}
	})

	t.Run("P1_05_verdicts", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		_, uri, _ := seedBundle(t, repo, artDir, baseSHA, "local")
		for _, tc := range []struct {
			name, cmd, wantFC string
			wantVerify        bool
		}{
			{"empty", `true`, "invalid_verdict", false}, {"dup_key", `printf '{"passed":false,"passed":true}'`, "invalid_verdict", false},
			{"trailing", `printf '{"passed":true} {"x":1}'`, "invalid_verdict", false}, {"nonzero_json", `printf '{"passed":true}'; exit 1`, "review_exec_failed", false},
			{"valid_false", `printf '{"passed":false,"summary":"bug","issues":["x"]}'`, "review_rejected", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tk := mkRevTask("t-v", "g-v", "t-bv", "gate-1", tc.cmd, M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
				ms, cap := startReviewMock(t, "g-v", "gate-1", "t-bv", mkTargetRes("t-bv", "g-v", baseSHA, uri), tk, nil)
				r, _ := mkRevRunner(ms.sock, "g-v", "rev-1", repo, artDir, "")
				if err := r.Run(bg); err == nil || cap.complete != nil {
					t.Fatalf("%s", tc.name)
				}
				if tc.wantVerify && (cap.verify == nil || cap.verify["passed"] != false) || !tc.wantVerify && cap.verify != nil {
					t.Fatalf("%s %#v", tc.name, cap.verify)
				}
				if cap.fail == nil || cap.fail["failure_class"] != tc.wantFC || cap.fail["auto_requeue"] != false {
					t.Fatalf("%s %#v", tc.name, cap.fail)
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
	var completeReq, verifyReq M
	phase := 0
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
				res = M{"tasks": []M{mkRevTask("t-rev-cand", "g-auth", "t-cand", "gate-c", `printf '{"passed":true,"summary":"verified","issues":[]}'`)}}
			}
		case "task.get":
			res = M{"task": M{"id": "t-cand", "goal_id": "g-auth", "status": "completed", "result": completeReq["result"], "candidate": completeReq["candidate"]}}
		case "turn.ledger":
			res = gateEvResp("gate-c", "t-cand")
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
	mustRun(t, rb)
	mu.Lock()
	candMap, _ := completeReq["candidate"].(M)
	if candMap == nil || candMap["repo_id"] != "local/example" || candMap["base_sha"] != baseSHA || candMap["verifier_version"] != "tests-v1" || len(seenOwners) != 0 {
		mu.Unlock()
		t.Fatalf("bad cand/owners: %#v %v", candMap, seenOwners)
	}
	for _, st := range seenAuthTokens {
		if st != tok {
			mu.Unlock()
			t.Fatalf("wrong tok %q", st)
		}
	}
	phase = 1
	mu.Unlock()
	rr, _ := mkRunner(sock, "g-auth", "reviewer-1", func(c *Config) {
		c.AuthToken, c.Mode, c.Repo, c.RepoID, c.VerifierVersion, c.ArtifactDir = tok, "reviewer", repo, "local/example", "tests-v1", artDir
	})
	mustRun(t, rr)
	mu.Lock()
	vc, _ := verifyReq["candidate"].(M)
	mu.Unlock()
	if verifyReq == nil || verifyReq["passed"] != true || vc == nil || vc["candidate_sha"] != candMap["candidate_sha"] || vc["artifact_digest"] != candMap["artifact_digest"] {
		t.Fatalf("verify cand mismatch: %#v", verifyReq)
	}
	t.Setenv("LOOPD_AUTH_TOKEN", "")
	if got := ResolveAuthToken(""); got != "" {
		t.Fatalf("read admin token: %q", got)
	}
}

func TestP106MidFlightRPCReconciliationAndCleanup(t *testing.T) {
	t.Run("eof_reconcile", func(t *testing.T) {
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
			completed = completed || req.Method == "task.complete"
			mu.Unlock()
			rawStdReply(conn, req, "g-rec", mkTask("t-rec", "g-rec", "echo ok"))
		})
		r, _ := mkRunner(sock, "g-rec", "w-rec", func(c *Config) { c.ReserveUnits = 5 })
		if err := r.Run(bg); err != nil || !completed {
			t.Fatalf("err=%v completed=%t", err, completed)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, m := range []string{"turn.begin", "budget.admit", "budget.spend", "turn.settle"} {
			if len(effs[m]) != 2 || effs[m][0] != effs[m][1] || !strings.HasPrefix(effs[m][0], "v05:") {
				t.Fatalf("bad effs %s: %v", m, effs[m])
			}
		}
	})

	t.Run("spend_reject", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-sp", mkTask("t-sp", "g-sp", "echo ok"), errOv("budget.spend", "BUDGET_EXCEEDED", "cap hit"))
		r, _ := mkRunner(ms.sock, "g-sp", "w-sp", func(c *Config) { c.ReserveUnits = 5 })
		if err := r.Run(bg); err == nil || cap.settle["status"] != "outcome_unknown" || cap.settle["failure_class"] != "spend_rejected" || cap.fail["failure_class"] != "spend_rejected" || cap.fail["auto_requeue"] != false {
			t.Fatalf("bad spend_rejected: %#v %#v", cap.settle, cap.fail)
		}
	})
}

func TestP107P108AndP2P3Contracts(t *testing.T) {
	t.Run("P2_11_timeout", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-to", mkTask("t-to", "g-to", "sleep 30"), nil)
		start := time.Now()
		r, _ := mkRunner(ms.sock, "g-to", "w-to", func(c *Config) { c.TaskTimeout, c.KillGrace = 120*time.Millisecond, 80*time.Millisecond })
		if err := r.Run(bg); err == nil || time.Since(start) > 2*time.Second || cap.fail == nil {
			t.Fatalf("timeout: %v %#v", time.Since(start), cap.fail)
		}
	})

	t.Run("P1_07_sweep", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		g, err := ResolveGitCommonDir(bg, repo)
		must(t, err)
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
		if swept, err := SweepOrphanWorktrees(bg, repo, nil); err != nil || swept != 1 {
			t.Fatalf("swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(eligible); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("eligible not swept")
		}
		for _, keep := range keepDirs {
			if _, err := os.Stat(keep); err != nil {
				t.Fatalf("kept %s swept: %v", keep, err)
			}
		}
	})

	t.Run("P2_12_stream_diff", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()
		ws, err := prepareWorkSession(bg, nil, WorkSessionOpts{Repo: repo, TaskID: "t-big", TurnID: "turn_big"})
		must(t, err)
		_ = os.WriteFile(filepath.Join(ws.Dir, "big.txt"), []byte(strings.Repeat("0123456789abcdef\n", 150000)), 0o644)
		ev, err := preserveWorktreeAndBundle(bg, ws, nil, PreserveOpts{
			ArtifactDir: artDir, RepoID: "local/big", VerifierVersion: "v1", TaskID: "t-big", TurnID: "turn_big", Attempt: 1, IsBuilder: true,
		}, Outcome{Status: "completed"})
		if err != nil || !ev.PreserveConfirmed || ev.DiffBytes < 2*1024*1024 {
			t.Fatalf("preserve: %v %+v", err, ev)
		}
		_ = ws.AllowCleanup()
		_ = ws.Cleanup()
		_, err = VerifyReviewBundle(bg, repo, artDir, ev.SubjectSHA, ev.ArtifactRefs[0], ev.Candidate, "local/big", ev.BaseSHA, "v1")
		must(t, err)
	})

	t.Run("P1_08_P2_P3", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		for _, bad := range []Config{
			{GoalID: "g1", Workers: 2}, {GoalID: "g1", Workers: 2, Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 1, RepoID: "local/ex"}, {GoalID: "g1", Workers: 1, Mode: "reviewer", Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 2, Mode: "reviewer", AllowSharedWorkdir: true},
		} {
			if validateConfig(bad) == nil {
				t.Fatalf("expected error for %+v", bad)
			}
		}
		if err := validateConfig(Config{GoalID: "g1", Workers: 2, AllowSharedWorkdir: true}); err != nil {
			t.Fatal(err)
		}
		wt1, wt2 := "/repo/.git/loopd/runs/aaa/worktree", "/repo/.git/loopd/runs/bbb/worktree"
		p1 := buildProgressProbe("codex", []string{"codex", "exec", "-C", wt1}, "fix", Outcome{Status: "completed"}, EvidenceResult{BaseSHA: "a", WorktreeDir: wt1})
		p2 := buildProgressProbe("codex", []string{"codex", "exec", "-C", wt2}, "fix", Outcome{Status: "completed"}, EvidenceResult{BaseSHA: "a", WorktreeDir: wt2})
		if p1["action_key"] != p2["action_key"] || normalizeProbeArgv([]string{"-C", wt1}, wt1)[1] != "$WORKTREE" {
			t.Fatalf("$WORKTREE failed")
		}
		if o := ClassifyOutcome(ProcResult{ExitCode: 1, Stdout: "fatal_host_error 401\n", Stderr: "HTTP 429 Too Many Requests\nRetry-After: 12\n"}); o.Reason != "rate_limited" || o.RetryAfterS != 12 {
			t.Fatalf("P2-15: %+v", o)
		}
		if o := ClassifyOutcome(ProcResult{ExitCode: 1, Stdout: "fatal_host_error\n"}); o.Reason == "fatal_host_error" {
			t.Fatalf("stdout poisoned: %+v", o)
		}
		var watchCalled atomic.Bool
		ms, cap := startSingleTaskMock(t, "g-once", mkTask("t1", "g-once", "echo 1"), func(m string, _ M) (any, *RPCError, bool) {
			if m == "lease.acquire" {
				return nil, errM("CONFLICT", "taken"), true
			}
			if m == "turn.watch" {
				watchCalled.Store(true)
				return M{"timed_out": true}, nil, true
			}
			return nil, nil, false
		})
		_ = cap
		rOnce, _ := mkRunner(ms.sock, "g-once", "w", func(c *Config) { c.Repo, c.Workers = repo, 3 })
		if err := rOnce.Run(bg); err != nil || watchCalled.Load() {
			t.Fatalf("--once: %v %t", err, watchCalled.Load())
		}
		var gotRole string
		msRole := startMockUDS(t, func(m string, p M) (any, *RPCError) {
			if m == "board.register" {
				gotRole = fmt.Sprint(p["role"])
			}
			if m == "goal.get" {
				return M{"goal": M{"id": "g-r", "status": "completed"}}, nil
			}
			return M{"ok": true}, nil
		})
		rRole, _ := mkRunner(msRole.sock, "g-r", "rev", func(c *Config) { c.Mode, c.Board, c.Once = "reviewer", true, false })
		if err := rRole.Run(bg); err != nil || gotRole != "reviewer" {
			t.Fatalf("role=%q err=%v", gotRole, err)
		}
	})
}

func TestGate1AuditRegressions(t *testing.T) {
	t.Run("P0_01A_excl", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ws1, err := prepareWorkSession(bg, nil, WorkSessionOpts{Repo: repo, TaskID: "t-ex", TurnID: "turn-ex"})
		must(t, err)
		deferWT(t, repo, ws1.Dir)
		if ws2, err := prepareWorkSession(bg, nil, WorkSessionOpts{Repo: repo, TaskID: "t-ex", TurnID: "turn-ex"}); err == nil || ws2 != nil {
			t.Fatalf("collision accepted")
		}
		_, err = os.Stat(ws1.Dir)
		must(t, err)
		cctx, cancel := context.WithCancel(bg)
		cancel()
		if _, err := prepareWorkSession(cctx, nil, WorkSessionOpts{Repo: repo, TaskID: "t-can", TurnID: "turn-can"}); err == nil {
			t.Fatalf("expected cancel err")
		}
	})

	t.Run("P0_01B_untracked", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		runGitOut(t, repo, "config", "status.showUntrackedFiles", "no")
		ms, cap := startSingleTaskMock(t, "g-ut", mkTask("t-ut", "g-ut", "echo hidden-work > brand_new.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-ut", "b-ut", withRepo(repo, t.TempDir()))
		if err := r.Run(bg); err != nil || cap.complete == nil {
			t.Fatalf("err=%v", err)
		}
		recRef, _ := cap.settle["result"].(M)["recovery_ref"].(string)
		if got := runGitOut(t, repo, "show", recRef+":brand_new.txt"); got != "hidden-work" {
			t.Fatalf("lost: %q", got)
		}
	})

	t.Run("P0_01D_timeout_spend", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-pto", mkTask("t-pto", "g-pto", "echo keep > keep.txt"), errOv("budget.spend", "BUDGET_EXCEEDED", "over cap"))
		r, _ := mkRunner(ms.sock, "g-pto", "b-pto", func(c *Config) {
			c.Repo, c.ArtifactDir, c.ReserveUnits, c.PreserveTimeout = repo, t.TempDir(), 5, time.Nanosecond
		})
		if err := r.Run(bg); !isRecoveryError(err) || !strings.Contains(err.Error(), "preserve_failed") {
			t.Fatalf("want preserve_failed, got %v", err)
		}
		if cap.settle["status"] != "outcome_unknown" || cap.settle["failure_class"] != "preserve_failed" || cap.fail["failure_class"] != "preserve_failed" || cap.complete != nil || cap.settle["result"].(M)["unreconciled_spend"] != true {
			t.Fatalf("bad settle/fail: %#v %#v", cap.settle, cap.fail)
		}
		wtPath, _ := cap.settle["worktree_path"].(string)
		deferWT(t, repo, wtPath)
		if b, err := os.ReadFile(filepath.Join(wtPath, "keep.txt")); err != nil || strings.TrimSpace(string(b)) != "keep" {
			t.Fatalf("keep.txt lost: %q %v", b, err)
		}
	})

	t.Run("P0_01E_cancel", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ctx, cancel := context.WithCancel(bg)
		ms, cap := startSingleTaskMock(t, "g-recp", mkTask("t-recp", "g-recp", `echo x > x.txt && touch "$(git rev-parse --git-dir)/index.lock"`), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.fail" {
				cancel()
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-recp", "b", withRepo(repo, t.TempDir()))
		err := r.Run(ctx)
		deferWT(t, repo, cap.settle["worktree_path"])
		if !isRecoveryError(err) {
			t.Fatalf("want RecoveryError, got %v", err)
		}
	})

	t.Run("P1_02A_term_hb", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		var inTerm atomic.Bool
		ms, _ := startSingleTaskMock(t, "g-hb", mkTask("t-hb", "g-hb", "echo ok > ok.txt"), func(m string, _ M) (any, *RPCError, bool) {
			if m == "task.complete" {
				inTerm.Store(true)
				time.Sleep(300 * time.Millisecond)
				return okM, nil, true
			}
			if m == "lease.renew" && inTerm.Load() {
				return nil, errM("PERMISSION_DENIED", "revoked"), true
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-hb", "b", func(c *Config) { c.Repo, c.ArtifactDir, c.LeaseTTLMs = repo, t.TempDir(), 120 })
		var re *RecoveryError
		if err := r.Run(bg); !errors.As(err, &re) || re.FailureClass != "lease_lost" {
			t.Fatalf("want lease_lost, got %v", err)
		}
		deferWT(t, repo, re.WorktreePath)
		_, err := os.Stat(re.WorktreePath)
		must(t, err)
	})

	t.Run("P1_02B_branch_sym", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-br", mkTask("t-br", "g-br", "git checkout -b hijacked >/dev/null 2>&1 && echo isolated > iso.txt"), nil)
		r, _ := mkRunner(ms.sock, "g-br", "b", withRepo(repo, t.TempDir()))
		if err := r.Run(bg); err != nil || cap.complete == nil {
			t.Fatal(err)
		}
		if got := runGitOut(t, repo, "rev-parse", "refs/heads/hijacked"); got != baseSHA {
			t.Fatalf("branch moved")
		}
		symKey := ComputeRunKey("t-sym", "turn-sym")
		runGitOut(t, repo, "symbolic-ref", RecoveryRefName(symKey), "HEAD")
		if _, err := createPrivateRecoveryRef(bg, nil, repo, symKey, baseSHA); err == nil {
			t.Fatalf("symbolic ref accepted")
		}
	})

	t.Run("P1_06A_claim_admit", func(t *testing.T) {
		ms1, _ := startSingleTaskMock(t, "g-u1", mkTask("t-u1", "g-u1", "echo 1"), errOv("task.claim", "UNAVAILABLE", "busy"))
		r1, _ := mkRunner(ms1.sock, "g-u1", "w", nil)
		if err := r1.Run(bg); !isRecoveryError(err) {
			t.Fatalf("want RecoveryError: %v", err)
		}
		for _, c := range ms1.Calls() {
			if c.Method == "lease.release" {
				t.Fatalf("lease.release after claim UNKNOWN")
			}
		}
		ms2, cap2 := startSingleTaskMock(t, "g-u2", mkTask("t-u2", "g-u2", "echo 1"), func(m string, _ M) (any, *RPCError, bool) {
			if m == "budget.admit" {
				return M{"admitted": false}, nil, true
			}
			if m == "turn.settle" {
				return nil, errM("UNAVAILABLE", "lost"), true
			}
			return nil, nil, false
		})
		r2, _ := mkRunner(ms2.sock, "g-u2", "w", func(c *Config) { c.ReserveUnits = 5 })
		if err := r2.Run(bg); !isRecoveryError(err) || cap2.fail != nil {
			t.Fatalf("err=%v fail=%#v", err, cap2.fail)
		}
	})

	t.Run("P1_06B_client_frame", func(t *testing.T) {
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
			if err := (&Client{Socket: sock}).Call(bg, time.Second, "turn.watch", M{}, &out); err == nil || out.TimedOut || !isUnknownRPCError(err) {
				t.Fatalf("%s: err=%v timed_out=%t", tc.name, err, out.TimedOut)
			}
		}
	})

	t.Run("P1_03_04_05_07", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, uri, bdir := seedBundle(t, repo, artDir, baseSHA, "local")
		tkFG := mkRevTask("t-rev", "g-fg", "t-missing", "g1", `printf '{"passed":true}'`, M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		msFG, capFG := startSingleTaskMock(t, "g-fg", tkFG, errOv("task.get", "NOT_FOUND", "missing"))
		rFG, _ := mkRevRunner(msFG.sock, "g-fg", "r", repo, artDir, "")
		if err := rFG.Run(bg); err == nil || capFG.fail["failure_class"] != "subject_unresolved" {
			t.Fatalf("bad lookup: %#v", capFG.fail)
		}
		target := &Task{ID: "t-b", GoalID: "g-fg", Status: "completed", Result: M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"gate_id": "g1", "subject_sha": strings.Repeat("a", 40)}}, "", target, false); err == nil || fc != "subject_mismatch" {
			t.Fatalf("stale subject: %q %v", fc, err)
		}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"subject_sha": baseSHA, "artifact_refs": []string{uri}}}, "", target, false); err == nil || fc != "verification_rejected" {
			t.Fatalf("missing gate: %q %v", fc, err)
		}
		if _, fc, _, err := extractReviewContext(Task{ID: "t-r", Payload: M{"gate_id": "g1", "base_sha": baseSHA}}, "", target, false); err == nil || fc != "artifact_invalid" {
			t.Fatalf("unverifiable base: %q %v", fc, err)
		}
		if _, _, _, err := resolveReviewTargetID(Task{ID: "t-r", Payload: M{"gate_id": "g1", "subject_sha": baseSHA}}); err == nil {
			t.Fatalf("payload-only accepted")
		}
		if _, err := parseStrictCandidateJSON([]byte(fmt.Sprintf(`{"repo_id":"local/x","base_sha":%q,"candidate_sha":%q,"artifact_digest":%q,"verifier_version":"v1","integration_of":[]}`, baseSHA, baseSHA, digest))); err == nil {
			t.Fatalf("empty integration_of accepted")
		}
		tkDR := mkRevTask("t-dr", "g-dr", "t-bdr", "g1", `echo oops > oops.txt && printf '{"passed":true}'`, M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		msDR, capDR := startReviewMock(t, "g-dr", "g1", "t-bdr", mkTargetRes("t-bdr", "g-dr", baseSHA, uri), tkDR, nil)
		rDR, _ := mkRevRunner(msDR.sock, "g-dr", "r", repo, artDir, "")
		if err := rDR.Run(bg); !isRecoveryError(err) || capDR.complete != nil || capDR.verify != nil {
			t.Fatalf("dirty rev: %v", err)
		}
		if wt, _ := capDR.settle["worktree_path"].(string); wt == "" {
			t.Fatalf("missing wt")
		} else {
			deferWT(t, repo, wt)
			if _, err := os.Stat(filepath.Join(wt, "oops.txt")); err != nil {
				t.Fatal(err)
			}
		}
		canCtx, canRev := context.WithCancel(bg)
		tkCR := mkRevTask("t-cr", "g-cr", "t-bcr", "g1", `printf '{"passed":true,"summary":"ok","issues":[]}'`, M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		msCR, capCR := startReviewMock(t, "g-cr", "g1", "t-bcr", mkTargetRes("t-bcr", "g-cr", baseSHA, uri), tkCR, func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				canRev()
				return M{"ok": true}, nil, true
			}
			return nil, nil, false
		})
		rCR, _ := mkRevRunner(msCR.sock, "g-cr", "r", repo, artDir, "", func(c *Config) { c.ReserveUnits = 5 })
		_ = rCR.Run(canCtx)
		canRev()
		if capCR.complete != nil || capCR.verify != nil || capCR.settle["status"] != "outcome_unknown" {
			t.Fatalf("late cancel: %#v %#v %#v", capCR.verify, capCR.settle, capCR.complete)
		}
		badCfgRepo, _ := initTestGitRepo(t)
		_ = os.WriteFile(filepath.Join(badCfgRepo, ".git", "config"), []byte("[broken\n"), 0o644)
		if _, err := gitConfigGet(bg, badCfgRepo, "user.name"); err == nil {
			t.Fatalf("corrupt config accepted")
		}
		for _, badArts := range []any{[]string{uri, uri}, []any{uri, 123}, []any{uri, ""}, uri} {
			if _, err := extractStrictArtifactRefs(badArts); err == nil {
				t.Fatalf("accepted %#v", badArts)
			}
		}
		intM, _ := SerializeCanonicalManifest(EvidenceManifest{
			BaseSHA: baseSHA, CandidateSHA: baseSHA, DiffBytes: 0, DiffSHA256: sha256HexBytes(nil),
			Format: 1, IntegrationOf: []IntegrationInput{{TaskID: "t1", CandidateSHA: baseSHA}}, RepoID: "local", VerifierVersion: "v1",
		})
		if _, err := parseStrictManifestBytes(intM, false); err == nil {
			t.Fatalf("integration_of on leaf")
		}
		if _, err := parseStrictManifestBytes(intM, true); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(bdir, "other.patch"), nil, 0o644)
		_ = os.Remove(filepath.Join(bdir, "diff.patch"))
		_ = os.Symlink("other.patch", filepath.Join(bdir, "diff.patch"))
		if _, err := VerifyReviewBundle(bg, repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("symlink not rejected: %v", err)
		}
		_ = os.Remove(filepath.Join(bdir, "diff.patch"))
		if err := syscall.Mkfifo(filepath.Join(bdir, "diff.patch"), 0o644); err == nil {
			if _, err := VerifyReviewBundle(bg, repo, artDir, baseSHA, uri, nil, "local", baseSHA, "v1"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
				t.Fatalf("FIFO not rejected: %v", err)
			}
		}
		for _, badWS := range []string{"\u00a0{\"passed\":true}", "\u2028{\"passed\":true}", "\ufeff{\"passed\":true}", "{\"passed\":true}\u00a0"} {
			if ParseReviewVerdict(Outcome{Status: "completed", ExitCode: 0, Output: badWS}).Valid {
				t.Fatalf("bad ws accepted: %q", badWS)
			}
		}
		t.Setenv("LOOPD_AUTH_TOKEN", "secret-auth-tok")
		t.Setenv("LOOPD_ADMIN_TOKEN", "secret-admin-tok")
		if outEnv, _, err := gitRunStdout(bg, repo, "-c", `alias.envchk=!sh -c 'printf "%s|%s" "$LOOPD_AUTH_TOKEN" "$LOOPD_ADMIN_TOKEN"'`, "envchk"); err != nil || outEnv != "|" {
			t.Fatalf("git env leak: %q %v", outEnv, err)
		}
		if got := normalizeProbeArgv([]string{"/tmp/wt", "/tmp/wt/a.go", "--dir=/tmp/wt/b", "/tmp/wt2/a.go", "/tmp/wt-other"}, "/tmp/wt"); strings.Join(got, "|") != "$WORKTREE|$WORKTREE/a.go|--dir=$WORKTREE/b|/tmp/wt2/a.go|/tmp/wt-other" {
			t.Fatalf("norm: %v", got)
		}
	})

	t.Run("real_loopd_target", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, uri, _ := seedBundle(t, repo, artDir, baseSHA, "local/ex")
		cand := mkCand("local/ex", baseSHA, digest)
		msCand, capCand := startReviewMock(t, "g-rc", "gt-1", "t-b1", mkCandTarget("t-b1", "g-rc", cand), mkRevTask("t-rc", "g-rc", "t-b1", "gt-1", `printf '{"passed":true,"summary":"ok","issues":[]}'`), nil)
		rCand, _ := mkRevRunner(msCand.sock, "g-rc", "rev-c", repo, artDir, "local/ex")
		if err := rCand.Run(bg); err != nil || capCand.complete == nil || capCand.verify == nil || capCand.verify["passed"] != true {
			t.Fatalf("cand rev: %v %#v", err, capCand.verify)
		}
		if refs, _ := capCand.verify["artifact_refs"].([]any); len(refs) != 1 || refs[0] != uri {
			t.Fatalf("refs: %#v", refs)
		}
		_, uriL, _ := seedBundle(t, repo, artDir, baseSHA, "local")
		msLed, capLed := startReviewMock(t, "g-rl", "gt-2", "t-b2", M{"id": "t-b2", "goal_id": "g-rl", "status": "completed"}, mkRevTask("t-rl", "g-rl", "t-b2", "gt-2", `printf '{"passed":true,"summary":"ok","issues":[]}'`), func(m string, p M) (any, *RPCError, bool) {
			if m == "turn.ledger" && p["kind"] == "task.completed" {
				return M{"events": []M{
					{"seq": 1, "kind": "task.completed", "payload": M{"task_id": "t-other", "result": M{"subject_sha": strings.Repeat("9", 40)}}},
					{"seq": 2, "kind": "task.completed", "payload": M{"task_id": "t-b2", "result": M{"subject_sha": baseSHA, "artifact_refs": []string{uriL}}}},
				}, "next_seq": 2}, nil, true
			}
			return nil, nil, false
		})
		rLed, _ := mkRevRunner(msLed.sock, "g-rl", "rev-l", repo, artDir, "")
		if err := rLed.Run(bg); err != nil || capLed.complete == nil || capLed.verify == nil || capLed.verify["passed"] != true {
			t.Fatalf("ledger rev: %v %#v", err, capLed.verify)
		}
		fullEvs := make([]M, 500)
		for i := range fullEvs {
			fullEvs[i] = M{"seq": 1, "kind": "task.completed", "payload": M{"task_id": "other"}}
		}
		msPage := startMockUDS(t, func(m string, p M) (any, *RPCError) { return M{"events": fullEvs, "next_seq": 0}, nil })
		rPage, _ := mkRunner(msPage.sock, "g-pg", "r", nil)
		if _, err := rPage.fetchCompletedTaskResult(bg, "t-x"); err == nil {
			t.Fatalf("full page accepted")
		}
		msWG, capWG := startReviewMock(t, "g-wg", "gt-wrong", "t-other", mkCandTarget("t-b1", "g-wg", cand), mkRevTask("t-rwg", "g-wg", "t-b1", "gt-wrong", `printf '{"passed":true}'`), nil)
		rWG, _ := mkRevRunner(msWG.sock, "g-wg", "r", repo, artDir, "")
		if err := rWG.Run(bg); err == nil || capWG.fail["failure_class"] != "subject_mismatch" {
			t.Fatalf("wrong gate: %#v", capWG.fail)
		}
		cClaimCtx, cClaimCancel := context.WithCancel(bg)
		msCC, _ := startSingleTaskMock(t, "g-cc", mkTask("t-cc", "g-cc", "echo 1"), func(m string, p M) (any, *RPCError, bool) {
			if m == "task.claim" {
				cClaimCancel()
				time.Sleep(50 * time.Millisecond)
				return M{"task": M{"id": "t-cc"}}, nil, true
			}
			return nil, nil, false
		})
		rCC, _ := mkRunner(msCC.sock, "g-cc", "w", nil)
		if err := rCC.Run(cClaimCtx); !isRecoveryError(err) {
			t.Fatalf("claim cancel: %v", err)
		}
		msRU, _ := startSingleTaskMock(t, "g-ru", mkTask("t-ru", "g-ru", "echo 1"), func(m string, _ M) (any, *RPCError, bool) {
			if m == "task.claim" {
				return nil, errM("CONFLICT", "taken"), true
			}
			if m == "lease.release" {
				return nil, errM("UNAVAILABLE", "lost"), true
			}
			return nil, nil, false
		})
		rRU, _ := mkRunner(msRU.sock, "g-ru", "w", nil)
		if err := rRU.Run(bg); !isRecoveryError(err) {
			t.Fatalf("rel unk: %v", err)
		}
		wsRO, err := prepareWorkSession(bg, nil, WorkSessionOpts{Repo: repo, TaskID: "t-ro", TurnID: "turn-ro"})
		must(t, err)
		_ = os.Chmod(wsRO.RunDir, 0o555)
		t.Cleanup(func() { _ = os.Chmod(wsRO.RunDir, 0o755); cleanupRetainedWT(repo, wsRO.Dir) })
		if err := wsRO.AllowCleanup(); err == nil || wsRO.CleanupAllowed {
			t.Fatalf("AllowCleanup: %v %t", err, wsRO.CleanupAllowed)
		}
	})

	t.Run("R3_P1_01F_03A_03B", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _ := seedBundle(t, repo, artDir, baseSHA, "local/ex")
		cand := mkCand("local/ex", baseSHA, digest)
		for _, rejM := range []string{"turn.settle", "task.complete"} {
			var runDir string
			ms, _ := startSingleTaskMock(t, "g-m1", mkTask("t-m1", "g-m1", "echo ok > ok.txt && pwd"), func(m string, p M) (any, *RPCError, bool) {
				if m == rejM {
					if res, _ := p["result"].(M); res != nil {
						runDir = filepath.Dir(strings.TrimSpace(fmt.Sprint(res["stdout"])))
						_ = os.Chmod(runDir, 0o555)
					}
					return nil, errM("INVALID_ARGUMENT", "rej"), true
				}
				if m == "task.fail" {
					if runDir != "" {
						_ = os.Chmod(runDir, 0o755)
					}
					return nil, errM("UNAVAILABLE", "unk"), true
				}
				return nil, nil, false
			})
			r, _ := mkRunner(ms.sock, "g-m1", "b", withRepo(repo, artDir))
			var re *RecoveryError
			err := r.Run(bg)
			if runDir != "" {
				_ = os.Chmod(runDir, 0o755)
			}
			if !errors.As(err, &re) || re.FailureClass != "rpc_outcome_unknown" || !strings.Contains(re.Error(), "forbid cleanup marker") {
				t.Fatalf("P1-01F(%s): %v", rejM, err)
			}
			deferWT(t, repo, re.WorktreePath)
		}
		fullEvs := make([]M, 500)
		for i := range fullEvs {
			fullEvs[i] = M{"seq": 1, "kind": "verify.gate_registered", "payload": M{"gate_id": "other"}}
		}
		for _, tc := range []struct {
			evs  []M
			want string
			auto bool
		}{{fullEvs, "subject_unresolved", true}, {[]M{}, "verification_rejected", false}} {
			ms, cap := startReviewMock(t, "g-r3a", "gt-1", "t-b1", mkCandTarget("t-b1", "g-r3a", cand), mkRevTask("t-r3a", "g-r3a", "t-b1", "gt-1", `printf '{"passed":true}'`), func(m string, p M) (any, *RPCError, bool) {
				if m == "turn.ledger" && p["kind"] == "verify.gate_registered" {
					return M{"events": tc.evs, "next_seq": 0}, nil, true
				}
				return nil, nil, false
			})
			r, _ := mkRevRunner(ms.sock, "g-r3a", "rev", repo, artDir, "local/ex")
			if err := r.Run(bg); err == nil || cap.fail["failure_class"] != tc.want || cap.fail["auto_requeue"] != tc.auto {
				t.Fatalf("P1-03A(%s): %#v %v", tc.want, cap.fail, err)
			}
		}
		var sawPre atomic.Int32
		msPre := startMockUDS(t, func(string, M) (any, *RPCError) { sawPre.Add(1); return okM, nil })
		cPre, canPre := context.WithCancel(bg)
		canPre()
		rPre, _ := mkRunner(msPre.sock, "g-pre", "rev", nil)
		if err, unk, unsent := rPre.callReconciledSplit(cPre, bg, func() bool { return true }, "task.complete", M{"effect_id": "e1"}, nil); !isPreTransmitError(err) || unk || !unsent || sawPre.Load() != 0 {
			t.Fatalf("pre-cancel: %v %t %t %d", err, unk, unsent, sawPre.Load())
		}
		for _, canAt := range []string{"turn.record_event", "turn.settle"} {
			cCtx, cCan := context.WithCancel(bg)
			ms, cap := startReviewMock(t, "g-r3b", "gt-1", "t-b1", mkCandTarget("t-b1", "g-r3b", cand), mkRevTask("t-r3b", "g-r3b", "t-b1", "gt-1", `printf '{"passed":true,"summary":"ok","issues":[]}'`), func(m string, _ M) (any, *RPCError, bool) {
				if m == canAt {
					cCan()
					return okM, nil, true
				}
				return nil, nil, false
			})
			r, _ := mkRevRunner(ms.sock, "g-r3b", "rev", repo, artDir, "local/ex")
			_ = r.Run(cCtx)
			cCan()
			if cap.complete != nil || cap.fail == nil || cap.fail["failure_class"] != "outcome_unknown" || (canAt == "turn.record_event" && cap.settle["status"] != "outcome_unknown") {
				t.Fatalf("P1-03B(%s): %#v %#v %#v", canAt, cap.settle, cap.complete, cap.fail)
			}
		}
		cMid, canMid := context.WithCancel(bg)
		var mu sync.Mutex
		var seenEff []string
		sockMid := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
			mu.Lock()
			seenEff = append(seenEff, fmt.Sprint(req.Params["effect_id"]))
			n := len(seenEff)
			mu.Unlock()
			if n == 1 {
				canMid()
				return
			}
			writeOKFrame(conn, req.ID, M{"replayed": true})
		})
		rMid, _ := mkRunner(sockMid, "g-mid", "rev", nil)
		errMid, unkMid, unsentMid := rMid.callReconciledSplit(cMid, bg, func() bool { return true }, "task.complete", M{"effect_id": "v05:t1:task.complete"}, nil)
		canMid()
		mu.Lock()
		gotEff := append([]string(nil), seenEff...)
		mu.Unlock()
		if errMid != nil || unkMid || unsentMid || len(gotEff) != 2 || gotEff[0] != "v05:t1:task.complete" || gotEff[1] != gotEff[0] {
			t.Fatalf("P1-03B(b): %v %t %t %v", errMid, unkMid, unsentMid, gotEff)
		}
		cDrop, canDrop := context.WithCancel(bg)
		defer canDrop()
		var dropFailCount atomic.Int32
		var dropSock string
		var dropLn net.Listener
		dropSock, dropLn = startRawUDSLn(t, func(conn net.Conn, req rawReqFrame) {
			switch req.Method {
			case "task.get":
				writeOKFrame(conn, req.ID, M{"task": mkCandTarget("t-b1", "g-drp", cand)})
			case "turn.ledger":
				writeOKFrame(conn, req.ID, gateEvResp("gt-1", "t-b1"))
			case "task.complete":
				canDrop()
				_ = dropLn.Close()
				_ = os.Remove(dropSock)
			case "task.fail":
				dropFailCount.Add(1)
				writeOKFrame(conn, req.ID, okM)
			default:
				rawStdReply(conn, req, "g-drp", mkRevTask("t-drp", "g-drp", "t-b1", "gt-1", `printf '{"passed":true,"summary":"ok","issues":[]}'`))
			}
		})
		rDrp, _ := mkRevRunner(dropSock, "g-drp", "rev", repo, artDir, "local/ex")
		var reDrp *RecoveryError
		if err := rDrp.Run(cDrop); !errors.As(err, &reDrp) || reDrp.Stage != "task.complete" || reDrp.FailureClass != "rpc_outcome_unknown" || !isPreTransmitError(reDrp.Err) || dropFailCount.Load() != 0 {
			t.Fatalf("P1-03B(c): %v fails=%d", err, dropFailCount.Load())
		}
		deferWT(t, repo, reDrp.WorktreePath)
	})
}

func TestV051LiveP1Fixes(t *testing.T) {
	t.Run("P1_1_codex_claude_rev", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _ := seedBundle(t, repo, artDir, baseSHA, "local/ex")
		cand := mkCand("local/ex", baseSHA, digest)
		shimDir := t.TempDir()
		for _, n := range []string{"codex", "claude"} {
			_ = os.WriteFile(filepath.Join(shimDir, n), []byte("#!/bin/sh\ncat >/dev/null\ncat \"$SHIM_OUT_FILE\"\n[ -n \"$SHIM_HOLD_FD\" ] && sleep 60 &\nexit 0\n"), 0o755)
		}
		t.Setenv("PATH", shimDir+":"+os.Getenv("PATH"))
		runAdapterRev := func(adapter, outBody string) (*mockCapture, error) {
			outFile := filepath.Join(t.TempDir(), "out.txt")
			_ = os.WriteFile(outFile, []byte(outBody), 0o600)
			t.Setenv("SHIM_OUT_FILE", outFile)
			ms, cap := startReviewMock(t, "g-r", "gt-1", "t-b", mkCandTarget("t-b", "g-r", cand), mkRevTask("t-r", "g-r", "t-b", "gt-1", ""), nil)
			r, _ := mkRevRunner(ms.sock, "g-r", "rev", repo, artDir, "local/ex", func(c *Config) { c.Adapter, c.ReserveUnits, c.KillGrace = adapter, 5, 100*time.Millisecond })
			return cap, r.Run(bg)
		}
		cxItem := func(textJSON string) string {
			return `{"type":"item.completed","item":{"type":"agent_message","text":` + textJSON + `}}`
		}
		cxDone := `{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":1}}`
		codexOK := fmt.Sprintf("{\"type\":\"thread.started\",\"thread_id\":\"th-1\"}\n{\"type\":\"turn.started\"}\n{\"type\":\"item.completed\",\"item\":{\"id\":\"i0\",\"type\":\"command_execution\",\"aggregated_output\":%q}}\n%s\n%s\n{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":17598,\"cached_input_tokens\":16256,\"cache_write_input_tokens\":0,\"output_tokens\":55,\"reasoning_output_tokens\":36}}\n", strings.Repeat("x", 70*1024), cxItem(`"note"`), cxItem(`"{\"passed\":true,\"summary\":\"codex ok\",\"issues\":[]}"`))
		cap, err := runAdapterRev("codex", codexOK)
		if err != nil || cap.complete == nil || cap.verify == nil || cap.verify["passed"] != true || cap.spend["units"].(float64) != 18 {
			t.Fatalf("codex ok: err=%v verify=%#v spend=%#v", err, cap.verify, cap.spend)
		}
		if meta, _ := cap.spend["meta"].(M); meta["meter"] != "measured" || meta["total_tokens"].(float64) != 17653 || meta["overrun"] != true || meta["overrun_units"].(float64) != 13 {
			t.Fatalf("codex meta: %#v", meta)
		}
		capP, errP := runAdapterRev("codex", cxItem(`"{\"passed\":true}"`)+"\n"+cxItem(`"Prose: {\"passed\":true}"`)+"\n{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":2000,\"output_tokens\":1}}\n")
		if errP == nil || capP.verify != nil || capP.complete != nil || capP.fail["failure_class"] != "invalid_verdict" || capP.spend["units"].(float64) != 3 {
			t.Fatalf("codex prose: err=%v fail=%#v spend=%#v", errP, capP.fail, capP.spend)
		}
		cxOK := cxItem(`"{\"passed\":true}"`)
		for _, bad := range []string{
			cxItem("\"```json\\n{\\\"passed\\\":true}\\n```\"") + "\n" + cxDone,
			cxItem(`"{\"passed\":true}{\"x\":1}"`) + "\n" + cxDone,
			cxOK + "\n" + cxItem("42") + "\n" + cxDone,
			cxOK,
			cxOK + "\n" + `{"type":"turn.failed","error":{"message":"boom"}}`,
			cxOK + "\n{truncated",
			`{"type":"error","message":"upstream"}` + "\n" + cxOK + "\n" + cxDone,
			"{bad json\n" + cxOK + "\n" + cxDone,
			cxOK + "\n" + `{"type":"item.completed","item":null}` + "\n" + cxDone,
			cxOK + "\n" + `{"type":"item.completed","item":{"type":123}}` + "\n" + cxDone,
			cxOK + "\n" + cxDone + "\n" + `{"type":"turn.started"}`,
		} {
			if c, e := runAdapterRev("codex", bad); e == nil || c.verify != nil || c.complete != nil || c.fail["failure_class"] != "invalid_verdict" {
				t.Fatalf("codex: %q %v %#v", bad, e, c.fail)
			}
		}
		t.Setenv("SHIM_HOLD_FD", "1")
		capWD, errWD := runAdapterRev("codex", cxOK+"\n"+cxDone+"\n")
		t.Setenv("SHIM_HOLD_FD", "")
		if errWD == nil || capWD.verify != nil || capWD.complete != nil || capWD.spend["units"].(float64) != 5 {
			t.Fatalf("wd: %v %#v", errWD, capWD.spend)
		}
		if m, _ := capWD.spend["meta"].(M); m["meter"] != "reserve_fallback" || m["reason"] != "stream_incomplete_wait_delay" {
			t.Fatalf("wd meta: %#v", m)
		}
		clEnv := func(sub string, isErr bool, resJSON, usageJSON string) string {
			return fmt.Sprintf(`{"type":"result","subtype":%q,"is_error":%t,"result":%s,"usage":%s}`, sub, isErr, resJSON, usageJSON)
		}
		capC, errC := runAdapterRev("claude", clEnv("success", false, `"{\"passed\":true,\"summary\":\"claude ok\",\"issues\":[]}"`, `{"input_tokens":1200,"cache_read_input_tokens":800,"cache_creation_input_tokens":500,"output_tokens":100}`))
		if errC != nil || capC.complete == nil || capC.verify == nil || capC.verify["passed"] != true || capC.spend["units"].(float64) != 3 {
			t.Fatalf("cl: %v %#v %#v", errC, capC.verify, capC.spend)
		}
		if mC, _ := capC.spend["meta"].(M); mC["meter"] != "measured" || mC["total_tokens"].(float64) != 2600 {
			t.Fatalf("cl meta: %#v", mC)
		}
		capNC, errNC := runAdapterRev("claude", clEnv("success", false, `"{\"passed\":true}"`, `{"input_tokens":900,"output_tokens":100}`))
		if errNC != nil || capNC.spend["units"].(float64) != 1 {
			t.Fatalf("cl nc: %v %#v", errNC, capNC.spend)
		}
		if mNC, _ := capNC.spend["meta"].(M); mNC["meter"] != "measured" || mNC["total_tokens"].(float64) != 1000 {
			t.Fatalf("cl nc meta: %#v", mNC)
		}
		u10 := `{"input_tokens":10,"output_tokens":1}`
		for _, bad := range []string{
			clEnv("success", true, `"{\"passed\":true}"`, u10),
			clEnv("error_max_turns", false, `"{\"passed\":true}"`, u10),
			clEnv("success", false, `"{\"passed\":true}"`, u10) + ` {"extra":1}`,
			clEnv("success", false, `"Prose {\"passed\":true}"`, u10),
			clEnv("success", false, `123`, u10),
			`{"type":"result","subtype":"success","is_error":false,"usage":` + u10 + `}`,
			`{"type":"result","subtype":"success","is_error":false,"result":"{\"passed\":true}"`,
		} {
			if c, e := runAdapterRev("claude", bad); e == nil || c.verify != nil || c.complete != nil || c.fail["failure_class"] != "invalid_verdict" {
				t.Fatalf("cl bad: %q %v %#v", bad, e, c.fail)
			}
		}
	})

	t.Run("P1_2_sigkill_tree", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("Linux watchdog test")
		}
		pyBin, err := exec.LookPath("python3")
		if err != nil {
			t.Fatalf("python3 required on Linux: %v", err)
		}
		binPath := buildRunnerBin(t)
		pidFile := filepath.Join(t.TempDir(), "tree_pids.txt")
		pyCode := fmt.Sprintf(`import os,subprocess,sys; p=subprocess.Popen(["sleep","60"]); open(%q,"w").write(f"{sys.argv[1]} {os.getppid()} {os.getpid()} {p.pid}\n"); p.wait()`, pidFile)
		ms, _ := startSingleTaskMock(t, "g-kill", mkTask("t-kill", "g-kill", fmt.Sprintf(`%s -c %q "$PPID"; :`, pyBin, pyCode)), nil)
		runnerCmd := exec.Command(binPath, "--socket", ms.sock, "--goal", "g-kill", "--owner", "w-kill", "--adapter", "cmd", "--once")
		if err := runnerCmd.Start(); err != nil {
			t.Fatal(err)
		}
		var pids []int
		for dl := time.Now().Add(4 * time.Second); time.Now().Before(dl); time.Sleep(20 * time.Millisecond) {
			if b, err := os.ReadFile(pidFile); err == nil {
				if fs := strings.Fields(string(b)); len(fs) == 4 {
					pids = pids[:0]
					for _, f := range fs {
						if p, e := strconv.Atoi(f); e == nil && p > 0 {
							pids = append(pids, p)
						}
					}
					if len(pids) == 4 {
						break
					}
				}
			}
		}
		seen := map[int]bool{runnerCmd.Process.Pid: true}
		okPids := len(pids) == 4
		for _, p := range pids {
			okPids = okPids && !seen[p] && syscall.Kill(p, 0) == nil
			seen[p] = true
		}
		if !okPids {
			_ = runnerCmd.Process.Kill()
			_ = runnerCmd.Wait()
			t.Fatalf("bad pids=%v runner=%d", pids, runnerCmd.Process.Pid)
		}
		must(t, syscall.Kill(runnerCmd.Process.Pid, syscall.SIGKILL))
		_ = runnerCmd.Wait()
		if ws, ok := runnerCmd.ProcessState.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
			t.Fatalf("not SIGKILL: %v", runnerCmd.ProcessState)
		}
		assertPIDsDead(t, pidFile)

		flushFile := filepath.Join(t.TempDir(), "flushed.txt")
		flushPy := fmt.Sprintf(`import signal,time; n=[0]; signal.signal(signal.SIGTERM,lambda *_: n.__setitem__(0,n[0]+1)); [time.sleep(0.02) for _ in iter(lambda: n[0]==0,False)]; time.sleep(0.25); open(%q,"w").write(f"flushed:{n[0]}")`, flushFile)
		gCtx, gCancel := context.WithTimeout(bg, 250*time.Millisecond)
		defer gCancel()
		gRes := RunProcess(gCtx, []string{"sh", "-c", fmt.Sprintf(`%s -c %q & wait`, pyBin, flushPy)}, ProcOpts{KillGrace: time.Second})
		if b, err := os.ReadFile(flushFile); !gRes.Killed || err != nil || string(b) != "flushed:1" {
			t.Fatalf("whole-PG grace/single-SIGTERM: res=%+v file=%q err=%v", gRes, string(b), err)
		}
		hlpFile := filepath.Join(t.TempDir(), "hlp.txt")
		hlpRes := RunProcess(bg, []string{"sh", "-c", fmt.Sprintf(`(sleep 60 >/dev/null 2>&1) & printf '%%s %%s\n' "$$" "$!" > %q; echo ok; exit 0`, hlpFile)}, ProcOpts{KillGrace: 150 * time.Millisecond})
		if hlpRes.ExitCode != 0 || hlpRes.Err != nil || !strings.Contains(hlpRes.Stdout, "ok") {
			t.Fatalf("closed-FD helper: %+v", hlpRes)
		}
		assertPIDsDead(t, hlpFile)
		sidFile := filepath.Join(t.TempDir(), "sid.txt")
		sidPy := fmt.Sprintf(`import os,subprocess; p=subprocess.Popen(["sleep","60"],start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); open(%q,"w").write(f"{os.getpid()} {p.pid}\n")`, sidFile)
		sidRes := RunProcess(bg, []string{"sh", "-c", fmt.Sprintf(`%s -c %q; echo ok; exit 0`, pyBin, sidPy)}, ProcOpts{KillGrace: 150 * time.Millisecond})
		if sidRes.ExitCode != 0 || sidRes.Err != nil || !strings.Contains(sidRes.Stdout, "ok") {
			t.Fatalf("setsid helper: %+v", sidRes)
		}
		assertPIDsDead(t, sidFile)
	})

	t.Run("P1_3_usage_accounting", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()
		ms1, cap1 := startSingleTaskMock(t, "g-u1", mkTask("t-u1", "g-u1", `test -n "$LOOPD_USAGE_FILE" && case "$LOOPD_USAGE_FILE" in "$PWD"/*) exit 9;; esac && [ "$(stat -c %a "$LOOPD_USAGE_FILE")" = "600" ] && printf '{"total_tokens":2501}' > "$LOOPD_USAGE_FILE" && echo hi > f.txt`), nil)
		r1, _ := mkRunner(ms1.sock, "g-u1", "b1", func(c *Config) { c.Repo, c.ArtifactDir, c.ReserveUnits = repo, artDir, 10 })
		if err := r1.Run(bg); err != nil || cap1.complete == nil || cap1.spend["units"].(float64) != 3 {
			t.Fatalf("cmd usage: %v %#v", err, cap1.spend)
		}
		if meta, _ := cap1.spend["meta"].(M); meta["meter"] != "measured" || meta["source"] != "cmd_usage_file" || meta["adapter_reported"] != true || meta["total_tokens"].(float64) != 2501 {
			t.Fatalf("cmd meta: %#v", meta)
		}
		validExt := filepath.Join(t.TempDir(), "valid_usage.json")
		_ = os.WriteFile(validExt, []byte(`{"total_tokens":5000}`), 0o600)
		for _, badCmd := range []string{
			`true`,
			`rm -f "$LOOPD_USAGE_FILE"`,
			`printf '{"total_tokens":1000,"extra":1}' > "$LOOPD_USAGE_FILE"`,
			`printf '{"total_tokens":0}' > "$LOOPD_USAGE_FILE"`,
			`printf '{"total_tokens":-5}' > "$LOOPD_USAGE_FILE"`,
			`printf '{"total_tokens":1000.5}' > "$LOOPD_USAGE_FILE"`,
			`printf '{"total_tokens":99999999999999999999}' > "$LOOPD_USAGE_FILE"`,
			fmt.Sprintf(`rm -f "$LOOPD_USAGE_FILE" && ln -s %q "$LOOPD_USAGE_FILE"`, validExt),
			fmt.Sprintf(`cp %q "$LOOPD_USAGE_FILE.n" && chmod 600 "$LOOPD_USAGE_FILE.n" && mv -f "$LOOPD_USAGE_FILE.n" "$LOOPD_USAGE_FILE"`, validExt),
			`chmod 644 "$LOOPD_USAGE_FILE" && printf '{"total_tokens":5000}' > "$LOOPD_USAGE_FILE"`,
		} {
			msF, capF := startSingleTaskMock(t, "g-fb", mkTask("t-fb", "g-fb", badCmd), nil)
			rF, _ := mkRunner(msF.sock, "g-fb", "bf", func(c *Config) { c.ReserveUnits = 10 })
			if err := rF.Run(bg); err != nil || capF.spend["units"].(float64) != 10 {
				t.Fatalf("fallback (%s): %v %#v", badCmd, err, capF.spend)
			}
			meta, _ := capF.spend["meta"].(M)
			if rsn, ok := meta["reason"].(string); meta["meter"] != "reserve_fallback" || !ok || rsn == "" {
				t.Fatalf("fallback meta (%s): %#v", badCmd, meta)
			}
		}
		msP, capP := startSingleTaskMock(t, "g-pf", mkTask("t-pf", "g-pf", `printf '{"total_tokens":4001}' > "$LOOPD_USAGE_FILE" && echo x > x.txt && touch "$(git rev-parse --git-dir)/index.lock"`), nil)
		rP, _ := mkRunner(msP.sock, "g-pf", "bp", func(c *Config) { c.Repo, c.ArtifactDir, c.ReserveUnits = repo, artDir, 2 })
		errP := rP.Run(bg)
		deferWT(t, repo, capP.settle["worktree_path"])
		if !isRecoveryError(errP) || capP.spend == nil || capP.spend["units"].(float64) != 5 {
			t.Fatalf("preserve spend: %v %#v", errP, capP.spend)
		}
		var ovMu sync.Mutex
		var rejSpend M
		admitCnt, releaseCnt, spendCnt := 0, 0, 0
		msOv, capOv := startSingleTaskMock(t, "g-ov", mkTask("t-ov", "g-ov", `printf '{"total_tokens":7500}' > "$LOOPD_USAGE_FILE"`), func(m string, p M) (any, *RPCError, bool) {
			ovMu.Lock()
			defer ovMu.Unlock()
			switch m {
			case "budget.admit":
				admitCnt++
			case "budget.release", "budget.void":
				releaseCnt++
			case "budget.spend":
				spendCnt++
				rejSpend = p
				return nil, errM("BUDGET_EXCEEDED", "overrun"), true
			}
			return nil, nil, false
		})
		rOv, _ := mkRunner(msOv.sock, "g-ov", "bo", func(c *Config) { c.ReserveUnits = 2 })
		if err := rOv.Run(bg); err == nil || capOv.complete != nil || capOv.settle["status"] != "outcome_unknown" || capOv.settle["failure_class"] != "spend_rejected" {
			t.Fatalf("overrun reject: %v %#v", err, capOv.settle)
		}
		if admitCnt != 1 || releaseCnt != 0 || spendCnt != 1 || rejSpend == nil || rejSpend["units"].(float64) != 8 {
			t.Fatalf("overrun rpc: %d %d %d %#v", admitCnt, releaseCnt, spendCnt, rejSpend)
		}
		resM, _ := capOv.settle["result"].(M)
		if ua, _ := resM["usage_accounting"].(M); resM["unreconciled_spend"] != true || resM["unreconciled_units"].(float64) != 8 || ua["unreconciled_exposure"] != true {
			t.Fatalf("unreconciled: %#v", resM)
		}
		var mu sync.Mutex
		var spendFrames, spendEffs []string
		var spendUnits []float64
		sockRep := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
			if req.Method == "budget.spend" {
				b, _ := json.Marshal(req.Params)
				eff, _ := req.Params["effect_id"].(string)
				u, _ := req.Params["units"].(float64)
				mu.Lock()
				spendFrames, spendEffs, spendUnits = append(spendFrames, string(b)), append(spendEffs, eff), append(spendUnits, u)
				n := len(spendFrames)
				mu.Unlock()
				if n == 1 {
					return
				}
				writeOKFrame(conn, req.ID, M{"replayed": true})
				return
			}
			rawStdReply(conn, req, "g-rep", mkTask("t-rep", "g-rep", `printf '{"total_tokens":7500}' > "$LOOPD_USAGE_FILE"`))
		})
		rRep, _ := mkRunner(sockRep, "g-rep", "br", func(c *Config) { c.ReserveUnits = 2 })
		mustRun(t, rRep)
		mu.Lock()
		gotFrames, gotEffs, gotUnits := append([]string(nil), spendFrames...), append([]string(nil), spendEffs...), append([]float64(nil), spendUnits...)
		mu.Unlock()
		if len(gotFrames) != 2 || gotFrames[0] != gotFrames[1] || gotEffs[0] == "" || gotEffs[0] != gotEffs[1] || gotUnits[0] != 8 {
			t.Fatalf("replay mismatch: effs=%v units=%v frames=%v", gotEffs, gotUnits, gotFrames)
		}
	})
}

func TestV052MonotonicBudgetSpend(t *testing.T) {
	overBudgetResp := func(goalID string, limit, spent, overrun, settled int64, replayed bool) M {
		return M{
			"entry":                  M{"goal_id": goalID, "units": spent},
			"budget":                 M{"goal_id": goalID, "limit_units": limit, "spent_units": spent, "reserved_units": 0, "remaining_units": 0, "overrun_units": overrun, "over_budget": true},
			"settled_reserved_units": settled,
			"replayed":               replayed,
		}
	}

	t.Run("worker_over_budget_measured_and_fallback", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()
		var mu sync.Mutex
		var gotAdmit, gotSpend M
		statusCalls := 0
		ms, cap := startSingleTaskMock(t, "g-ovw", mkTask("t-ovw", "g-ovw", `printf '{"total_tokens":356001}' > "$LOOPD_USAGE_FILE" && echo done > f1.txt`), func(m string, p M) (any, *RPCError, bool) {
			mu.Lock()
			defer mu.Unlock()
			switch m {
			case "budget.admit":
				gotAdmit = p
				return M{"admitted": true}, nil, true
			case "budget.spend":
				gotSpend = p
				return overBudgetResp("g-ovw", 150, 357, 207, 10, false), nil, true
			case "budget.status":
				statusCalls++
			}
			return nil, nil, false
		})
		r, _ := mkRunner(ms.sock, "g-ovw", "bw", func(c *Config) {
			c.Repo, c.ArtifactDir, c.RepoID, c.ReserveUnits = repo, artDir, "local/ex", 10
		})
		mustRun(t, r)
		mu.Lock()
		admitP, spendP, stCalls := gotAdmit, gotSpend, statusCalls
		mu.Unlock()
		if _, has := admitP["allow_overrun"]; has || admitP["reserve"] != true || admitP["units"].(float64) != 10 {
			t.Fatalf("unexpected admit params: %#v", admitP)
		}
		turnID, _ := spendP["turn_id"].(string)
		if turnID == "" || spendP["goal_id"] != "g-ovw" ||
			spendP["effect_id"] != effectID(turnID, "budget.spend") ||
			spendP["reservation_effect_id"] != effectID(turnID, "budget.admit") ||
			spendP["units"].(float64) != 357 || spendP["allow_overrun"] != true {
			t.Fatalf("unexpected spend params: %#v", spendP)
		}
		meta, _ := spendP["meta"].(M)
		if meta["meter"] != "measured" || meta["source"] != "cmd_usage_file" || meta["adapter_reported"] != true ||
			meta["total_tokens"].(float64) != 356001 || meta["reserved_units"].(float64) != 10 ||
			meta["charged_units"].(float64) != 357 || meta["overrun"] != true || meta["overrun_units"].(float64) != 347 ||
			meta["unreconciled_exposure"] != nil {
			t.Fatalf("unexpected spend meta: %#v", meta)
		}
		if stCalls != 0 || cap.settle["status"] != "completed" || cap.complete == nil || cap.fail != nil {
			t.Fatalf("over-budget worker did not complete cleanly: statusCalls=%d settle=%#v complete=%#v fail=%#v", stCalls, cap.settle, cap.complete, cap.fail)
		}
		resM, _ := cap.settle["result"].(M)
		if resM["unreconciled_spend"] != nil || resM["budget_spend_error"] != nil || resM["unreconciled_units"] != nil {
			t.Fatalf("unexpected error fields on settled result: %#v", resM)
		}
		if ua, _ := resM["usage_accounting"].(M); ua["charged_units"].(float64) != 357 || ua["unreconciled_exposure"] != nil {
			t.Fatalf("unexpected result usage_accounting: %#v", ua)
		}
		if cap.complete["candidate"] == nil {
			t.Fatalf("expected preserved candidate on task.complete: %#v", cap.complete)
		}

		// Reserve fallback also opts in and completes cleanly under over-budget response.
		var fbSpend M
		msFB, capFB := startSingleTaskMock(t, "g-ovfb", mkTask("t-ovfb", "g-ovfb", `true`), func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				mu.Lock()
				fbSpend = p
				mu.Unlock()
				return overBudgetResp("g-ovfb", 5, 10, 5, 10, false), nil, true
			}
			return nil, nil, false
		})
		rFB, _ := mkRunner(msFB.sock, "g-ovfb", "bfb", func(c *Config) { c.ReserveUnits = 10 })
		mustRun(t, rFB)
		mu.Lock()
		fbP := fbSpend
		mu.Unlock()
		fbTurn, _ := fbP["turn_id"].(string)
		if fbTurn == "" || fbP["allow_overrun"] != true || fbP["units"].(float64) != 10 ||
			fbP["effect_id"] != effectID(fbTurn, "budget.spend") ||
			fbP["reservation_effect_id"] != effectID(fbTurn, "budget.admit") ||
			capFB.complete == nil || capFB.settle["status"] != "completed" {
			t.Fatalf("fallback overrun failed: spend=%#v settle=%#v complete=%#v", fbP, capFB.settle, capFB.complete)
		}
		if fbMeta, _ := fbP["meta"].(M); fbMeta["meter"] != "reserve_fallback" || fbMeta["charged_units"].(float64) != 10 {
			t.Fatalf("fallback meta: %#v", fbMeta)
		}
	})

	t.Run("formal_reviewer_over_budget_pass_and_negative_review", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, uri, _ := seedBundle(t, repo, artDir, baseSHA, "local/ex")
		cand := mkCand("local/ex", baseSHA, digest)
		target := mkCandTarget("t-int", "g-r7", cand)

		// Passing formal review pushes spent 1958+113=2071 > 2000; verdict & completion succeed.
		var mu sync.Mutex
		var passSpend M
		passTask := mkRevTask("t-rev-pass", "g-r7", "t-int", "gate-1",
			`printf '{"total_tokens":112001}' > "$LOOPD_USAGE_FILE" && printf '{"passed":true,"summary":"looks good","issues":[]}'`,
			M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		msP, capP := startReviewMock(t, "g-r7", "gate-1", "t-int", target, passTask, func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				mu.Lock()
				passSpend = p
				mu.Unlock()
				return overBudgetResp("g-r7", 2000, 2071, 71, 10, false), nil, true
			}
			return nil, nil, false
		})
		rP, _ := mkRevRunner(msP.sock, "g-r7", "rev-1", repo, artDir, "local/ex", func(c *Config) { c.ReserveUnits = 10 })
		mustRun(t, rP)
		mu.Lock()
		spP := passSpend
		mu.Unlock()
		pt, _ := spP["turn_id"].(string)
		if pt == "" || spP["allow_overrun"] != true || spP["units"].(float64) != 113 ||
			spP["effect_id"] != effectID(pt, "budget.spend") || spP["reservation_effect_id"] != effectID(pt, "budget.admit") {
			t.Fatalf("reviewer pass spend params: %#v", spP)
		}
		if capP.verify == nil || capP.verify["passed"] != true || capP.verify["subject_sha"] != baseSHA ||
			capP.settle["status"] != "completed" || capP.complete == nil || capP.fail != nil {
			t.Fatalf("reviewer pass over-budget failed: verify=%#v settle=%#v complete=%#v fail=%#v", capP.verify, capP.settle, capP.complete, capP.fail)
		}

		// Negative formal review remains review_rejected despite successful over-budget accounting.
		var negSpend M
		negTask := mkRevTask("t-rev-neg", "g-r7", "t-int", "gate-1",
			`printf '{"total_tokens":112001}' > "$LOOPD_USAGE_FILE" && printf '{"passed":false,"summary":"missing edge test","issues":["add test"]}'`,
			M{"subject_sha": baseSHA, "artifact_refs": []string{uri}})
		msN, capN := startReviewMock(t, "g-r7", "gate-1", "t-int", target, negTask, func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.spend" {
				mu.Lock()
				negSpend = p
				mu.Unlock()
				return overBudgetResp("g-r7", 2000, 2071, 71, 10, false), nil, true
			}
			return nil, nil, false
		})
		rN, _ := mkRevRunner(msN.sock, "g-r7", "rev-2", repo, artDir, "local/ex", func(c *Config) { c.ReserveUnits = 10 })
		if err := rN.Run(bg); err == nil || !strings.Contains(err.Error(), "review_rejected") {
			t.Fatalf("negative review expected review_rejected err, got %v", err)
		}
		mu.Lock()
		spN := negSpend
		mu.Unlock()
		if spN["allow_overrun"] != true || spN["units"].(float64) != 113 {
			t.Fatalf("negative review spend params: %#v", spN)
		}
		if capN.verify == nil || capN.verify["passed"] != false ||
			capN.settle["status"] != "failed" || capN.settle["failure_class"] != "review_rejected" ||
			capN.fail == nil || capN.fail["failure_class"] != "review_rejected" || capN.fail["auto_requeue"] != false ||
			capN.complete != nil {
			t.Fatalf("negative review mutated by spend success: verify=%#v settle=%#v fail=%#v complete=%#v", capN.verify, capN.settle, capN.fail, capN.complete)
		}
	})

	t.Run("admit_denied_replay_and_true_failures", func(t *testing.T) {
		// Pre-turn budget.admit rejection strictly blocks adapter execution and never spends.
		ranMarker := filepath.Join(t.TempDir(), "should_not_exist")
		var mu sync.Mutex
		var admitSeen M
		msDeny, capDeny := startSingleTaskMock(t, "g-deny", mkTask("t-deny", "g-deny", fmt.Sprintf("touch %q", ranMarker)), func(m string, p M) (any, *RPCError, bool) {
			if m == "budget.admit" {
				mu.Lock()
				admitSeen = p
				mu.Unlock()
				return nil, errM("BUDGET_EXCEEDED", "goal in debt"), true
			}
			return nil, nil, false
		})
		rDeny, _ := mkRunner(msDeny.sock, "g-deny", "bd", func(c *Config) { c.ReserveUnits = 10 })
		if err := rDeny.Run(bg); err == nil || !strings.Contains(err.Error(), "admit_rejected") {
			t.Fatalf("expected admit_rejected, got %v", err)
		}
		if _, err := os.Stat(ranMarker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("adapter ran despite budget.admit rejection: err=%v", err)
		}
		mu.Lock()
		adP := admitSeen
		mu.Unlock()
		if _, has := adP["allow_overrun"]; has || capDeny.spend != nil || capDeny.complete != nil ||
			capDeny.settle["failure_class"] != "admit_rejected" || capDeny.fail["failure_class"] != "admit_rejected" || capDeny.fail["auto_requeue"] != false {
			t.Fatalf("bad admit denial: admit=%#v spend=%#v settle=%#v fail=%#v", adP, capDeny.spend, capDeny.settle, capDeny.fail)
		}

		// Idempotent replay sends identical allow_overrun:true payload after EOF drop and completes.
		var frames []string
		var allowVals []any
		sockRep := startRawUDS(t, func(conn net.Conn, req rawReqFrame) {
			if req.Method == "budget.spend" {
				b, _ := json.Marshal(req.Params)
				mu.Lock()
				frames = append(frames, string(b))
				allowVals = append(allowVals, req.Params["allow_overrun"])
				n := len(frames)
				mu.Unlock()
				if n == 1 {
					return
				}
				writeOKFrame(conn, req.ID, overBudgetResp("g-rep2", 150, 1094, 944, 10, true))
				return
			}
			rawStdReply(conn, req, "g-rep2", mkTask("t-rep2", "g-rep2", `printf '{"total_tokens":736001}' > "$LOOPD_USAGE_FILE"`))
		})
		rRep, _ := mkRunner(sockRep, "g-rep2", "br2", func(c *Config) { c.ReserveUnits = 10 })
		mustRun(t, rRep)
		mu.Lock()
		fCopy, aCopy := append([]string(nil), frames...), append([]any(nil), allowVals...)
		mu.Unlock()
		if len(fCopy) != 2 || fCopy[0] != fCopy[1] || aCopy[0] != true || aCopy[1] != true {
			t.Fatalf("overrun replay mismatch: allow=%v frames=%v", aCopy, fCopy)
		}

		// Genuine non-overrun rejections remain fail-closed.
		for _, tc := range []struct {
			code, msg string
			wantRec   bool
			wantFC    string
		}{
			{"CONFLICT", "ACTIVE_RESERVATION_REQUIRED", false, "spend_rejected"},
			{"NOT_FOUND", "missing reservation", false, "spend_rejected"},
			{"PERMISSION_DENIED", "wrong owner", true, "lease_lost"},
			{"UNAVAILABLE", "daemon restarting", true, "rpc_outcome_unknown"},
		} {
			msF, capF := startSingleTaskMock(t, "g-err", mkTask("t-err", "g-err", `printf '{"total_tokens":15000}' > "$LOOPD_USAGE_FILE"`), errOv("budget.spend", tc.code, tc.msg))
			rF, _ := mkRunner(msF.sock, "g-err", "be", func(c *Config) { c.ReserveUnits = 5 })
			err := rF.Run(bg)
			if err == nil || capF.complete != nil {
				t.Fatalf("%s: expected error and no complete, got err=%v complete=%#v", tc.code, err, capF.complete)
			}
			if tc.wantRec {
				var re *RecoveryError
				if !errors.As(err, &re) || re.FailureClass != tc.wantFC || capF.settle != nil {
					t.Fatalf("%s: want RecoveryError(%s) and no settle, got err=%v settle=%#v", tc.code, tc.wantFC, err, capF.settle)
				}
			} else {
				resM, _ := capF.settle["result"].(M)
				ua, _ := resM["usage_accounting"].(M)
				if capF.settle["status"] != "outcome_unknown" || capF.settle["failure_class"] != tc.wantFC ||
					capF.fail["failure_class"] != tc.wantFC || resM["unreconciled_spend"] != true || ua["unreconciled_exposure"] != true {
					t.Fatalf("%s: bad fail-closed state: settle=%#v fail=%#v", tc.code, capF.settle, capF.fail)
				}
			}
		}
	})
}
