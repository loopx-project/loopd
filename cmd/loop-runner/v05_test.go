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
	"testing"
	"time"
)

type mockCapture struct {
	mu                     sync.Mutex
	settle, fail, verify   M
	complete               M
	calls                  []rpcRecord
}

func startSingleTaskMock(t *testing.T, goalID string, task M, override func(method string, params M) (any, *RPCError, bool)) (*mockServer, *mockCapture) {
	t.Helper()
	cap := &mockCapture{}
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		if override != nil {
			if res, err, handled := override(method, params); handled {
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

func TestP001PreserveFailureKeepsWorktreeAndForbidsComplete(t *testing.T) {
	t.Run("git index.lock failure keeps uncommitted file, emits recovery_required, and survives second sweep", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ms, cap := startSingleTaskMock(t, "g-p0", M{
			"id": "t-p0", "goal_id": "g-p0", "title": "Break git add", "status": "pending",
			"payload": M{"cmd": `echo "precious-uncommitted-work" > valuable.txt && gitdir=$(git rev-parse --git-dir) && touch "$gitdir/index.lock"`},
		}, nil)
		var stderrBuf strings.Builder
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-p0", Owner: "b-p0", Adapter: "cmd", Repo: repo, ArtifactDir: t.TempDir(), LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock}, Stderr: &stderrBuf,
		}
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "preserve_failed") {
			t.Fatalf("expected preserve_failed error (exit 1), got %v", err)
		}
		if cap.complete != nil {
			t.Fatalf("P0-01 VIOLATION: task.complete called after preservation failure")
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		if cap.settle["status"] != "failed" || cap.settle["failure_class"] != "preserve_failed" || !filepath.IsAbs(recPath) {
			t.Fatalf("expected turn.settle(failed, preserve_failed, abs worktree_path), got %#v", cap.settle)
		}
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		if cap.fail == nil || cap.fail["failure_class"] != "preserve_failed" || cap.fail["auto_requeue"] != false {
			t.Fatalf("expected task.fail(preserve_failed, auto_requeue=false), got %#v", cap.fail)
		}
		var diag struct {
			Event        string `json:"event"`
			TaskID       string `json:"task_id"`
			FailureClass string `json:"failure_class"`
			WorktreePath string `json:"worktree_path"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(stderrBuf.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.TaskID != "t-p0" || diag.FailureClass != "preserve_failed" || diag.WorktreePath != recPath {
			t.Fatalf("unexpected recovery_required stderr: %+v err=%v (%q)", diag, err, stderrBuf.String())
		}
		if got, err := os.ReadFile(filepath.Join(recPath, "valuable.txt")); err != nil || strings.TrimSpace(string(got)) != "precious-uncommitted-work" {
			t.Fatalf("P0-01 VIOLATION: valuable.txt lost: %q err=%v", string(got), err)
		}
		var marker runStateMarker
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(recPath), runStateFilename))
		if err != nil || json.Unmarshal(raw, &marker) != nil || marker.CleanupAllowed {
			t.Fatalf("expected cleanup_allowed=false in state.json, got %+v err=%v", marker, err)
		}
		marker.PID = 999999999
		_ = writeRunStateMarker(filepath.Dir(recPath), marker)
		if swept, err := SweepOrphanWorktrees(context.Background(), repo, nil); err != nil || swept != 0 {
			t.Fatalf("second startup sweep must retain recovery worktree: swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(filepath.Join(recPath, "valuable.txt")); err != nil {
			t.Fatalf("valuable.txt vanished after second startup sweep: %v", err)
		}
	})

	t.Run("unwritable artifact dir prevents publishing unverified URIs and retains worktree", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
		_ = os.WriteFile(blockingFile, []byte("block"), 0o644)
		ms, cap := startSingleTaskMock(t, "g-af", M{
			"id": "t-af", "goal_id": "g-af", "title": "Write", "status": "pending",
			"payload": M{"cmd": "echo hi > a.txt"},
		}, nil)
		var stderrBuf strings.Builder
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-af", Owner: "b-af", Adapter: "cmd", Repo: repo, ArtifactDir: blockingFile, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock}, Stderr: &stderrBuf,
		}
		if err := r.Run(context.Background()); err == nil || cap.complete != nil {
			t.Fatalf("expected error without task.complete, complete=%#v", cap.complete)
		}
		if resObj, _ := cap.settle["result"].(map[string]any); resObj["artifact_refs"] != nil {
			t.Fatalf("published unconfirmed artifact_refs: %#v", resObj["artifact_refs"])
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		if recPath == "" {
			t.Fatalf("expected retained worktree_path")
		}
		if _, err := os.Stat(recPath); err != nil {
			t.Fatalf("retained worktree missing: %v", err)
		}
	})

	t.Run("recovery-ref CAS collision leaves existing ref unchanged and fails preservation", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		script := fmt.Sprintf(`python3 -c 'import hashlib,os,subprocess; k=hashlib.sha256((os.environ["LOOP_TASK_ID"]+"\x00"+os.environ["LOOP_TURN_ID"]).encode()).hexdigest(); subprocess.check_call(["git","update-ref","refs/loopd/recovery/"+k,%q])' && echo x > c.txt`, baseSHA)
		ms, cap := startSingleTaskMock(t, "g-cas", M{
			"id": "t-cas", "goal_id": "g-cas", "title": "CAS", "status": "pending", "payload": M{"cmd": script},
		}, nil)
		var stderrBuf strings.Builder
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-cas", Owner: "b-cas", Adapter: "cmd", Repo: repo, ArtifactDir: t.TempDir(), LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock}, Stderr: &stderrBuf,
		}
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "preserve_failed") || cap.complete != nil {
			t.Fatalf("expected preserve_failed without task.complete")
		}
		recPath, _ := cap.settle["worktree_path"].(string)
		t.Cleanup(func() { cleanupRetainedWT(repo, recPath) })
		recRef := RecoveryRefName(ComputeRunKey("t-cas", fmt.Sprint(cap.settle["turn_id"])))
		if got := runGitOut(t, repo, "rev-parse", "--verify", recRef); got != baseSHA {
			t.Fatalf("CAS collision moved existing ref %s from %s to %s", recRef, baseSHA, got)
		}
	})
}

func TestP102LeaseHeartbeatAndPostLeaseLossProtection(t *testing.T) {
	t.Run("P2-09 first renew fires when pre-exec RPCs exceed half TTL", func(t *testing.T) {
		var renews atomic.Int32
		ms, cap := startSingleTaskMock(t, "g-p209", M{
			"id": "t-p209", "goal_id": "g-p209", "title": "Slow setup", "status": "pending", "payload": M{"cmd": "sleep 0.12; echo ok"},
		}, func(method string, params M) (any, *RPCError, bool) {
			if method == "task.claim" {
				time.Sleep(130 * time.Millisecond)
				return M{"task": M{"id": "t-p209", "status": "claimed"}}, nil, true
			}
			if method == "lease.renew" {
				renews.Add(1)
				return M{"lease": M{"fencing_token": 1}}, nil, true
			}
			return nil, nil, false
		})
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-p209", Owner: "w1", Adapter: "cmd", LeaseTTLMs: 220, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err != nil || renews.Load() < 1 || cap.complete == nil {
			t.Fatalf("expected renew during slow setup and completion, err=%v renews=%d", err, renews.Load())
		}
	})

	t.Run("P1-02 heartbeat stays alive during slow post-execution RPCs", func(t *testing.T) {
		var renewsDuringPost atomic.Int32
		var inPost atomic.Bool
		ms, cap := startSingleTaskMock(t, "g-post", M{
			"id": "t-post", "goal_id": "g-post", "title": "Slow post", "status": "pending", "payload": M{"cmd": "echo fast"},
		}, func(method string, params M) (any, *RPCError, bool) {
			if method == "turn.record_event" {
				inPost.Store(true)
				time.Sleep(240 * time.Millisecond)
				inPost.Store(false)
				return M{"event": M{"seq": 1}}, nil, true
			}
			if method == "lease.renew" {
				if inPost.Load() {
					renewsDuringPost.Add(1)
				}
				return M{"lease": M{"fencing_token": 1}}, nil, true
			}
			return nil, nil, false
		})
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-post", Owner: "w1", Adapter: "cmd", LeaseTTLMs: 160, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err != nil || renewsDuringPost.Load() < 1 || cap.complete == nil {
			t.Fatalf("expected post-exec renew and completion, err=%v renews=%d", err, renewsDuringPost.Load())
		}
	})

	t.Run("P1-02 lease loss retains worktree, leaves shared branch untouched, and sends zero terminal RPCs", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		sharedBranch := "loopd-work/t-ll-a1"
		runGitOut(t, repo, "branch", sharedBranch, baseSHA)
		ms, _ := startSingleTaskMock(t, "g-ll", M{
			"id": "t-ll", "goal_id": "g-ll", "title": "Lose lease", "status": "pending", "payload": M{"cmd": "echo stale-work > stale.txt && sleep 0.35"},
		}, func(method string, params M) (any, *RPCError, bool) {
			if method == "lease.renew" {
				return nil, &RPCError{Code: "LEASE_EXPIRED", Message: "superseded"}, true
			}
			return nil, nil, false
		})
		var stderrBuf strings.Builder
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-ll", Owner: "stale-w", Adapter: "cmd", Repo: repo, LeaseTTLMs: 160, Once: true, KillGrace: 80 * time.Millisecond},
			Client: &Client{Socket: ms.sock}, Stderr: &stderrBuf,
		}
		if err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "lease_lost") {
			t.Fatalf("expected lease_lost error, got %v", err)
		}
		if gotSHA := runGitOut(t, repo, "rev-parse", "refs/heads/"+sharedBranch); gotSHA != baseSHA {
			t.Fatalf("shared branch moved after lease loss: %s -> %s", baseSHA, gotSHA)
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
		if err := json.Unmarshal([]byte(strings.TrimSpace(stderrBuf.String())), &diag); err != nil || diag.Event != "recovery_required" || diag.FailureClass != "lease_lost" || diag.WorktreePath == "" {
			t.Fatalf("unexpected recovery_required JSON: %+v err=%v", diag, err)
		}
		t.Cleanup(func() { cleanupRetainedWT(repo, diag.WorktreePath) })
		if b, err := os.ReadFile(filepath.Join(diag.WorktreePath, "stale.txt")); err != nil || strings.TrimSpace(string(b)) != "stale-work" {
			t.Fatalf("retained worktree missing stale.txt: %q err=%v", string(b), err)
		}
	})
}

func TestP103P104P105ReviewerStrictVerification(t *testing.T) {
	t.Run("P1-03 missing subject_sha fails subject_unresolved (auto_requeue=true) without running adapter", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		ranMarker := filepath.Join(t.TempDir(), "ran.txt")
		ms, cap := startSingleTaskMock(t, "g-miss", M{
			"id": "t-miss", "goal_id": "g-miss", "title": "Missing SHA", "status": "pending",
			"payload": M{"gate_id": "gate-1", "subject_sha": strings.Repeat("d", 40), "cmd": fmt.Sprintf(`echo ran > %q; printf '{"passed":true}'`, ranMarker)},
		}, nil)
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-miss", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err == nil {
			t.Fatalf("expected error on subject_unresolved")
		}
		if _, err := os.Stat(ranMarker); !errors.Is(err, os.ErrNotExist) || cap.verify != nil {
			t.Fatalf("adapter ran or verify called on missing subject_sha")
		}
		if cap.fail == nil || cap.fail["failure_class"] != "subject_unresolved" || cap.fail["auto_requeue"] != true {
			t.Fatalf("expected subject_unresolved auto_requeue=true, got %#v", cap.fail)
		}
	})

	t.Run("P1-03 post-run HEAD mutation fails subject_mismatch and blocks verify.record_result", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		digest, _, _, err := publishArtifactBundle(context.Background(), repo, repo, artDir, baseSHA, baseSHA, "local", "v1")
		if err != nil {
			t.Fatal(err)
		}
		ms, cap := startSingleTaskMock(t, "g-tamp", M{
			"id": "t-tamp", "goal_id": "g-tamp", "title": "Tamper HEAD", "status": "pending",
			"payload": M{
				"gate_id": "gate-1", "subject_sha": baseSHA, "artifact_refs": []string{"artifact://sha256/" + digest},
				"cmd": `git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit --allow-empty -m tamper >/dev/null && printf '{"passed":true}'`,
			},
		}, nil)
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-tamp", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, ArtifactDir: artDir, LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err == nil || cap.verify != nil || cap.fail["failure_class"] != "subject_mismatch" || cap.fail["auto_requeue"] != false {
			t.Fatalf("expected subject_mismatch without verify, verify=%#v fail=%#v", cap.verify, cap.fail)
		}
	})

	t.Run("P1-04 tampered diff, symlink substitution, and verifier contract mismatch fail artifact_invalid", func(t *testing.T) {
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

	t.Run("P1-05 invalid verdicts fail closed; valid passed=false records negative result and fails review_rejected", func(t *testing.T) {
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
				ms, cap := startSingleTaskMock(t, "g-v", M{
					"id": "t-v", "goal_id": "g-v", "title": tc.name, "status": "pending",
					"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "artifact_refs": []string{uri}, "cmd": tc.cmd},
				}, nil)
				r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-v", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, ArtifactDir: artDir, LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: ms.sock}}
				if err := r.Run(context.Background()); err == nil || cap.complete != nil {
					t.Fatalf("%s must fail without task.complete", tc.name)
				}
				if tc.wantVerify {
					if cap.verify == nil || cap.verify["passed"] != false {
						t.Fatalf("%s expected verify.record_result(passed=false), got %#v", tc.name, cap.verify)
					}
				} else if cap.verify != nil {
					t.Fatalf("%s must not call verify.record_result", tc.name)
				}
				if cap.fail == nil || cap.fail["failure_class"] != tc.wantFC || cap.fail["auto_requeue"] != false {
					t.Fatalf("%s expected task.fail(%s, false), got %#v", tc.name, tc.wantFC, cap.fail)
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

	dir, err := os.MkdirTemp("", "lr-auth-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var seenAuthTokens []string
	var seenOwners []any
	var completeReq, verifyReq map[string]any
	var phase int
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
				var req struct {
					ID        string         `json:"id"`
					Method    string         `json:"method"`
					AuthToken string         `json:"auth_token"`
					Params    map[string]any `json:"params"`
				}
				if json.Unmarshal(line, &req) != nil {
					return
				}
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
						res = M{"tasks": []M{{"id": "t-cand", "goal_id": "g-auth", "title": "Build", "status": "pending",
							"payload": M{"cmd": `test -z "${LOOPD_AUTH_TOKEN:-}" && test -z "${LOOPD_ADMIN_TOKEN:-}" && echo ok > cand.txt`}}}}
					} else {
						res = M{"tasks": []M{{"id": "t-rev-cand", "goal_id": "g-auth", "title": "Review", "status": "pending",
							"depends_on": []string{"t-cand"},
							"payload":    M{"gate_id": "gate-c", "cmd": `printf '{"passed":true,"summary":"verified","issues":[]}'`}}}}
					}
				case "task.get":
					res = M{"task": M{"id": "t-cand", "status": "completed", "result": completeReq["result"], "candidate": completeReq["candidate"]}}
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
				b, _ := json.Marshal(M{"id": req.ID, "ok": true, "result": res})
				_, _ = conn.Write(append(b, '\n'))
			}(c)
		}
	}()

	tok := ResolveAuthToken("")
	rb := &Runner{
		Cfg:    Config{Socket: sock, AuthToken: tok, GoalID: "g-auth", Adapter: "cmd", Repo: repo, RepoID: "local/example", VerifierVersion: "tests-v1", ArtifactDir: artDir, Workers: 2, LeaseTTLMs: 60000, Once: true},
		Client: &Client{Socket: sock, AuthToken: tok},
	}
	if err := rb.Run(context.Background()); err != nil {
		t.Fatalf("builder Run failed: %v", err)
	}
	mu.Lock()
	candMap, _ := completeReq["candidate"].(map[string]any)
	if candMap == nil || candMap["repo_id"] != "local/example" || candMap["base_sha"] != baseSHA || candMap["verifier_version"] != "tests-v1" || len(seenOwners) != 0 {
		mu.Unlock()
		t.Fatalf("unexpected candidate/owners: cand=%#v owners=%v", candMap, seenOwners)
	}
	for _, st := range seenAuthTokens {
		if st != tok {
			mu.Unlock()
			t.Fatalf("wrong top-level auth_token: %q", st)
		}
	}
	phase = 1
	mu.Unlock()

	// Reviewer discovers target via single depends_on -> task.get!
	rr := &Runner{
		Cfg:    Config{Socket: sock, AuthToken: tok, GoalID: "g-auth", Owner: "reviewer-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, RepoID: "local/example", VerifierVersion: "tests-v1", ArtifactDir: artDir, LeaseTTLMs: 60000, Once: true},
		Client: &Client{Socket: sock, AuthToken: tok},
	}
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
		t.Fatalf("ResolveAuthToken must never read LOOPD_ADMIN_TOKEN, got %q", got)
	}
}

func TestP106MidFlightRPCReconciliationAndCleanup(t *testing.T) {
	t.Run("transport EOF on turn.begin, budget.admit, budget.spend, turn.settle reconciles with exact effect_id", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "lr-rec-*")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		sock := filepath.Join(dir, "d.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		var mu sync.Mutex
		seen := map[string]int{}
		effs := map[string][]string{}
		completed := false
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
					var req struct {
						ID, Method string
						Params     map[string]any
					}
					if json.Unmarshal(line, &req) != nil {
						return
					}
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
						res = M{"tasks": []M{{"id": "t-rec", "goal_id": "g-rec", "title": "Reconcile", "payload": M{"cmd": "echo ok"}, "status": "pending"}}}
					case "lease.acquire":
						res = M{"lease": M{"fencing_token": 1}}
					case "turn.begin":
						res = M{"turn": M{"id": req.Params["id"]}}
					case "budget.admit":
						res = M{"admitted": true, "replayed": true}
					}
					b, _ := json.Marshal(M{"id": req.ID, "ok": true, "result": res})
					_, _ = conn.Write(append(b, '\n'))
				}(c)
			}
		}()

		r := &Runner{Cfg: Config{Socket: sock, GoalID: "g-rec", Owner: "w-rec", Adapter: "cmd", ReserveUnits: 5, LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: sock}}
		if err := r.Run(context.Background()); err != nil || !completed {
			t.Fatalf("expected clean reconciliation, err=%v completed=%t", err, completed)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, m := range []string{"turn.begin", "budget.admit", "budget.spend", "turn.settle"} {
			if len(effs[m]) != 2 || effs[m][0] != effs[m][1] || !strings.HasPrefix(effs[m][0], "v05:") {
				t.Fatalf("expected 2 identical v05 effect_ids for %s, got %v", m, effs[m])
			}
		}
	})

	t.Run("deterministic budget.spend rejection settles outcome_unknown/spend_rejected and fails task", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-sp", M{
			"id": "t-sp", "goal_id": "g-sp", "title": "Spend reject", "status": "pending", "payload": M{"cmd": "echo ok"},
		}, func(method string, params M) (any, *RPCError, bool) {
			if method == "budget.spend" {
				return nil, &RPCError{Code: "BUDGET_EXCEEDED", Message: "cap hit"}, true
			}
			return nil, nil, false
		})
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-sp", Owner: "w-sp", Adapter: "cmd", ReserveUnits: 5, LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err == nil {
			t.Fatalf("expected error on spend_rejected")
		}
		if cap.settle["status"] != "outcome_unknown" || cap.settle["failure_class"] != "spend_rejected" || cap.fail["failure_class"] != "spend_rejected" || cap.fail["auto_requeue"] != false {
			t.Fatalf("unexpected settle/fail: settle=%#v fail=%#v", cap.settle, cap.fail)
		}
	})
}

func TestP107P108AndP2P3Contracts(t *testing.T) {
	t.Run("P2-11 independent TaskTimeout kills hanging task", func(t *testing.T) {
		ms, cap := startSingleTaskMock(t, "g-to", M{
			"id": "t-to", "goal_id": "g-to", "title": "Hang", "status": "pending", "payload": M{"cmd": "sleep 30"},
		}, nil)
		start := time.Now()
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-to", Owner: "w-to", Adapter: "cmd", LeaseTTLMs: 60000, TaskTimeout: 120 * time.Millisecond, KillGrace: 80 * time.Millisecond, Once: true}, Client: &Client{Socket: ms.sock}}
		if err := r.Run(context.Background()); err == nil || time.Since(start) > 2*time.Second || cap.fail == nil {
			t.Fatalf("timeout failed: elapsed=%v fail=%#v", time.Since(start), cap.fail)
		}
	})

	t.Run("P1-07 SweepOrphanWorktrees requires dead PID AND cleanup_allowed=true AND clean worktree", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		g, err := ResolveGitCommonDir(context.Background(), repo)
		if err != nil {
			t.Fatal(err)
		}
		deadCmd := exec.Command("true")
		_ = deadCmd.Run()
		makeRun := func(key string, pid int, cleanupAllowed, dirty bool) string {
			runDir := filepath.Join(g, "loopd", "runs", key)
			wt := filepath.Join(runDir, "worktree")
			_ = os.MkdirAll(runDir, 0o755)
			runGitOut(t, repo, "worktree", "add", "--detach", wt, "HEAD")
			if dirty {
				_ = os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte("unpreserved\n"), 0o644)
			}
			_ = writeRunStateMarker(runDir, runStateMarker{PID: pid, TaskID: "t", TurnID: key, WorktreePath: wt, CleanupAllowed: cleanupAllowed})
			return runDir
		}
		eligible := makeRun("run_dead_clean_allowed", deadCmd.Process.Pid, true, false)
		unconfirmed := makeRun("run_dead_unconfirmed", deadCmd.Process.Pid, false, false)
		dirtyRun := makeRun("run_dead_dirty", deadCmd.Process.Pid, true, true)
		liveRun := makeRun("run_live_allowed", os.Getpid(), true, false)
		t.Cleanup(func() {
			for _, d := range []string{unconfirmed, dirtyRun, liveRun} {
				cleanupRetainedWT(repo, filepath.Join(d, "worktree"))
			}
		})
		if swept, err := SweepOrphanWorktrees(context.Background(), repo, nil); err != nil || swept != 1 {
			t.Fatalf("expected swept=1 err=nil, got swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(eligible); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("eligible clean dead-PID worktree was not swept")
		}
		for _, keep := range []string{unconfirmed, dirtyRun, liveRun} {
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
		ws.AllowCleanup()
		_ = ws.Cleanup()
		if _, err := VerifyReviewBundle(context.Background(), repo, artDir, ev.SubjectSHA, ev.ArtifactRefs[0], ev.Candidate, "local/big", ev.BaseSHA, "v1"); err != nil {
			t.Fatalf("VerifyReviewBundle failed: %v", err)
		}
	})

	t.Run("P1-08 shared workdir guard, P3-18 $WORKTREE, P2-15 stdout non-poisoning, P2-14 --once, P3-19 role", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		for _, bad := range []Config{
			{GoalID: "g1", Workers: 2},
			{GoalID: "g1", Workers: 2, Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 1, RepoID: "local/ex"},
			{GoalID: "g1", Workers: 1, Mode: "reviewer", Repo: repo, NoWorktree: true},
			{GoalID: "g1", Workers: 2, Mode: "reviewer", AllowSharedWorkdir: true},
		} {
			if err := validateConfig(bad); err == nil {
				t.Fatalf("expected validation error for %+v", bad)
			}
		}
		if err := validateConfig(Config{GoalID: "g1", Workers: 2, AllowSharedWorkdir: true}); err != nil {
			t.Fatalf("unexpected error for AllowSharedWorkdir: %v", err)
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
		ms, _ := startSingleTaskMock(t, "g-once", M{"id": "t1", "goal_id": "g-once", "title": "Busy", "status": "pending", "payload": M{"cmd": "echo 1"}}, func(method string, params M) (any, *RPCError, bool) {
			if method == "lease.acquire" {
				return nil, &RPCError{Code: "CONFLICT", Message: "taken"}, true
			}
			if method == "turn.watch" {
				watchCalled.Store(true)
				return M{"timed_out": true}, nil, true
			}
			return nil, nil, false
		})
		if err := (&Runner{Cfg: Config{Socket: ms.sock, GoalID: "g-once", Owner: "w", Adapter: "cmd", Repo: repo, Workers: 3, Once: true}, Client: &Client{Socket: ms.sock}}).Run(context.Background()); err != nil || watchCalled.Load() {
			t.Fatalf("--once multi-worker failed or watched: err=%v watch=%t", err, watchCalled.Load())
		}

		var gotRole string
		msRole := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			if method == "board.register" {
				gotRole = fmt.Sprint(params["role"])
			}
			if method == "goal.get" {
				return M{"goal": M{"id": "g-r", "status": "completed"}}, nil
			}
			return M{"ok": true}, nil
		})
		if err := (&Runner{Cfg: Config{Socket: msRole.sock, GoalID: "g-r", Owner: "rev", Mode: "reviewer", Board: true}, Client: &Client{Socket: msRole.sock}}).Run(context.Background()); err != nil || gotRole != "reviewer" {
			t.Fatalf("expected reviewer default role, got %q err=%v", gotRole, err)
		}
	})
}
