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

// P0-01: Git preservation failure MUST keep worktree on disk (no active/deferred delete),
// report recoverable_worktree, and FORBID calling task.complete.
func TestP001PreserveFailureKeepsWorktreeAndForbidsComplete(t *testing.T) {
	t.Run("git index.lock failure keeps uncommitted file and fails task", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()

		var settleRes M
		var failCall M
		completeCalled := false
		var mu sync.Mutex
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			mu.Lock()
			defer mu.Unlock()
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-p0", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-p0", "goal_id": "g-p0", "title": "Write valuable file then break git add",
					"payload": M{"cmd": `echo "precious-uncommitted-work" > valuable.txt && gitdir=$(git rev-parse --git-dir) && touch "$gitdir/index.lock"`},
					"status":  "pending",
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "turn.settle":
				settleRes, _ = params["result"].(map[string]any)
				return M{"ok": true}, nil
			case "task.complete":
				completeCalled = true
				return M{"ok": true}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})

		r := &Runner{
			Cfg: Config{
				Socket:               ms.sock,
				GoalID:               "g-p0",
				Owner:                "b-p0",
				Adapter:              "cmd",
				Repo:                 repo,
				PreserveBranchPrefix: "loopd-work/",
				ArtifactDir:          artDir,
				LeaseTTLMs:           60000,
				Once:                 true,
			},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run returned unexpected error: %v", err)
		}

		if completeCalled {
			t.Fatalf("P0-01 VIOLATION: task.complete was called after worktree preservation failed!")
		}
		if failCall == nil || failCall["failure_class"] != "fatal" || failCall["auto_requeue"] != false {
			t.Fatalf("expected fatal task.fail without auto_requeue, got %#v", failCall)
		}
		recPath, _ := settleRes["recoverable_worktree"].(string)
		if recPath == "" {
			t.Fatalf("expected recoverable_worktree in turn.settle result, got %#v", settleRes)
		}
		t.Cleanup(func() {
			// Clean up index.lock and preserved recovery worktree after assertions finish.
			if gd, err := exec.Command("git", "-C", recPath, "rev-parse", "--git-dir").Output(); err == nil {
				_ = os.Remove(filepath.Join(strings.TrimSpace(string(gd)), "index.lock"))
			}
			_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", recPath).Run()
			_ = os.RemoveAll(filepath.Dir(recPath))
		})

		gotData, err := os.ReadFile(filepath.Join(recPath, "valuable.txt"))
		if err != nil {
			t.Fatalf("P0-01 VIOLATION: recoverable worktree or valuable.txt was deleted! err=%v", err)
		}
		if strings.TrimSpace(string(gotData)) != "precious-uncommitted-work" {
			t.Fatalf("unexpected valuable.txt content: %q", string(gotData))
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(recPath), keepRecoverySentinel)); err != nil {
			t.Fatalf("expected KEEP_RECOVERY sentinel alongside kept worktree: %v", err)
		}
		// Ensure startup orphan sweep respects KEEP_RECOVERY even if PID were dead.
		swept, err := SweepOrphanWorktrees(context.Background(), repo, filepath.Dir(filepath.Dir(recPath)), nil)
		if err != nil || swept != 0 {
			t.Fatalf("SweepOrphanWorktrees must not remove KEEP_RECOVERY worktree: swept=%d err=%v", swept, err)
		}
		if _, err := os.Stat(filepath.Join(recPath, "valuable.txt")); err != nil {
			t.Fatalf("KEEP_RECOVERY worktree vanished after sweep: %v", err)
		}
	})

	t.Run("unwritable artifact dir prevents publishing unverified artifact URIs and keeps worktree", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		// Create a regular file where ArtifactDir expects a directory so os.MkdirAll fails deterministically.
		blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blockingFile, []byte("block"), 0o644); err != nil {
			t.Fatal(err)
		}

		var settleRes M
		completeCalled := false
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-artfail", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-af", "goal_id": "g-artfail", "title": "Write", "payload": M{"cmd": "echo hi > a.txt"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "turn.settle":
				settleRes, _ = params["result"].(map[string]any)
				return M{"ok": true}, nil
			case "task.complete":
				completeCalled = true
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})

		r := &Runner{
			Cfg: Config{
				Socket:               ms.sock,
				GoalID:               "g-artfail",
				Owner:                "b-af",
				Adapter:              "cmd",
				Repo:                 repo,
				PreserveBranchPrefix: "loopd-work/",
				ArtifactDir:          blockingFile,
				LeaseTTLMs:           60000,
				Once:                 true,
			},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if completeCalled {
			t.Fatalf("task.complete must not be called when artifact bundle write fails")
		}
		if refs, has := settleRes["artifact_refs"]; has && len(refs.([]any)) > 0 {
			t.Fatalf("P1-04 VIOLATION: published unconfirmed artifact_refs=%v despite write error", refs)
		}
		recPath, _ := settleRes["recoverable_worktree"].(string)
		if recPath == "" {
			t.Fatalf("expected recoverable_worktree kept on preserve failure, got %#v", settleRes)
		}
		t.Cleanup(func() {
			_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", recPath).Run()
			_ = os.RemoveAll(filepath.Dir(recPath))
		})
		if _, err := os.Stat(recPath); err != nil {
			t.Fatalf("worktree %s should remain on disk after bundle write failure: %v", recPath, err)
		}
	})
}

// P1-02 + P2-09 + P2-10: Immediate heartbeat from lease acquire, heartbeat active through post-exec RPCs,
// no shared branch mutation after lease loss, and Git CAS create-only protection.
func TestP102LeaseHeartbeatPostLeaseLossAndGitCAS(t *testing.T) {
	t.Run("P2-09 first renew fires when pre-exec RPCs exceed half TTL", func(t *testing.T) {
		var renews atomic.Int32
		completeCalled := false
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-p209", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-p209", "goal_id": "g-p209", "title": "Slow setup", "payload": M{"cmd": "sleep 0.12; echo ok"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "task.claim":
				// Consume > 50% of 220ms TTL before turn.begin/adapter even starts!
				time.Sleep(130 * time.Millisecond)
				return M{"task": M{"id": "t-p209", "status": "claimed"}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "lease.renew":
				renews.Add(1)
				return M{"lease": M{"fencing_token": 1}}, nil
			case "task.complete":
				completeCalled = true
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-p209", Owner: "w1", Adapter: "cmd", LeaseTTLMs: 220, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if renews.Load() < 1 || !completeCalled {
			t.Fatalf("expected immediate heartbeat renew during slow setup and completion, renews=%d completed=%t", renews.Load(), completeCalled)
		}
	})

	t.Run("P1-02 heartbeat stays alive during slow post-execution RPCs", func(t *testing.T) {
		var renewsDuringPost atomic.Int32
		var inPost atomic.Bool
		completeCalled := false
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-post", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-post", "goal_id": "g-post", "title": "Fast cmd slow settle", "payload": M{"cmd": "echo fast"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "turn.record_event":
				inPost.Store(true)
				time.Sleep(240 * time.Millisecond)
				inPost.Store(false)
				return M{"event": M{"seq": 1}}, nil
			case "lease.renew":
				if inPost.Load() {
					renewsDuringPost.Add(1)
				}
				return M{"lease": M{"fencing_token": 1}}, nil
			case "task.complete":
				completeCalled = true
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-post", Owner: "w1", Adapter: "cmd", LeaseTTLMs: 160, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if renewsDuringPost.Load() < 1 || !completeCalled {
			t.Fatalf("expected heartbeat renewals during slow post-exec RPCs, renewsDuringPost=%d completed=%t", renewsDuringPost.Load(), completeCalled)
		}
	})

	t.Run("P1-02 lease loss forbids mutating shared loopd-work branch and uses isolated recovery ref", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		// Pre-create shared branch at baseSHA to confirm stale worker NEVER moves it.
		sharedBranch := "loopd-work/t-ll-a1"
		runGitOut(t, repo, "branch", sharedBranch, baseSHA)

		var settleParams M
		completeCalled := false
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-ll", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-ll", "goal_id": "g-ll", "title": "Edit then lose lease",
					"payload": M{"cmd": "echo stale-work > stale.txt && sleep 0.35"},
					"status":  "pending",
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 2}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "lease.renew":
				return nil, &RPCError{Code: "LEASE_EXPIRED", Message: "superseded"}
			case "turn.settle":
				settleParams = params
				return M{"late_outcome_recorded": true}, nil
			case "task.complete":
				completeCalled = true
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})

		r := &Runner{
			Cfg: Config{
				Socket:               ms.sock,
				GoalID:               "g-ll",
				Owner:                "stale-w",
				Adapter:              "cmd",
				Repo:                 repo,
				PreserveBranchPrefix: "loopd-work/",
				LeaseTTLMs:           160,
				Once:                 true,
				KillGrace:            80 * time.Millisecond,
			},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if completeCalled {
			t.Fatalf("task.complete must not be called after lease loss")
		}
		if gotSHA := runGitOut(t, repo, "rev-parse", "refs/heads/"+sharedBranch); gotSHA != baseSHA {
			t.Fatalf("P1-02 VIOLATION: shared branch %s moved from %s to %s after lease loss!", sharedBranch, baseSHA, gotSHA)
		}
		if settleParams == nil || settleParams["late_outcome"] != true {
			t.Fatalf("expected late_outcome settle, got %#v", settleParams)
		}
		resObj, _ := settleParams["result"].(map[string]any)
		recRef, _ := resObj["recovery_ref"].(string)
		if !strings.HasPrefix(recRef, "refs/loopd-recovery/t-ll-") {
			t.Fatalf("expected isolated recovery_ref for uncommitted work, got %#v", resObj)
		}
		if got := runGitOut(t, repo, "show", recRef+":stale.txt"); got != "stale-work" {
			t.Fatalf("recovery ref content = %q, want stale-work", got)
		}
	})

	t.Run("P2-10 Git CAS preserves existing branch with different SHA and creates turn-scoped branch", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		// Create a pre-existing branch loopd-work/t-cas-a1 pointing to a distinct commit.
		runGitOut(t, repo, "checkout", "-b", "loopd-work/t-cas-a1")
		if err := os.WriteFile(filepath.Join(repo, "earlier.txt"), []byte("earlier\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGitOut(t, repo, "add", "earlier.txt")
		runGitOut(t, repo, "commit", "-m", "earlier attempt")
		existingSHA := runGitOut(t, repo, "rev-parse", "HEAD")
		runGitOut(t, repo, "checkout", "-")

		var settleRes M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-cas", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-cas", "goal_id": "g-cas", "title": "CAS branch", "payload": M{"cmd": "echo newer > newer.txt"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "task.claim":
				return M{"task": M{"id": "t-cas", "status": "claimed", "attempt_count": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "turn.settle":
				settleRes, _ = params["result"].(map[string]any)
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})

		r := &Runner{
			Cfg: Config{
				Socket:               ms.sock,
				GoalID:               "g-cas",
				Owner:                "b-cas",
				Adapter:              "cmd",
				Repo:                 repo,
				PreserveBranchPrefix: "loopd-work/",
				LeaseTTLMs:           60000,
				Once:                 true,
			},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if got := runGitOut(t, repo, "rev-parse", "refs/heads/loopd-work/t-cas-a1"); got != existingSHA {
			t.Fatalf("P2-10 VIOLATION: pre-existing branch overwritten! got %s want %s", got, existingSHA)
		}
		newBranch, _ := settleRes["branch"].(string)
		if !strings.HasPrefix(newBranch, "loopd-work/t-cas-a1-turn_") {
			t.Fatalf("expected turn-scoped CAS branch, got %q", newBranch)
		}
		if got := runGitOut(t, repo, "show", newBranch+":newer.txt"); got != "newer" {
			t.Fatalf("new CAS branch missing newer.txt: %q", got)
		}
	})
}

// P1-03: Reviewer MUST NOT silently fall back to HEAD when SubjectSHA is missing or mismatched.
func TestP103ReviewerNoSilentHeadFallback(t *testing.T) {
	t.Run("missing subject_sha in local repo fails retryably and never runs adapter or verify.record_result", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		missingSHA := strings.Repeat("d", 40)
		ranMarker := filepath.Join(t.TempDir(), "ran.txt")

		verifyCalled := false
		var failCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-miss", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-miss", "goal_id": "g-miss", "title": "Review missing SHA", "status": "pending",
					"payload": M{
						"gate_id":     "gate-1",
						"subject_sha": missingSHA,
						"cmd":         fmt.Sprintf(`echo ran > %q; echo '{"passed":true,"summary":"bad","issues":[]}'`, ranMarker),
					},
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "verify.record_result":
				verifyCalled = true
				return M{"ok": true}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})

		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-miss", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if _, err := os.Stat(ranMarker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("P1-03 VIOLATION: reviewer adapter ran despite missing subject_sha!")
		}
		if verifyCalled {
			t.Fatalf("P1-03 VIOLATION: verify.record_result called despite missing subject_sha!")
		}
		if failCall == nil || failCall["failure_class"] != "retryable" || failCall["auto_requeue"] != true {
			t.Fatalf("expected retryable task.fail with auto_requeue=true, got %#v", failCall)
		}
	})

	t.Run("no-worktree reviewer rejects HEAD mismatch with subject_sha", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		runGitOut(t, repo, "checkout", "-b", "other")
		if err := os.WriteFile(filepath.Join(repo, "x.txt"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGitOut(t, repo, "add", "x.txt")
		runGitOut(t, repo, "commit", "-m", "other commit")
		otherSHA := runGitOut(t, repo, "rev-parse", "HEAD")
		runGitOut(t, repo, "checkout", "-")

		verifyCalled := false
		var failCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-nw", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-nw", "goal_id": "g-nw", "title": "No worktree mismatch", "status": "pending",
					"payload": M{"gate_id": "gate-1", "subject_sha": otherSHA, "cmd": `echo '{"passed":true}'`},
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "verify.record_result":
				verifyCalled = true
				return M{"ok": true}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-nw", Owner: "rev-nw", Adapter: "cmd", Mode: "reviewer", Repo: repo, NoWorktree: true, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if verifyCalled || failCall == nil || failCall["failure_class"] != "retryable" {
			t.Fatalf("expected retryable failure without verify.record_result, verifyCalled=%t failCall=%#v", verifyCalled, failCall)
		}
	})

	t.Run("reviewer pre-submit HEAD check rejects tampered HEAD before verify.record_result", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		verifyCalled := false
		var failCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-tamp", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-tamp", "goal_id": "g-tamp", "title": "Tamper HEAD", "status": "pending",
					"payload": M{
						"gate_id":     "gate-1",
						"subject_sha": baseSHA,
						"cmd":         `git -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit --allow-empty -m tamper >/dev/null && echo '{"passed":true,"summary":"tampered","issues":[]}'`,
					},
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "verify.record_result":
				verifyCalled = true
				return M{"ok": true}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-tamp", Owner: "rev-tamp", Adapter: "cmd", Mode: "reviewer", Repo: repo, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if verifyCalled || failCall == nil {
			t.Fatalf("expected tampered HEAD to block verify.record_result, verifyCalled=%t failCall=%#v", verifyCalled, failCall)
		}
	})
}

// P1-04: Reviewer end-to-end SHA-256 verification and no fallback to reviewer's own artifacts.
func TestP104ReviewerArtifactSHA256Verification(t *testing.T) {
	makeBundle := func(t *testing.T, artDir, sub, subjectSHA, diffContent string) (string, []string) {
		t.Helper()
		bdir := filepath.Join(artDir, sub)
		if err := os.MkdirAll(bdir, 0o755); err != nil {
			t.Fatal(err)
		}
		diffBytes := []byte(diffContent)
		if err := os.WriteFile(filepath.Join(bdir, "diff.patch"), diffBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		diffHex := sha256HexBytes(diffBytes)
		mBytes, _ := json.MarshalIndent(EvidenceManifest{
			TaskID:     "t-build",
			TurnID:     "turn_1",
			SubjectSHA: subjectSHA,
			SHA256:     map[string]string{"diff.patch": diffHex},
		}, "", "  ")
		if err := os.WriteFile(filepath.Join(bdir, "manifest.json"), mBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		mHex := sha256HexBytes(mBytes)
		return bdir, []string{
			"artifact://sha256/" + mHex + "/manifest.json",
			"artifact://sha256/" + diffHex + "/diff.patch",
		}
	}

	t.Run("missing artifact file fails review", func(t *testing.T) {
		_, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		missingURI := "artifact://sha256/" + strings.Repeat("e", 64) + "/diff.patch"
		if err := VerifyReviewArtifacts(ReviewContext{SubjectSHA: baseSHA, ArtifactRefs: []string{missingURI}}, artDir); err == nil {
			t.Fatalf("expected error for missing artifact file")
		}
	})

	t.Run("corrupted diff.patch digest fails review", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		bdir, refs := makeBundle(t, artDir, "b1", baseSHA, "+good\n")
		if err := os.WriteFile(filepath.Join(bdir, "diff.patch"), []byte("+tampered\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		verifyCalled := false
		var failCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-corrupt", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-corrupt", "goal_id": "g-corrupt", "title": "Review corrupted", "status": "pending",
					"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "artifact_refs": refs, "cmd": `echo '{"passed":true}'`},
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "verify.record_result":
				verifyCalled = true
				return M{"ok": true}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-corrupt", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, ArtifactDir: artDir, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if verifyCalled || failCall == nil || !strings.Contains(fmt.Sprint(failCall["error"]), "artifact_verification_failed") {
			t.Fatalf("expected artifact_verification_failed without verify.record_result, verifyCalled=%t failCall=%#v", verifyCalled, failCall)
		}
	})

	t.Run("manifest subject_sha mismatch fails review", func(t *testing.T) {
		_, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		_, refs := makeBundle(t, artDir, "b2", strings.Repeat("1", 40), "+ok\n")
		err := VerifyReviewArtifacts(ReviewContext{SubjectSHA: baseSHA, ArtifactRefs: refs}, artDir)
		if err == nil || !strings.Contains(err.Error(), "subject_sha mismatch") {
			t.Fatalf("expected subject_sha mismatch error, got %v", err)
		}
	})

	t.Run("empty target artifact_refs never falls back to reviewer own artifacts", func(t *testing.T) {
		repo, baseSHA := initTestGitRepo(t)
		artDir := t.TempDir()
		var verifyCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-nofb", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{
					"id": "t-nofb", "goal_id": "g-nofb", "title": "Review without target artifacts", "status": "pending",
					"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "cmd": `echo '{"passed":true,"summary":"ok","issues":[]}'`},
				}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "verify.record_result":
				verifyCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-nofb", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, ArtifactDir: artDir, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if verifyCall == nil {
			t.Fatalf("expected verify.record_result")
		}
		if _, hasArts := verifyCall["artifact_refs"]; hasArts {
			t.Fatalf("P1-04 VIOLATION: verify.record_result fell back to reviewer's own artifacts: %#v", verifyCall["artifact_refs"])
		}
	})
}

// P1-05: Empty/truncated/unparseable exit-0 reviewer stdout or non-zero exit with partial JSON MUST NOT pass.
func TestP105ReviewerNoExit0Fallback(t *testing.T) {
	cases := []struct {
		name string
		cmd  string
	}{
		{"empty_stdout_exit_0", `true`},
		{"plain_text_exit_0", `echo "looks good to me"`},
		{"truncated_json_exit_0", `printf '{"passed":true,"summary":"cut'`},
		{"nonzero_exit_with_json", `echo '{"passed":true,"summary":"crashed","issues":[]}'; exit 1`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo, baseSHA := initTestGitRepo(t)
			verifyCalled := false
			completeCalled := false
			var failCall M
			ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
				switch method {
				case "goal.get":
					return M{"goal": M{"id": "g-p105", "status": "active"}}, nil
				case "task.list":
					return M{"tasks": []M{{
						"id": "t-p105", "goal_id": "g-p105", "title": tc.name, "status": "pending",
						"payload": M{"gate_id": "gate-1", "subject_sha": baseSHA, "cmd": tc.cmd},
					}}}, nil
				case "lease.acquire":
					return M{"lease": M{"fencing_token": 1}}, nil
				case "turn.begin":
					return M{"turn": M{"id": params["id"]}}, nil
				case "verify.record_result":
					verifyCalled = true
					return M{"ok": true}, nil
				case "task.complete":
					completeCalled = true
					return M{"ok": true}, nil
				case "task.fail":
					failCall = params
					return M{"ok": true}, nil
				default:
					return M{"ok": true}, nil
				}
			})
			r := &Runner{
				Cfg:    Config{Socket: ms.sock, GoalID: "g-p105", Owner: "rev-1", Adapter: "cmd", Mode: "reviewer", Repo: repo, LeaseTTLMs: 60000, Once: true},
				Client: &Client{Socket: ms.sock},
			}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run error: %v", err)
			}
			if verifyCalled || completeCalled {
				t.Fatalf("P1-05 VIOLATION (%s): verifyCalled=%t completeCalled=%t", tc.name, verifyCalled, completeCalled)
			}
			if failCall == nil {
				t.Fatalf("expected task.fail for %s", tc.name)
			}
		})
	}
}

// P1-06: Mid-flight RPC transport drop reconciliation and deterministic rejection cleanup.
func TestP106MidFlightRPCReconciliationAndCleanup(t *testing.T) {
	t.Run("transport EOF on budget.admit, turn.begin, budget.spend, turn.settle reconciles cleanly", func(t *testing.T) {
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
		admitEffs := []string{}
		spendEffs := []string{}
		settleEffs := []string{}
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
						ID     string         `json:"id"`
						Method string         `json:"method"`
						Params map[string]any `json:"params"`
					}
					if json.Unmarshal(line, &req) != nil {
						return
					}
					mu.Lock()
					seen[req.Method]++
					cnt := seen[req.Method]
					switch req.Method {
					case "budget.admit":
						admitEffs = append(admitEffs, fmt.Sprint(req.Params["effect_id"]))
						if cnt == 1 {
							// Simulate commit-then-ACK-drop!
							mu.Unlock()
							return
						}
					case "turn.begin":
						if cnt == 1 {
							// Simulate commit-then-ACK-drop!
							mu.Unlock()
							return
						}
						// Second attempt returns CONFLICT because turn already exists!
						mu.Unlock()
						b, _ := json.Marshal(M{"id": req.ID, "ok": false, "error": M{"code": "CONFLICT", "message": "Turn already exists"}})
						_, _ = conn.Write(append(b, '\n'))
						return
					case "budget.spend":
						spendEffs = append(spendEffs, fmt.Sprint(req.Params["effect_id"]))
						if cnt == 1 {
							mu.Unlock()
							return
						}
					case "turn.settle":
						settleEffs = append(settleEffs, fmt.Sprint(req.Params["effect_id"]))
						if cnt == 1 {
							mu.Unlock()
							return
						}
					case "task.complete":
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
					case "task.claim":
						res = M{"task": M{"id": "t-rec", "status": "claimed"}}
					case "budget.admit":
						res = M{"admitted": true, "replayed": true}
					case "turn.ledger":
						res = M{"events": []M{{"seq": 1, "kind": "turn.began"}}}
					}
					b, _ := json.Marshal(M{"id": req.ID, "ok": true, "result": res})
					_, _ = conn.Write(append(b, '\n'))
				}(c)
			}
		}()

		r := &Runner{
			Cfg:    Config{Socket: sock, GoalID: "g-rec", Owner: "w-rec", Adapter: "cmd", ReserveUnits: 5, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("expected clean reconciliation across dropped ACKs, got %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if !completed {
			t.Fatalf("expected task.complete after reconciliation")
		}
		if len(admitEffs) != 2 || admitEffs[0] != admitEffs[1] {
			t.Fatalf("expected identical effect_id on budget.admit replay, got %v", admitEffs)
		}
		if len(spendEffs) != 2 || spendEffs[0] != spendEffs[1] {
			t.Fatalf("expected identical effect_id on budget.spend replay, got %v", spendEffs)
		}
		if len(settleEffs) != 2 || settleEffs[0] != settleEffs[1] {
			t.Fatalf("expected identical effect_id on turn.settle replay, got %v", settleEffs)
		}
	})

	t.Run("deterministic budget.spend RPC error settles turn failed, fails task, and releases lease", func(t *testing.T) {
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-sp", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-sp", "goal_id": "g-sp", "title": "Spend reject", "payload": M{"cmd": "echo ok"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "budget.admit":
				return M{"admitted": true}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "budget.spend":
				return nil, &RPCError{Code: "BUDGET_EXCEEDED", Message: "hard cap hit"}
			default:
				return M{"ok": true}, nil
			}
		})
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-sp", Owner: "w-sp", Adapter: "cmd", ReserveUnits: 5, LeaseTTLMs: 60000, Once: true},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		methods := strings.Join(methodNames(ms.Calls()), ",")
		if strings.Contains(methods, "task.complete") {
			t.Fatalf("task.complete must not run after budget.spend error: %s", methods)
		}
		if !strings.Contains(methods, "turn.settle") || !strings.Contains(methods, "task.fail") || !strings.Contains(methods, "lease.release") {
			t.Fatalf("expected clean settlement + fail + release after budget.spend rejection, got %s", methods)
		}
	})
}

// P1-07 + P2-11 + P2-12: Task timeout, targeted dead-PID orphan worktree sweep, and streaming diff.
func TestP107TaskTimeoutOrphanSweepAndStreamingDiff(t *testing.T) {
	t.Run("P2-11 independent TaskTimeout kills hanging task and marks retryable", func(t *testing.T) {
		var failCall M
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-to", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-to", "goal_id": "g-to", "title": "Hang", "payload": M{"cmd": "sleep 30"}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 1}}, nil
			case "turn.begin":
				return M{"turn": M{"id": params["id"]}}, nil
			case "task.fail":
				failCall = params
				return M{"ok": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		start := time.Now()
		r := &Runner{
			Cfg: Config{
				Socket:      ms.sock,
				GoalID:      "g-to",
				Owner:       "w-to",
				Adapter:     "cmd",
				LeaseTTLMs:  60000,
				TaskTimeout: 120 * time.Millisecond,
				KillGrace:   80 * time.Millisecond,
				Once:        true,
			},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("TaskTimeout took too long: %v", elapsed)
		}
		if failCall == nil || failCall["failure_class"] != "retryable" || failCall["error"] != "transient_host_error" {
			t.Fatalf("expected retryable transient_host_error on TaskTimeout, got %#v", failCall)
		}
	})

	t.Run("P1-07 SweepOrphanWorktrees sweeps only confirmed dead-PID non-recovery worktrees", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		tempRoot := t.TempDir()

		// Spawn and wait for a real short-lived process to get a guaranteed dead PID.
		deadCmd := exec.Command("true")
		if err := deadCmd.Run(); err != nil {
			t.Fatal(err)
		}
		deadPID := deadCmd.Process.Pid

		createWT := func(pid int, keep bool) string {
			base, err := os.MkdirTemp(tempRoot, "loop-runner-wt-*")
			if err != nil {
				t.Fatal(err)
			}
			wt := filepath.Join(base, "wt")
			runGitOut(t, repo, "worktree", "add", "--detach", wt, "HEAD")
			meta := worktreeMeta{PID: pid, Repo: canonicalPath(repo), Worktree: wt, BaseDir: base, TaskID: "t", TurnID: "u"}
			b, _ := json.Marshal(meta)
			if err := os.WriteFile(filepath.Join(base, "meta.json"), b, 0o644); err != nil {
				t.Fatal(err)
			}
			if keep {
				if err := os.WriteFile(filepath.Join(base, keepRecoverySentinel), []byte("keep\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			return base
		}

		deadBase := createWT(deadPID, false)
		liveBase := createWT(os.Getpid(), false)
		keepBase := createWT(deadPID, true)
		t.Cleanup(func() {
			for _, b := range []string{liveBase, keepBase} {
				_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", filepath.Join(b, "wt")).Run()
				_ = os.RemoveAll(b)
			}
		})

		swept, err := SweepOrphanWorktrees(context.Background(), repo, tempRoot, nil)
		if err != nil {
			t.Fatalf("SweepOrphanWorktrees error: %v", err)
		}
		if swept != 1 {
			t.Fatalf("expected swept=1, got %d", swept)
		}
		if _, err := os.Stat(deadBase); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dead-PID orphan worktree %s was not removed", deadBase)
		}
		if _, err := os.Stat(liveBase); err != nil {
			t.Fatalf("live-PID worktree %s was wrongly removed", liveBase)
		}
		if _, err := os.Stat(keepBase); err != nil {
			t.Fatalf("KEEP_RECOVERY worktree %s was wrongly removed", keepBase)
		}
	})

	t.Run("P2-12 streaming git diff hashes large diff directly to disk", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		artDir := t.TempDir()
		ws, err := prepareWorkSession(context.Background(), nil, WorkSessionOpts{Repo: repo, TaskID: "t-big", TurnID: "turn_big"})
		if err != nil {
			t.Fatal(err)
		}
		big := strings.Repeat("0123456789abcdef\n", 150000) // ~2.5 MiB
		if err := os.WriteFile(filepath.Join(ws.Dir, "big.txt"), []byte(big), 0o644); err != nil {
			t.Fatal(err)
		}
		ev, err := preserveWorktreeAndBundle(context.Background(), ws, nil, PreserveOpts{
			PreservePrefix: "loopd-work/",
			ArtifactDir:    artDir,
			TaskID:         "t-big",
			TurnID:         "turn_big",
			Attempt:        1,
			CreateBranch:   true,
		}, Outcome{Status: "completed", ExitCode: 0})
		if err != nil || !ev.PreserveConfirmed {
			t.Fatalf("preserve failed: err=%v ev=%+v", err, ev)
		}
		ws.AllowCleanup()
		_ = ws.Cleanup()

		if ev.DiffBytes < 2*1024*1024 {
			t.Fatalf("expected streaming diff > 2 MiB, got %d", ev.DiffBytes)
		}
		diskHex, err := sha256HexFile(filepath.Join(ev.BundleDir, "diff.patch"))
		if err != nil {
			t.Fatal(err)
		}
		wantURI := "artifact://sha256/" + diskHex + "/diff.patch"
		if len(ev.ArtifactRefs) < 2 || ev.ArtifactRefs[1] != wantURI {
			t.Fatalf("streaming diff SHA mismatch: got %v want %s", ev.ArtifactRefs, wantURI)
		}
	})
}

// P1-08 + P2/P3 fixes: shared workdir guard, reviewer default role, normalized probe action_key,
// --once with workers > 1, fatal_host_error regex precision, and boardPost transport retry.
func TestP108AndP2P3Fixes(t *testing.T) {
	t.Run("P1-08 refuses multi-worker without worktree isolation unless --allow-shared-workdir", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		if err := (&Runner{Cfg: Config{GoalID: "g1", Workers: 2}}).Run(context.Background()); err == nil {
			t.Fatalf("expected error for Workers=2 with empty Repo")
		}
		if err := (&Runner{Cfg: Config{GoalID: "g1", Workers: 2, Repo: repo, NoWorktree: true}}).Run(context.Background()); err == nil {
			t.Fatalf("expected error for Workers=2 with NoWorktree=true")
		}
		if err := validateConfig(Config{GoalID: "g1", Workers: 2, Repo: repo}); err != nil {
			t.Fatalf("expected Workers=2 with isolated Repo to pass: %v", err)
		}
		if err := validateConfig(Config{GoalID: "g1", Workers: 2, AllowSharedWorkdir: true}); err != nil {
			t.Fatalf("expected Workers=2 with AllowSharedWorkdir=true to pass: %v", err)
		}
	})

	t.Run("P3-19 reviewer mode board default role is reviewer and builder mode default role is worker", func(t *testing.T) {
		for _, tc := range []struct {
			mode     string
			wantRole string
		}{
			{"reviewer", "reviewer"},
			{"builder", "worker"},
		} {
			var gotRole string
			ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
				switch method {
				case "board.register":
					gotRole = fmt.Sprint(params["role"])
					return M{"member": M{"role": gotRole}}, nil
				case "goal.get":
					return M{"goal": M{"id": "g-r", "status": "completed"}}, nil
				default:
					return M{"ok": true}, nil
				}
			})
			r := &Runner{
				Cfg:    Config{Socket: ms.sock, GoalID: "g-r", Owner: "a1", Mode: tc.mode, Board: true},
				Client: &Client{Socket: ms.sock},
			}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run (%s) failed: %v", tc.mode, err)
			}
			if gotRole != tc.wantRole {
				t.Fatalf("mode=%s registered role=%q, want %q", tc.mode, gotRole, tc.wantRole)
			}
		}
	})

	t.Run("P3-18 progress probe normalizes random worktree path in action_key", func(t *testing.T) {
		wt1 := "/tmp/loop-runner-wt-11111/wt"
		wt2 := "/tmp/loop-runner-wt-99999/wt"
		argv1 := []string{"codex", "exec", "--sandbox", "workspace-write", "-C", wt1, "--json", "--ephemeral", "-"}
		argv2 := []string{"codex", "exec", "--sandbox", "workspace-write", "-C", wt2, "--json", "--ephemeral", "-"}
		p1 := buildProgressProbe("codex", argv1, "fix bug", Outcome{Status: "completed", ExitCode: 0}, EvidenceResult{BaseSHA: "abc123", WorktreeDir: wt1})
		p2 := buildProgressProbe("codex", argv2, "fix bug", Outcome{Status: "completed", ExitCode: 0}, EvidenceResult{BaseSHA: "abc123", WorktreeDir: wt2})
		p3 := buildProgressProbe("codex", argv2, "fix bug", Outcome{Status: "completed", ExitCode: 0}, EvidenceResult{BaseSHA: "def456", WorktreeDir: wt2})
		if p1["action_key"] != p2["action_key"] {
			t.Fatalf("expected identical action_key across different random worktrees on same BaseSHA: %v != %v", p1["action_key"], p2["action_key"])
		}
		if p1["action_key"] == p3["action_key"] {
			t.Fatalf("expected distinct action_key for different BaseSHA")
		}
	})

	t.Run("P2-14 --once with workers > 1 exits promptly when all tasks conflict without entering watch", func(t *testing.T) {
		repo, _ := initTestGitRepo(t)
		var watchCalled atomic.Bool
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g-once", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{
					{"id": "t1", "goal_id": "g-once", "title": "Busy 1", "payload": M{"cmd": "echo 1"}, "status": "pending"},
					{"id": "t2", "goal_id": "g-once", "title": "Busy 2", "payload": M{"cmd": "echo 2"}, "status": "pending"},
				}}, nil
			case "lease.acquire":
				return nil, &RPCError{Code: "CONFLICT", Message: "taken"}
			case "turn.watch":
				watchCalled.Store(true)
				time.Sleep(5 * time.Second)
				return M{"timed_out": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		start := time.Now()
		r := &Runner{
			Cfg:    Config{Socket: ms.sock, GoalID: "g-once", Owner: "w", Adapter: "cmd", Repo: repo, Workers: 3, Once: true, WatchTimeoutMs: 5000},
			Client: &Client{Socket: ms.sock},
		}
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if watchCalled.Load() || time.Since(start) > 2*time.Second {
			t.Fatalf("P2-14 VIOLATION: --once with workers=3 entered watch or hung (watchCalled=%t elapsed=%v)", watchCalled.Load(), time.Since(start))
		}
	})

	t.Run("P2-15 ordinary stdout containing 401 does not override real 429 rate limit", func(t *testing.T) {
		o := ClassifyOutcome(ProcResult{
			ExitCode: 1,
			Stdout:   "Processed 401 records across 503 files before rate limit\n",
			Stderr:   "HTTP 429 Too Many Requests\nRetry-After: 12\n",
		})
		if o.Status != "failed" || o.FailureClass != "retryable" || o.Reason != "rate_limited" || o.RetryAfterS != 12 {
			t.Fatalf("P2-15 VIOLATION: got %+v, want retryable rate_limited (12s)", o)
		}
		oNotFound := ClassifyOutcome(ProcResult{ExitCode: -1, Err: &exec.Error{Name: "missing-bin", Err: exec.ErrNotFound}})
		if oNotFound.Status != "failed" || oNotFound.FailureClass != "fatal" || oNotFound.Reason != "fatal_host_error" {
			t.Fatalf("expected fatal_host_error for exec.ErrNotFound, got %+v", oNotFound)
		}
	})

	t.Run("P2-16 boardPost retries transport error with identical effect_id", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "lr-bp-*")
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
		var effIDs []string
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
						ID     string         `json:"id"`
						Params map[string]any `json:"params"`
					}
					if json.Unmarshal(line, &req) != nil {
						return
					}
					mu.Lock()
					effIDs = append(effIDs, fmt.Sprint(req.Params["effect_id"]))
					attempt := len(effIDs)
					mu.Unlock()
					if attempt == 1 {
						return // drop first reply
					}
					b, _ := json.Marshal(M{"id": req.ID, "ok": true, "result": M{"message": M{"seq": 1}}})
					_, _ = conn.Write(append(b, '\n'))
				}(c)
			}
		}()

		r := &Runner{Cfg: Config{Socket: sock, GoalID: "g1", Owner: "w1"}, Client: &Client{Socket: sock}}
		if err := r.boardPost("done", "eff-retry-1", "hello", "", nil); err != nil {
			t.Fatalf("expected boardPost retry to succeed, got %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(effIDs) != 2 || effIDs[0] != "eff-retry-1" || effIDs[1] != "eff-retry-1" {
			t.Fatalf("expected 2 identical effect_ids, got %v", effIDs)
		}
	})
}
