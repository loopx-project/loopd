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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type rpcRecord struct {
	Method string
	Params map[string]any
}

type mockServer struct {
	sock    string
	ln      net.Listener
	mu      sync.Mutex
	calls   []rpcRecord
	handler func(method string, params map[string]any) (any, *RPCError)
}

func startMockUDS(t *testing.T, handler func(string, map[string]any) (any, *RPCError)) *mockServer {
	t.Helper()
	dir, err := os.MkdirTemp("", "lr-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatalf("listen unix: %v", err)
	}
	ms := &mockServer{sock: sock, ln: ln, handler: handler}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				line, err := bufio.NewReader(c).ReadBytes('\n')
				if err != nil {
					return
				}
				var req struct {
					ID     string         `json:"id"`
					Method string         `json:"method"`
					Params map[string]any `json:"params"`
				}
				if err := json.Unmarshal(line, &req); err != nil {
					return
				}
				ms.mu.Lock()
				ms.calls = append(ms.calls, rpcRecord{Method: req.Method, Params: req.Params})
				ms.mu.Unlock()
				res, rpcErr := ms.handler(req.Method, req.Params)
				var resp map[string]any
				if rpcErr != nil {
					resp = map[string]any{"id": req.ID, "ok": false, "error": map[string]any{"code": rpcErr.Code, "message": rpcErr.Message}}
				} else {
					resp = map[string]any{"id": req.ID, "ok": true, "result": res}
				}
				b, _ := json.Marshal(resp)
				_, _ = c.Write(append(b, '\n'))
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
		_ = os.RemoveAll(dir)
	})
	return ms
}

func (m *mockServer) Calls() []rpcRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]rpcRecord, len(m.calls))
	copy(cp, m.calls)
	return cp
}

func TestHappyPathLifecycle(t *testing.T) {
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		switch method {
		case "goal.get":
			return M{"goal": M{"id": "g1", "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{{"id": "t1", "goal_id": "g1", "title": "Build widget", "payload": M{"prompt": "say hi", "cmd": "cat; echo DONE:$LOOP_TASK_ID"}, "status": "pending"}}}, nil
		case "lease.acquire":
			return M{"lease": M{"resource_key": params["resource_key"], "owner": params["owner"], "fencing_token": 7}}, nil
		case "task.claim":
			return M{"task": M{"id": "t1", "status": "claimed"}}, nil
		case "budget.admit":
			return M{"admitted": true, "requested_units": params["units"]}, nil
		case "turn.begin":
			return M{"turn": M{"id": params["id"], "status": "running"}}, nil
		case "budget.spend", "turn.settle", "task.complete", "lease.release":
			return M{"ok": true}, nil
		default:
			return nil, &RPCError{Code: "METHOD_NOT_FOUND", Message: method}
		}
	})

	r := &Runner{
		Cfg: Config{
			Socket:       ms.sock,
			GoalID:       "g1",
			Owner:        "runner-1",
			Adapter:      "cmd",
			LeaseTTLMs:   60000,
			ReserveUnits: 5,
			Once:         true,
			KillGrace:    200 * time.Millisecond,
		},
		Client: &Client{Socket: ms.sock},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	calls := ms.Calls()
	wantOrder := []string{
		"goal.get", "task.list", "lease.acquire", "task.claim",
		"budget.admit", "turn.begin", "budget.spend", "turn.settle",
		"task.complete", "lease.release",
	}
	if len(calls) != len(wantOrder) {
		t.Fatalf("got %d calls (%v), want %d (%v)", len(calls), methodNames(calls), len(wantOrder), wantOrder)
	}
	for i, m := range wantOrder {
		if calls[i].Method != m {
			t.Fatalf("call[%d] = %q, want %q (all=%v)", i, calls[i].Method, m, methodNames(calls))
		}
	}

	admitP, beginP, spendP, settleP, compP := calls[4].Params, calls[5].Params, calls[6].Params, calls[7].Params, calls[8].Params
	if admitP["reserve"] != true || admitP["units"].(float64) != 5 {
		t.Fatalf("unexpected budget.admit params: %#v", admitP)
	}
	if spendP["reservation_effect_id"] != admitP["effect_id"] {
		t.Fatalf("budget.spend reservation_effect_id=%v != budget.admit effect_id=%v", spendP["reservation_effect_id"], admitP["effect_id"])
	}
	if admitP["turn_id"] != beginP["id"] || spendP["turn_id"] != beginP["id"] || settleP["turn_id"] != beginP["id"] {
		t.Fatalf("turn_id mismatch across admit/begin/spend/settle")
	}
	if settleP["status"] != "completed" || settleP["progress"] != true {
		t.Fatalf("unexpected turn.settle params: %#v", settleP)
	}
	resMap := compP["result"].(map[string]any)
	stdout := resMap["stdout"].(string)
	if !strings.Contains(stdout, "Build widget") || !strings.Contains(stdout, "say hi") || !strings.Contains(stdout, "DONE:t1") {
		t.Fatalf("unexpected stdout in task.complete result: %q", stdout)
	}
}

func TestOrphanGrandchildReaped(t *testing.T) {
	t.Run("abort kills SIGTERM-ignoring child and detached grandchild", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "pids.txt")
		script := fmt.Sprintf(`trap '' TERM; sleep 60 & gpid=$!; printf '%%s %%s\n' "$$" "$gpid" > %q; echo started; sleep 60`, pidFile)

		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		start := time.Now()
		res := RunProcess(ctx, []string{"sh", "-c", script}, ProcOpts{KillGrace: 150 * time.Millisecond})
		elapsed := time.Since(start)
		if !res.Killed {
			t.Fatalf("expected Killed=true, got %+v", res)
		}
		if elapsed > 4*time.Second {
			t.Fatalf("RunProcess took too long (%v), grandchild likely held pipe open", elapsed)
		}
		assertPIDsDead(t, pidFile)
	})

	t.Run("normal exit reaps lingering grandchild holding stdout pipe", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "pids_normal.txt")
		script := fmt.Sprintf(`sleep 60 & gpid=$!; printf '%%s %%s\n' "$$" "$gpid" > %q; echo ok_before_exit; exit 0`, pidFile)

		start := time.Now()
		res := RunProcess(context.Background(), []string{"sh", "-c", script}, ProcOpts{KillGrace: 150 * time.Millisecond})
		elapsed := time.Since(start)
		if res.ExitCode != 0 || res.Err != nil {
			t.Fatalf("expected clean exit 0, got exit=%d err=%v", res.ExitCode, res.Err)
		}
		if !strings.Contains(res.Stdout, "ok_before_exit") {
			t.Fatalf("expected stdout captured, got %q", res.Stdout)
		}
		if elapsed > 4*time.Second {
			t.Fatalf("RunProcess hung waiting on orphan pipe (%v)", elapsed)
		}
		assertPIDsDead(t, pidFile)
	})

	t.Run("bounded output cap keeps tail and sets Truncated", func(t *testing.T) {
		res := RunProcess(context.Background(), []string{"sh", "-c", `head -c 200000 /dev/zero | tr '\0' 'A'; echo TAIL_MARKER`}, ProcOpts{OutputCap: 4096})
		if res.ExitCode != 0 || !res.Truncated {
			t.Fatalf("expected exit=0 Truncated=true, got exit=%d trunc=%v", res.ExitCode, res.Truncated)
		}
		if len(res.Stdout) != 4096 || !strings.HasSuffix(strings.TrimSpace(res.Stdout), "TAIL_MARKER") {
			t.Fatalf("expected tail cap 4096 ending in TAIL_MARKER, got len=%d tail=%q", len(res.Stdout), res.Stdout[max(0, len(res.Stdout)-32):])
		}
	})
}

func assertPIDsDead(t *testing.T, pidFile string) {
	t.Helper()
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read pidFile: %v", err)
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		t.Fatalf("expected child and grandchild PIDs in %q", string(b))
	}
	for _, f := range fields {
		pid, err := strconv.Atoi(f)
		if err != nil || pid <= 0 {
			t.Fatalf("invalid pid %q", f)
		}
		// Give init/subreaper a brief moment if needed, though killGroup already waited for ESRCH.
		var killErr error
		for range 20 {
			killErr = syscall.Kill(pid, 0)
			if errors.Is(killErr, syscall.ESRCH) {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !errors.Is(killErr, syscall.ESRCH) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("PID %d survived cleanup! syscall.Kill(pid,0)=%v", pid, killErr)
		}
	}
}

func TestLeaseLossLateOutcomeNonClobbering(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hangRenew bool
	}{
		{name: "LEASE_EXPIRED_on_renew", hangRenew: false},
		{name: "monotonic_expiry_on_hung_renew", hangRenew: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "pids.txt")
			script := fmt.Sprintf(`sleep 30 & gpid=$!; printf '%%s %%s\n' "$$" "$gpid" > %q; sleep 30`, pidFile)

			ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
				switch method {
				case "goal.get":
					return M{"goal": M{"id": "g1", "status": "active"}}, nil
				case "task.list":
					return M{"tasks": []M{{"id": "t-lease", "goal_id": "g1", "title": "Long work", "payload": M{"cmd": script}, "status": "pending"}}}, nil
				case "lease.acquire":
					return M{"lease": M{"resource_key": params["resource_key"], "owner": params["owner"], "fencing_token": 11}}, nil
				case "task.claim":
					return M{"task": M{"id": "t-lease", "status": "claimed"}}, nil
				case "turn.begin":
					return M{"turn": M{"id": params["id"], "status": "running"}}, nil
				case "lease.renew":
					if tc.hangRenew {
						time.Sleep(3 * time.Second)
					}
					return nil, &RPCError{Code: "LEASE_EXPIRED", Message: "lease expired"}
				case "turn.settle":
					return M{"late_outcome_recorded": true}, nil
				default:
					return M{"ok": true}, nil
				}
			})

			start := time.Now()
			r := &Runner{
				Cfg: Config{
					Socket:     ms.sock,
					GoalID:     "g1",
					Owner:      "runner-stale",
					Adapter:    "cmd",
					LeaseTTLMs: 220,
					Once:       true,
					KillGrace:  100 * time.Millisecond,
				},
				Client: &Client{Socket: ms.sock},
			}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run returned error: %v", err)
			}
			if time.Since(start) > 4*time.Second {
				t.Fatalf("lease loss took too long to abort child: %v", time.Since(start))
			}

			assertPIDsDead(t, pidFile)

			calls := ms.Calls()
			var settled *rpcRecord
			for i := range calls {
				switch calls[i].Method {
				case "turn.settle":
					settled = &calls[i]
				case "task.complete", "task.fail", "task.requeue", "lease.release", "budget.spend":
					t.Fatalf("forbidden clobbering RPC %q called after lease loss (all=%v)", calls[i].Method, methodNames(calls))
				}
			}
			if settled == nil {
				t.Fatalf("expected turn.settle(late_outcome:true), got calls=%v", methodNames(calls))
			}
			if settled.Params["late_outcome"] != true || settled.Params["status"] != "outcome_unknown" || settled.Params["failure_class"] != "outcome_unknown" {
				t.Fatalf("unexpected late_outcome settle payload: %#v", settled.Params)
			}
		})
	}
}

func TestHandoverPath(t *testing.T) {
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		switch method {
		case "goal.get":
			return M{"goal": M{"id": "g1", "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{{"id": "t-ho", "goal_id": "g1", "title": "Huge prompt", "payload": M{"cmd": `echo "Error: maximum context length exceeded" >&2; exit 1`}, "status": "pending"}}}, nil
		case "lease.acquire":
			return M{"lease": M{"resource_key": params["resource_key"], "owner": params["owner"], "fencing_token": 3}}, nil
		case "task.claim", "turn.begin", "turn.settle", "task.requeue", "lease.release":
			return M{"turn": M{"id": params["id"]}}, nil
		default:
			return nil, &RPCError{Code: "METHOD_NOT_FOUND", Message: method}
		}
	})

	r := &Runner{
		Cfg:    Config{Socket: ms.sock, GoalID: "g1", Owner: "runner-ho", Adapter: "cmd", LeaseTTLMs: 60000, Once: true},
		Client: &Client{Socket: ms.sock},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	calls := ms.Calls()
	want := []string{"goal.get", "task.list", "lease.acquire", "task.claim", "turn.begin", "turn.settle", "task.requeue", "lease.release"}
	if strings.Join(methodNames(calls), ",") != strings.Join(want, ",") {
		t.Fatalf("got calls %v, want %v", methodNames(calls), want)
	}
	if calls[5].Params["status"] != "handover" || calls[5].Params["progress"] != true {
		t.Fatalf("unexpected handover settle: %#v", calls[5].Params)
	}
	if calls[6].Params["handover"] != true || calls[6].Params["reason"] != "context_handover" {
		t.Fatalf("unexpected task.requeue: %#v", calls[6].Params)
	}
}

func TestClassifyOutcomeAndRetryAfter(t *testing.T) {
	cases := []struct {
		name      string
		res       ProcResult
		wantSt    string
		wantClass string
		wantRetry int
	}{
		{"exit_0", ProcResult{ExitCode: 0, Stdout: "ok"}, "completed", "", 0},
		{"rate_limit_retry_after", ProcResult{ExitCode: 1, Stderr: "HTTP 429 rate_limit_exceeded\nRetry-After: 42"}, "failed", "retryable", 42},
		{"rate_limit_resets_in", ProcResult{ExitCode: 1, Stderr: "Rate limit hit, resets in 1h2m3s"}, "failed", "retryable", 3723},
		{"resets_in_min_sec", ProcResult{ExitCode: 1, Stdout: `{"error":"resets in 2m 15s"}`}, "failed", "retryable", 135},
		{"503_overloaded", ProcResult{ExitCode: 1, Stderr: "HTTP 503 provider overloaded"}, "failed", "retryable", 0},
		{"jsonrpc_32001", ProcResult{ExitCode: 1, Stdout: `{"code":-32001,"message":"at capacity"}`}, "failed", "retryable", 0},
		{"stream_disconnected", ProcResult{ExitCode: 1, Stderr: "stream_disconnected while reading"}, "failed", "retryable", 0},
		{"deadline_exceeded", ProcResult{ExitCode: -1, Killed: true, Err: context.DeadlineExceeded}, "failed", "retryable", 0},
		{"handover_context_length", ProcResult{ExitCode: 1, Stderr: "maximum context length reached"}, "handover", "retryable", 0},
		{"handover_max_tokens", ProcResult{ExitCode: 1, Stdout: `{"reason":"output_budget_exhausted"}`}, "handover", "retryable", 0},
		{"fatal_401", ProcResult{ExitCode: 1, Stderr: "HTTP 401 invalid_api_key"}, "failed", "fatal", 0},
		{"fatal_429_insufficient_quota", ProcResult{ExitCode: 1, Stderr: "429 insufficient_quota"}, "failed", "fatal", 0},
		{"fatal_usage_limit", ProcResult{ExitCode: 1, Stderr: "usage_limit_exceeded resets in 1h"}, "failed", "fatal", 3600},
		{"fatal_unsupported_model", ProcResult{ExitCode: 1, Stderr: "unsupported_model: foo"}, "failed", "fatal", 0},
		{"fail_closed_unknown", ProcResult{ExitCode: 137, Stderr: "mystery segfault 999"}, "outcome_unknown", "outcome_unknown", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyOutcome(tc.res)
			if got.Status != tc.wantSt || got.FailureClass != tc.wantClass || got.RetryAfterS != tc.wantRetry {
				t.Fatalf("got (%q,%q,retry=%d), want (%q,%q,retry=%d)", got.Status, got.FailureClass, got.RetryAfterS, tc.wantSt, tc.wantClass, tc.wantRetry)
			}
		})
	}

	// Also verify adapter argv wiring for codex and claude.
	codexArgv, prompt, err := BuildAdapterCmd("codex", "/tmp/w", "", Task{Title: "Fix", Payload: M{"prompt": "do it"}})
	if err != nil || strings.Join(codexArgv, " ") != "codex exec --sandbox workspace-write -C /tmp/w --json --ephemeral -" || prompt != "Fix\n\ndo it" {
		t.Fatalf("unexpected codex cmd=%v prompt=%q err=%v", codexArgv, prompt, err)
	}
	t.Setenv("LOOP_CODEX_SANDBOX", "danger-full-access")
	if ov, _, err := BuildAdapterCmd("codex", "/tmp/w", "", Task{Title: "Fix"}); err != nil || strings.Join(ov, " ") != "codex exec --sandbox danger-full-access -C /tmp/w --json --ephemeral -" {
		t.Fatalf("unexpected overridden codex cmd=%v err=%v", ov, err)
	}
	claudeArgv, _, err := BuildAdapterCmd("claude", "/tmp/w", "", Task{Title: "Fix"})
	if err != nil || strings.Join(claudeArgv, " ") != "claude -p --output-format json --no-session-persistence --permission-mode acceptEdits" {
		t.Fatalf("unexpected claude cmd=%v err=%v", claudeArgv, err)
	}
}

func TestRetryableFailAndFatalEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cmd         string
		wantClass   string
		wantRequeue bool
		wantDelayMs float64
	}{
		{"retryable_with_retry_after", `echo "HTTP 429 Retry-After: 30" >&2; exit 1`, "retryable", true, 30000},
		{"fatal_no_requeue", `echo "401 invalid_api_key" >&2; exit 1`, "fatal", false, 0},
		{"unknown_fail_closed", `echo "weird mystery failure" >&2; exit 2`, "outcome_unknown", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
				switch method {
				case "goal.get":
					return M{"goal": M{"id": "g1", "status": "active"}}, nil
				case "task.list":
					return M{"tasks": []M{{"id": "t1", "goal_id": "g1", "title": tc.name, "payload": M{"cmd": tc.cmd}, "status": "pending"}}}, nil
				case "lease.acquire":
					return M{"lease": M{"fencing_token": 2}}, nil
				default:
					return M{"turn": M{"id": params["id"]}}, nil
				}
			})
			r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g1", Owner: "r1", Adapter: "cmd", LeaseTTLMs: 60000, Once: true}, Client: &Client{Socket: ms.sock}}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			var failRec *rpcRecord
			for _, c := range ms.Calls() {
				if c.Method == "task.fail" {
					cc := c
					failRec = &cc
				}
			}
			if failRec == nil {
				t.Fatalf("expected task.fail call")
			}
			if failRec.Params["failure_class"] != tc.wantClass || failRec.Params["auto_requeue"] != tc.wantRequeue {
				t.Fatalf("unexpected task.fail params: %#v", failRec.Params)
			}
			if tc.wantDelayMs > 0 {
				if failRec.Params["delay_ms"] != tc.wantDelayMs || failRec.Params["not_before_ms"].(float64) <= float64(time.Now().UnixMilli()) {
					t.Fatalf("expected delay_ms=%v & future not_before_ms, got %#v", tc.wantDelayMs, failRec.Params)
				}
			}
		})
	}
}

func TestGitWorktreeIsolationAndCleanup(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		c := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return string(out)
	}
	runGit("init")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	var wtObserved string
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		switch method {
		case "goal.get":
			return M{"goal": M{"id": "g-wt", "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{{"id": "t-wt", "goal_id": "g-wt", "title": "Mutate worktree", "payload": M{"cmd": "echo dirty > dirty.txt && pwd"}, "status": "pending"}}}, nil
		case "lease.acquire":
			return M{"lease": M{"fencing_token": 1}}, nil
		case "task.complete":
			res := params["result"].(map[string]any)
			wtObserved = strings.TrimSpace(res["stdout"].(string))
			return M{"ok": true}, nil
		default:
			return M{"turn": M{"id": params["id"]}}, nil
		}
	})

	r := &Runner{
		Cfg:    Config{Socket: ms.sock, GoalID: "g-wt", Owner: "r-wt", Adapter: "cmd", Repo: repo, LeaseTTLMs: 60000, Once: true},
		Client: &Client{Socket: ms.sock},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if wtObserved == "" || wtObserved == repo {
		t.Fatalf("expected isolated worktree path != %q, got %q", repo, wtObserved)
	}
	if _, err := os.Stat(filepath.Join(repo, "dirty.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("main repo was dirtied! stat err=%v", err)
	}
	if _, err := os.Stat(wtObserved); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worktree %q was not cleaned up! stat err=%v", wtObserved, err)
	}
	wtList := runGit("worktree", "list", "--porcelain")
	if count := strings.Count(wtList, "worktree "); count != 1 {
		t.Fatalf("expected only 1 worktree remaining, got %d:\n%s", count, wtList)
	}
}

func TestWatchConflictSkipAndTerminalGoalExit(t *testing.T) {
	var mu sync.Mutex
	phase := 0
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch method {
		case "goal.get":
			if phase >= 2 {
				return M{"goal": M{"id": "g1", "status": "completed"}}, nil
			}
			return M{"goal": M{"id": "g1", "status": "active"}}, nil
		case "task.list":
			if phase == 0 {
				return M{"tasks": []M{}}, nil
			}
			return M{"tasks": []M{
				{"id": "t-busy", "goal_id": "g1", "title": "Held by other", "payload": M{"cmd": "echo nope"}, "status": "pending"},
				{"id": "t-free", "goal_id": "g1", "title": "Free task", "payload": M{"cmd": "echo ran-free"}, "status": "pending"},
			}}, nil
		case "turn.watch":
			phase = 1
			return M{"events": []M{}, "next_seq": 9, "timed_out": false}, nil
		case "lease.acquire":
			if params["resource_key"] == "task:t-busy" {
				return nil, &RPCError{Code: "CONFLICT", Message: "held by peer"}
			}
			return M{"lease": M{"fencing_token": 4}}, nil
		case "task.complete":
			phase = 2
			return M{"ok": true}, nil
		default:
			return M{"turn": M{"id": params["id"]}}, nil
		}
	})

	r := &Runner{
		Cfg:    Config{Socket: ms.sock, GoalID: "g1", Owner: "r-watch", Adapter: "cmd", LeaseTTLMs: 60000, WatchTimeoutMs: 5000},
		Client: &Client{Socket: ms.sock},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	calls := ms.Calls()
	got := strings.Join(methodNames(calls), ",")
	if !strings.Contains(got, "turn.watch") || !strings.Contains(got, "task.complete") {
		t.Fatalf("expected turn.watch and task.complete in %s", got)
	}
	// Verify dry-run never mutates loopd.
	ms2 := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		switch method {
		case "goal.get":
			return M{"goal": M{"id": "g1", "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{{"id": "t1", "goal_id": "g1", "title": "Preview", "status": "pending"}}}, nil
		default:
			t.Errorf("dry-run called unexpected RPC %q", method)
			return nil, &RPCError{Code: "INTERNAL_ERROR", Message: "unexpected"}
		}
	})
	rDry := &Runner{Cfg: Config{Socket: ms2.sock, GoalID: "g1", Adapter: "cmd", DryRun: true}, Client: &Client{Socket: ms2.sock}}
	if err := rDry.Run(context.Background()); err != nil {
		t.Fatalf("dry-run failed: %v", err)
	}
}

func TestContextCancelUnblocksWatchAndKillsChild(t *testing.T) {
	t.Run("cancel unblocks parked turn.watch immediately", func(t *testing.T) {
		watchEntered := make(chan struct{}, 1)
		unblockServer := make(chan struct{})
		defer close(unblockServer)
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g1", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{}}, nil
			case "turn.watch":
				select {
				case watchEntered <- struct{}{}:
				default:
				}
				<-unblockServer
				return M{"events": []M{}, "timed_out": true}, nil
			default:
				return M{"ok": true}, nil
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g1", Adapter: "cmd", WatchTimeoutMs: 25000}, Client: &Client{Socket: ms.sock}}
		go func() { done <- r.Run(ctx) }()
		<-watchEntered
		start := time.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("expected nil on ctx cancel, got %v", err)
		}
		if time.Since(start) > 1*time.Second {
			t.Fatalf("cancel took too long to unblock turn.watch: %v", time.Since(start))
		}
	})

	t.Run("cancel mid-task kills process group and settles outcome_unknown", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "pids.txt")
		script := fmt.Sprintf(`sleep 30 & gpid=$!; printf '%%s %%s\n' "$$" "$gpid" > %q; sleep 30`, pidFile)
		ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
			switch method {
			case "goal.get":
				return M{"goal": M{"id": "g1", "status": "active"}}, nil
			case "task.list":
				return M{"tasks": []M{{"id": "t-sig", "goal_id": "g1", "title": "Interruptible", "payload": M{"cmd": script}, "status": "pending"}}}, nil
			case "lease.acquire":
				return M{"lease": M{"fencing_token": 5}}, nil
			default:
				return M{"turn": M{"id": params["id"]}}, nil
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		r := &Runner{Cfg: Config{Socket: ms.sock, GoalID: "g1", Owner: "r-sig", Adapter: "cmd", LeaseTTLMs: 60000, KillGrace: 100 * time.Millisecond}, Client: &Client{Socket: ms.sock}}
		go func() { done <- r.Run(ctx) }()
		// Wait until child has written PIDs.
		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
			if b, err := os.ReadFile(pidFile); err == nil && len(strings.Fields(string(b))) >= 2 {
				break
			}
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("expected clean exit on SIGINT/cancel, got %v", err)
		}
		assertPIDsDead(t, pidFile)
		calls := methodNames(ms.Calls())
		joined := strings.Join(calls, ",")
		if !strings.Contains(joined, "turn.settle") || !strings.Contains(joined, "task.fail") || !strings.Contains(joined, "lease.release") {
			t.Fatalf("expected clean settlement on interrupt, got %v", calls)
		}
	})
}

func TestLeaseHeartbeatRenewsAndRPCErrorDetails(t *testing.T) {
	var renews int
	var mu sync.Mutex
	ms := startMockUDS(t, func(method string, params map[string]any) (any, *RPCError) {
		switch method {
		case "goal.get":
			return M{"goal": M{"id": "g1", "status": "active"}}, nil
		case "task.list":
			return M{"tasks": []M{{"id": "t-hb", "goal_id": "g1", "title": "Renew test", "payload": M{"cmd": "sleep 0.35; echo renewed-ok"}, "status": "pending"}}}, nil
		case "lease.acquire":
			return M{"lease": M{"fencing_token": 9}}, nil
		case "lease.renew":
			mu.Lock()
			renews++
			mu.Unlock()
			return M{"lease": M{"fencing_token": 9}}, nil
		default:
			return M{"turn": M{"id": params["id"]}}, nil
		}
	})

	r := &Runner{
		Cfg:    Config{Socket: ms.sock, GoalID: "g1", Owner: "r-hb", Adapter: "cmd", LeaseTTLMs: 160, Once: true},
		Client: &Client{Socket: ms.sock},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	mu.Lock()
	gotRenews := renews
	mu.Unlock()
	if gotRenews < 2 {
		t.Fatalf("expected >= 2 lease.renew heartbeats during 350ms task with 160ms TTL, got %d", gotRenews)
	}
	if !strings.Contains(strings.Join(methodNames(ms.Calls()), ","), "task.complete") {
		t.Fatalf("expected task.complete after healthy renewals, got %v", methodNames(ms.Calls()))
	}

	// Verify typed RPCError decoding including Details field.
	errDir, err := os.MkdirTemp("", "lr-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(errDir)
	errSock := filepath.Join(errDir, "e.sock")
	ln, err := net.Listen("unix", errSock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		line, _ := bufio.NewReader(c).ReadBytes('\n')
		var req struct{ ID string }
		_ = json.Unmarshal(line, &req)
		_, _ = fmt.Fprintf(c, `{"id":%q,"ok":false,"error":{"code":"CONFLICT","message":"version mismatch","details":{"expected":1,"actual":2}}}`+"\n", req.ID)
	}()
	err = (&Client{Socket: errSock}).Call(context.Background(), time.Second, "task.claim", M{}, nil)
	var re *RPCError
	if !errors.As(err, &re) || re.Code != "CONFLICT" || !strings.Contains(string(re.Details), `"actual":2`) {
		t.Fatalf("expected typed RPCError with Details, got %#v", err)
	}
}

func methodNames(calls []rpcRecord) []string {
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.Method
	}
	return out
}
