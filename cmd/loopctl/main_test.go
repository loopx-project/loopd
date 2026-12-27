package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordedReq struct {
	ID     string         `json:"id"`
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

type udsHandler func(req recordedReq) (rawResp []byte, delay time.Duration, closeWithoutReply bool)

type testUDSServer struct {
	socketPath string
	ln         net.Listener
	mu         sync.Mutex
	reqs       []recordedReq
	wg         sync.WaitGroup
}

func tempSocketPath(t *testing.T, name string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if len(p) <= 95 {
		return p
	}
	dir, err := os.MkdirTemp("/tmp", "loopctl-test-*")
	if err != nil {
		t.Fatalf("mkdtemp /tmp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, name)
}

func startTestUDSServer(t *testing.T, handler udsHandler) *testUDSServer {
	t.Helper()
	sock := tempSocketPath(t, "loopd.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sock, err)
	}
	srv := &testUDSServer{
		socketPath: sock,
		ln:         ln,
	}
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			srv.wg.Add(1)
			go func(c net.Conn) {
				defer srv.wg.Done()
				defer c.Close()
				r := bufio.NewReaderSize(c, 64*1024)
				for {
					line, readErr := r.ReadBytes('\n')
					if readErr != nil {
						return
					}
					var req recordedReq
					if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
						resp, _ := json.Marshal(map[string]any{
							"id": nil,
							"ok": false,
							"error": map[string]any{
								"code":    "INVALID_ARGUMENT",
								"message": err.Error(),
							},
						})
						_, _ = c.Write(append(resp, '\n'))
						return
					}
					srv.mu.Lock()
					srv.reqs = append(srv.reqs, req)
					srv.mu.Unlock()

					rawResp, delay, closeNow := handler(req)
					if delay > 0 {
						time.Sleep(delay)
					}
					if closeNow {
						return
					}
					if !bytes.HasSuffix(rawResp, []byte("\n")) {
						rawResp = append(rawResp, '\n')
					}
					if _, wErr := c.Write(rawResp); wErr != nil {
						return
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		srv.wg.Wait()
		_ = os.Remove(sock)
	})
	return srv
}

func (s *testUDSServer) lastReq(t *testing.T) recordedReq {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.reqs) == 0 {
		t.Fatalf("no requests recorded by test UDS server")
	}
	return s.reqs[len(s.reqs)-1]
}

func okFrame(id string, result any) []byte {
	b, _ := json.Marshal(map[string]any{
		"id":     id,
		"ok":     true,
		"result": result,
	})
	return b
}

func errFrame(id, code, msg string, details any) []byte {
	errObj := map[string]any{
		"code":    code,
		"message": msg,
	}
	if details != nil {
		errObj["details"] = details
	}
	b, _ := json.Marshal(map[string]any{
		"id":    id,
		"ok":    false,
		"error": errObj,
	})
	return b
}

func runCLI(args []string, stdin string) (int, string, string) {
	var outBuf, errBuf bytes.Buffer
	code := Run(args, strings.NewReader(stdin), &outBuf, &errBuf)
	return code, outBuf.String(), errBuf.String()
}

func TestAllSubcommandsAndMethods(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, map[string]any{
			"echo_method": req.Method,
			"echo_params": req.Params,
		}), 0, false
	})

	cases := []struct {
		name         string
		args         []string
		stdin        string
		wantMethod   string
		expectParams map[string]any
	}{
		{
			name:       "health",
			args:       []string{"--socket", srv.socketPath, "health"},
			wantMethod: "system.health",
		},
		{
			name:       "stats with trailing socket flag",
			args:       []string{"stats", "--socket", srv.socketPath},
			wantMethod: "system.stats",
		},
		{
			name:       "shutdown",
			args:       []string{"-s", srv.socketPath, "shutdown"},
			wantMethod: "system.shutdown",
		},
		{
			name:         "rpc inline json",
			args:         []string{"rpc", "custom.ping", `{"n":42}`, "--socket", srv.socketPath},
			wantMethod:   "custom.ping",
			expectParams: map[string]any{"n": float64(42)},
		},
		{
			name:         "rpc stdin json",
			args:         []string{"--socket", srv.socketPath, "rpc", "custom.echo", "-"},
			stdin:        `{"from":"stdin"}`,
			wantMethod:   "custom.echo",
			expectParams: map[string]any{"from": "stdin"},
		},
		{
			name:         "goal create positional with spec",
			args:         []string{"goal", "create", "Ship loopd v0.1", "--id", "g1", "--spec", `{"priority":1}`, "--socket", srv.socketPath},
			wantMethod:   "goal.create",
			expectParams: map[string]any{"id": "g1", "title": "Ship loopd v0.1"},
		},
		{
			name:         "goal get",
			args:         []string{"--socket", srv.socketPath, "goal", "get", "g1"},
			wantMethod:   "goal.get",
			expectParams: map[string]any{"id": "g1"},
		},
		{
			name:         "goal list",
			args:         []string{"--socket", srv.socketPath, "goal", "list", "--status", "active", "--limit", "10", "--offset", "2"},
			wantMethod:   "goal.list",
			expectParams: map[string]any{"status": "active", "limit": float64(10), "offset": float64(2)},
		},
		{
			name:         "goal transition",
			args:         []string{"--socket", srv.socketPath, "goal", "transition", "g1", "active", "--expected-version", "1"},
			wantMethod:   "goal.transition",
			expectParams: map[string]any{"id": "g1", "to_status": "active", "expected_version": float64(1)},
		},
		{
			name:         "task add with deps",
			args:         []string{"--socket", srv.socketPath, "task", "add", "--goal", "g1", "--title", "Write CLI", "--depends-on", "t1,t2", "--payload", `{"lang":"go"}`},
			wantMethod:   "task.add",
			expectParams: map[string]any{"goal_id": "g1", "title": "Write CLI"},
		},
		{
			name:         "task get",
			args:         []string{"--socket", srv.socketPath, "task", "get", "t3"},
			wantMethod:   "task.get",
			expectParams: map[string]any{"id": "t3"},
		},
		{
			name:         "task list",
			args:         []string{"--socket", srv.socketPath, "task", "list", "--goal", "g1", "--status", "pending", "--owner", "a1", "--limit", "5"},
			wantMethod:   "task.list",
			expectParams: map[string]any{"goal_id": "g1", "status": "pending", "owner": "a1", "limit": float64(5)},
		},
		{
			name:         "task claim",
			args:         []string{"--socket", srv.socketPath, "task", "claim", "t3", "--owner", "agent-1", "--fencing-token", "7", "--expected-version", "2"},
			wantMethod:   "task.claim",
			expectParams: map[string]any{"id": "t3", "owner": "agent-1", "fencing_token": float64(7), "expected_version": float64(2)},
		},
		{
			name:         "task complete",
			args:         []string{"--socket", srv.socketPath, "task", "complete", "t3", "--owner", "agent-1", "--result", `{"ok":true}`},
			wantMethod:   "task.complete",
			expectParams: map[string]any{"id": "t3", "owner": "agent-1"},
		},
		{
			name:         "task fail",
			args:         []string{"--socket", srv.socketPath, "task", "fail", "t3", "--reason", "timeout"},
			wantMethod:   "task.fail",
			expectParams: map[string]any{"id": "t3", "error": "timeout"},
		},
		{
			name:         "task supersede",
			args:         []string{"--socket", srv.socketPath, "task", "supersede", "t3", "--by", "t4", "--title", "Replacement", "--fencing-token", "5"},
			wantMethod:   "task.supersede",
			expectParams: map[string]any{"id": "t3", "new_task_id": "t4", "title": "Replacement", "fencing_token": float64(5)},
		},
		{
			name:         "lease acquire",
			args:         []string{"--socket", srv.socketPath, "lease", "acquire", "task:t3", "--owner", "agent-1", "--ttl-ms", "15000"},
			wantMethod:   "lease.acquire",
			expectParams: map[string]any{"resource_key": "task:t3", "owner": "agent-1", "ttl_ms": float64(15000)},
		},
		{
			name:         "lease renew",
			args:         []string{"--socket", srv.socketPath, "lease", "renew", "task:t3", "--owner", "agent-1", "--fencing-token", "3", "--ttl", "20s"},
			wantMethod:   "lease.renew",
			expectParams: map[string]any{"resource_key": "task:t3", "owner": "agent-1", "fencing_token": float64(3), "ttl_ms": float64(20000)},
		},
		{
			name:         "lease release",
			args:         []string{"--socket", srv.socketPath, "lease", "release", "task:t3", "--owner", "agent-1", "--token", "3"},
			wantMethod:   "lease.release",
			expectParams: map[string]any{"resource_key": "task:t3", "owner": "agent-1", "fencing_token": float64(3)},
		},
		{
			name:         "lease sweep",
			args:         []string{"--socket", srv.socketPath, "lease", "sweep", "--now-ms", "1700000000000"},
			wantMethod:   "lease.sweep_expired",
			expectParams: map[string]any{"now_ms": float64(1700000000000)},
		},
		{
			name:       "lease sweep_expired alias",
			args:       []string{"--socket", srv.socketPath, "lease", "sweep_expired"},
			wantMethod: "lease.sweep_expired",
		},
		{
			name:         "turn begin",
			args:         []string{"--socket", srv.socketPath, "turn", "begin", "--goal", "g1", "--task", "t3", "--agent", "agent-1"},
			wantMethod:   "turn.begin",
			expectParams: map[string]any{"goal_id": "g1", "task_id": "t3", "agent_id": "agent-1"},
		},
		{
			name:         "turn event",
			args:         []string{"--socket", srv.socketPath, "turn", "event", "--goal", "g1", "--turn", "turn-1", "--kind", "tool_call", "--payload", `{"tool":"go"}`},
			wantMethod:   "turn.record_event",
			expectParams: map[string]any{"goal_id": "g1", "turn_id": "turn-1", "kind": "tool_call"},
		},
		{
			name:         "turn record_event alias",
			args:         []string{"--socket", srv.socketPath, "turn", "record_event", "turn-1", "note"},
			wantMethod:   "turn.record_event",
			expectParams: map[string]any{"turn_id": "turn-1", "kind": "note"},
		},
		{
			name:         "turn settle",
			args:         []string{"--socket", srv.socketPath, "turn", "settle", "--turn", "turn-1", "--effect-id", "eff-1", "--status", "completed", "--result", `{"tokens":12}`},
			wantMethod:   "turn.settle",
			expectParams: map[string]any{"turn_id": "turn-1", "effect_id": "eff-1", "status": "completed"},
		},
		{
			name:         "turn recover",
			args:         []string{"--socket", srv.socketPath, "turn", "recover", "--goal", "g1", "--agent", "agent-1", "--stale-before-ms", "1700000000000"},
			wantMethod:   "turn.recover",
			expectParams: map[string]any{"goal_id": "g1", "agent_id": "agent-1", "stale_before_ms": float64(1700000000000)},
		},
		{
			name:         "turn ledger",
			args:         []string{"--socket", srv.socketPath, "turn", "ledger", "--goal", "g1", "--after-seq", "5", "--limit", "50"},
			wantMethod:   "turn.ledger",
			expectParams: map[string]any{"goal_id": "g1", "after_seq": float64(5), "limit": float64(50)},
		},
		{
			name:         "budget configure",
			args:         []string{"--socket", srv.socketPath, "budget", "configure", "--goal", "g1", "--limit", "1000"},
			wantMethod:   "budget.configure",
			expectParams: map[string]any{"goal_id": "g1", "limit_units": float64(1000)},
		},
		{
			name:         "budget admit",
			args:         []string{"--socket", srv.socketPath, "budget", "admit", "g1", "--units", "25"},
			wantMethod:   "budget.admit",
			expectParams: map[string]any{"goal_id": "g1", "units": float64(25)},
		},
		{
			name:         "budget spend with todo and replan",
			args:         []string{"--socket", srv.socketPath, "budget", "spend", "--goal", "g1", "--effect-id", "eff-2", "--units", "50", "--turn", "turn-1", "--todo", "td-1", "--replan", "rp-1", "--kind", "llm"},
			wantMethod:   "budget.spend",
			expectParams: map[string]any{"goal_id": "g1", "effect_id": "eff-2", "units": float64(50), "turn_id": "turn-1", "todo_id": "td-1", "replan_id": "rp-1", "kind": "llm"},
		},
		{
			name:         "budget void",
			args:         []string{"--socket", srv.socketPath, "budget", "void", "eff-2", "--goal", "g1", "--reason", "retry"},
			wantMethod:   "budget.void",
			expectParams: map[string]any{"effect_id": "eff-2", "goal_id": "g1", "reason": "retry"},
		},
		{
			name:         "budget status",
			args:         []string{"--socket", srv.socketPath, "budget", "status", "g1"},
			wantMethod:   "budget.status",
			expectParams: map[string]any{"goal_id": "g1"},
		},
		{
			name:         "verify gate",
			args:         []string{"--socket", srv.socketPath, "verify", "gate", "--goal", "g1", "--name", "unit-tests", "--required=true", "--spec", `{"cmd":"go test"}`},
			wantMethod:   "verify.register_gate",
			expectParams: map[string]any{"goal_id": "g1", "name": "unit-tests", "required": true},
		},
		{
			name:         "verify record",
			args:         []string{"--socket", srv.socketPath, "verify", "record", "--gate", "gate-1", "--goal", "g1", "--turn", "turn-1", "--passed=false", "--evidence", `{"exit":1}`},
			wantMethod:   "verify.record_result",
			expectParams: map[string]any{"gate_id": "gate-1", "goal_id": "g1", "turn_id": "turn-1", "passed": false},
		},
		{
			name:         "verify eval",
			args:         []string{"--socket", srv.socketPath, "verify", "eval", "g1"},
			wantMethod:   "verify.evaluate",
			expectParams: map[string]any{"goal_id": "g1"},
		},
		{
			name:         "verify evaluate alias",
			args:         []string{"--socket", srv.socketPath, "verify", "evaluate", "--goal", "g1", "--strict"},
			wantMethod:   "verify.evaluate",
			expectParams: map[string]any{"goal_id": "g1", "strict": true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(tc.args, tc.stdin)
			if code != ExitOK {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, ExitOK, stdout, stderr)
			}
			if stderr != "" {
				t.Fatalf("unexpected stderr: %q", stderr)
			}
			var decoded map[string]any
			if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
				t.Fatalf("stdout is not valid JSON: %v (%q)", err, stdout)
			}
			req := srv.lastReq(t)
			if req.Method != tc.wantMethod {
				t.Fatalf("method = %q, want %q", req.Method, tc.wantMethod)
			}
			for k, wantVal := range tc.expectParams {
				gotVal, ok := req.Params[k]
				if !ok {
					t.Errorf("missing param %q in %v", k, req.Params)
					continue
				}
				if gotVal != wantVal {
					t.Errorf("param %q = %#v, want %#v", k, gotVal, wantVal)
				}
			}
		})
	}
}

func TestExitCodesAndErrorHandling(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		switch req.Method {
		case "error.rpc":
			return errFrame(req.ID, "BUDGET_EXCEEDED", "limit reached", map[string]any{"remaining": 0}), 0, false
		case "slow.op":
			return okFrame(req.ID, map[string]any{"slow": true}), 250 * time.Millisecond, false
		case "bad.json":
			return []byte("{not-json\n"), 0, false
		case "wrong.id":
			return okFrame("different-id", map[string]any{}), 0, false
		case "eof.drop":
			return nil, 0, true
		case "large.payload":
			return okFrame(req.ID, map[string]any{"blob": strings.Repeat("x", 150*1024)}), 0, false
		default:
			return okFrame(req.ID, map[string]any{"ok": true}), 0, false
		}
	})

	t.Run("rpc error exits 1 with valid error json on stderr", func(t *testing.T) {
		code, stdout, stderr := runCLI([]string{"--socket", srv.socketPath, "rpc", "error.rpc"}, "")
		if code != ExitRPCError {
			t.Fatalf("exit = %d, want %d", code, ExitRPCError)
		}
		if stdout != "" {
			t.Fatalf("expected empty stdout, got %q", stdout)
		}
		var errObj map[string]any
		if err := json.Unmarshal([]byte(stderr), &errObj); err != nil {
			t.Fatalf("stderr not valid JSON: %v (%q)", err, stderr)
		}
		if errObj["code"] != "BUDGET_EXCEEDED" {
			t.Fatalf("code = %v, want BUDGET_EXCEEDED", errObj["code"])
		}
		if errObj["message"] != "limit reached" {
			t.Fatalf("message = %v, want 'limit reached'", errObj["message"])
		}
	})

	t.Run("timeout exits 2 promptly", func(t *testing.T) {
		start := time.Now()
		code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "--timeout", "40ms", "rpc", "slow.op"}, "")
		elapsed := time.Since(start)
		if code != ExitUsageConn {
			t.Fatalf("exit = %d, want %d (stderr=%q)", code, ExitUsageConn, stderr)
		}
		if elapsed > 200*time.Millisecond {
			t.Fatalf("timeout took too long: %v", elapsed)
		}
	})

	t.Run("missing socket exits 2", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "does-not-exist.sock")
		code, _, stderr := runCLI([]string{"--socket", missing, "health"}, "")
		if code != ExitUsageConn {
			t.Fatalf("exit = %d, want %d (stderr=%q)", code, ExitUsageConn, stderr)
		}
	})

	t.Run("malformed response json exits 2", func(t *testing.T) {
		code, _, _ := runCLI([]string{"--socket", srv.socketPath, "rpc", "bad.json"}, "")
		if code != ExitUsageConn {
			t.Fatalf("exit = %d, want %d", code, ExitUsageConn)
		}
	})

	t.Run("mismatched response id exits 2", func(t *testing.T) {
		code, _, _ := runCLI([]string{"--socket", srv.socketPath, "rpc", "wrong.id"}, "")
		if code != ExitUsageConn {
			t.Fatalf("exit = %d, want %d", code, ExitUsageConn)
		}
	})

	t.Run("unexpected eof exits 2", func(t *testing.T) {
		code, _, _ := runCLI([]string{"--socket", srv.socketPath, "rpc", "eof.drop"}, "")
		if code != ExitUsageConn {
			t.Fatalf("exit = %d, want %d", code, ExitUsageConn)
		}
	})

	t.Run("large payload over 128KB succeeds", func(t *testing.T) {
		code, stdout, stderr := runCLI([]string{"--socket", srv.socketPath, "rpc", "large.payload"}, "")
		if code != ExitOK {
			t.Fatalf("exit = %d, want 0 (stderr=%q)", code, stderr)
		}
		if len(stdout) < 150*1024 {
			t.Fatalf("stdout truncated: len=%d", len(stdout))
		}
	})

	t.Run("usage errors exit 2", func(t *testing.T) {
		badInvocations := [][]string{
			{},
			{"unknowncmd"},
			{"--timeout", "notaduration", "health"},
			{"rpc"},
			{"rpc", "x", "{bad"},
			{"goal"},
			{"goal", "create"},
			{"goal", "create", "--title", "x", "--spec", "{bad"},
			{"task", "add", "--goal", "g1"},
			{"lease", "renew", "k1", "--owner", "a1"},
			{"budget", "spend", "--goal", "g1", "--units", "5"},
			{"verify", "record", "--gate", "gt1", "--goal", "g1"},
		}
		for _, argv := range badInvocations {
			code, _, _ := runCLI(argv, "")
			if code != ExitUsageConn {
				t.Errorf("argv=%v exit=%d, want %d", argv, code, ExitUsageConn)
			}
		}
	})

	t.Run("env socket, pretty, envelope, help, version", func(t *testing.T) {
		t.Setenv("LOOPD_SOCKET", srv.socketPath)
		code, stdout, _ := runCLI([]string{"--pretty", "--envelope", "health"}, "")
		if code != ExitOK {
			t.Fatalf("exit = %d, want 0", code)
		}
		if !strings.Contains(stdout, "\n  \"ok\": true") {
			t.Fatalf("expected pretty envelope output, got %q", stdout)
		}

		if c, out, _ := runCLI([]string{"--version"}, ""); c != ExitOK || !strings.Contains(out, Version) {
			t.Fatalf("--version failed: code=%d out=%q", c, out)
		}
		if c, out, _ := runCLI([]string{"--help"}, ""); c != ExitOK || !strings.Contains(out, "Commands:") {
			t.Fatalf("--help failed: code=%d out=%q", c, out)
		}
	})
}

func TestDaemonLifecycle(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not available in PATH")
	}

	sock := tempSocketPath(t, "daemon.sock")
	dbPath := filepath.Join(t.TempDir(), "daemon.sqlite")
	logPath := filepath.Join(t.TempDir(), "daemon.log")
	scriptPath := filepath.Join(t.TempDir(), "mock_daemon.mjs")

	daemonSrc := `
import net from "node:net";
import fs from "node:fs";

const args = process.argv.slice(2);
let sock = "";
let db = "";
let sweepIntervalMs = null;
for (let i = 0; i < args.length; i++) {
  if (args[i] === "--socket") sock = args[++i];
  if (args[i] === "--db") db = args[++i];
  if (args[i] === "--sweep-interval-ms") sweepIntervalMs = Number(args[++i]);
}
if (!sock) process.exit(2);
try { fs.unlinkSync(sock); } catch {}

const server = net.createServer((conn) => {
  let buf = "";
  conn.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    let idx;
    while ((idx = buf.indexOf("\n")) !== -1) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (!line) continue;
      const req = JSON.parse(line);
      if (req.method === "system.health") {
        conn.write(JSON.stringify({ id: req.id, ok: true, result: { status: "ok", pid: process.pid, socket: sock, db, sweep_interval_ms: sweepIntervalMs } }) + "\n");
      } else if (req.method === "system.shutdown") {
        conn.write(JSON.stringify({ id: req.id, ok: true, result: { shutting_down: true } }) + "\n");
        conn.end();
        server.close(() => {
          try { fs.unlinkSync(sock); } catch {}
          process.exit(0);
        });
      } else {
        conn.write(JSON.stringify({ id: req.id, ok: false, error: { code: "NOT_FOUND", message: req.method } }) + "\n");
      }
    }
  });
});
server.listen(sock);
`
	if err := os.WriteFile(scriptPath, []byte(daemonSrc), 0o600); err != nil {
		t.Fatalf("write mock daemon: %v", err)
	}

	// Ensure cleanup if test fails mid-way.
	t.Cleanup(func() {
		_, _, _ = runCLI([]string{"daemon", "stop", "--socket", sock, "--timeout", "1s"}, "")
	})

	// 1. Before start: daemon status exits 2.
	code, _, stderr := runCLI([]string{"daemon", "status", "--socket", sock}, "")
	if code != ExitUsageConn || !strings.Contains(stderr, `"status":"stopped"`) {
		t.Fatalf("pre-start status: code=%d stderr=%q", code, stderr)
	}

	// 2. Start daemon detached and wait for health (forwarding --sweep-interval-ms).
	code, stdout, stderr := runCLI([]string{
		"daemon", "start",
		"--socket", sock,
		"--db", dbPath,
		"--daemon-script", scriptPath,
		"--node", nodeBin,
		"--sweep-interval-ms", "250",
		"--log", logPath,
		"--timeout", "5s",
	}, "")
	if code != ExitOK {
		t.Fatalf("daemon start failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var startRes map[string]any
	if err := json.Unmarshal([]byte(stdout), &startRes); err != nil {
		t.Fatalf("daemon start output not JSON: %v (%q)", err, stdout)
	}
	if startRes["status"] != "started" {
		t.Fatalf("status = %v, want started", startRes["status"])
	}
	healthObj, _ := startRes["health"].(map[string]any)
	if healthObj["sweep_interval_ms"] != float64(250) {
		t.Fatalf("sweep_interval_ms = %v, want 250 (health=%#v)", healthObj["sweep_interval_ms"], healthObj)
	}

	// 3. Status should now return ok (exit 0).
	code, stdout, stderr = runCLI([]string{"daemon", "status", "--socket", sock}, "")
	if code != ExitOK || !strings.Contains(stdout, `"status":"ok"`) {
		t.Fatalf("daemon status failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	// 4. Second start should be idempotent (already_running).
	code, stdout, stderr = runCLI([]string{
		"daemon", "start",
		"--socket", sock,
		"--db", dbPath,
		"--daemon-script", scriptPath,
		"--node", nodeBin,
	}, "")
	if code != ExitOK || !strings.Contains(stdout, `"already_running":true`) {
		t.Fatalf("idempotent start failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	// 5. Stop daemon cleanly via system.shutdown.
	code, stdout, stderr = runCLI([]string{"daemon", "stop", "--socket", sock, "--timeout", "3s"}, "")
	if code != ExitOK || !strings.Contains(stdout, `"shutting_down":true`) {
		t.Fatalf("daemon stop failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	// 6. Post-stop status returns stopped (exit 2).
	code, _, _ = runCLI([]string{"daemon", "status", "--socket", sock}, "")
	if code != ExitUsageConn {
		t.Fatalf("post-stop status code = %d, want %d", code, ExitUsageConn)
	}

	// 7. Failing script exits fast with code 2.
	badScript := filepath.Join(t.TempDir(), "crash.mjs")
	_ = os.WriteFile(badScript, []byte("process.exit(1);\n"), 0o600)
	t0 := time.Now()
	code, _, _ = runCLI([]string{
		"daemon", "start",
		"--socket", sock,
		"--daemon-script", badScript,
		"--node", nodeBin,
		"--timeout", "3s",
	}, "")
	if code != ExitUsageConn {
		t.Fatalf("crashing daemon code = %d, want %d", code, ExitUsageConn)
	}
	if time.Since(t0) > 2*time.Second {
		t.Fatalf("crashing daemon did not fail fast: %v", time.Since(t0))
	}
}

func TestCompiledBinaryColdLatency(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, map[string]any{
			"status":           "ok",
			"pid":              os.Getpid(),
			"protocol_version": "v1",
		}), 0, false
	})

	binPath := filepath.Join(t.TempDir(), "loopctl")
	buildCmd := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", binPath, ".")
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	// Warm OS page cache once before measuring 20 cold invocations.
	if out, err := exec.Command(binPath, "--socket", srv.socketPath, "health").CombinedOutput(); err != nil {
		t.Fatalf("warmup health failed: %v\n%s", err, out)
	}

	const runs = 20
	latencies := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		start := time.Now()
		out, err := exec.Command(binPath, "--socket", srv.socketPath, "health").CombinedOutput()
		dur := time.Since(start)
		if err != nil {
			t.Fatalf("run %d failed: %v\n%s", i, err, out)
		}
		var res map[string]any
		if uErr := json.Unmarshal(out, &res); uErr != nil || res["status"] != "ok" {
			t.Fatalf("run %d unexpected output: %q (err=%v)", i, out, uErr)
		}
		latencies = append(latencies, dur)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[runs/2]
	p95Idx := int(float64(runs)*0.95) - 1
	if p95Idx < 0 {
		p95Idx = 0
	}
	if p95Idx >= runs {
		p95Idx = runs - 1
	}
	p95 := latencies[p95Idx]

	t.Logf("compiled loopctl health over %d runs: min=%.2fms p50=%.2fms p95=%.2fms max=%.2fms",
		runs,
		float64(latencies[0].Microseconds())/1000.0,
		float64(p50.Microseconds())/1000.0,
		float64(p95.Microseconds())/1000.0,
		float64(latencies[runs-1].Microseconds())/1000.0,
	)

	if p95 > 50*time.Millisecond {
		t.Fatalf("compiled loopctl P95 latency too high: %v (want < 50ms in test, < 10ms target)", p95)
	}
	_ = fmt.Sprintf("verified %d runs", runs)
}

func TestV02SubcommandsAndFlags(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, map[string]any{
			"echo_method": req.Method,
			"echo_params": req.Params,
		}), 0, false
	})

	cases := []struct {
		name         string
		args         []string
		wantMethod   string
		expectParams map[string]any
		absentParams []string
	}{
		{
			name:       "turn watch defaults",
			args:       []string{"--socket", srv.socketPath, "turn", "watch"},
			wantMethod: "turn.watch",
			expectParams: map[string]any{
				"after_seq": float64(0),
			},
			absentParams: []string{"goal_id", "timeout_ms", "kinds", "limit"},
		},
		{
			name: "turn watch all flags",
			args: []string{
				"--socket", srv.socketPath, "turn", "watch",
				"--goal", "g1", "--after-seq", "42", "--timeout-ms", "15000",
				"--kinds", "task.claimed,gate.decided", "--limit", "50",
			},
			wantMethod: "turn.watch",
			expectParams: map[string]any{
				"goal_id":    "g1",
				"after_seq":  float64(42),
				"timeout_ms": float64(15000),
				"kinds":      []any{"task.claimed", "gate.decided"},
				"limit":      float64(50),
			},
		},
		{
			name: "task wait external with wait_spec and keep-lease",
			args: []string{
				"--socket", srv.socketPath, "task", "wait", "t1",
				"--status", "waiting_external",
				"--resume-at-ms", "1700000100000",
				"--condition", "ci.green",
				"--reason", "await webhook",
				"--gate-id", "gate-ext",
				"--owner", "agent-1",
				"--fencing-token", "9",
				"--expected-version", "3",
				"--if-ledger-seq", "12",
				"--keep-lease",
			},
			wantMethod: "task.wait",
			expectParams: map[string]any{
				"id":               "t1",
				"status":           "waiting_external",
				"owner":            "agent-1",
				"fencing_token":    float64(9),
				"expected_version": float64(3),
				"if_ledger_seq":    float64(12),
				"release_lease":    false,
				"wait_spec": map[string]any{
					"resume_at_ms": float64(1700000100000),
					"condition":    "ci.green",
					"reason":       "await webhook",
					"gate_id":      "gate-ext",
				},
			},
		},
		{
			name:       "task wait human default lease release",
			args:       []string{"--socket", srv.socketPath, "task", "wait", "t2", "--status", "waiting_human", "--gate-id", "gate-h1"},
			wantMethod: "task.wait",
			expectParams: map[string]any{
				"id":     "t2",
				"status": "waiting_human",
				"wait_spec": map[string]any{
					"gate_id": "gate-h1",
				},
			},
			absentParams: []string{"release_lease"},
		},
		{
			name: "task requeue all flags",
			args: []string{
				"--socket", srv.socketPath, "task", "requeue", "t1",
				"--not-before-ms", "1700000200000",
				"--delay-ms", "5000",
				"--reason", "slot refill",
				"--owner", "agent-1",
				"--fencing-token", "4",
				"--expected-version", "5",
				"--if-ledger-seq", "20",
				"--handover",
				"--reset-attempts",
				"--force",
			},
			wantMethod: "task.requeue",
			expectParams: map[string]any{
				"id":               "t1",
				"not_before_ms":    float64(1700000200000),
				"delay_ms":         float64(5000),
				"reason":           "slot refill",
				"owner":            "agent-1",
				"fencing_token":    float64(4),
				"expected_version": float64(5),
				"if_ledger_seq":    float64(20),
				"handover":         true,
				"reset_attempts":   true,
				"force":            true,
			},
		},
		{
			name: "verify decide redirect with redirect_task",
			args: []string{
				"--socket", srv.socketPath, "verify", "decide", "gate-h1",
				"--decision", "redirect",
				"--actor", "alice",
				"--effect-id", "eff-dec-1",
				"--note", "split into smaller patch",
				"--task-id", "t2",
				"--redirect-title", "Smaller patch",
				"--redirect-id", "t2-v2",
				"--if-ledger-seq", "31",
			},
			wantMethod: "verify.decide_human",
			expectParams: map[string]any{
				"gate_id":       "gate-h1",
				"decision":      "redirect",
				"actor":         "alice",
				"effect_id":     "eff-dec-1",
				"note":          "split into smaller patch",
				"task_id":       "t2",
				"if_ledger_seq": float64(31),
				"redirect_task": map[string]any{
					"id":    "t2-v2",
					"title": "Smaller patch",
				},
			},
		},
		{
			name: "verify decide_human approve alias",
			args: []string{
				"--socket", srv.socketPath, "verify", "decide_human", "gate-h2",
				"--decision", "approve", "--actor", "bob", "--effect-id", "eff-dec-2",
			},
			wantMethod: "verify.decide_human",
			expectParams: map[string]any{
				"gate_id":   "gate-h2",
				"decision":  "approve",
				"actor":     "bob",
				"effect_id": "eff-dec-2",
			},
			absentParams: []string{"redirect_task", "note", "task_id"},
		},
		{
			name: "budget release by effect-id",
			args: []string{
				"--socket", srv.socketPath, "budget", "release",
				"--effect-id", "eff-res-1", "--reason", "aborted before call",
			},
			wantMethod: "budget.release",
			expectParams: map[string]any{
				"effect_id": "eff-res-1",
				"reason":    "aborted before call",
			},
			absentParams: []string{"turn_id"},
		},
		{
			name: "budget release by turn-id",
			args: []string{
				"--socket", srv.socketPath, "budget", "release",
				"--turn-id", "turn-9", "--reason", "turn failed",
			},
			wantMethod: "budget.release",
			expectParams: map[string]any{
				"turn_id": "turn-9",
				"reason":  "turn failed",
			},
			absentParams: []string{"effect_id"},
		},
		{
			name: "goal create with circuit breaker merged into spec",
			args: []string{
				"--socket", srv.socketPath, "goal", "create",
				"--title", "Overnight run",
				"--spec", `{"owner":"ops"}`,
				"--max-no-progress-turns", "4",
				"--circuit-breaker-action", "paused",
			},
			wantMethod: "goal.create",
			expectParams: map[string]any{
				"title":                 "Overnight run",
				"max_no_progress_turns": float64(4),
				"spec": map[string]any{
					"owner":                  "ops",
					"circuit_breaker_action": "paused",
				},
			},
		},
		{
			name: "goal create circuit breaker without spec",
			args: []string{
				"--socket", srv.socketPath, "goal", "create",
				"--title", "Guarded goal",
				"--circuit-breaker-action", "failed",
			},
			wantMethod: "goal.create",
			expectParams: map[string]any{
				"title": "Guarded goal",
				"spec": map[string]any{
					"circuit_breaker_action": "failed",
				},
			},
		},
		{
			name: "goal transition waiting_external with wait_spec and if_ledger_seq",
			args: []string{
				"--socket", srv.socketPath, "goal", "transition", "g1", "waiting_external",
				"--resume-at-ms", "1700000300000",
				"--condition", "quota.reset",
				"--gate-id", "gate-1",
				"--reason", "cooldown",
				"--if-ledger-seq", "18",
			},
			wantMethod: "goal.transition",
			expectParams: map[string]any{
				"id":            "g1",
				"to_status":     "waiting_external",
				"reason":        "cooldown",
				"if_ledger_seq": float64(18),
				"wait_spec": map[string]any{
					"resume_at_ms": float64(1700000300000),
					"condition":    "quota.reset",
					"gate_id":      "gate-1",
					"reason":       "cooldown",
				},
			},
		},
		{
			name: "goal transition waiting_external reason-only populates wait_spec",
			args: []string{
				"--socket", srv.socketPath, "goal", "transition", "g1", "waiting_external",
				"--reason", "await deploy",
			},
			wantMethod: "goal.transition",
			expectParams: map[string]any{
				"id":        "g1",
				"to_status": "waiting_external",
				"reason":    "await deploy",
				"wait_spec": map[string]any{
					"reason": "await deploy",
				},
			},
		},
		{
			name: "goal transition active with reason does not attach wait_spec",
			args: []string{
				"--socket", srv.socketPath, "goal", "transition", "g1", "active",
				"--reason", "resumed",
			},
			wantMethod: "goal.transition",
			expectParams: map[string]any{
				"id":        "g1",
				"to_status": "active",
				"reason":    "resumed",
			},
			absentParams: []string{"wait_spec"},
		},
		{
			name: "task add with v0.2 retry and freshness flags",
			args: []string{
				"--socket", srv.socketPath, "task", "add",
				"--goal", "g1", "--title", "Retryable work",
				"--max-attempts", "5", "--not-before-ms", "1700000400000", "--if-ledger-seq", "7",
			},
			wantMethod: "task.add",
			expectParams: map[string]any{
				"goal_id":       "g1",
				"title":         "Retryable work",
				"max_attempts":  float64(5),
				"not_before_ms": float64(1700000400000),
				"if_ledger_seq": float64(7),
			},
		},
		{
			name:       "task list ready-only",
			args:       []string{"--socket", srv.socketPath, "task", "list", "--goal", "g1", "--ready-only"},
			wantMethod: "task.list",
			expectParams: map[string]any{
				"goal_id":    "g1",
				"ready_only": true,
			},
		},
		{
			name: "task fail with taxonomy, auto-requeue, delay-ms, if-ledger-seq",
			args: []string{
				"--socket", srv.socketPath, "task", "fail", "t1",
				"--error", "rate limited",
				"--failure-class", "retryable",
				"--auto-requeue",
				"--delay-ms", "10000",
				"--if-ledger-seq", "9",
			},
			wantMethod: "task.fail",
			expectParams: map[string]any{
				"id":            "t1",
				"error":         "rate limited",
				"failure_class": "retryable",
				"auto_requeue":  true,
				"delay_ms":      float64(10000),
				"if_ledger_seq": float64(9),
			},
		},
		{
			name: "turn settle with v0.2 flags including no-progress mapped to progress:false",
			args: []string{
				"--socket", srv.socketPath, "turn", "settle",
				"--turn", "turn-1", "--effect-id", "eff-s1",
				"--status", "outcome_unknown",
				"--failure-class", "outcome_unknown",
				"--late-outcome",
				"--no-progress",
				"--fencing-token", "11",
				"--if-ledger-seq", "15",
				"--result", `{"note":"late"}`,
			},
			wantMethod: "turn.settle",
			expectParams: map[string]any{
				"turn_id":       "turn-1",
				"effect_id":     "eff-s1",
				"status":        "outcome_unknown",
				"failure_class": "outcome_unknown",
				"late_outcome":  true,
				"progress":      false,
				"fencing_token": float64(11),
				"if_ledger_seq": float64(15),
				"result":        map[string]any{"note": "late"},
			},
		},
		{
			name: "budget admit with reserve, effect-id, turn-id",
			args: []string{
				"--socket", srv.socketPath, "budget", "admit",
				"--goal", "g1", "--units", "40",
				"--reserve", "--effect-id", "eff-res-2", "--turn-id", "turn-2",
			},
			wantMethod: "budget.admit",
			expectParams: map[string]any{
				"goal_id":   "g1",
				"units":     float64(40),
				"reserve":   true,
				"effect_id": "eff-res-2",
				"turn_id":   "turn-2",
			},
		},
		{
			name: "budget spend with reservation-effect-id",
			args: []string{
				"--socket", srv.socketPath, "budget", "spend",
				"--goal", "g1", "--effect-id", "eff-sp-1", "--units", "35",
				"--turn", "turn-2", "--reservation-effect-id", "eff-res-2",
			},
			wantMethod: "budget.spend",
			expectParams: map[string]any{
				"goal_id":               "g1",
				"effect_id":             "eff-sp-1",
				"units":                 float64(35),
				"turn_id":               "turn-2",
				"reservation_effect_id": "eff-res-2",
			},
		},
		{
			name: "verify register with kind, task-id, if-ledger-seq",
			args: []string{
				"--socket", srv.socketPath, "verify", "register",
				"--goal", "g1", "--name", "human-review",
				"--kind", "human", "--task-id", "t2", "--if-ledger-seq", "22",
			},
			wantMethod: "verify.register_gate",
			expectParams: map[string]any{
				"goal_id":       "g1",
				"name":          "human-review",
				"required":      true,
				"kind":          "human",
				"task_id":       "t2",
				"if_ledger_seq": float64(22),
			},
		},
		{
			name: "lease sweep with backoff-ms",
			args: []string{
				"--socket", srv.socketPath, "lease", "sweep",
				"--now-ms", "1700000500000", "--backoff-ms", "2000",
			},
			wantMethod: "lease.sweep_expired",
			expectParams: map[string]any{
				"now_ms":     float64(1700000500000),
				"backoff_ms": float64(2000),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(tc.args, "")
			if code != ExitOK {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, ExitOK, stdout, stderr)
			}
			if stderr != "" {
				t.Fatalf("unexpected stderr: %q", stderr)
			}
			req := srv.lastReq(t)
			if req.Method != tc.wantMethod {
				t.Fatalf("method = %q, want %q", req.Method, tc.wantMethod)
			}
			for k, wantVal := range tc.expectParams {
				gotVal, ok := req.Params[k]
				if !ok {
					t.Errorf("missing param %q in %v", k, req.Params)
					continue
				}
				if !reflect.DeepEqual(gotVal, wantVal) {
					t.Errorf("param %q = %#v, want %#v", k, gotVal, wantVal)
				}
			}
			for _, k := range tc.absentParams {
				if v, ok := req.Params[k]; ok {
					t.Errorf("unexpected param %q = %#v", k, v)
				}
			}
		})
	}
}

func TestTurnWatchExtendedTimeout(t *testing.T) {
	t.Run("timeout calculation enforces timeout_ms + 5000ms floor unless user sets larger --timeout", func(t *testing.T) {
		cases := []struct {
			name      string
			base      time.Duration
			timeoutMS optInt64
			want      time.Duration
		}{
			{
				name:      "default 5s + omitted timeout_ms (25s default) -> 30s",
				base:      DefaultTimeout,
				timeoutMS: optInt64{},
				want:      30 * time.Second,
			},
			{
				name:      "default 5s + timeout_ms 10000 -> 15s",
				base:      DefaultTimeout,
				timeoutMS: optInt64{set: true, val: 10000},
				want:      15 * time.Second,
			},
			{
				name:      "default 5s + timeout_ms 60000 -> 65s",
				base:      DefaultTimeout,
				timeoutMS: optInt64{set: true, val: 60000},
				want:      65 * time.Second,
			},
			{
				name:      "default 5s + timeout_ms 0 -> 5s",
				base:      DefaultTimeout,
				timeoutMS: optInt64{set: true, val: 0},
				want:      5 * time.Second,
			},
			{
				name:      "explicit larger --timeout 45s preserved over 15s floor",
				base:      45 * time.Second,
				timeoutMS: optInt64{set: true, val: 10000},
				want:      45 * time.Second,
			},
			{
				name:      "explicit smaller --timeout 100ms raised to timeout_ms + 5000ms",
				base:      100 * time.Millisecond,
				timeoutMS: optInt64{set: true, val: 200},
				want:      5200 * time.Millisecond,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := resolveWatchClientTimeout(tc.base, tc.timeoutMS)
				if got != tc.want {
					t.Fatalf("resolveWatchClientTimeout(%v, %+v) = %v, want %v", tc.base, tc.timeoutMS, got, tc.want)
				}
			})
		}
	})

	t.Run("end-to-end turn watch survives beyond short --timeout when server delays", func(t *testing.T) {
		srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			return okFrame(req.ID, map[string]any{
				"events":    []any{},
				"next_seq":  nil,
				"timed_out": true,
			}), 120 * time.Millisecond, false
		})

		// Sanity check: regular RPC with --timeout 30ms fails against 120ms server delay.
		code, _, _ := runCLI([]string{"--socket", srv.socketPath, "--timeout", "30ms", "health"}, "")
		if code != ExitUsageConn {
			t.Fatalf("expected regular RPC with 30ms timeout to fail, got exit %d", code)
		}

		// turn watch extends client read timeout to at least timeout_ms + 5000ms, so 120ms succeeds.
		code, stdout, stderr := runCLI([]string{
			"--socket", srv.socketPath, "--timeout", "30ms",
			"turn", "watch", "--goal", "g1", "--after-seq", "0", "--timeout-ms", "200",
		}, "")
		if code != ExitOK {
			t.Fatalf("turn watch with leading --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}

		// Also works when --timeout appears after turn watch.
		code, stdout, stderr = runCLI([]string{
			"turn", "watch", "--goal", "g1", "--timeout-ms", "200",
			"--socket", srv.socketPath, "--timeout", "30ms",
		}, "")
		if code != ExitOK {
			t.Fatalf("turn watch with trailing --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})
}

func TestV02ValidationErrorsAndHelp(t *testing.T) {
	badInvocations := []struct {
		name string
		args []string
	}{
		{"task wait missing id", []string{"task", "wait", "--status", "waiting_human"}},
		{"task wait missing status", []string{"task", "wait", "t1"}},
		{"task wait invalid status", []string{"task", "wait", "t1", "--status", "paused"}},
		{"task wait non-positive resume-at-ms", []string{"task", "wait", "t1", "--status", "waiting_external", "--resume-at-ms", "0"}},
		{"task wait negative if-ledger-seq", []string{"task", "wait", "t1", "--status", "waiting_human", "--if-ledger-seq", "-1"}},
		{"task requeue missing id", []string{"task", "requeue"}},
		{"task requeue negative delay-ms", []string{"task", "requeue", "t1", "--delay-ms", "-5"}},
		{"task requeue negative not-before-ms", []string{"task", "requeue", "t1", "--not-before-ms", "-1"}},
		{"task requeue negative if-ledger-seq", []string{"task", "requeue", "t1", "--if-ledger-seq", "-2"}},
		{"turn watch negative after-seq", []string{"turn", "watch", "--after-seq", "-1"}},
		{"turn watch negative timeout-ms", []string{"turn", "watch", "--timeout-ms", "-10"}},
		{"turn watch zero limit", []string{"turn", "watch", "--limit", "0"}},
		{"verify decide missing gate-id", []string{"verify", "decide", "--decision", "approve", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide missing decision", []string{"verify", "decide", "g1", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide invalid decision", []string{"verify", "decide", "g1", "--decision", "defer", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide missing actor", []string{"verify", "decide", "g1", "--decision", "approve", "--effect-id", "e1"}},
		{"verify decide missing effect-id", []string{"verify", "decide", "g1", "--decision", "approve", "--actor", "a"}},
		{"verify decide negative if-ledger-seq", []string{"verify", "decide", "g1", "--decision", "approve", "--actor", "a", "--effect-id", "e1", "--if-ledger-seq", "-1"}},
		{"budget release missing selector", []string{"budget", "release", "--reason", "oops"}},
		{"budget admit reserve missing effect-id", []string{"budget", "admit", "--goal", "g1", "--units", "10", "--reserve"}},
		{"goal create negative max-no-progress-turns", []string{"goal", "create", "--title", "x", "--max-no-progress-turns", "-1"}},
		{"goal create invalid circuit-breaker-action", []string{"goal", "create", "--title", "x", "--circuit-breaker-action", "abort"}},
		{"goal create non-object spec with circuit-breaker-action", []string{"goal", "create", "--title", "x", "--spec", "[1,2]", "--circuit-breaker-action", "paused"}},
		{"goal transition non-positive resume-at-ms", []string{"goal", "transition", "g1", "waiting_external", "--resume-at-ms", "0"}},
		{"goal transition negative if-ledger-seq", []string{"goal", "transition", "g1", "active", "--if-ledger-seq", "-1"}},
		{"task add zero max-attempts", []string{"task", "add", "--goal", "g1", "--title", "x", "--max-attempts", "0"}},
		{"task add negative not-before-ms", []string{"task", "add", "--goal", "g1", "--title", "x", "--not-before-ms", "-1"}},
		{"task fail invalid failure-class", []string{"task", "fail", "t1", "--failure-class", "transient"}},
		{"task fail negative delay-ms", []string{"task", "fail", "t1", "--delay-ms", "-1"}},
		{"turn settle invalid failure-class", []string{"turn", "settle", "--turn", "t1", "--effect-id", "e1", "--failure-class", "bad"}},
		{"turn settle negative if-ledger-seq", []string{"turn", "settle", "--turn", "t1", "--effect-id", "e1", "--if-ledger-seq", "-1"}},
		{"verify register invalid kind", []string{"verify", "register", "--goal", "g1", "--name", "n", "--kind", "manual"}},
		{"verify register negative if-ledger-seq", []string{"verify", "register", "--goal", "g1", "--name", "n", "--if-ledger-seq", "-1"}},
		{"lease sweep negative backoff-ms", []string{"lease", "sweep", "--backoff-ms", "-1"}},
	}
	for _, tc := range badInvocations {
		t.Run(tc.name, func(t *testing.T) {
			code, _, stderr := runCLI(tc.args, "")
			if code != ExitUsageConn {
				t.Fatalf("args=%v exit=%d, want %d (stderr=%q)", tc.args, code, ExitUsageConn, stderr)
			}
			if strings.TrimSpace(stderr) == "" {
				t.Fatalf("expected error message on stderr for args=%v", tc.args)
			}
		})
	}

	helpInvocations := [][]string{
		{"task", "wait", "--help"},
		{"task", "requeue", "--help"},
		{"turn", "watch", "--help"},
		{"budget", "release", "--help"},
		{"verify", "decide", "--help"},
		{"verify", "register", "--help"},
		{"board", "--help"},
		{"board", "register", "--help"},
		{"board", "post", "--help"},
		{"board", "read", "--help"},
		{"board", "wait", "--help"},
		{"board", "snapshot", "--help"},
	}
	for _, argv := range helpInvocations {
		code, stdout, stderr := runCLI(argv, "")
		if code != ExitOK || !strings.Contains(stdout, "Usage:") {
			t.Fatalf("help argv=%v failed: code=%d stdout=%q stderr=%q", argv, code, stdout, stderr)
		}
	}
}

func TestV03BoardSubcommandsAndValidation(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, map[string]any{
			"echo_method": req.Method,
			"echo_params": req.Params,
		}), 0, false
	})

	cases := []struct {
		name         string
		args         []string
		wantMethod   string
		expectParams map[string]any
		absentParams []string
	}{
		{
			name: "board register full flags",
			args: []string{
				"--socket", srv.socketPath, "board", "register",
				"--goal", "g1", "--agent", "worker-1",
				"--role", "reviewer", "--state", "working",
				"--channels", "main,backend", "--mentions-only=false",
			},
			wantMethod: "board.register",
			expectParams: map[string]any{
				"goal_id":       "g1",
				"agent_id":      "worker-1",
				"role":          "reviewer",
				"state":         "working",
				"channels":      []any{"main", "backend"},
				"mentions_only": false,
			},
		},
		{
			name:       "board register minimal defaults",
			args:       []string{"--socket", srv.socketPath, "board", "register", "--goal", "g1", "--agent", "w2"},
			wantMethod: "board.register",
			expectParams: map[string]any{
				"goal_id":  "g1",
				"agent_id": "w2",
			},
			absentParams: []string{"role", "state", "channels", "mentions_only"},
		},
		{
			name: "board post all flags with positional body",
			args: []string{
				"--socket", srv.socketPath, "board", "post",
				"--goal", "g1", "--sender", "worker-1",
				"--channel", "backend", "--mention", "reviewer,coordinator",
				"--kind", "handoff", "--refs", "12,15",
				"--artifact", "artifact://sha256/abc (report.md, 4KB)",
				"--artifact", "logs/build.txt",
				"--visibility", "agent_only",
				"--if-channel-seq", "15",
				"--effect-id", "eff-post-1",
				"--strict-mentions=false",
				"PR ready for review",
			},
			wantMethod: "board.post",
			expectParams: map[string]any{
				"goal_id":         "g1",
				"sender":          "worker-1",
				"channel":         "backend",
				"mentions":        []any{"reviewer", "coordinator"},
				"kind":            "handoff",
				"refs":            []any{float64(12), float64(15)},
				"artifacts":       []any{"artifact://sha256/abc (report.md, 4KB)", "logs/build.txt"},
				"visibility":      "agent_only",
				"if_channel_seq":  float64(15),
				"effect_id":       "eff-post-1",
				"strict_mentions": false,
				"body":            "PR ready for review",
			},
		},
		{
			name:       "board post minimal with --body",
			args:       []string{"--socket", srv.socketPath, "board", "post", "--goal", "g1", "--sender", "w1", "--body", "all green"},
			wantMethod: "board.post",
			expectParams: map[string]any{
				"goal_id": "g1",
				"sender":  "w1",
				"body":    "all green",
			},
			absentParams: []string{"channel", "mentions", "kind", "refs", "artifacts", "visibility", "if_channel_seq", "effect_id", "strict_mentions"},
		},
		{
			name: "board read incremental with advance-cursor",
			args: []string{
				"--socket", srv.socketPath, "board", "read",
				"--goal", "g1", "--agent", "worker-1",
				"--channel", "main", "--after-seq", "10",
				"--kinds", "done,blocker", "--limit", "25",
				"--max-bytes", "8192", "--advance-cursor",
			},
			wantMethod: "board.read",
			expectParams: map[string]any{
				"goal_id":        "g1",
				"agent_id":       "worker-1",
				"channel":        "main",
				"after_seq":      float64(10),
				"kinds":          []any{"done", "blocker"},
				"limit":          float64(25),
				"max_bytes":      float64(8192),
				"advance_cursor": true,
			},
			absentParams: []string{"seqs"},
		},
		{
			name: "board read point citation seqs",
			args: []string{
				"--socket", srv.socketPath, "board", "read",
				"--goal", "g1", "--seqs", "12,15",
			},
			wantMethod: "board.read",
			expectParams: map[string]any{
				"goal_id": "g1",
				"seqs":    []any{float64(12), float64(15)},
			},
			absentParams: []string{"agent_id", "after_seq", "advance_cursor"},
		},
		{
			name: "board wait all flags",
			args: []string{
				"--socket", srv.socketPath, "board", "wait",
				"--goal", "g1", "--agent", "worker-1",
				"--channels", "main,backend", "--after-seq", "7",
				"--mentions-only=false", "--timeout-ms", "12000", "--limit", "30",
			},
			wantMethod: "board.watch",
			expectParams: map[string]any{
				"goal_id":       "g1",
				"agent_id":      "worker-1",
				"channels":      []any{"main", "backend"},
				"after_seq":     float64(7),
				"mentions_only": false,
				"timeout_ms":    float64(12000),
				"limit":         float64(30),
			},
		},
		{
			name:       "board watch alias omits optional defaults",
			args:       []string{"--socket", srv.socketPath, "board", "watch", "--goal", "g1", "--agent", "w1"},
			wantMethod: "board.watch",
			expectParams: map[string]any{
				"goal_id":  "g1",
				"agent_id": "w1",
			},
			absentParams: []string{"channels", "after_seq", "mentions_only", "timeout_ms", "limit"},
		},
		{
			name: "board snapshot all flags with no-messages",
			args: []string{
				"--socket", srv.socketPath, "board", "snapshot",
				"--goal", "g1", "--agent", "worker-1", "--channel", "main",
				"--since-seq", "5", "--no-messages", "--message-limit", "10", "--max-bytes", "4096",
			},
			wantMethod: "board.snapshot",
			expectParams: map[string]any{
				"goal_id":          "g1",
				"agent_id":         "worker-1",
				"channel":          "main",
				"since_seq":        float64(5),
				"include_messages": false,
				"message_limit":    float64(10),
				"max_bytes":        float64(4096),
			},
		},
		{
			name:       "board snapshot minimal",
			args:       []string{"--socket", srv.socketPath, "board", "snapshot", "g1"},
			wantMethod: "board.snapshot",
			expectParams: map[string]any{
				"goal_id": "g1",
			},
			absentParams: []string{"agent_id", "channel", "since_seq", "include_messages", "max_bytes"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(tc.args, "")
			if code != ExitOK {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, ExitOK, stdout, stderr)
			}
			if stderr != "" {
				t.Fatalf("unexpected stderr: %q", stderr)
			}
			req := srv.lastReq(t)
			if req.Method != tc.wantMethod {
				t.Fatalf("method = %q, want %q", req.Method, tc.wantMethod)
			}
			for k, wantVal := range tc.expectParams {
				gotVal, ok := req.Params[k]
				if !ok {
					t.Errorf("missing param %q in %v", k, req.Params)
					continue
				}
				if !reflect.DeepEqual(gotVal, wantVal) {
					t.Errorf("param %q = %#v, want %#v", k, gotVal, wantVal)
				}
			}
			for _, k := range tc.absentParams {
				if v, ok := req.Params[k]; ok {
					t.Errorf("unexpected param %q = %#v", k, v)
				}
			}
		})
	}

	t.Run("board wait auto-extends socket timeout past short --timeout", func(t *testing.T) {
		slowSrv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			return okFrame(req.ID, map[string]any{
				"messages":  []any{},
				"head_seq":  3,
				"timed_out": true,
			}), 120 * time.Millisecond, false
		})

		code, _, _ := runCLI([]string{"--socket", slowSrv.socketPath, "--timeout", "30ms", "health"}, "")
		if code != ExitUsageConn {
			t.Fatalf("expected regular RPC with 30ms timeout to fail, got exit %d", code)
		}

		// Leading --timeout extended to max(30ms, 200ms + 5000ms).
		code, stdout, stderr := runCLI([]string{
			"--socket", slowSrv.socketPath, "--timeout", "30ms",
			"board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "200",
		}, "")
		if code != ExitOK {
			t.Fatalf("board wait with leading --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}

		// Trailing --timeout also extended cleanly.
		code, stdout, stderr = runCLI([]string{
			"board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "200",
			"--socket", slowSrv.socketPath, "--timeout", "30ms",
		}, "")
		if code != ExitOK {
			t.Fatalf("board wait with trailing --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("board validation errors exit 2", func(t *testing.T) {
		bad := []struct {
			name string
			args []string
		}{
			{"board missing subcommand", []string{"board"}},
			{"board unknown subcommand", []string{"board", "bogus"}},
			{"register missing goal", []string{"board", "register", "--agent", "w1"}},
			{"register missing agent", []string{"board", "register", "--goal", "g1"}},
			{"register invalid state", []string{"board", "register", "--goal", "g1", "--agent", "w1", "--state", "idle"}},
			{"post missing goal", []string{"board", "post", "--sender", "w1", "hi"}},
			{"post missing sender", []string{"board", "post", "--goal", "g1", "hi"}},
			{"post empty body", []string{"board", "post", "--goal", "g1", "--sender", "w1", "   "}},
			{"post invalid kind", []string{"board", "post", "--goal", "g1", "--sender", "w1", "--kind", "chat", "hi"}},
			{"post invalid visibility", []string{"board", "post", "--goal", "g1", "--sender", "w1", "--visibility", "secret", "hi"}},
			{"post negative if-channel-seq", []string{"board", "post", "--goal", "g1", "--sender", "w1", "--if-channel-seq", "-1", "hi"}},
			{"post invalid refs", []string{"board", "post", "--goal", "g1", "--sender", "w1", "--refs", "0", "hi"}},
			{"post non-numeric refs", []string{"board", "post", "--goal", "g1", "--sender", "w1", "--refs", "abc", "hi"}},
			{"read missing goal", []string{"board", "read"}},
			{"read advance-cursor without agent", []string{"board", "read", "--goal", "g1", "--advance-cursor"}},
			{"read negative after-seq", []string{"board", "read", "--goal", "g1", "--after-seq", "-1"}},
			{"read zero limit", []string{"board", "read", "--goal", "g1", "--limit", "0"}},
			{"read zero max-bytes", []string{"board", "read", "--goal", "g1", "--max-bytes", "0"}},
			{"read invalid seqs", []string{"board", "read", "--goal", "g1", "--seqs", "-3"}},
			{"read invalid kinds", []string{"board", "read", "--goal", "g1", "--kinds", "badkind"}},
			{"wait missing goal", []string{"board", "wait", "--agent", "w1"}},
			{"wait missing agent", []string{"board", "wait", "--goal", "g1"}},
			{"wait negative after-seq", []string{"board", "wait", "--goal", "g1", "--agent", "w1", "--after-seq", "-1"}},
			{"wait negative timeout-ms", []string{"board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "-1"}},
			{"wait zero limit", []string{"board", "wait", "--goal", "g1", "--agent", "w1", "--limit", "0"}},
			{"snapshot missing goal", []string{"board", "snapshot"}},
			{"snapshot negative since-seq", []string{"board", "snapshot", "--goal", "g1", "--since-seq", "-1"}},
			{"snapshot zero max-bytes", []string{"board", "snapshot", "--goal", "g1", "--max-bytes", "0"}},
			{"snapshot zero message-limit", []string{"board", "snapshot", "--goal", "g1", "--message-limit", "0"}},
		}
		for _, tc := range bad {
			t.Run(tc.name, func(t *testing.T) {
				code, _, stderr := runCLI(tc.args, "")
				if code != ExitUsageConn {
					t.Fatalf("args=%v exit=%d, want %d (stderr=%q)", tc.args, code, ExitUsageConn, stderr)
				}
				if strings.TrimSpace(stderr) == "" {
					t.Fatalf("expected stderr error for args=%v", tc.args)
				}
			})
		}
	})
}

func TestV04SubcommandsFlagsAndValidation(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, map[string]any{
			"echo_method": req.Method,
			"echo_params": req.Params,
		}), 0, false
	})

	cases := []struct {
		name         string
		args         []string
		wantMethod   string
		expectParams map[string]any
		absentParams []string
	}{
		{
			name: "task add with role and tags",
			args: []string{
				"--socket", srv.socketPath, "task", "add",
				"--goal", "g1", "--title", "Review PR",
				"--role", "reviewer", "--tags", "go,security, go",
			},
			wantMethod: "task.add",
			expectParams: map[string]any{
				"goal_id": "g1",
				"title":   "Review PR",
				"role":    "reviewer",
				"tags":    []any{"go", "security", "go"},
			},
		},
		{
			name: "task list with role and tag",
			args: []string{
				"--socket", srv.socketPath, "task", "list",
				"--goal", "g1", "--ready-only", "--role", "builder", "--tag", "go",
			},
			wantMethod: "task.list",
			expectParams: map[string]any{
				"goal_id":    "g1",
				"ready_only": true,
				"role":       "builder",
				"tag":        "go",
			},
		},
		{
			name: "task claim with role",
			args: []string{
				"--socket", srv.socketPath, "task", "claim", "t1",
				"--owner", "builder-w1", "--role", "builder", "--fencing-token", "3",
			},
			wantMethod: "task.claim",
			expectParams: map[string]any{
				"id":            "t1",
				"owner":         "builder-w1",
				"role":          "builder",
				"fencing_token": float64(3),
			},
		},
		{
			name: "verify register-gate with require-independent-reviewer",
			args: []string{
				"--socket", srv.socketPath, "verify", "register-gate",
				"--goal", "g1", "--name", "code-review", "--kind", "automated",
				"--task-id", "t1", "--require-independent-reviewer",
			},
			wantMethod: "verify.register_gate",
			expectParams: map[string]any{
				"goal_id":                      "g1",
				"name":                         "code-review",
				"kind":                         "automated",
				"task_id":                      "t1",
				"required":                     true,
				"require_independent_reviewer": true,
			},
		},
		{
			name: "verify record-result with subject-sha actor artifacts and allow-self-review",
			args: []string{
				"--socket", srv.socketPath, "verify", "record-result",
				"--gate", "gate-1", "--goal", "g1", "--passed=true",
				"--subject-sha", "abc123def456",
				"--actor", "reviewer-1",
				"--artifacts", "artifact://sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/manifest.json,artifact://sha256/fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210/diff.patch",
				"--allow-self-review=false",
			},
			wantMethod: "verify.record_result",
			expectParams: map[string]any{
				"gate_id":           "gate-1",
				"goal_id":           "g1",
				"passed":            true,
				"subject_sha":       "abc123def456",
				"actor":             "reviewer-1",
				"allow_self_review": false,
				"artifact_refs": []any{
					"artifact://sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/manifest.json",
					"artifact://sha256/fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210/diff.patch",
				},
			},
		},
		{
			name: "verify decide-human with subject-sha and allow-self-review",
			args: []string{
				"--socket", srv.socketPath, "verify", "decide-human", "gate-h1",
				"--decision", "approve", "--actor", "alice", "--effect-id", "eff-h1",
				"--subject-sha", "deadbeef", "--allow-self-review",
			},
			wantMethod: "verify.decide_human",
			expectParams: map[string]any{
				"gate_id":           "gate-h1",
				"decision":          "approve",
				"actor":             "alice",
				"effect_id":         "eff-h1",
				"subject_sha":       "deadbeef",
				"allow_self_review": true,
			},
		},
		{
			name: "verify list-results all flags",
			args: []string{
				"--socket", srv.socketPath, "verify", "list-results",
				"--goal", "g1", "--gate", "gate-1", "--task", "t1", "--limit", "15",
			},
			wantMethod: "verify.list_results",
			expectParams: map[string]any{
				"goal_id": "g1",
				"gate_id": "gate-1",
				"task_id": "t1",
				"limit":   float64(15),
			},
		},
		{
			name: "verify list-results minimal positional",
			args: []string{
				"--socket", srv.socketPath, "verify", "list-results", "g1",
			},
			wantMethod:   "verify.list_results",
			expectParams: map[string]any{"goal_id": "g1"},
			absentParams: []string{"gate_id", "task_id", "limit"},
		},
		{
			name: "verify evaluate with expected-subject-sha",
			args: []string{
				"--socket", srv.socketPath, "verify", "evaluate", "g1",
				"--expected-subject-sha", "cafebabe", "--strict",
			},
			wantMethod: "verify.evaluate",
			expectParams: map[string]any{
				"goal_id":              "g1",
				"expected_subject_sha": "cafebabe",
				"strict":               true,
			},
		},
		{
			name: "board read with visibility human",
			args: []string{
				"--socket", srv.socketPath, "board", "read",
				"--goal", "g1", "--visibility", "human",
			},
			wantMethod: "board.read",
			expectParams: map[string]any{
				"goal_id":           "g1",
				"visibility_filter": "human",
			},
		},
		{
			name: "board watch with visibility agent",
			args: []string{
				"--socket", srv.socketPath, "board", "watch",
				"--goal", "g1", "--agent", "w1", "--visibility", "agent",
			},
			wantMethod: "board.watch",
			expectParams: map[string]any{
				"goal_id":           "g1",
				"agent_id":          "w1",
				"visibility_filter": "agent",
			},
		},
		{
			name: "board snapshot with visibility all",
			args: []string{
				"--socket", srv.socketPath, "board", "snapshot",
				"--goal", "g1", "--visibility", "all",
			},
			wantMethod: "board.snapshot",
			expectParams: map[string]any{
				"goal_id":           "g1",
				"visibility_filter": "all",
			},
		},
		{
			name: "auth status",
			args: []string{
				"--socket", srv.socketPath, "auth", "status", "--principal", "svc:github",
			},
			wantMethod: "auth.status",
			expectParams: map[string]any{
				"principal": "svc:github",
			},
		},
		{
			name: "auth lease all flags",
			args: []string{
				"--socket", srv.socketPath, "auth", "lease",
				"--principal", "svc:github",
				"--scopes", "repo:read,pr:write",
				"--min-validity-ms", "60000",
				"--ttl-ms", "300000",
			},
			wantMethod: "auth.lease",
			expectParams: map[string]any{
				"principal":       "svc:github",
				"scopes":          []any{"repo:read", "pr:write"},
				"min_validity_ms": float64(60000),
				"ttl_ms":          float64(300000),
			},
		},
		{
			name: "auth lease minimal positional",
			args: []string{
				"--socket", srv.socketPath, "auth", "lease", "svc:codex",
			},
			wantMethod:   "auth.lease",
			expectParams: map[string]any{"principal": "svc:codex"},
			absentParams: []string{"scopes", "min_validity_ms", "ttl_ms"},
		},
		{
			name: "auth revoke with generation",
			args: []string{
				"--socket", srv.socketPath, "auth", "revoke",
				"--principal", "svc:github", "--generation", "4",
			},
			wantMethod: "auth.revoke",
			expectParams: map[string]any{
				"principal":  "svc:github",
				"generation": float64(4),
			},
		},
		{
			name: "auth revoke without generation",
			args: []string{
				"--socket", srv.socketPath, "auth", "revoke", "svc:github",
			},
			wantMethod:   "auth.revoke",
			expectParams: map[string]any{"principal": "svc:github"},
			absentParams: []string{"generation"},
		},
		{
			name: "turn event with progress-probe",
			args: []string{
				"--socket", srv.socketPath, "turn", "event",
				"--goal", "g1", "--turn", "turn-1", "--kind", "progress_probe",
				"--progress-probe", `{"action_key":"a1","state_changed":false,"artifact_changed":false}`,
			},
			wantMethod: "turn.record_event",
			expectParams: map[string]any{
				"goal_id": "g1",
				"turn_id": "turn-1",
				"kind":    "progress_probe",
				"progress_probe": map[string]any{
					"action_key":       "a1",
					"state_changed":    false,
					"artifact_changed": false,
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(tc.args, "")
			if code != ExitOK {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, ExitOK, stdout, stderr)
			}
			if stderr != "" {
				t.Fatalf("unexpected stderr: %q", stderr)
			}
			req := srv.lastReq(t)
			if req.Method != tc.wantMethod {
				t.Fatalf("method = %q, want %q", req.Method, tc.wantMethod)
			}
			for k, wantVal := range tc.expectParams {
				gotVal, ok := req.Params[k]
				if !ok {
					t.Errorf("missing param %q in %v", k, req.Params)
					continue
				}
				if !reflect.DeepEqual(gotVal, wantVal) {
					t.Errorf("param %q = %#v, want %#v", k, gotVal, wantVal)
				}
			}
			for _, k := range tc.absentParams {
				if v, ok := req.Params[k]; ok {
					t.Errorf("unexpected param %q = %#v", k, v)
				}
			}
		})
	}

	t.Run("v04 validation errors exit 2", func(t *testing.T) {
		bad := []struct {
			name string
			args []string
		}{
			{"auth missing subcommand", []string{"auth"}},
			{"auth unknown subcommand", []string{"auth", "bogus"}},
			{"auth status missing principal", []string{"auth", "status"}},
			{"auth lease missing principal", []string{"auth", "lease"}},
			{"auth lease negative min-validity-ms", []string{"auth", "lease", "--principal", "p1", "--min-validity-ms", "-1"}},
			{"auth lease zero ttl-ms", []string{"auth", "lease", "--principal", "p1", "--ttl-ms", "0"}},
			{"auth revoke missing principal", []string{"auth", "revoke"}},
			{"auth revoke zero generation", []string{"auth", "revoke", "--principal", "p1", "--generation", "0"}},
			{"verify list-results missing goal", []string{"verify", "list-results"}},
			{"verify list-results zero limit", []string{"verify", "list-results", "--goal", "g1", "--limit", "0"}},
			{"board read invalid visibility", []string{"board", "read", "--goal", "g1", "--visibility", "public"}},
			{"board watch invalid visibility", []string{"board", "watch", "--goal", "g1", "--agent", "w1", "--visibility", "secret"}},
			{"board snapshot invalid visibility", []string{"board", "snapshot", "--goal", "g1", "--visibility", "agent_only"}},
			{"daemon start negative sweep-interval-ms", []string{"daemon", "start", "--sweep-interval-ms", "-5"}},
			{"turn event invalid progress-probe json", []string{"turn", "event", "--goal", "g1", "--kind", "p", "--progress-probe", "{bad"}},
		}
		for _, tc := range bad {
			t.Run(tc.name, func(t *testing.T) {
				code, _, stderr := runCLI(tc.args, "")
				if code != ExitUsageConn {
					t.Fatalf("args=%v exit=%d, want %d (stderr=%q)", tc.args, code, ExitUsageConn, stderr)
				}
				if strings.TrimSpace(stderr) == "" {
					t.Fatalf("expected stderr error for args=%v", tc.args)
				}
			})
		}
	})

	t.Run("v04 help invocations", func(t *testing.T) {
		for _, argv := range [][]string{
			{"auth", "--help"},
			{"auth", "status", "--help"},
			{"auth", "lease", "--help"},
			{"auth", "revoke", "--help"},
			{"verify", "list-results", "--help"},
			{"verify", "register-gate", "--help"},
			{"verify", "record-result", "--help"},
			{"verify", "decide-human", "--help"},
		} {
			code, stdout, stderr := runCLI(argv, "")
			if code != ExitOK || !strings.Contains(stdout, "Usage:") {
				t.Fatalf("help argv=%v failed: code=%d stdout=%q stderr=%q", argv, code, stdout, stderr)
			}
		}
	})
}
