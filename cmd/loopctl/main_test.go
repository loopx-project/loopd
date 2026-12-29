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

type (
	M = map[string]any
	A = []any
	S = []string
)

type recordedReq struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	Params M      `json:"params"`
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
	if p := filepath.Join(t.TempDir(), name); len(p) <= 95 {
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
	srv := &testUDSServer{socketPath: sock, ln: ln}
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
						resp, _ := json.Marshal(M{"id": nil, "ok": false, "error": M{"code": "INVALID_ARGUMENT", "message": err.Error()}})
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
	t.Cleanup(func() { _ = ln.Close(); srv.wg.Wait(); _ = os.Remove(sock) })
	return srv
}

func startEchoUDS(t *testing.T) *testUDSServer {
	t.Helper()
	return startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, M{"echo_method": req.Method, "echo_params": req.Params}), 0, false
	})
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
	b, _ := json.Marshal(M{"id": id, "ok": true, "result": result})
	return b
}

func errFrame(id, code, msg string, details any) []byte {
	errObj := M{"code": code, "message": msg}
	if details != nil {
		errObj["details"] = details
	}
	b, _ := json.Marshal(M{"id": id, "ok": false, "error": errObj})
	return b
}

func runCLI(args S, stdin string) (int, string, string) {
	var outBuf, errBuf bytes.Buffer
	return Run(args, strings.NewReader(stdin), &outBuf, &errBuf), outBuf.String(), errBuf.String()
}

type cliCase struct {
	name   string
	args   S
	stdin  string
	method string
	expect M
	absent S
	raw    bool
}

func runCLICases(t *testing.T, srv *testUDSServer, cases []cliCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := tc.args
			if !tc.raw {
				args = append(S{"--socket", srv.socketPath}, args...)
			}
			code, stdout, stderr := runCLI(args, tc.stdin)
			if code != ExitOK || stderr != "" {
				t.Fatalf("exit=%d stderr=%q stdout=%q", code, stderr, stdout)
			}
			var decoded M
			if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
				t.Fatalf("stdout invalid JSON: %v (%q)", err, stdout)
			}
			req := srv.lastReq(t)
			if req.Method != tc.method {
				t.Fatalf("method = %q, want %q", req.Method, tc.method)
			}
			for k, wantVal := range tc.expect {
				if gotVal, ok := req.Params[k]; !ok {
					t.Errorf("missing param %q in %v", k, req.Params)
				} else if !reflect.DeepEqual(gotVal, wantVal) {
					t.Errorf("param %q = %#v, want %#v", k, gotVal, wantVal)
				}
			}
			for _, k := range tc.absent {
				if v, ok := req.Params[k]; ok {
					t.Errorf("unexpected param %q = %#v", k, v)
				}
			}
		})
	}
}

type badCase struct {
	name string
	args S
}

func assertBadCLI(t *testing.T, cases []badCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, stderr := runCLI(tc.args, "")
			if code != ExitUsageConn || strings.TrimSpace(stderr) == "" {
				t.Fatalf("args=%v exit=%d stderr=%q", tc.args, code, stderr)
			}
		})
	}
}

func assertHelpCLI(t *testing.T, invs []S) {
	t.Helper()
	for _, argv := range invs {
		if code, stdout, stderr := runCLI(argv, ""); code != ExitOK || !strings.Contains(stdout, "Usage:") {
			t.Fatalf("help argv=%v failed: code=%d stdout=%q stderr=%q", argv, code, stdout, stderr)
		}
	}
}

func TestAllSubcommandsAndMethods(t *testing.T) {
	srv := startEchoUDS(t)
	runCLICases(t, srv, []cliCase{
		{name: "health", args: S{"health"}, method: "system.health"},
		{name: "stats with trailing socket flag", args: S{"stats", "--socket", srv.socketPath}, method: "system.stats", raw: true},
		{name: "shutdown", args: S{"-s", srv.socketPath, "shutdown"}, method: "system.shutdown", raw: true},
		{name: "rpc inline json", args: S{"rpc", "custom.ping", `{"n":42}`, "--socket", srv.socketPath}, method: "custom.ping", expect: M{"n": float64(42)}, raw: true},
		{name: "rpc stdin json", args: S{"rpc", "custom.echo", "-"}, stdin: `{"from":"stdin"}`, method: "custom.echo", expect: M{"from": "stdin"}},
		{name: "goal create positional with spec", args: S{"goal", "create", "Ship loopd v0.1", "--id", "g1", "--spec", `{"priority":1}`, "--socket", srv.socketPath}, method: "goal.create", expect: M{"id": "g1", "title": "Ship loopd v0.1"}, raw: true},
		{name: "goal get", args: S{"goal", "get", "g1"}, method: "goal.get", expect: M{"id": "g1"}},
		{name: "goal list", args: S{"goal", "list", "--status", "active", "--limit", "10", "--offset", "2"}, method: "goal.list", expect: M{"status": "active", "limit": float64(10), "offset": float64(2)}},
		{name: "goal transition", args: S{"goal", "transition", "g1", "active", "--expected-version", "1"}, method: "goal.transition", expect: M{"id": "g1", "to_status": "active", "expected_version": float64(1)}},
		{name: "task add with deps", args: S{"task", "add", "--goal", "g1", "--title", "Write CLI", "--depends-on", "t1,t2", "--payload", `{"lang":"go"}`}, method: "task.add", expect: M{"goal_id": "g1", "title": "Write CLI"}},
		{name: "task get", args: S{"task", "get", "t3"}, method: "task.get", expect: M{"id": "t3"}},
		{name: "task list", args: S{"task", "list", "--goal", "g1", "--status", "pending", "--owner", "a1", "--limit", "5"}, method: "task.list", expect: M{"goal_id": "g1", "status": "pending", "owner": "a1", "limit": float64(5)}},
		{name: "task claim", args: S{"task", "claim", "t3", "--owner", "agent-1", "--fencing-token", "7", "--expected-version", "2"}, method: "task.claim", expect: M{"id": "t3", "owner": "agent-1", "fencing_token": float64(7), "expected_version": float64(2)}},
		{name: "task complete", args: S{"task", "complete", "t3", "--owner", "agent-1", "--result", `{"ok":true}`}, method: "task.complete", expect: M{"id": "t3", "owner": "agent-1"}},
		{name: "task fail", args: S{"task", "fail", "t3", "--reason", "timeout"}, method: "task.fail", expect: M{"id": "t3", "error": "timeout"}},
		{name: "task supersede", args: S{"task", "supersede", "t3", "--by", "t4", "--title", "Replacement", "--fencing-token", "5"}, method: "task.supersede", expect: M{"id": "t3", "new_task_id": "t4", "title": "Replacement", "fencing_token": float64(5)}},
		{name: "lease acquire", args: S{"lease", "acquire", "task:t3", "--owner", "agent-1", "--ttl-ms", "15000"}, method: "lease.acquire", expect: M{"resource_key": "task:t3", "owner": "agent-1", "ttl_ms": float64(15000)}},
		{name: "lease renew", args: S{"lease", "renew", "task:t3", "--owner", "agent-1", "--fencing-token", "3", "--ttl", "20s"}, method: "lease.renew", expect: M{"resource_key": "task:t3", "owner": "agent-1", "fencing_token": float64(3), "ttl_ms": float64(20000)}},
		{name: "lease release", args: S{"lease", "release", "task:t3", "--owner", "agent-1", "--token", "3"}, method: "lease.release", expect: M{"resource_key": "task:t3", "owner": "agent-1", "fencing_token": float64(3)}},
		{name: "lease sweep", args: S{"lease", "sweep", "--now-ms", "1700000000000"}, method: "lease.sweep_expired", expect: M{"now_ms": float64(1700000000000)}},
		{name: "lease sweep_expired alias", args: S{"lease", "sweep_expired"}, method: "lease.sweep_expired"},
		{name: "turn begin", args: S{"turn", "begin", "--goal", "g1", "--task", "t3", "--agent", "agent-1"}, method: "turn.begin", expect: M{"goal_id": "g1", "task_id": "t3", "agent_id": "agent-1"}},
		{name: "turn event", args: S{"turn", "event", "--goal", "g1", "--turn", "turn-1", "--kind", "tool_call", "--payload", `{"tool":"go"}`}, method: "turn.record_event", expect: M{"goal_id": "g1", "turn_id": "turn-1", "kind": "tool_call"}},
		{name: "turn record_event alias", args: S{"turn", "record_event", "turn-1", "note"}, method: "turn.record_event", expect: M{"turn_id": "turn-1", "kind": "note"}},
		{name: "turn settle", args: S{"turn", "settle", "--turn", "turn-1", "--effect-id", "eff-1", "--status", "completed", "--result", `{"tokens":12}`}, method: "turn.settle", expect: M{"turn_id": "turn-1", "effect_id": "eff-1", "status": "completed"}},
		{name: "turn recover", args: S{"turn", "recover", "--goal", "g1", "--agent", "agent-1", "--stale-before-ms", "1700000000000"}, method: "turn.recover", expect: M{"goal_id": "g1", "agent_id": "agent-1", "stale_before_ms": float64(1700000000000)}},
		{name: "turn ledger", args: S{"turn", "ledger", "--goal", "g1", "--after-seq", "5", "--limit", "50"}, method: "turn.ledger", expect: M{"goal_id": "g1", "after_seq": float64(5), "limit": float64(50)}},
		{name: "budget configure", args: S{"budget", "configure", "--goal", "g1", "--limit", "1000"}, method: "budget.configure", expect: M{"goal_id": "g1", "limit_units": float64(1000)}},
		{name: "budget admit", args: S{"budget", "admit", "g1", "--units", "25"}, method: "budget.admit", expect: M{"goal_id": "g1", "units": float64(25)}},
		{name: "budget spend with todo and replan", args: S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-2", "--units", "50", "--turn", "turn-1", "--todo", "td-1", "--replan", "rp-1", "--kind", "llm"}, method: "budget.spend", expect: M{"goal_id": "g1", "effect_id": "eff-2", "units": float64(50), "turn_id": "turn-1", "todo_id": "td-1", "replan_id": "rp-1", "kind": "llm"}},
		{name: "budget void", args: S{"budget", "void", "eff-2", "--goal", "g1", "--reason", "retry"}, method: "budget.void", expect: M{"effect_id": "eff-2", "goal_id": "g1", "reason": "retry"}},
		{name: "budget status", args: S{"budget", "status", "g1"}, method: "budget.status", expect: M{"goal_id": "g1"}},
		{name: "verify gate", args: S{"verify", "gate", "--goal", "g1", "--name", "unit-tests", "--required=true", "--spec", `{"cmd":"go test"}`}, method: "verify.register_gate", expect: M{"goal_id": "g1", "name": "unit-tests", "required": true}},
		{name: "verify record", args: S{"verify", "record", "--gate", "gate-1", "--goal", "g1", "--turn", "turn-1", "--passed=false", "--evidence", `{"exit":1}`}, method: "verify.record_result", expect: M{"gate_id": "gate-1", "goal_id": "g1", "turn_id": "turn-1", "passed": false}},
		{name: "verify eval", args: S{"verify", "eval", "g1"}, method: "verify.evaluate", expect: M{"goal_id": "g1"}},
		{name: "verify evaluate alias", args: S{"verify", "evaluate", "--goal", "g1", "--strict"}, method: "verify.evaluate", expect: M{"goal_id": "g1", "strict": true}},
	})
}

func TestExitCodesAndErrorHandling(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		switch req.Method {
		case "error.rpc":
			return errFrame(req.ID, "BUDGET_EXCEEDED", "limit reached", M{"remaining": 0}), 0, false
		case "slow.op":
			return okFrame(req.ID, M{"slow": true}), 250 * time.Millisecond, false
		case "bad.json":
			return []byte("{not-json\n"), 0, false
		case "wrong.id":
			return okFrame("different-id", M{}), 0, false
		case "eof.drop":
			return nil, 0, true
		case "large.payload":
			return okFrame(req.ID, M{"blob": strings.Repeat("x", 150*1024)}), 0, false
		default:
			return okFrame(req.ID, M{"ok": true}), 0, false
		}
	})

	t.Run("rpc error exits 1 with valid error json on stderr", func(t *testing.T) {
		code, stdout, stderr := runCLI(S{"--socket", srv.socketPath, "rpc", "error.rpc"}, "")
		if code != ExitRPCError || stdout != "" {
			t.Fatalf("exit=%d stdout=%q", code, stdout)
		}
		var errObj M
		if err := json.Unmarshal([]byte(stderr), &errObj); err != nil {
			t.Fatalf("stderr not valid JSON: %v (%q)", err, stderr)
		}
		if errObj["code"] != "BUDGET_EXCEEDED" || errObj["message"] != "limit reached" {
			t.Fatalf("errObj = %#v", errObj)
		}
	})

	t.Run("timeout exits 2 promptly", func(t *testing.T) {
		start := time.Now()
		if code, _, stderr := runCLI(S{"--socket", srv.socketPath, "--timeout", "40ms", "rpc", "slow.op"}, ""); code != ExitUsageConn {
			t.Fatalf("exit=%d want %d (stderr=%q)", code, ExitUsageConn, stderr)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("timeout took too long: %v", elapsed)
		}
	})

	t.Run("missing socket exits 2", func(t *testing.T) {
		if code, _, stderr := runCLI(S{"--socket", filepath.Join(t.TempDir(), "does-not-exist.sock"), "health"}, ""); code != ExitUsageConn {
			t.Fatalf("exit=%d stderr=%q", code, stderr)
		}
	})

	for _, tc := range []struct{ name, method string }{
		{"malformed response json exits 2", "bad.json"},
		{"mismatched response id exits 2", "wrong.id"},
		{"unexpected eof exits 2", "eof.drop"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if code, _, _ := runCLI(S{"--socket", srv.socketPath, "rpc", tc.method}, ""); code != ExitUsageConn {
				t.Fatalf("exit=%d want %d", code, ExitUsageConn)
			}
		})
	}

	t.Run("large payload over 128KB succeeds", func(t *testing.T) {
		if code, stdout, stderr := runCLI(S{"--socket", srv.socketPath, "rpc", "large.payload"}, ""); code != ExitOK || len(stdout) < 150*1024 {
			t.Fatalf("exit=%d len=%d stderr=%q", code, len(stdout), stderr)
		}
	})

	t.Run("usage errors exit 2", func(t *testing.T) {
		for _, argv := range []S{
			{}, {"unknowncmd"}, {"--timeout", "notaduration", "health"}, {"rpc"}, {"rpc", "x", "{bad"},
			{"goal"}, {"goal", "create"}, {"goal", "create", "--title", "x", "--spec", "{bad"},
			{"task", "add", "--goal", "g1"}, {"lease", "renew", "k1", "--owner", "a1"},
			{"budget", "spend", "--goal", "g1", "--units", "5"}, {"verify", "record", "--gate", "gt1", "--goal", "g1"},
		} {
			if code, _, _ := runCLI(argv, ""); code != ExitUsageConn {
				t.Errorf("argv=%v exit=%d want %d", argv, code, ExitUsageConn)
			}
		}
	})

	t.Run("env socket, pretty, envelope, help, version", func(t *testing.T) {
		t.Setenv("LOOPD_SOCKET", srv.socketPath)
		if code, stdout, _ := runCLI(S{"--pretty", "--envelope", "health"}, ""); code != ExitOK || !strings.Contains(stdout, "\n  \"ok\": true") {
			t.Fatalf("pretty envelope failed: code=%d out=%q", code, stdout)
		}
		if c, out, _ := runCLI(S{"--version"}, ""); c != ExitOK || !strings.Contains(out, Version) {
			t.Fatalf("--version failed: code=%d out=%q", c, out)
		}
		if c, out, _ := runCLI(S{"--help"}, ""); c != ExitOK || !strings.Contains(out, "Commands:") {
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

	daemonSrc := `import net from "node:net";
import fs from "node:fs";
const args = process.argv.slice(2);
let sock = "", db = "", sweepIntervalMs = null;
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
        server.close(() => { try { fs.unlinkSync(sock); } catch {} process.exit(0); });
      } else {
        conn.write(JSON.stringify({ id: req.id, ok: false, error: { code: "NOT_FOUND", message: req.method } }) + "\n");
      }
    }
  });
});
server.listen(sock);`
	if err := os.WriteFile(scriptPath, []byte(daemonSrc), 0o600); err != nil {
		t.Fatalf("write mock daemon: %v", err)
	}
	t.Cleanup(func() { _, _, _ = runCLI(S{"daemon", "stop", "--socket", sock, "--timeout", "1s"}, "") })

	if code, _, stderr := runCLI(S{"daemon", "status", "--socket", sock}, ""); code != ExitUsageConn || !strings.Contains(stderr, `"status":"stopped"`) {
		t.Fatalf("pre-start status: code=%d stderr=%q", code, stderr)
	}
	code, stdout, stderr := runCLI(S{"daemon", "start", "--socket", sock, "--db", dbPath, "--daemon-script", scriptPath, "--node", nodeBin, "--sweep-interval-ms", "250", "--log", logPath, "--timeout", "5s"}, "")
	if code != ExitOK {
		t.Fatalf("daemon start failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var startRes M
	if err := json.Unmarshal([]byte(stdout), &startRes); err != nil || startRes["status"] != "started" {
		t.Fatalf("daemon start output: err=%v res=%#v", err, startRes)
	}
	if healthObj, _ := startRes["health"].(M); healthObj["sweep_interval_ms"] != float64(250) {
		t.Fatalf("sweep_interval_ms = %v, want 250", healthObj["sweep_interval_ms"])
	}
	if code, stdout, stderr = runCLI(S{"daemon", "status", "--socket", sock}, ""); code != ExitOK || !strings.Contains(stdout, `"status":"ok"`) {
		t.Fatalf("daemon status failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if code, stdout, stderr = runCLI(S{"daemon", "start", "--socket", sock, "--db", dbPath, "--daemon-script", scriptPath, "--node", nodeBin}, ""); code != ExitOK || !strings.Contains(stdout, `"already_running":true`) {
		t.Fatalf("idempotent start failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if code, stdout, stderr = runCLI(S{"daemon", "stop", "--socket", sock, "--timeout", "3s"}, ""); code != ExitOK || !strings.Contains(stdout, `"shutting_down":true`) {
		t.Fatalf("daemon stop failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if code, _, _ = runCLI(S{"daemon", "status", "--socket", sock}, ""); code != ExitUsageConn {
		t.Fatalf("post-stop status code = %d, want %d", code, ExitUsageConn)
	}
	badScript := filepath.Join(t.TempDir(), "crash.mjs")
	_ = os.WriteFile(badScript, []byte("process.exit(1);\n"), 0o600)
	t0 := time.Now()
	if code, _, _ = runCLI(S{"daemon", "start", "--socket", sock, "--daemon-script", badScript, "--node", nodeBin, "--timeout", "3s"}, ""); code != ExitUsageConn || time.Since(t0) > 2*time.Second {
		t.Fatalf("crashing daemon: code=%d elapsed=%v", code, time.Since(t0))
	}
}

func TestCompiledBinaryColdLatency(t *testing.T) {
	srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
		return okFrame(req.ID, M{"status": "ok", "pid": os.Getpid(), "protocol_version": "v1"}), 0, false
	})
	binPath := filepath.Join(t.TempDir(), "loopctl")
	buildCmd := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", binPath, ".")
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}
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
		var res M
		if uErr := json.Unmarshal(out, &res); uErr != nil || res["status"] != "ok" {
			t.Fatalf("run %d unexpected output: %q (err=%v)", i, out, uErr)
		}
		latencies = append(latencies, dur)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[runs/2]
	p95Idx := max(0, min(runs-1, int(float64(runs)*0.95)-1))
	p95 := latencies[p95Idx]
	t.Logf("compiled loopctl health over %d runs: min=%.2fms p50=%.2fms p95=%.2fms max=%.2fms", runs, float64(latencies[0].Microseconds())/1000.0, float64(p50.Microseconds())/1000.0, float64(p95.Microseconds())/1000.0, float64(latencies[runs-1].Microseconds())/1000.0)
	if p95 > 50*time.Millisecond {
		t.Fatalf("compiled loopctl P95 latency too high: %v", p95)
	}
	_ = fmt.Sprintf("verified %d runs", runs)
}

func TestV02SubcommandsAndFlags(t *testing.T) {
	srv := startEchoUDS(t)
	runCLICases(t, srv, []cliCase{
		{name: "turn watch defaults", args: S{"turn", "watch"}, method: "turn.watch", expect: M{"after_seq": float64(0)}, absent: S{"goal_id", "timeout_ms", "kinds", "limit"}},
		{name: "turn watch all flags", args: S{"turn", "watch", "--goal", "g1", "--after-seq", "42", "--timeout-ms", "15000", "--kinds", "task.claimed,gate.decided", "--limit", "50"}, method: "turn.watch", expect: M{"goal_id": "g1", "after_seq": float64(42), "timeout_ms": float64(15000), "kinds": A{"task.claimed", "gate.decided"}, "limit": float64(50)}},
		{name: "task wait external with wait_spec and keep-lease", args: S{"task", "wait", "t1", "--status", "waiting_external", "--resume-at-ms", "1700000100000", "--condition", "ci.green", "--reason", "await webhook", "--gate-id", "gate-ext", "--owner", "agent-1", "--fencing-token", "9", "--expected-version", "3", "--if-ledger-seq", "12", "--keep-lease"}, method: "task.wait", expect: M{"id": "t1", "status": "waiting_external", "owner": "agent-1", "fencing_token": float64(9), "expected_version": float64(3), "if_ledger_seq": float64(12), "release_lease": false, "wait_spec": M{"resume_at_ms": float64(1700000100000), "condition": "ci.green", "reason": "await webhook", "gate_id": "gate-ext"}}},
		{name: "task wait human default lease release", args: S{"task", "wait", "t2", "--status", "waiting_human", "--gate-id", "gate-h1"}, method: "task.wait", expect: M{"id": "t2", "status": "waiting_human", "wait_spec": M{"gate_id": "gate-h1"}}, absent: S{"release_lease"}},
		{name: "task requeue all flags", args: S{"task", "requeue", "t1", "--not-before-ms", "1700000200000", "--delay-ms", "5000", "--reason", "slot refill", "--owner", "agent-1", "--fencing-token", "4", "--expected-version", "5", "--if-ledger-seq", "20", "--handover", "--reset-attempts", "--force"}, method: "task.requeue", expect: M{"id": "t1", "not_before_ms": float64(1700000200000), "delay_ms": float64(5000), "reason": "slot refill", "owner": "agent-1", "fencing_token": float64(4), "expected_version": float64(5), "if_ledger_seq": float64(20), "handover": true, "reset_attempts": true, "force": true}},
		{name: "verify decide redirect with redirect_task", args: S{"verify", "decide", "gate-h1", "--decision", "redirect", "--actor", "alice", "--effect-id", "eff-dec-1", "--note", "split into smaller patch", "--task-id", "t2", "--redirect-title", "Smaller patch", "--redirect-id", "t2-v2", "--if-ledger-seq", "31"}, method: "verify.decide_human", expect: M{"gate_id": "gate-h1", "decision": "redirect", "actor": "alice", "effect_id": "eff-dec-1", "note": "split into smaller patch", "task_id": "t2", "if_ledger_seq": float64(31), "redirect_task": M{"id": "t2-v2", "title": "Smaller patch"}}},
		{name: "verify decide_human approve alias", args: S{"verify", "decide_human", "gate-h2", "--decision", "approve", "--actor", "bob", "--effect-id", "eff-dec-2"}, method: "verify.decide_human", expect: M{"gate_id": "gate-h2", "decision": "approve", "actor": "bob", "effect_id": "eff-dec-2"}, absent: S{"redirect_task", "note", "task_id"}},
		{name: "budget release by effect-id", args: S{"budget", "release", "--effect-id", "eff-res-1", "--reason", "aborted before call"}, method: "budget.release", expect: M{"effect_id": "eff-res-1", "reason": "aborted before call"}, absent: S{"turn_id"}},
		{name: "budget release by turn-id", args: S{"budget", "release", "--turn-id", "turn-9", "--reason", "turn failed"}, method: "budget.release", expect: M{"turn_id": "turn-9", "reason": "turn failed"}, absent: S{"effect_id"}},
		{name: "goal create with circuit breaker merged into spec", args: S{"goal", "create", "--title", "Overnight run", "--spec", `{"owner":"ops"}`, "--max-no-progress-turns", "4", "--circuit-breaker-action", "paused"}, method: "goal.create", expect: M{"title": "Overnight run", "max_no_progress_turns": float64(4), "spec": M{"owner": "ops", "circuit_breaker_action": "paused"}}},
		{name: "goal create circuit breaker without spec", args: S{"goal", "create", "--title", "Guarded goal", "--circuit-breaker-action", "failed"}, method: "goal.create", expect: M{"title": "Guarded goal", "spec": M{"circuit_breaker_action": "failed"}}},
		{name: "goal transition waiting_external with wait_spec and if_ledger_seq", args: S{"goal", "transition", "g1", "waiting_external", "--resume-at-ms", "1700000300000", "--condition", "quota.reset", "--gate-id", "gate-1", "--reason", "cooldown", "--if-ledger-seq", "18"}, method: "goal.transition", expect: M{"id": "g1", "to_status": "waiting_external", "reason": "cooldown", "if_ledger_seq": float64(18), "wait_spec": M{"resume_at_ms": float64(1700000300000), "condition": "quota.reset", "gate_id": "gate-1", "reason": "cooldown"}}},
		{name: "goal transition waiting_external reason-only populates wait_spec", args: S{"goal", "transition", "g1", "waiting_external", "--reason", "await deploy"}, method: "goal.transition", expect: M{"id": "g1", "to_status": "waiting_external", "reason": "await deploy", "wait_spec": M{"reason": "await deploy"}}},
		{name: "goal transition active with reason does not attach wait_spec", args: S{"goal", "transition", "g1", "active", "--reason", "resumed"}, method: "goal.transition", expect: M{"id": "g1", "to_status": "active", "reason": "resumed"}, absent: S{"wait_spec"}},
		{name: "task add with v0.2 retry and freshness flags", args: S{"task", "add", "--goal", "g1", "--title", "Retryable work", "--max-attempts", "5", "--not-before-ms", "1700000400000", "--if-ledger-seq", "7"}, method: "task.add", expect: M{"goal_id": "g1", "title": "Retryable work", "max_attempts": float64(5), "not_before_ms": float64(1700000400000), "if_ledger_seq": float64(7)}},
		{name: "task list ready-only", args: S{"task", "list", "--goal", "g1", "--ready-only"}, method: "task.list", expect: M{"goal_id": "g1", "ready_only": true}},
		{name: "task fail with taxonomy, auto-requeue, delay-ms, if-ledger-seq", args: S{"task", "fail", "t1", "--error", "rate limited", "--failure-class", "retryable", "--auto-requeue", "--delay-ms", "10000", "--if-ledger-seq", "9"}, method: "task.fail", expect: M{"id": "t1", "error": "rate limited", "failure_class": "retryable", "auto_requeue": true, "delay_ms": float64(10000), "if_ledger_seq": float64(9)}},
		{name: "turn settle with v0.2 flags including no-progress mapped to progress:false", args: S{"turn", "settle", "--turn", "turn-1", "--effect-id", "eff-s1", "--status", "outcome_unknown", "--failure-class", "outcome_unknown", "--late-outcome", "--no-progress", "--fencing-token", "11", "--if-ledger-seq", "15", "--result", `{"note":"late"}`}, method: "turn.settle", expect: M{"turn_id": "turn-1", "effect_id": "eff-s1", "status": "outcome_unknown", "failure_class": "outcome_unknown", "late_outcome": true, "progress": false, "fencing_token": float64(11), "if_ledger_seq": float64(15), "result": M{"note": "late"}}},
		{name: "budget admit with reserve, effect-id, turn-id", args: S{"budget", "admit", "--goal", "g1", "--units", "40", "--reserve", "--effect-id", "eff-res-2", "--turn-id", "turn-2"}, method: "budget.admit", expect: M{"goal_id": "g1", "units": float64(40), "reserve": true, "effect_id": "eff-res-2", "turn_id": "turn-2"}},
		{name: "budget spend with reservation-effect-id", args: S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-sp-1", "--units", "35", "--turn", "turn-2", "--reservation-effect-id", "eff-res-2"}, method: "budget.spend", expect: M{"goal_id": "g1", "effect_id": "eff-sp-1", "units": float64(35), "turn_id": "turn-2", "reservation_effect_id": "eff-res-2"}},
		{name: "verify register with kind, task-id, if-ledger-seq", args: S{"verify", "register", "--goal", "g1", "--name", "human-review", "--kind", "human", "--task-id", "t2", "--if-ledger-seq", "22"}, method: "verify.register_gate", expect: M{"goal_id": "g1", "name": "human-review", "required": true, "kind": "human", "task_id": "t2", "if_ledger_seq": float64(22)}},
		{name: "lease sweep with backoff-ms", args: S{"lease", "sweep", "--now-ms", "1700000500000", "--backoff-ms", "2000"}, method: "lease.sweep_expired", expect: M{"now_ms": float64(1700000500000), "backoff_ms": float64(2000)}},
	})
}

func TestTurnWatchExtendedTimeout(t *testing.T) {
	t.Run("timeout calculation enforces timeout_ms + 5000ms floor unless user sets larger --timeout", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			base      time.Duration
			timeoutMS optInt64
			want      time.Duration
		}{
			{"default 5s + omitted timeout_ms (25s default) -> 30s", DefaultTimeout, optInt64{}, 30 * time.Second},
			{"default 5s + timeout_ms 10000 -> 15s", DefaultTimeout, optInt64{set: true, val: 10000}, 15 * time.Second},
			{"default 5s + timeout_ms 60000 -> 65s", DefaultTimeout, optInt64{set: true, val: 60000}, 65 * time.Second},
			{"default 5s + timeout_ms 0 -> 5s", DefaultTimeout, optInt64{set: true, val: 0}, 5 * time.Second},
			{"explicit larger --timeout 45s preserved over 15s floor", 45 * time.Second, optInt64{set: true, val: 10000}, 45 * time.Second},
			{"explicit smaller --timeout 100ms raised to timeout_ms + 5000ms", 100 * time.Millisecond, optInt64{set: true, val: 200}, 5200 * time.Millisecond},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if got := resolveWatchClientTimeout(tc.base, tc.timeoutMS); got != tc.want {
					t.Fatalf("resolveWatchClientTimeout(%v, %+v) = %v, want %v", tc.base, tc.timeoutMS, got, tc.want)
				}
			})
		}
	})

	t.Run("end-to-end turn watch survives beyond short --timeout when server delays", func(t *testing.T) {
		srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			return okFrame(req.ID, M{"events": A{}, "next_seq": nil, "timed_out": true}), 120 * time.Millisecond, false
		})
		if code, _, _ := runCLI(S{"--socket", srv.socketPath, "--timeout", "30ms", "health"}, ""); code != ExitUsageConn {
			t.Fatalf("expected regular RPC with 30ms timeout to fail, got exit %d", code)
		}
		if code, stdout, stderr := runCLI(S{"--socket", srv.socketPath, "--timeout", "30ms", "turn", "watch", "--goal", "g1", "--after-seq", "0", "--timeout-ms", "200"}, ""); code != ExitOK {
			t.Fatalf("turn watch with leading --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		if code, stdout, stderr := runCLI(S{"turn", "watch", "--goal", "g1", "--timeout-ms", "200", "--socket", srv.socketPath, "--timeout", "30ms"}, ""); code != ExitOK {
			t.Fatalf("turn watch with trailing --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})
}

func TestV02ValidationErrorsAndHelp(t *testing.T) {
	assertBadCLI(t, []badCase{
		{"task wait missing id", S{"task", "wait", "--status", "waiting_human"}},
		{"task wait missing status", S{"task", "wait", "t1"}},
		{"task wait invalid status", S{"task", "wait", "t1", "--status", "paused"}},
		{"task wait non-positive resume-at-ms", S{"task", "wait", "t1", "--status", "waiting_external", "--resume-at-ms", "0"}},
		{"task wait negative if-ledger-seq", S{"task", "wait", "t1", "--status", "waiting_human", "--if-ledger-seq", "-1"}},
		{"task requeue missing id", S{"task", "requeue"}},
		{"task requeue negative delay-ms", S{"task", "requeue", "t1", "--delay-ms", "-5"}},
		{"task requeue negative not-before-ms", S{"task", "requeue", "t1", "--not-before-ms", "-1"}},
		{"task requeue negative if-ledger-seq", S{"task", "requeue", "t1", "--if-ledger-seq", "-2"}},
		{"turn watch negative after-seq", S{"turn", "watch", "--after-seq", "-1"}},
		{"turn watch negative timeout-ms", S{"turn", "watch", "--timeout-ms", "-10"}},
		{"turn watch zero limit", S{"turn", "watch", "--limit", "0"}},
		{"verify decide missing gate-id", S{"verify", "decide", "--decision", "approve", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide missing decision", S{"verify", "decide", "g1", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide invalid decision", S{"verify", "decide", "g1", "--decision", "defer", "--actor", "a", "--effect-id", "e1"}},
		{"verify decide missing actor", S{"verify", "decide", "g1", "--decision", "approve", "--effect-id", "e1"}},
		{"verify decide missing effect-id", S{"verify", "decide", "g1", "--decision", "approve", "--actor", "a"}},
		{"verify decide negative if-ledger-seq", S{"verify", "decide", "g1", "--decision", "approve", "--actor", "a", "--effect-id", "e1", "--if-ledger-seq", "-1"}},
		{"budget release missing selector", S{"budget", "release", "--reason", "oops"}},
		{"budget admit reserve missing effect-id", S{"budget", "admit", "--goal", "g1", "--units", "10", "--reserve"}},
		{"goal create negative max-no-progress-turns", S{"goal", "create", "--title", "x", "--max-no-progress-turns", "-1"}},
		{"goal create invalid circuit-breaker-action", S{"goal", "create", "--title", "x", "--circuit-breaker-action", "abort"}},
		{"goal create non-object spec with circuit-breaker-action", S{"goal", "create", "--title", "x", "--spec", "[1,2]", "--circuit-breaker-action", "paused"}},
		{"goal transition non-positive resume-at-ms", S{"goal", "transition", "g1", "waiting_external", "--resume-at-ms", "0"}},
		{"goal transition negative if-ledger-seq", S{"goal", "transition", "g1", "active", "--if-ledger-seq", "-1"}},
		{"task add zero max-attempts", S{"task", "add", "--goal", "g1", "--title", "x", "--max-attempts", "0"}},
		{"task add negative not-before-ms", S{"task", "add", "--goal", "g1", "--title", "x", "--not-before-ms", "-1"}},
		{"task fail invalid failure-class", S{"task", "fail", "t1", "--failure-class", "transient"}},
		{"task fail negative delay-ms", S{"task", "fail", "t1", "--delay-ms", "-1"}},
		{"turn settle invalid failure-class", S{"turn", "settle", "--turn", "t1", "--effect-id", "e1", "--failure-class", "bad"}},
		{"turn settle negative if-ledger-seq", S{"turn", "settle", "--turn", "t1", "--effect-id", "e1", "--if-ledger-seq", "-1"}},
		{"verify register invalid kind", S{"verify", "register", "--goal", "g1", "--name", "n", "--kind", "manual"}},
		{"verify register negative if-ledger-seq", S{"verify", "register", "--goal", "g1", "--name", "n", "--if-ledger-seq", "-1"}},
		{"lease sweep negative backoff-ms", S{"lease", "sweep", "--backoff-ms", "-1"}},
	})
	assertHelpCLI(t, []S{
		{"task", "wait", "--help"}, {"task", "requeue", "--help"}, {"turn", "watch", "--help"},
		{"budget", "release", "--help"}, {"verify", "decide", "--help"}, {"verify", "register", "--help"},
		{"board", "--help"}, {"board", "register", "--help"}, {"board", "post", "--help"},
		{"board", "read", "--help"}, {"board", "wait", "--help"}, {"board", "snapshot", "--help"},
	})
}

func TestV03BoardSubcommandsAndValidation(t *testing.T) {
	srv := startEchoUDS(t)
	runCLICases(t, srv, []cliCase{
		{name: "board register full flags", args: S{"board", "register", "--goal", "g1", "--agent", "worker-1", "--role", "reviewer", "--state", "working", "--channels", "main,backend", "--mentions-only=false"}, method: "board.register", expect: M{"goal_id": "g1", "agent_id": "worker-1", "role": "reviewer", "state": "working", "channels": A{"main", "backend"}, "mentions_only": false}},
		{name: "board register minimal defaults", args: S{"board", "register", "--goal", "g1", "--agent", "w2"}, method: "board.register", expect: M{"goal_id": "g1", "agent_id": "w2"}, absent: S{"role", "state", "channels", "mentions_only"}},
		{name: "board post all flags with positional body", args: S{"board", "post", "--goal", "g1", "--sender", "worker-1", "--channel", "backend", "--mention", "reviewer,coordinator", "--kind", "handoff", "--refs", "12,15", "--artifact", "artifact://sha256/abc (report.md, 4KB)", "--artifact", "logs/build.txt", "--visibility", "agent_only", "--if-channel-seq", "15", "--effect-id", "eff-post-1", "--strict-mentions=false", "PR ready for review"}, method: "board.post", expect: M{"goal_id": "g1", "sender": "worker-1", "channel": "backend", "mentions": A{"reviewer", "coordinator"}, "kind": "handoff", "refs": A{float64(12), float64(15)}, "artifacts": A{"artifact://sha256/abc (report.md, 4KB)", "logs/build.txt"}, "visibility": "agent_only", "if_channel_seq": float64(15), "effect_id": "eff-post-1", "strict_mentions": false, "body": "PR ready for review"}},
		{name: "board post minimal with --body", args: S{"board", "post", "--goal", "g1", "--sender", "w1", "--body", "all green"}, method: "board.post", expect: M{"goal_id": "g1", "sender": "w1", "body": "all green"}, absent: S{"channel", "mentions", "kind", "refs", "artifacts", "visibility", "if_channel_seq", "effect_id", "strict_mentions"}},
		{name: "board read incremental with advance-cursor", args: S{"board", "read", "--goal", "g1", "--agent", "worker-1", "--channel", "main", "--after-seq", "10", "--kinds", "done,blocker", "--limit", "25", "--max-bytes", "8192", "--advance-cursor"}, method: "board.read", expect: M{"goal_id": "g1", "agent_id": "worker-1", "channel": "main", "after_seq": float64(10), "kinds": A{"done", "blocker"}, "limit": float64(25), "max_bytes": float64(8192), "advance_cursor": true}, absent: S{"seqs"}},
		{name: "board read point citation seqs", args: S{"board", "read", "--goal", "g1", "--seqs", "12,15"}, method: "board.read", expect: M{"goal_id": "g1", "seqs": A{float64(12), float64(15)}}, absent: S{"agent_id", "after_seq", "advance_cursor"}},
		{name: "board wait all flags", args: S{"board", "wait", "--goal", "g1", "--agent", "worker-1", "--channels", "main,backend", "--after-seq", "7", "--mentions-only=false", "--timeout-ms", "12000", "--limit", "30"}, method: "board.watch", expect: M{"goal_id": "g1", "agent_id": "worker-1", "channels": A{"main", "backend"}, "after_seq": float64(7), "mentions_only": false, "timeout_ms": float64(12000), "limit": float64(30)}},
		{name: "board watch alias omits optional defaults", args: S{"board", "watch", "--goal", "g1", "--agent", "w1"}, method: "board.watch", expect: M{"goal_id": "g1", "agent_id": "w1"}, absent: S{"channels", "after_seq", "mentions_only", "timeout_ms", "limit"}},
		{name: "board snapshot all flags with no-messages", args: S{"board", "snapshot", "--goal", "g1", "--agent", "worker-1", "--channel", "main", "--since-seq", "5", "--no-messages", "--message-limit", "10", "--max-bytes", "4096"}, method: "board.snapshot", expect: M{"goal_id": "g1", "agent_id": "worker-1", "channel": "main", "since_seq": float64(5), "include_messages": false, "message_limit": float64(10), "max_bytes": float64(4096)}},
		{name: "board snapshot minimal", args: S{"board", "snapshot", "g1"}, method: "board.snapshot", expect: M{"goal_id": "g1"}, absent: S{"agent_id", "channel", "since_seq", "include_messages", "max_bytes"}},
	})

	t.Run("board wait auto-extends socket timeout past short --timeout", func(t *testing.T) {
		slowSrv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			return okFrame(req.ID, M{"messages": A{}, "head_seq": 3, "timed_out": true}), 120 * time.Millisecond, false
		})
		if code, _, _ := runCLI(S{"--socket", slowSrv.socketPath, "--timeout", "30ms", "health"}, ""); code != ExitUsageConn {
			t.Fatalf("expected regular RPC with 30ms timeout to fail, got exit %d", code)
		}
		if code, stdout, stderr := runCLI(S{"--socket", slowSrv.socketPath, "--timeout", "30ms", "board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "200"}, ""); code != ExitOK {
			t.Fatalf("board wait leading --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		if code, stdout, stderr := runCLI(S{"board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "200", "--socket", slowSrv.socketPath, "--timeout", "30ms"}, ""); code != ExitOK {
			t.Fatalf("board wait trailing --timeout failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("board validation errors exit 2", func(t *testing.T) {
		assertBadCLI(t, []badCase{
			{"board missing subcommand", S{"board"}},
			{"board unknown subcommand", S{"board", "bogus"}},
			{"register missing goal", S{"board", "register", "--agent", "w1"}},
			{"register missing agent", S{"board", "register", "--goal", "g1"}},
			{"register invalid state", S{"board", "register", "--goal", "g1", "--agent", "w1", "--state", "idle"}},
			{"post missing goal", S{"board", "post", "--sender", "w1", "hi"}},
			{"post missing sender", S{"board", "post", "--goal", "g1", "hi"}},
			{"post empty body", S{"board", "post", "--goal", "g1", "--sender", "w1", "   "}},
			{"post invalid kind", S{"board", "post", "--goal", "g1", "--sender", "w1", "--kind", "chat", "hi"}},
			{"post invalid visibility", S{"board", "post", "--goal", "g1", "--sender", "w1", "--visibility", "secret", "hi"}},
			{"post negative if-channel-seq", S{"board", "post", "--goal", "g1", "--sender", "w1", "--if-channel-seq", "-1", "hi"}},
			{"post invalid refs", S{"board", "post", "--goal", "g1", "--sender", "w1", "--refs", "0", "hi"}},
			{"post non-numeric refs", S{"board", "post", "--goal", "g1", "--sender", "w1", "--refs", "abc", "hi"}},
			{"read missing goal", S{"board", "read"}},
			{"read advance-cursor without agent", S{"board", "read", "--goal", "g1", "--advance-cursor"}},
			{"read negative after-seq", S{"board", "read", "--goal", "g1", "--after-seq", "-1"}},
			{"read zero limit", S{"board", "read", "--goal", "g1", "--limit", "0"}},
			{"read zero max-bytes", S{"board", "read", "--goal", "g1", "--max-bytes", "0"}},
			{"read invalid seqs", S{"board", "read", "--goal", "g1", "--seqs", "-3"}},
			{"read invalid kinds", S{"board", "read", "--goal", "g1", "--kinds", "badkind"}},
			{"wait missing goal", S{"board", "wait", "--agent", "w1"}},
			{"wait missing agent", S{"board", "wait", "--goal", "g1"}},
			{"wait negative after-seq", S{"board", "wait", "--goal", "g1", "--agent", "w1", "--after-seq", "-1"}},
			{"wait negative timeout-ms", S{"board", "wait", "--goal", "g1", "--agent", "w1", "--timeout-ms", "-1"}},
			{"wait zero limit", S{"board", "wait", "--goal", "g1", "--agent", "w1", "--limit", "0"}},
			{"snapshot missing goal", S{"board", "snapshot"}},
			{"snapshot negative since-seq", S{"board", "snapshot", "--goal", "g1", "--since-seq", "-1"}},
			{"snapshot zero max-bytes", S{"board", "snapshot", "--goal", "g1", "--max-bytes", "0"}},
			{"snapshot zero message-limit", S{"board", "snapshot", "--goal", "g1", "--message-limit", "0"}},
		})
	})
}

func TestV04SubcommandsFlagsAndValidation(t *testing.T) {
	srv := startEchoUDS(t)
	art1 := "artifact://sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/manifest.json"
	art2 := "artifact://sha256/fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210/diff.patch"
	runCLICases(t, srv, []cliCase{
		{name: "task add with role and tags", args: S{"task", "add", "--goal", "g1", "--title", "Review PR", "--role", "reviewer", "--tags", "go,security, go"}, method: "task.add", expect: M{"goal_id": "g1", "title": "Review PR", "role": "reviewer", "tags": A{"go", "security", "go"}}},
		{name: "task list with role and tag", args: S{"task", "list", "--goal", "g1", "--ready-only", "--role", "builder", "--tag", "go"}, method: "task.list", expect: M{"goal_id": "g1", "ready_only": true, "role": "builder", "tag": "go"}},
		{name: "task claim with role", args: S{"task", "claim", "t1", "--owner", "builder-w1", "--role", "builder", "--fencing-token", "3"}, method: "task.claim", expect: M{"id": "t1", "owner": "builder-w1", "role": "builder", "fencing_token": float64(3)}},
		{name: "verify register-gate with require-independent-reviewer", args: S{"verify", "register-gate", "--goal", "g1", "--name", "code-review", "--kind", "automated", "--task-id", "t1", "--require-independent-reviewer"}, method: "verify.register_gate", expect: M{"goal_id": "g1", "name": "code-review", "kind": "automated", "task_id": "t1", "required": true, "require_independent_reviewer": true}},
		{name: "verify record-result with subject-sha actor artifacts and allow-self-review", args: S{"verify", "record-result", "--gate", "gate-1", "--goal", "g1", "--passed=true", "--subject-sha", "abc123def456", "--actor", "reviewer-1", "--artifacts", art1 + "," + art2, "--allow-self-review=false"}, method: "verify.record_result", expect: M{"gate_id": "gate-1", "goal_id": "g1", "passed": true, "subject_sha": "abc123def456", "actor": "reviewer-1", "allow_self_review": false, "artifact_refs": A{art1, art2}}},
		{name: "verify decide-human with subject-sha and allow-self-review", args: S{"verify", "decide-human", "gate-h1", "--decision", "approve", "--actor", "alice", "--effect-id", "eff-h1", "--subject-sha", "deadbeef", "--allow-self-review"}, method: "verify.decide_human", expect: M{"gate_id": "gate-h1", "decision": "approve", "actor": "alice", "effect_id": "eff-h1", "subject_sha": "deadbeef", "allow_self_review": true}},
		{name: "verify list-results all flags", args: S{"verify", "list-results", "--goal", "g1", "--gate", "gate-1", "--task", "t1", "--limit", "15"}, method: "verify.list_results", expect: M{"goal_id": "g1", "gate_id": "gate-1", "task_id": "t1", "limit": float64(15)}},
		{name: "verify list-results minimal positional", args: S{"verify", "list-results", "g1"}, method: "verify.list_results", expect: M{"goal_id": "g1"}, absent: S{"gate_id", "task_id", "limit"}},
		{name: "verify evaluate with expected-subject-sha", args: S{"verify", "evaluate", "g1", "--expected-subject-sha", "cafebabe", "--strict"}, method: "verify.evaluate", expect: M{"goal_id": "g1", "expected_subject_sha": "cafebabe", "strict": true}},
		{name: "board read with visibility human", args: S{"board", "read", "--goal", "g1", "--visibility", "human"}, method: "board.read", expect: M{"goal_id": "g1", "visibility_filter": "human"}},
		{name: "board watch with visibility agent", args: S{"board", "watch", "--goal", "g1", "--agent", "w1", "--visibility", "agent"}, method: "board.watch", expect: M{"goal_id": "g1", "agent_id": "w1", "visibility_filter": "agent"}},
		{name: "board snapshot with visibility all", args: S{"board", "snapshot", "--goal", "g1", "--visibility", "all"}, method: "board.snapshot", expect: M{"goal_id": "g1", "visibility_filter": "all"}},
		{name: "auth status", args: S{"auth", "status", "--principal", "svc:github"}, method: "auth.status", expect: M{"principal": "svc:github"}},
		{name: "auth lease all flags", args: S{"auth", "lease", "--principal", "svc:github", "--scopes", "repo:read,pr:write", "--min-validity-ms", "60000", "--ttl-ms", "300000"}, method: "auth.lease", expect: M{"principal": "svc:github", "scopes": A{"repo:read", "pr:write"}, "min_validity_ms": float64(60000), "ttl_ms": float64(300000)}},
		{name: "auth lease minimal positional", args: S{"auth", "lease", "svc:codex"}, method: "auth.lease", expect: M{"principal": "svc:codex"}, absent: S{"scopes", "min_validity_ms", "ttl_ms"}},
		{name: "auth revoke with generation", args: S{"auth", "revoke", "--principal", "svc:github", "--generation", "4"}, method: "auth.revoke", expect: M{"principal": "svc:github", "generation": float64(4)}},
		{name: "auth revoke without generation", args: S{"auth", "revoke", "svc:github"}, method: "auth.revoke", expect: M{"principal": "svc:github"}, absent: S{"generation"}},
		{name: "turn event with progress-probe", args: S{"turn", "event", "--goal", "g1", "--turn", "turn-1", "--kind", "progress_probe", "--progress-probe", `{"action_key":"a1","state_changed":false,"artifact_changed":false}`}, method: "turn.record_event", expect: M{"goal_id": "g1", "turn_id": "turn-1", "kind": "progress_probe", "progress_probe": M{"action_key": "a1", "state_changed": false, "artifact_changed": false}}},
	})

	t.Run("v04 validation errors exit 2", func(t *testing.T) {
		assertBadCLI(t, []badCase{
			{"auth missing subcommand", S{"auth"}},
			{"auth unknown subcommand", S{"auth", "bogus"}},
			{"auth status missing principal", S{"auth", "status"}},
			{"auth lease missing principal", S{"auth", "lease"}},
			{"auth lease negative min-validity-ms", S{"auth", "lease", "--principal", "p1", "--min-validity-ms", "-1"}},
			{"auth lease zero ttl-ms", S{"auth", "lease", "--principal", "p1", "--ttl-ms", "0"}},
			{"auth revoke missing principal", S{"auth", "revoke"}},
			{"auth revoke zero generation", S{"auth", "revoke", "--principal", "p1", "--generation", "0"}},
			{"verify list-results missing goal", S{"verify", "list-results"}},
			{"verify list-results zero limit", S{"verify", "list-results", "--goal", "g1", "--limit", "0"}},
			{"board read invalid visibility", S{"board", "read", "--goal", "g1", "--visibility", "public"}},
			{"board watch invalid visibility", S{"board", "watch", "--goal", "g1", "--agent", "w1", "--visibility", "secret"}},
			{"board snapshot invalid visibility", S{"board", "snapshot", "--goal", "g1", "--visibility", "agent_only"}},
			{"daemon start negative sweep-interval-ms", S{"daemon", "start", "--sweep-interval-ms", "-5"}},
			{"turn event invalid progress-probe json", S{"turn", "event", "--goal", "g1", "--kind", "p", "--progress-probe", "{bad"}},
		})
	})

	t.Run("v04 help invocations", func(t *testing.T) {
		assertHelpCLI(t, []S{
			{"auth", "--help"}, {"auth", "status", "--help"}, {"auth", "lease", "--help"}, {"auth", "revoke", "--help"},
			{"verify", "list-results", "--help"}, {"verify", "register-gate", "--help"},
			{"verify", "record-result", "--help"}, {"verify", "decide-human", "--help"},
		})
	})
}

func TestV052BudgetAllowOverrunAndStatus(t *testing.T) {
	srv := startEchoUDS(t)
	runCLICases(t, srv, []cliCase{
		{
			name:   "budget spend omits allow_overrun when flag omitted",
			args:   S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-1", "--units", "50", "--turn", "turn-1", "--todo", "td-1", "--replan", "rp-1", "--kind", "llm", "--reservation-effect-id", "res-1"},
			method: "budget.spend",
			expect: M{"goal_id": "g1", "effect_id": "eff-1", "units": float64(50), "turn_id": "turn-1", "todo_id": "td-1", "replan_id": "rp-1", "kind": "llm", "reservation_effect_id": "res-1"},
			absent: S{"allow_overrun"},
		},
		{
			name:   "budget spend omits allow_overrun when explicitly false",
			args:   S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-2", "--units", "50", "--turn", "turn-1", "--reservation-effect-id", "res-1", "--allow-overrun=false"},
			method: "budget.spend",
			expect: M{"goal_id": "g1", "effect_id": "eff-2", "units": float64(50), "turn_id": "turn-1", "reservation_effect_id": "res-1"},
			absent: S{"allow_overrun"},
		},
		{
			name:   "budget spend forwards allow_overrun true with bare flag and selectors",
			args:   S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-3", "--units", "357", "--turn", "turn-1", "--reservation-effect-id", "res-1", "--allow-overrun"},
			method: "budget.spend",
			expect: M{"goal_id": "g1", "effect_id": "eff-3", "units": float64(357), "turn_id": "turn-1", "reservation_effect_id": "res-1", "allow_overrun": true},
		},
		{
			name:   "budget spend forwards allow_overrun=true with turn selector only",
			args:   S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-4", "--units", "737", "--turn", "turn-2", "--allow-overrun=true"},
			method: "budget.spend",
			expect: M{"goal_id": "g1", "effect_id": "eff-4", "units": float64(737), "turn_id": "turn-2", "allow_overrun": true},
			absent: S{"reservation_effect_id"},
		},
		{
			name:   "budget spend forwards allow_overrun without local reservation check",
			args:   S{"budget", "spend", "--goal", "g1", "--effect-id", "eff-5", "--units", "10", "--allow-overrun"},
			method: "budget.spend",
			expect: M{"goal_id": "g1", "effect_id": "eff-5", "units": float64(10), "allow_overrun": true},
			absent: S{"turn_id", "reservation_effect_id"},
		},
	})

	t.Run("invalid allow-overrun value and help", func(t *testing.T) {
		assertBadCLI(t, []badCase{
			{"invalid bool", S{"budget", "spend", "--goal", "g1", "--effect-id", "e1", "--units", "5", "--allow-overrun=maybe"}},
			{"trailing arg after allow-overrun", S{"budget", "spend", "--goal", "g1", "--effect-id", "e1", "--units", "5", "--allow-overrun", "extra"}},
		})
		code, stdout, stderr := runCLI(S{"budget", "spend", "--help"}, "")
		if code != ExitOK || !strings.Contains(stdout, "--allow-overrun") || stderr != "" {
			t.Fatalf("budget spend --help: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})

	t.Run("error propagation and budget status JSON passthrough", func(t *testing.T) {
		errSrv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			if req.Method == "budget.spend" {
				b, _ := json.Marshal(M{
					"id": req.ID, "ok": false,
					"error": M{"code": "CONFLICT", "message": "Active reservation required", "details": M{"reason": "ACTIVE_RESERVATION_REQUIRED"}},
				})
				return b, 0, false
			}
			return okFrame(req.ID, M{
				"budget": M{
					"goal_id": "g1", "limit_units": 150, "spent_units": 1094,
					"reserved_units": 0, "remaining_units": 0,
					"overrun_units": 944, "over_budget": true, "updated_at_ms": 1700000000000,
				},
			}), 0, false
		})

		code, stdout, stderr := runCLI(S{"--socket", errSrv.socketPath, "budget", "spend", "--goal", "g1", "--effect-id", "eff-nores", "--units", "10", "--allow-overrun"}, "")
		if code != ExitRPCError || stdout != "" {
			t.Fatalf("expected ExitRPCError and empty stdout, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		var errObj M
		if err := json.Unmarshal([]byte(stderr), &errObj); err != nil {
			t.Fatalf("unmarshal stderr JSON: %v (%q)", err, stderr)
		}
		details, _ := errObj["details"].(M)
		if errObj["code"] != "CONFLICT" || details["reason"] != "ACTIVE_RESERVATION_REQUIRED" {
			t.Fatalf("unexpected propagated error: %#v", errObj)
		}

		code, stdout, stderr = runCLI(S{"--socket", errSrv.socketPath, "budget", "status", "g1"}, "")
		if code != ExitOK || stderr != "" {
			t.Fatalf("budget status failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		var stObj M
		if err := json.Unmarshal([]byte(stdout), &stObj); err != nil {
			t.Fatalf("unmarshal status JSON: %v (%q)", err, stdout)
		}
		b, _ := stObj["budget"].(M)
		if b["goal_id"] != "g1" || b["limit_units"].(float64) != 150 || b["spent_units"].(float64) != 1094 ||
			b["reserved_units"].(float64) != 0 || b["remaining_units"].(float64) != 0 ||
			b["overrun_units"].(float64) != 944 || b["over_budget"] != true {
			t.Fatalf("unexpected budget status JSON: %#v", b)
		}
	})
}
