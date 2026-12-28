package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestV05PostDialContextCancelTrailingArgsAndAuthDelivery(t *testing.T) {
	t.Run("P2-17 post-dial context cancel unblocks slow RPC immediately by closing conn", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		defer close(release)

		srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			return okFrame(req.ID, map[string]any{"ok": true}), 0, false
		})

		client := NewClient(srv.socketPath, 5*time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := client.Call(ctx, "slow.blocked", map[string]any{})
			errCh <- err
		}()

		<-entered
		start := time.Now()
		cancel()
		err := <-errCh
		elapsed := time.Since(start)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected error wrapping context.Canceled, got %v", err)
		}
		if elapsed > 300*time.Millisecond {
			t.Fatalf("P2-17 VIOLATION: post-dial cancel took %v", elapsed)
		}
	})

	t.Run("P3-20 rejects unexpected trailing arguments on root and subcommands", func(t *testing.T) {
		badCases := [][]string{
			{"version", "extra"},
			{"--version", "extra"},
			{"help", "extra"},
			{"goal", "list", "unexpected"},
			{"goal", "get", "g1", "extra"},
			{"task", "list", "extra"},
			{"task", "get", "t1", "extra"},
			{"lease", "sweep", "extra"},
			{"turn", "begin", "--goal", "g1", "--agent", "a1", "extra"},
			{"turn", "recover", "extra"},
			{"turn", "ledger", "extra"},
			{"budget", "spend", "--goal", "g1", "--effect-id", "e1", "--units", "1", "extra"},
			{"verify", "record", "--gate", "gt1", "--goal", "g1", "--passed=true", "extra"},
		}
		for _, argv := range badCases {
			code, _, stderr := runCLI(argv, "")
			if code != ExitUsageConn {
				t.Errorf("argv=%v exit=%d, want %d (stderr=%q)", argv, code, ExitUsageConn, stderr)
			}
			if !strings.Contains(stderr, "unexpected arguments") {
				t.Errorf("argv=%v stderr=%q missing 'unexpected arguments'", argv, stderr)
			}
		}
	})

	t.Run("Sec 2 auth_token envelope precedence and omission, plus never reading LOOPD_ADMIN_TOKEN", func(t *testing.T) {
		sock := tempSocketPath(t, "auth.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })

		var mu sync.Mutex
		var rawFrames []map[string]any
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
					var frame map[string]any
					if json.Unmarshal(bytes.TrimSpace(line), &frame) == nil {
						mu.Lock()
						rawFrames = append(rawFrames, frame)
						mu.Unlock()
						id, _ := frame["id"].(string)
						_, _ = conn.Write(append(okFrame(id, map[string]any{"ok": true}), '\n'))
					}
				}(c)
			}
		}()

		// 1. Unset token + LOOPD_ADMIN_TOKEN set -> auth_token MUST be omitted!
		t.Setenv("LOOPD_AUTH_TOKEN", "")
		t.Setenv("LOOPD_ADMIN_TOKEN", strings.Repeat("9", 64))
		if code, _, stderr := runCLI([]string{"--socket", sock, "stats"}, ""); code != ExitOK {
			t.Fatalf("stats failed: code=%d stderr=%q", code, stderr)
		}

		// 2. LOOPD_AUTH_TOKEN env -> sent at top-level auth_token!
		envTok := "loopd_lease_" + strings.Repeat("b", 48)
		t.Setenv("LOOPD_AUTH_TOKEN", envTok)
		if code, _, stderr := runCLI([]string{"--socket", sock, "stats"}, ""); code != ExitOK {
			t.Fatalf("stats with env token failed: code=%d stderr=%q", code, stderr)
		}

		// 3. Explicit --auth-token overrides env!
		flagTok := "loopd_lease_" + strings.Repeat("c", 48)
		if code, _, stderr := runCLI([]string{"--socket", sock, "--auth-token", flagTok, "stats"}, ""); code != ExitOK {
			t.Fatalf("stats with flag token failed: code=%d stderr=%q", code, stderr)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(rawFrames) != 3 {
			t.Fatalf("expected 3 frames, got %d", len(rawFrames))
		}
		if _, has := rawFrames[0]["auth_token"]; has {
			t.Fatalf("frame 0 must omit auth_token when unset, got %#v", rawFrames[0])
		}
		if rawFrames[1]["auth_token"] != envTok {
			t.Fatalf("frame 1 auth_token = %v, want %q", rawFrames[1]["auth_token"], envTok)
		}
		if rawFrames[2]["auth_token"] != flagTok {
			t.Fatalf("frame 2 auth_token = %v, want %q", rawFrames[2]["auth_token"], flagTok)
		}
	})

	t.Run("Sec 3 v0.5 candidate delivery and worktree_path CLI flags", func(t *testing.T) {
		srv := startTestUDSServer(t, func(req recordedReq) ([]byte, time.Duration, bool) {
			return okFrame(req.ID, map[string]any{"ok": true}), 0, false
		})
		candJSON := `{"repo_id":"local/ex","base_sha":"1111111111111111111111111111111111111111","candidate_sha":"2222222222222222222222222222222222222222","artifact_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","verifier_version":"v1"}`

		if code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "task", "complete", "t1", "--effect-id", "v05:turn1:task.complete", "--candidate", candJSON}, ""); code != ExitOK {
			t.Fatalf("task complete --candidate failed: code=%d stderr=%q", code, stderr)
		}
		if req := srv.lastReq(t); req.Params["candidate"] == nil || req.Params["effect_id"] != "v05:turn1:task.complete" {
			t.Fatalf("unexpected task.complete params: %#v", req.Params)
		}

		if code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "verify", "record-result", "--gate", "gt1", "--goal", "g1", "--passed=true", "--effect-id", "v05:turn1:verify.record_result", "--candidate", candJSON}, ""); code != ExitOK {
			t.Fatalf("verify record-result --candidate failed: code=%d stderr=%q", code, stderr)
		}
		if req := srv.lastReq(t); req.Params["candidate"] == nil || req.Params["effect_id"] != "v05:turn1:verify.record_result" {
			t.Fatalf("unexpected verify.record_result params: %#v", req.Params)
		}

		if code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "verify", "evaluate", "g1", "--expected-base-sha", strings.Repeat("1", 40), "--expected-subject-sha", strings.Repeat("2", 40), "--candidate", candJSON}, ""); code != ExitOK {
			t.Fatalf("verify evaluate --candidate failed: code=%d stderr=%q", code, stderr)
		}
		if req := srv.lastReq(t); req.Params["expected_base_sha"] != strings.Repeat("1", 40) || req.Params["candidate"] == nil {
			t.Fatalf("unexpected verify.evaluate params: %#v", req.Params)
		}

		if code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "goal", "transition", "g1", "completed", "--expected-base-sha", strings.Repeat("1", 40), "--expected-subject-sha", strings.Repeat("2", 40), "--candidate", candJSON}, ""); code != ExitOK {
			t.Fatalf("goal transition --candidate failed: code=%d stderr=%q", code, stderr)
		}
		if req := srv.lastReq(t); req.Params["expected_base_sha"] != strings.Repeat("1", 40) || req.Params["expected_subject_sha"] != strings.Repeat("2", 40) || req.Params["candidate"] == nil {
			t.Fatalf("unexpected goal.transition params: %#v", req.Params)
		}

		if code, _, stderr := runCLI([]string{"--socket", srv.socketPath, "turn", "settle", "--turn", "tr1", "--effect-id", "e1", "--status", "failed", "--failure-class", "preserve_failed", "--worktree-path", "/tmp/wt"}, ""); code != ExitOK {
			t.Fatalf("turn settle --worktree-path failed: code=%d stderr=%q", code, stderr)
		}
		if req := srv.lastReq(t); req.Params["failure_class"] != "preserve_failed" || req.Params["worktree_path"] != "/tmp/wt" {
			t.Fatalf("unexpected turn.settle params: %#v", req.Params)
		}
	})

	t.Run("P1-06B rejects unterminated NDJSON EOF and empty response ID", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			resp func(id string) []byte
		}{
			{"unterminated_eof", func(id string) []byte { return okFrame(id, map[string]any{"ok": true}) }},
			{"empty_id", func(string) []byte { return append(okFrame("", map[string]any{"ok": true}), '\n') }},
			{"missing_ok", func(id string) []byte { return []byte(`{"id":"` + id + "\"}\n") }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sock := tempSocketPath(t, tc.name+".sock")
				ln, err := net.Listen("unix", sock)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = ln.Close() })
				go func() {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					defer c.Close()
					line, _ := bufio.NewReader(c).ReadBytes('\n')
					var req struct{ ID string }
					_ = json.Unmarshal(line, &req)
					_, _ = c.Write(tc.resp(req.ID))
				}()
				if _, err := NewClient(sock, time.Second).Call(context.Background(), "system.health", nil); err == nil {
					t.Fatalf("%s: expected error, got nil", tc.name)
				}
			})
		}
	})
}
