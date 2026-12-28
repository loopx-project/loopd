package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestV05PostDialContextCancelAndTrailingArgs(t *testing.T) {
	t.Run("P2-17 post-dial context cancel unblocks slow RPC immediately", func(t *testing.T) {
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
		if err == nil {
			t.Fatalf("expected error after post-dial context cancel")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected error wrapping context.Canceled, got %v", err)
		}
		if elapsed > 300*time.Millisecond {
			t.Fatalf("P2-17 VIOLATION: post-dial cancel took %v (blocked waiting for 5s deadline)", elapsed)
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
}
