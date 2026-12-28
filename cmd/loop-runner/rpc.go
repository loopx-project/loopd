package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const (
	maxRequestBytes  = 4 << 20
	maxResponseBytes = 8 << 20
)

type M = map[string]any
type RPCError struct {
	Code, Message string
	Details       json.RawMessage
}

// PreTransmitError wraps errors proven to occur before any request byte was written.
type PreTransmitError struct{ Err error }

func (e *PreTransmitError) Error() string { return e.Err.Error() }
func (e *PreTransmitError) Unwrap() error { return e.Err }
func isPreTransmitError(err error) bool {
	var pe *PreTransmitError
	return errors.As(err, &pe)
}

type Client struct {
	Socket    string
	AuthToken string
	Timeout   time.Duration
	seq       atomic.Uint64
}

func (e *RPCError) Error() string { return e.Code + ": " + e.Message }

func rpcCode(err error) string {
	var re *RPCError
	if errors.As(err, &re) {
		return re.Code
	}
	return ""
}

func ResolveSocket(flagVal string) (string, error) {
	if s := cmp.Or(strings.TrimSpace(flagVal), strings.TrimSpace(os.Getenv("LOOPD_SOCKET"))); s != "" {
		return s, nil
	}
	home, err := os.UserHomeDir()
	return filepath.Join(home, ".loopd", "loopd.sock"), err
}

// ResolveAuthToken resolves --auth-token, else LOOPD_AUTH_TOKEN. Never reads LOOPD_ADMIN_TOKEN.
func ResolveAuthToken(flagVal string) string {
	return cmp.Or(strings.TrimSpace(flagVal), strings.TrimSpace(os.Getenv("LOOPD_AUTH_TOKEN")))
}

func (c *Client) Call(ctx context.Context, timeout time.Duration, method string, params, out any) error {
	id := fmt.Sprintf("run-%d-%d", os.Getpid(), c.seq.Add(1))
	req := M{"id": id, "method": method, "params": params}
	if tok := strings.TrimSpace(c.AuthToken); tok != "" {
		req["auth_token"] = tok
	}
	frame, err := json.Marshal(req)
	if err != nil {
		return err
	}
	frame = append(frame, '\n')
	if len(frame) > maxRequestBytes {
		return errors.New("request exceeds 4 MiB")
	}
	if err := ctx.Err(); err != nil {
		return &PreTransmitError{Err: err}
	}
	cctx, cancel := context.WithTimeout(ctx, cmp.Or(timeout, c.Timeout, 10*time.Second))
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(cctx, "unix", c.Socket)
	if err != nil {
		return &PreTransmitError{Err: cmp.Or(ctx.Err(), cctx.Err(), err)}
	}
	defer conn.Close()
	if dl, ok := cctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	stopCancel := context.AfterFunc(cctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	if err := cctx.Err(); err != nil {
		return &PreTransmitError{Err: cmp.Or(ctx.Err(), err)}
	}
	sentAny := false
	for rem := frame; len(rem) > 0; {
		n, wErr := conn.Write(rem)
		if n > 0 {
			sentAny = true
			rem = rem[n:]
		}
		if wErr != nil {
			outErr := cmp.Or(ctx.Err(), cctx.Err(), wErr)
			if !sentAny {
				return &PreTransmitError{Err: outErr}
			}
			return outErr
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}

	limited := io.LimitReader(conn, maxResponseBytes+1)
	line, err := bufio.NewReaderSize(limited, 4096).ReadBytes('\n')
	if len(line) > maxResponseBytes {
		return errors.New("response exceeds 8 MiB")
	}
	if err != nil {
		if ctxErr := cmp.Or(ctx.Err(), cctx.Err()); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		return io.ErrUnexpectedEOF
	}
	var w struct {
		ID     string          `json:"id"`
		OK     *bool           `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  *RPCError       `json:"error"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(line), &w); err != nil {
		return cmp.Or(ctx.Err(), cctx.Err(), err)
	}
	if w.ID != id {
		return fmt.Errorf("response id mismatch: want %q got %q", id, w.ID)
	}
	if w.OK == nil {
		return errors.New("malformed rpc response: missing ok")
	}
	if !*w.OK {
		if w.Error == nil || strings.TrimSpace(w.Error.Code) == "" {
			return errors.New("malformed rpc error response: missing error code")
		}
		return w.Error
	}
	if out != nil && len(bytes.TrimSpace(w.Result)) > 0 {
		if err := json.Unmarshal(w.Result, out); err != nil {
			return err
		}
	}
	return nil
}
