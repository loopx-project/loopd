package main

import (
	"bufio"
	"bytes"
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
	DefaultTimeout   = 5 * time.Second
	MaxRequestBytes  = 4 * 1024 * 1024
	MaxResponseBytes = 8 * 1024 * 1024
)

var requestSeq atomic.Uint64

// Request is a single NDJSON RPC request frame sent over UDS.
type Request struct {
	ID        string          `json:"id"`
	Method    string          `json:"method"`
	AuthToken string          `json:"auth_token,omitempty"`
	Params    json.RawMessage `json:"params"`
}

// RPCError represents a structured ok:false error returned by loopd.
type RPCError struct {
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Details json.RawMessage `json:"details,omitempty"`
	Raw     json.RawMessage `json:"-"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return "rpc error"
	}
	if e.Code != "" && e.Message != "" {
		return e.Code + ": " + e.Message
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Code != "" {
		return e.Code
	}
	return "rpc error"
}

// JSON returns the serialized error payload suitable for stderr.
func (e *RPCError) JSON() []byte {
	if e != nil && len(bytes.TrimSpace(e.Raw)) > 0 {
		return bytes.TrimSpace(e.Raw)
	}
	fallback := e
	if fallback == nil {
		fallback = &RPCError{Code: "RPC_ERROR", Message: "unknown error"}
	}
	b, err := json.Marshal(fallback)
	if err != nil {
		return []byte(`{"code":"RPC_ERROR","message":"unknown error"}`)
	}
	return b
}

// Response is a single NDJSON RPC response frame received from loopd.
type Response struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
	Raw    json.RawMessage `json:"-"`
}

// TransportError indicates a dial, I/O, timeout, or framing failure (exit 2).
type TransportError struct {
	Op  string
	Err error
}

func (e *TransportError) Error() string {
	if e.Op == "" {
		return e.Err.Error()
	}
	return fmt.Sprintf("%s: %v", e.Op, e.Err)
}

func (e *TransportError) Unwrap() error { return e.Err }

// UsageError indicates invalid CLI invocation or malformed flag/JSON input (exit 2).
type UsageError struct {
	Msg string
}

func (e *UsageError) Error() string { return e.Msg }

// Client speaks NDJSON-over-UDS directly to loopd with zero external dependencies.
type Client struct {
	SocketPath string
	AuthToken  string
	Timeout    time.Duration
}

// ResolveAuthToken returns --auth-token, else $LOOPD_AUTH_TOKEN (never reads LOOPD_ADMIN_TOKEN).
func ResolveAuthToken(flagVal string) string {
	if v := strings.TrimSpace(flagVal); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv("LOOPD_AUTH_TOKEN"))
}

// NewClient constructs a UDS client with sensible defaults.
func NewClient(socketPath string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	return &Client{
		SocketPath: socketPath,
		Timeout:    timeout,
	}
}

// ResolveSocketPath returns --socket, else $LOOPD_SOCKET, else $HOME/.loopd/loopd.sock.
func ResolveSocketPath(flagVal string) (string, error) {
	if v := strings.TrimSpace(flagVal); v != "" {
		return v, nil
	}
	if v := strings.TrimSpace(os.Getenv("LOOPD_SOCKET")); v != "" {
		return v, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", &TransportError{Op: "resolve home directory", Err: err}
	}
	return filepath.Join(home, ".loopd", "loopd.sock"), nil
}

// ResolveDBPath returns --db, else $LOOPD_DB, else $HOME/.loopd/loopd.sqlite.
func ResolveDBPath(flagVal string) (string, error) {
	if v := strings.TrimSpace(flagVal); v != "" {
		return v, nil
	}
	if v := strings.TrimSpace(os.Getenv("LOOPD_DB")); v != "" {
		return v, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", &TransportError{Op: "resolve home directory", Err: err}
	}
	return filepath.Join(home, ".loopd", "loopd.sqlite"), nil
}

// Call marshals params and performs a single RPC call over UDS.
func (c *Client) Call(ctx context.Context, method string, params any) (*Response, error) {
	var raw json.RawMessage
	if params == nil {
		raw = json.RawMessage(`{}`)
	} else {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, &UsageError{Msg: fmt.Sprintf("marshal params: %v", err)}
		}
		raw = b
	}
	return c.CallRaw(ctx, method, raw)
}

// CallRaw performs a single NDJSON-over-UDS RPC call with pre-encoded JSON params.
func (c *Client) CallRaw(ctx context.Context, method string, rawParams json.RawMessage) (*Response, error) {
	method = strings.TrimSpace(method)
	if method == "" {
		return nil, &UsageError{Msg: "rpc method must not be empty"}
	}
	trimmed := bytes.TrimSpace(rawParams)
	if len(trimmed) == 0 {
		trimmed = []byte(`{}`)
	} else if !json.Valid(trimmed) {
		return nil, &UsageError{Msg: "params must be valid JSON"}
	}

	reqID := fmt.Sprintf("ctl-%d-%d", os.Getpid(), requestSeq.Add(1))
	frame, err := json.Marshal(Request{
		ID:        reqID,
		Method:    method,
		AuthToken: strings.TrimSpace(c.AuthToken),
		Params:    trimmed,
	})
	if err != nil {
		return nil, &UsageError{Msg: fmt.Sprintf("encode request: %v", err)}
	}
	frame = append(frame, '\n')
	if len(frame) > MaxRequestBytes {
		return nil, &UsageError{Msg: fmt.Sprintf("request exceeds %d bytes", MaxRequestBytes)}
	}

	timeout := c.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := cctx.Deadline()

	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(cctx, "unix", c.SocketPath)
	if err != nil {
		if ctxErr := cctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		return nil, &TransportError{Op: fmt.Sprintf("connect %s", c.SocketPath), Err: err}
	}
	defer conn.Close()

	if err := conn.SetDeadline(deadline); err != nil {
		return nil, &TransportError{Op: "set deadline", Err: err}
	}
	stopCancel := context.AfterFunc(cctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	if err := writeAll(conn, frame); err != nil {
		if ctxErr := cctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		return nil, &TransportError{Op: "write request", Err: err}
	}

	limited := io.LimitReader(conn, MaxResponseBytes+1)
	reader := bufio.NewReaderSize(limited, 4096)
	line, err := reader.ReadBytes('\n')
	if len(line) > MaxResponseBytes {
		return nil, &TransportError{Op: "read response", Err: fmt.Errorf("response exceeds %d bytes", MaxResponseBytes)}
	}
	if err != nil {
		if ctxErr := cctx.Err(); ctxErr != nil {
			return nil, &TransportError{Op: "read response", Err: ctxErr}
		}
		if errors.Is(err, io.EOF) {
			return nil, &TransportError{Op: "read response", Err: io.ErrUnexpectedEOF}
		}
		return nil, &TransportError{Op: "read response", Err: err}
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		return nil, &TransportError{Op: "read response", Err: io.ErrUnexpectedEOF}
	}

	rawLine := bytes.TrimSpace(line)
	if len(rawLine) == 0 {
		return nil, &TransportError{Op: "decode response", Err: errors.New("empty response frame")}
	}

	var wire struct {
		ID     string          `json:"id"`
		OK     *bool           `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(rawLine, &wire); err != nil {
		return nil, &TransportError{Op: "decode response", Err: err}
	}
	if wire.ID != reqID {
		return nil, &TransportError{
			Op:  "verify response id",
			Err: fmt.Errorf("expected %q, got %q", reqID, wire.ID),
		}
	}
	if wire.OK == nil {
		return nil, &TransportError{Op: "decode response", Err: errors.New("missing ok field")}
	}

	resp := &Response{
		ID:     wire.ID,
		OK:     *wire.OK,
		Result: bytes.TrimSpace(wire.Result),
		Raw:    append([]byte(nil), rawLine...),
	}

	if !*wire.OK {
		rawErr := bytes.TrimSpace(wire.Error)
		if len(rawErr) == 0 || bytes.Equal(rawErr, []byte("null")) {
			return nil, &TransportError{Op: "decode response", Err: errors.New("missing error object")}
		}
		rpcErr := &RPCError{}
		if err := json.Unmarshal(rawErr, rpcErr); err != nil || strings.TrimSpace(rpcErr.Code) == "" {
			return nil, &TransportError{Op: "decode response", Err: errors.New("malformed error object")}
		}
		rpcErr.Raw = append([]byte(nil), rawErr...)
		resp.Error = rpcErr
		return resp, rpcErr
	}

	return resp, nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
