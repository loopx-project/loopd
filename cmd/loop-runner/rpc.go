package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

type M = map[string]any
type RPCError struct {
	Code, Message string
	Details       json.RawMessage
}
type Client struct {
	Socket  string
	Timeout time.Duration
	seq     atomic.Uint64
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
	if s := cmp.Or(flagVal, os.Getenv("LOOPD_SOCKET")); s != "" {
		return s, nil
	}
	home, err := os.UserHomeDir()
	return filepath.Join(home, ".loopd", "loopd.sock"), err
}
func (c *Client) Call(ctx context.Context, timeout time.Duration, method string, params, out any) error {
	id := fmt.Sprintf("run-%d-%d", os.Getpid(), c.seq.Add(1))
	frame, err := json.Marshal(M{"id": id, "method": method, "params": params})
	if err != nil {
		return err
	} else if frame = append(frame, '\n'); len(frame) > 4<<20 {
		return errors.New("request exceeds 4 MiB")
	}
	cctx, cancel := context.WithTimeout(ctx, cmp.Or(timeout, c.Timeout, 10*time.Second))
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(cctx, "unix", c.Socket)
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	defer conn.Close()
	defer context.AfterFunc(cctx, func() { _ = conn.SetDeadline(time.Now()) })()
	if _, err := conn.Write(frame); err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	w := struct {
		ID     string
		OK     bool
		Result any
		Error  *RPCError
	}{Result: out}
	if err := json.NewDecoder(io.LimitReader(conn, 8<<20)).Decode(&w); err != nil {
		return cmp.Or(ctx.Err(), err)
	} else if w.ID != "" && w.ID != id {
		return fmt.Errorf("response id mismatch: want %q got %q", id, w.ID)
	} else if !w.OK {
		return cmp.Or(w.Error, &RPCError{Code: "RPC_ERROR", Message: "request failed"})
	}
	return nil
}
