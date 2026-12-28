package main

import (
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"time"
)

func readBoundedUsage(r io.Reader, maxBytes int64) ([]byte, string) {
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, "usage_file_read: " + err.Error()
	}
	if len(raw) == 0 {
		return nil, "usage_file_empty"
	}
	if int64(len(raw)) > maxBytes {
		return nil, "usage_file_too_large"
	}
	return raw, ""
}

func mkUsageDir(wsDir string) (string, error) {
	for _, base := range []string{"", "/tmp"} {
		cand, err := os.MkdirTemp(base, "loopd-usage-*")
		if err != nil {
			continue
		}
		if pathWithinDir(wsDir, cand) {
			_ = os.RemoveAll(cand)
			continue
		}
		return cand, nil
	}
	return "", errors.New("no temp dir outside worktree")
}

type cappedBuf struct {
	buf       []byte
	cap       int
	truncated bool
}
type ProcOpts struct {
	Dir, Stdin string
	Env        []string
	OutputCap  int
	KillGrace  time.Duration
	WaitDelay  time.Duration
	StdoutSink io.Writer
}
type ProcResult struct {
	ExitCode          int
	Stdout, Stderr    string
	Truncated, Killed bool
	Err               error
}

func (b *cappedBuf) Write(p []byte) (int, error) {
	if b.buf = append(b.buf, p...); len(b.buf) > b.cap {
		b.buf, b.truncated = append(b.buf[:0], b.buf[len(b.buf)-b.cap:]...), true
	}
	return len(p), nil
}

func RunProcess(ctx context.Context, argv []string, opts ProcOpts) ProcResult {
	if len(argv) == 0 {
		return ProcResult{ExitCode: -1, Err: errors.New("empty command")}
	}
	if err := ctx.Err(); err != nil {
		return ProcResult{ExitCode: -1, Killed: true, Err: err}
	}
	capB := cmp.Or(opts.OutputCap, 64<<10)
	grace := cmp.Or(opts.KillGrace, 2*time.Second)
	waitDelay := cmp.Or(opts.WaitDelay, 100*time.Millisecond)
	outBuf, errBuf := &cappedBuf{cap: capB}, &cappedBuf{cap: capB}
	var outW io.Writer = outBuf
	if opts.StdoutSink != nil {
		outW = io.MultiWriter(outBuf, opts.StdoutSink)
	}
	env := opts.Env
	if env == nil {
		env = sanitizedSubprocessEnv()
	} else {
		env = filterCredentialEnv(env)
	}
	res := runProcessPlatform(ctx, argv, opts, env, grace, waitDelay, outW, errBuf)
	res.Stdout = string(outBuf.buf)
	res.Stderr = string(errBuf.buf)
	res.Truncated = outBuf.truncated || errBuf.truncated
	return res
}
