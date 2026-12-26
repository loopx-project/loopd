package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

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
	capB, grace := cmp.Or(opts.OutputCap, 64<<10), cmp.Or(opts.KillGrace, 5*time.Second)
	outBuf, errBuf := &cappedBuf{cap: capB}, &cappedBuf{cap: capB}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr, cmd.WaitDelay = opts.Dir, opts.Env, outBuf, errBuf, 100*time.Millisecond
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if opts.Stdin != "" {
		cmd.Stdin = strings.NewReader(opts.Stdin)
	}
	if err := cmd.Start(); err != nil {
		return ProcResult{ExitCode: -1, Err: err}
	}
	pgid, waitCh, reaped := cmd.Process.Pid, make(chan error, 1), atomic.Bool{}
	go func() { e := cmd.Wait(); reaped.Store(true); waitCh <- e }()
	err, killed := error(nil), false
	select {
	case err = <-waitCh:
		if !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
			killGroup(pgid, grace, &reaped)
		}
	case <-ctx.Done():
		killed, err = true, ctx.Err()
		killGroup(pgid, grace, &reaped)
		<-waitCh
	}
	res := ProcResult{Stdout: string(outBuf.buf), Stderr: string(errBuf.buf), Truncated: outBuf.truncated || errBuf.truncated, Killed: killed, Err: err}
	if !killed && cmd.ProcessState != nil {
		res.ExitCode, res.Err = cmd.ProcessState.ExitCode(), nil
	} else if err != nil {
		res.ExitCode = -1
	}
	return res
}
func killGroup(pgid int, grace time.Duration, reaped *atomic.Bool) {
	for i, sig := range [2]syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
		_ = syscall.Kill(-pgid, sig)
		for dl := time.Now().Add([2]time.Duration{grace, 2 * time.Second}[i]); !time.Now().After(dl); time.Sleep(15 * time.Millisecond) {
			if reaped.Load() && errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
				return
			}
		}
	}
}
func PrepareWorkdir(ctx context.Context, repo, workdir string, noWorktree bool, _ string) (string, func(), error) {
	if repo == "" || noWorktree {
		return cmp.Or(workdir, repo, "."), func() {}, nil
	}
	base, err := os.MkdirTemp("", "loop-runner-wt-*")
	if err != nil {
		return "", nil, err
	}
	wt := filepath.Join(base, "wt")
	if out, err := exec.CommandContext(ctx, "git", "-C", repo, "worktree", "add", "--detach", wt, "HEAD").CombinedOutput(); err != nil {
		os.RemoveAll(base)
		return "", nil, fmt.Errorf("git worktree add: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return wt, func() {
		_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", wt).Run()
		_ = os.RemoveAll(base)
	}, nil
}
