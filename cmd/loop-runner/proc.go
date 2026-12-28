package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
	Dir, Stdin    string
	Env           []string
	OutputCap     int
	KillGrace     time.Duration
	WaitDelay     time.Duration
	FastKillCheck func() bool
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
	grace := cmp.Or(opts.KillGrace, 5*time.Second)
	waitDelay := cmp.Or(opts.WaitDelay, 100*time.Millisecond)
	outBuf, errBuf := &cappedBuf{cap: capB}, &cappedBuf{cap: capB}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr, cmd.WaitDelay = opts.Dir, opts.Env, outBuf, errBuf, waitDelay
	applySysProcAttr(cmd)
	if opts.Stdin != "" {
		cmd.Stdin = strings.NewReader(opts.Stdin)
	}

	// Lock the spawning OS thread until Wait completes so Linux Pdeathsig only fires if runner dies.
	startCh := make(chan error, 1)
	waitCh := make(chan error, 1)
	var reaped atomic.Bool
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			startCh <- err
			return
		}
		startCh <- nil
		e := cmd.Wait()
		reaped.Store(true)
		waitCh <- e
	}()
	if err := <-startCh; err != nil {
		return ProcResult{ExitCode: -1, Err: err}
	}

	pgid := cmd.Process.Pid
	var err error
	killed := false
	select {
	case err = <-waitCh:
		if !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
			killGroup(pgid, grace, &reaped)
		}
	case <-ctx.Done():
		killed, err = true, ctx.Err()
		killGrace := grace
		if opts.FastKillCheck != nil && opts.FastKillCheck() {
			killGrace = min(grace, 500*time.Millisecond)
		}
		killGroup(pgid, killGrace, &reaped)
		<-waitCh
	}

	res := ProcResult{
		Stdout:    string(outBuf.buf),
		Stderr:    string(errBuf.buf),
		Truncated: outBuf.truncated || errBuf.truncated,
		Killed:    killed,
		Err:       err,
	}
	if !killed && cmd.ProcessState != nil {
		res.ExitCode = cmd.ProcessState.ExitCode()
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && !errors.Is(err, exec.ErrWaitDelay) {
			res.Err = nil
		}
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
		_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", wt).Run()
		_ = os.RemoveAll(base)
		return "", nil, fmt.Errorf("git worktree add: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return wt, func() {
		_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", wt).Run()
		_ = os.RemoveAll(base)
	}, nil
}
