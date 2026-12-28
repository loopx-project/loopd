//go:build !linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// runProcessPlatform on non-Linux uses Setsid + process-group kill without Linux
// PR_SET_CHILD_SUBREAPER watchdog semantics (single-PID SIGKILL orphan prevention
// is guaranteed on Linux; non-Linux platforms rely on cooperative cancellation).
func runProcessPlatform(ctx context.Context, argv []string, opts ProcOpts, env []string, grace, waitDelay time.Duration, outW, errW io.Writer) ProcResult {
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr, cmd.WaitDelay = opts.Dir, env, outW, errW, waitDelay
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if opts.Stdin != "" {
		cmd.Stdin = strings.NewReader(opts.Stdin)
	}
	if err := cmd.Start(); err != nil {
		return ProcResult{ExitCode: -1, Err: err}
	}
	pgid := cmd.Process.Pid
	waitCh := make(chan error, 1)
	var reaped atomic.Bool
	go func() {
		e := cmd.Wait()
		reaped.Store(true)
		waitCh <- e
	}()
	var err error
	killed := false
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
	res := ProcResult{Killed: killed, Err: err}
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

func openRegularNoFollow(path string) (*os.File, os.FileInfo, error) {
	lst, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if lst.Mode()&os.ModeSymlink != 0 || !lst.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("not a regular non-symlink file: %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(lst, info) {
		_ = f.Close()
		return nil, nil, errors.New("file changed or non-regular on open")
	}
	return f, info, nil
}

type bundleHandle struct{}

// openBundleHandle fails closed on platforms lacking stdlib atomic descriptor-relative
// O_NOFOLLOW opens so intermediate directory symlink swaps cannot bypass §4.5.
func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	return nil, errors.New("atomic descriptor-relative no-follow bundle verification requires Linux")
}

func (b *bundleHandle) Close() error { return nil }

func (b *bundleHandle) OpenRegularFile(name string) (*os.File, os.FileInfo, error) {
	return nil, nil, errors.New("atomic descriptor-relative no-follow bundle verification requires Linux")
}
