//go:build !linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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

type usageFH struct {
	origFile      *os.File
	origInfo      os.FileInfo
	dirPath, path string
}

func createUsageFile(wsDir string) (*usageFH, error) {
	uDir, err := mkUsageDir(wsDir)
	if err != nil {
		return nil, err
	}
	uf := filepath.Join(uDir, "usage.json")
	f, err := os.OpenFile(uf, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		_ = os.Remove(uDir)
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		_ = os.Remove(uf)
		_ = os.Remove(uDir)
		return nil, errors.New("usage file invalid")
	}
	return &usageFH{origFile: f, origInfo: info, dirPath: uDir, path: uf}, nil
}

func (h *usageFH) Path() string {
	if h == nil {
		return ""
	}
	return h.path
}

func (h *usageFH) Read(maxBytes int64) ([]byte, string) {
	if h == nil || h.origFile == nil {
		return nil, "usage_file_unconfigured"
	}
	lst, err := os.Lstat(h.path)
	if err != nil || lst.Mode()&os.ModeSymlink != 0 || !lst.Mode().IsRegular() {
		return nil, fmt.Sprintf("usage_file_open: %v", err)
	}
	f, err := os.Open(h.path)
	if err != nil {
		return nil, "usage_file_open: " + err.Error()
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() || !os.SameFile(h.origInfo, info) {
		return nil, "usage_file_replaced"
	} else if info.Mode().Perm() != 0o600 {
		return nil, "usage_file_bad_mode"
	}
	return readBoundedUsage(f, maxBytes)
}

func (h *usageFH) Close() {
	if h == nil {
		return
	}
	if h.origFile != nil {
		_ = h.origFile.Close()
		h.origFile = nil
	}
	if h.path != "" {
		_ = os.Remove(h.path)
		h.path = ""
	}
	if h.dirPath != "" {
		_ = os.Remove(h.dirPath)
		h.dirPath = ""
	}
}

type bundleHandle struct{}

// openBundleHandle fails closed on non-Linux platforms lacking atomic O_NOFOLLOW openat.
func openBundleHandle(string, string) (*bundleHandle, error) {
	return nil, errors.New("atomic no-follow bundle verification requires Linux")
}
func (*bundleHandle) Close() error { return nil }
func (*bundleHandle) OpenRegularFile(string) (*os.File, os.FileInfo, error) {
	return nil, nil, errors.New("atomic no-follow bundle verification requires Linux")
}
