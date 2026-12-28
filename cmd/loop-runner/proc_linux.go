//go:build linux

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
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	prSetChildSubreaper = 36
	watchdogEnvKey      = "_LOOP_RUNNER_WATCHDOG"
	watchdogClearGoRace = "_LOOP_RUNNER_WD_CLEAR_GORACE"
)

func init() {
	if os.Getenv(watchdogEnvKey) == "1" {
		runLinuxWatchdogAndExit()
	}
}

type wdConfig struct {
	Argv        []string `json:"argv"`
	Dir         string   `json:"dir"`
	GraceNs     int64    `json:"grace_ns"`
	WaitDelayNs int64    `json:"wait_delay_ns"`
}

type wdResult struct {
	ExitCode  int    `json:"exit_code"`
	WaitDelay bool   `json:"wait_delay"`
	Killed    bool   `json:"killed"`
	StartErr  string `json:"start_err,omitempty"`
	ErrKind   string `json:"err_kind,omitempty"`
}

// runProcessPlatform supervises the command tree on Linux using a surviving runner-local
// watchdog outside the target PG (Setsid) monitoring a close-on-exec death pipe. On runner
// SIGKILL, the kernel closes the pipe and the watchdog SIGKILLs the target PG and reaps
// adopted children via PR_SET_CHILD_SUBREAPER. Descendants escaping the PG via setsid/setpgid
// require external cgroup supervision; remote provider calls cannot be canceled by OS signals.
func runProcessPlatform(ctx context.Context, argv []string, opts ProcOpts, env []string, grace, waitDelay time.Duration, outW, errW io.Writer) ProcResult {
	parentR, parentW, err := os.Pipe()
	if err != nil {
		return ProcResult{ExitCode: -1, Err: err}
	}
	ctrlR, ctrlW, err := os.Pipe()
	if err != nil {
		_ = parentR.Close()
		_ = parentW.Close()
		return ProcResult{ExitCode: -1, Err: err}
	}

	wdCmd := exec.Command("/proc/self/exe")
	wdEnv, hasGoRace := make([]string, 0, len(env)+3), false
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		if k == watchdogEnvKey || k == watchdogClearGoRace {
			continue
		}
		hasGoRace = hasGoRace || k == "GORACE"
		wdEnv = append(wdEnv, kv)
	}
	if !hasGoRace {
		wdEnv = append(wdEnv, "GORACE=atexit_sleep_ms=0", watchdogClearGoRace+"=1")
	}
	wdCmd.Env = append(wdEnv, watchdogEnvKey+"=1")
	wdCmd.Stdout, wdCmd.Stderr, wdCmd.WaitDelay = outW, errW, max(waitDelay, 500*time.Millisecond)
	wdCmd.ExtraFiles = []*os.File{parentR, ctrlW}
	wdCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if opts.Stdin != "" {
		wdCmd.Stdin = strings.NewReader(opts.Stdin)
	}
	if err := wdCmd.Start(); err != nil {
		for _, f := range []*os.File{parentR, parentW, ctrlR, ctrlW} {
			_ = f.Close()
		}
		return ProcResult{ExitCode: -1, Err: err}
	}
	_ = parentR.Close()
	_ = ctrlW.Close()

	cfgBytes, _ := json.Marshal(wdConfig{Argv: slices.Clone(argv), Dir: opts.Dir, GraceNs: int64(grace), WaitDelayNs: int64(waitDelay)})
	cfgDone := make(chan error, 1)
	go func() { _, wErr := parentW.Write(append(cfgBytes, '\n')); cfgDone <- wErr }()
	waitCh := make(chan error, 1)
	go func() { waitCh <- wdCmd.Wait() }()

	var waitErr, ctxErr error
	killed := false
	select {
	case waitErr = <-waitCh:
		<-cfgDone
	case <-ctx.Done():
		killed, ctxErr = true, ctx.Err()
		<-cfgDone
		_, _ = parentW.Write([]byte{'G'})
		timer := time.NewTimer(grace + 3*time.Second)
		select {
		case waitErr = <-waitCh:
			timer.Stop()
		case <-timer.C:
			_ = parentW.Close()
			waitErr = <-waitCh
		}
	}
	_ = parentW.Close()
	rawCtrl, _ := io.ReadAll(io.LimitReader(ctrlR, 64<<10))
	_ = ctrlR.Close()

	if killed {
		return ProcResult{ExitCode: -1, Killed: true, Err: ctxErr}
	}
	var wdr wdResult
	if raw := bytes.TrimSpace(rawCtrl); len(raw) > 0 && json.Unmarshal(raw, &wdr) == nil {
		if wdr.StartErr != "" {
			if base := map[string]error{"not_found": exec.ErrNotFound, "not_exist": os.ErrNotExist, "permission": os.ErrPermission}[wdr.ErrKind]; base != nil {
				return ProcResult{ExitCode: -1, Err: fmt.Errorf("%s: %w", wdr.StartErr, base)}
			}
			return ProcResult{ExitCode: -1, Err: errors.New(wdr.StartErr)}
		}
		if wdr.WaitDelay || errors.Is(waitErr, exec.ErrWaitDelay) {
			return ProcResult{ExitCode: wdr.ExitCode, Err: exec.ErrWaitDelay}
		}
		return ProcResult{ExitCode: wdr.ExitCode}
	}
	return ProcResult{ExitCode: -1, Err: cmp.Or(waitErr, errors.New("watchdog exited without status"))}
}

func runLinuxWatchdogAndExit() {
	syscall.CloseOnExec(3)
	syscall.CloseOnExec(4)
	parentR, ctrlW := os.NewFile(3, "parent-r"), os.NewFile(4, "ctrl-w")
	_, _, _ = syscall.Syscall6(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0, 0, 0, 0)
	finish := func(res wdResult) {
		b, _ := json.Marshal(res)
		_, _ = ctrlW.Write(append(b, '\n'))
		_ = ctrlW.Close()
		os.Exit(0)
	}
	br := bufio.NewReaderSize(parentR, 64<<10)
	line, err := br.ReadBytes('\n')
	if err != nil {
		os.Exit(1)
	}
	var cfg wdConfig
	if json.Unmarshal(bytes.TrimSpace(line), &cfg) != nil || len(cfg.Argv) == 0 {
		finish(wdResult{ExitCode: -1, StartErr: "invalid watchdog config"})
	}
	clearGoRace := os.Getenv(watchdogClearGoRace) == "1"
	var targetEnv []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); k != watchdogEnvKey && k != watchdogClearGoRace && (!clearGoRace || k != "GORACE") {
			targetEnv = append(targetEnv, kv)
		}
	}
	targetCmd := exec.Command(cfg.Argv[0], cfg.Argv[1:]...)
	targetCmd.Dir, targetCmd.Env = cfg.Dir, targetEnv
	targetCmd.Stdin, targetCmd.Stdout, targetCmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	targetCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL}

	var mu sync.Mutex
	pgid, parentDead, graceful := 0, false, false
	parentDeadCh, graceCh := make(chan struct{}), make(chan struct{})
	go func() {
		for {
			b, rErr := br.ReadByte()
			if rErr != nil {
				mu.Lock()
				first, p := !parentDead, pgid
				parentDead = true
				mu.Unlock()
				if first {
					close(parentDeadCh)
				}
				if p > 0 {
					_ = syscall.Kill(-p, syscall.SIGKILL)
				}
				return
			}
			if b == 'G' {
				mu.Lock()
				first, p := !graceful, pgid
				graceful = true
				mu.Unlock()
				if first {
					close(graceCh)
				}
				if p > 0 {
					_ = syscall.Kill(-p, syscall.SIGTERM)
				}
			}
		}
	}()

	startCh, waitCh := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		mu.Lock()
		if parentDead {
			mu.Unlock()
			startCh <- context.Canceled
			return
		}
		if sErr := targetCmd.Start(); sErr != nil {
			mu.Unlock()
			startCh <- sErr
			return
		}
		pgid = targetCmd.Process.Pid
		pd, gr := parentDead, graceful
		mu.Unlock()
		if pd {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		} else if gr {
			_ = syscall.Kill(-pgid, syscall.SIGTERM)
		}
		startCh <- nil
		waitCh <- targetCmd.Wait()
	}()

	if sErr := <-startCh; sErr != nil {
		mu.Lock()
		pd := parentDead
		mu.Unlock()
		if pd {
			os.Exit(137)
		}
		ek := ""
		if errors.Is(sErr, exec.ErrNotFound) {
			ek = "not_found"
		} else if errors.Is(sErr, os.ErrNotExist) {
			ek = "not_exist"
		} else if errors.Is(sErr, os.ErrPermission) {
			ek = "permission"
		}
		finish(wdResult{ExitCode: -1, StartErr: sErr.Error(), ErrKind: ek})
	}

	grace, waitDelay, killed := time.Duration(cfg.GraceNs), time.Duration(cfg.WaitDelayNs), false
	select {
	case <-waitCh:
	case <-parentDeadCh:
		killed = true
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-waitCh
	case <-graceCh:
		killed = true
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
		timer := time.NewTimer(grace)
		select {
		case <-waitCh:
			timer.Stop()
		case <-parentDeadCh:
			timer.Stop()
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-waitCh
		case <-timer.C:
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-waitCh
		}
	}

	waitDelayExceeded := false
	if !killed && !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
		for dl := time.Now().Add(waitDelay); !time.Now().After(dl) && !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH); {
			reapAdoptedOnce()
			select {
			case <-parentDeadCh:
				killed, dl = true, time.Time{}
			case <-graceCh:
				killed, dl = true, time.Time{}
			case <-time.After(15 * time.Millisecond):
			}
		}
		if !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) && !killed {
			waitDelayExceeded = true
			_ = syscall.Kill(-pgid, syscall.SIGTERM)
			for gdl := time.Now().Add(grace); !time.Now().After(gdl) && !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH); {
				reapAdoptedOnce()
				select {
				case <-parentDeadCh:
					gdl = time.Time{}
				case <-time.After(15 * time.Millisecond):
				}
			}
		}
	}
	for dl := time.Now().Add(2 * time.Second); ; {
		pgAlive := !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
		if pgAlive {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		reaped, noMore := reapAdoptedOnce()
		if (!pgAlive && noMore) || time.Now().After(dl) {
			break
		}
		if !reaped {
			time.Sleep(15 * time.Millisecond)
		}
	}

	mu.Lock()
	pd := parentDead
	mu.Unlock()
	if pd {
		os.Exit(137)
	}
	exitCode := -1
	if targetCmd.ProcessState != nil {
		exitCode = targetCmd.ProcessState.ExitCode()
	}
	finish(wdResult{ExitCode: exitCode, WaitDelay: waitDelayExceeded, Killed: killed})
}

func reapAdoptedOnce() (reapedAny, noMore bool) {
	var ws syscall.WaitStatus
	for {
		wpid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		if wpid > 0 {
			reapedAny = true
			continue
		}
		if !errors.Is(err, syscall.EINTR) {
			return reapedAny, errors.Is(err, syscall.ECHILD)
		}
	}
}

func openRegularFD(parentFD int, name string) (*os.File, os.FileInfo, error) {
	flags := syscall.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC | syscall.O_NONBLOCK
	var fd int
	var err error
	if parentFD < 0 {
		fd, err = syscall.Open(name, flags, 0)
	} else {
		fd, err = syscall.Openat(parentFD, name, flags, 0)
	}
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, fmt.Errorf("symlink not allowed: %s", name)
		}
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, cmp.Or(err, fmt.Errorf("not a regular file: %s", name))
	}
	return f, info, nil
}

func openRegularNoFollow(path string) (*os.File, os.FileInfo, error) { return openRegularFD(-1, path) }

type bundleHandle struct{ dirFD int }

func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	openDir := func(parentFD int, name string) (int, error) {
		flags := syscall.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC | syscall.O_DIRECTORY
		var fd int
		var err error
		if parentFD < 0 {
			fd, err = syscall.Open(name, flags, 0)
		} else {
			fd, err = syscall.Openat(parentFD, name, flags, 0)
		}
		if err != nil {
			if errors.Is(err, syscall.ELOOP) {
				return -1, fmt.Errorf("symlink not allowed: %s", name)
			}
			return -1, err
		}
		return fd, nil
	}
	artFD, err := openDir(-1, artRoot)
	if err != nil {
		return nil, fmt.Errorf("artifact root invalid: %w", err)
	}
	defer syscall.Close(artFD)
	shaFD, err := openDir(artFD, "sha256")
	if err != nil {
		return nil, fmt.Errorf("artifact sha256 dir invalid: %w", err)
	}
	defer syscall.Close(shaFD)
	bFD, err := openDir(shaFD, digest)
	if err != nil {
		return nil, fmt.Errorf("bundle dir invalid: %w", err)
	}
	return &bundleHandle{dirFD: bFD}, nil
}

func (b *bundleHandle) Close() error {
	if b == nil || b.dirFD < 0 {
		return nil
	}
	fd := b.dirFD
	b.dirFD = -1
	return syscall.Close(fd)
}

func (b *bundleHandle) OpenRegularFile(name string) (*os.File, os.FileInfo, error) {
	return openRegularFD(b.dirFD, name)
}
