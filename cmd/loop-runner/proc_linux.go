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
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	prSetChildSubreaper = 36
	wdEnvKey            = "_LOOP_RUNNER_WATCHDOG"
	wdClearGoRace       = "_LOOP_RUNNER_WD_CLEAR_GORACE"
)

func init() {
	if os.Getenv(wdEnvKey) == "1" {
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
	IOErr     string `json:"io_err,omitempty"`
}

func closeFiles(fs ...*os.File) {
	for _, f := range fs {
		if f != nil {
			_ = f.Close()
		}
	}
}

// Linux watchdog (Setsid + O_CLOEXEC death pipe + PR_SET_CHILD_SUBREAPER): on runner SIGKILL
// terminates target PG and adopted children until ESRCH+ECHILD; remote calls are out-of-band.
func runProcessPlatform(ctx context.Context, argv []string, opts ProcOpts, env []string, grace, waitDelay time.Duration, outW, errW io.Writer) ProcResult {
	pR, pW, e1 := os.Pipe()
	cR, cW, e2 := os.Pipe()
	if err := cmp.Or(e1, e2); err != nil {
		closeFiles(pR, pW, cR, cW)
		return ProcResult{ExitCode: -1, Err: err}
	}
	wdCmd := exec.Command("/proc/self/exe")
	wdEnv, hasGR := make([]string, 0, len(env)+3), false
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		if k == wdEnvKey || k == wdClearGoRace {
			continue
		}
		hasGR = hasGR || k == "GORACE"
		wdEnv = append(wdEnv, kv)
	}
	if !hasGR {
		wdEnv = append(wdEnv, "GORACE=atexit_sleep_ms=0", wdClearGoRace+"=1")
	}
	wdCmd.Env = append(wdEnv, wdEnvKey+"=1")
	wdCmd.Stdout, wdCmd.Stderr, wdCmd.WaitDelay = outW, errW, max(waitDelay, 500*time.Millisecond)
	wdCmd.ExtraFiles = []*os.File{pR, cW}
	wdCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if opts.Stdin != "" {
		wdCmd.Stdin = strings.NewReader(opts.Stdin)
	}
	if err := wdCmd.Start(); err != nil {
		closeFiles(pR, pW, cR, cW)
		return ProcResult{ExitCode: -1, Err: err}
	}
	closeFiles(pR, cW)

	cfgB, _ := json.Marshal(wdConfig{Argv: slices.Clone(argv), Dir: opts.Dir, GraceNs: int64(grace), WaitDelayNs: int64(waitDelay)})
	cfgDone, ctrlCh, waitCh := make(chan error, 1), make(chan []byte, 1), make(chan error, 1)
	go func() { _, e := pW.Write(append(cfgB, '\n')); cfgDone <- e }()
	go func() {
		raw, _ := io.ReadAll(io.LimitReader(cR, 64<<10))
		_, _ = io.Copy(io.Discard, cR)
		_ = cR.Close()
		ctrlCh <- raw
	}()
	go func() { waitCh <- wdCmd.Wait() }()

	var waitErr, ctxErr error
	killed := false
	select {
	case waitErr = <-waitCh:
		<-cfgDone
	case <-ctx.Done():
		killed, ctxErr = true, ctx.Err()
		<-cfgDone
		_, _ = pW.Write([]byte{'G'})
		t := time.NewTimer(grace + 3*time.Second)
		select {
		case waitErr = <-waitCh:
			t.Stop()
		case <-t.C:
			_ = pW.Close()
			waitErr = <-waitCh
		}
	}
	_ = pW.Close()
	rawCtrl := <-ctrlCh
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
		if wdr.IOErr != "" {
			return ProcResult{ExitCode: wdr.ExitCode, Err: errors.New(wdr.IOErr)}
		}
		if waitErr != nil {
			return ProcResult{ExitCode: wdr.ExitCode, Err: waitErr}
		}
		return ProcResult{ExitCode: wdr.ExitCode}
	}
	return ProcResult{ExitCode: -1, Err: cmp.Or(waitErr, errors.New("watchdog exited without status"))}
}

func waitPGGrace(pgid int, dl time.Time, pdCh <-chan struct{}) {
	for !time.Now().After(dl) && !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
		reapAdoptedOnce()
		select {
		case <-pdCh:
			return
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func runLinuxWatchdogAndExit() {
	signal.Ignore(syscall.SIGPIPE)
	syscall.CloseOnExec(3)
	syscall.CloseOnExec(4)
	parentR, ctrlW := os.NewFile(3, "parent-r"), os.NewFile(4, "ctrl-w")
	finish := func(res wdResult) {
		if len(res.StartErr) > 4096 {
			res.StartErr = res.StartErr[:4096]
		}
		if len(res.IOErr) > 1024 {
			res.IOErr = res.IOErr[:1024]
		}
		b, _ := json.Marshal(res)
		_, _ = ctrlW.Write(append(b, '\n'))
		_ = ctrlW.Close()
		os.Exit(0)
	}
	if _, _, errno := syscall.Syscall6(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0, 0, 0, 0); errno != 0 {
		finish(wdResult{ExitCode: -1, StartErr: "prctl(PR_SET_CHILD_SUBREAPER): " + errno.Error()})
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
	clearGR := os.Getenv(wdClearGoRace) == "1"
	var tEnv []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); k != wdEnvKey && k != wdClearGoRace && (!clearGR || k != "GORACE") {
			tEnv = append(tEnv, kv)
		}
	}
	oR, oW, e1 := os.Pipe()
	eR, eW, e2 := os.Pipe()
	if err := cmp.Or(e1, e2); err != nil {
		closeFiles(oR, oW, eR, eW)
		finish(wdResult{ExitCode: -1, StartErr: "target pipe: " + err.Error()})
	}
	tCmd := exec.Command(cfg.Argv[0], cfg.Argv[1:]...)
	tCmd.Dir, tCmd.Env, tCmd.Stdin, tCmd.Stdout, tCmd.Stderr = cfg.Dir, tEnv, os.Stdin, oW, eW
	tCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL}

	var mu sync.Mutex
	var termOnce sync.Once
	sendTerm := func(p int) {
		if p > 0 {
			termOnce.Do(func() { _ = syscall.Kill(-p, syscall.SIGTERM) })
		}
	}
	pgid, pd, gr := 0, false, false
	pdCh, gCh := make(chan struct{}), make(chan struct{})
	go func() {
		for {
			b, rErr := br.ReadByte()
			if rErr != nil {
				mu.Lock()
				first, p := !pd, pgid
				pd = true
				mu.Unlock()
				if first {
					close(pdCh)
				}
				if p > 0 {
					_ = syscall.Kill(-p, syscall.SIGKILL)
				}
				return
			}
			if b == 'G' {
				mu.Lock()
				first, p := !gr, pgid
				gr = true
				mu.Unlock()
				if first {
					close(gCh)
				}
				sendTerm(p)
			}
		}
	}()

	startCh, waitCh := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		mu.Lock()
		if pd {
			mu.Unlock()
			startCh <- context.Canceled
			return
		}
		if sErr := tCmd.Start(); sErr != nil {
			mu.Unlock()
			startCh <- sErr
			return
		}
		pgid = tCmd.Process.Pid
		isPD, isGR := pd, gr
		mu.Unlock()
		if isPD {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		} else if isGR {
			sendTerm(pgid)
		}
		startCh <- nil
		waitCh <- tCmd.Wait()
	}()

	sErr := <-startCh
	closeFiles(oW, eW)
	if sErr != nil {
		closeFiles(oR, eR)
		mu.Lock()
		isPD := pd
		mu.Unlock()
		if isPD {
			os.Exit(137)
		}
		ek := ""
		for _, p := range []struct {
			t error
			k string
		}{{exec.ErrNotFound, "not_found"}, {os.ErrNotExist, "not_exist"}, {os.ErrPermission, "permission"}} {
			if errors.Is(sErr, p.t) {
				ek = p.k
				break
			}
		}
		finish(wdResult{ExitCode: -1, StartErr: sErr.Error(), ErrKind: ek})
	}
	var ioMu sync.Mutex
	var ioErr error
	ioDone := make(chan struct{})
	var ioWG sync.WaitGroup
	fwd := func(dst, src *os.File) {
		defer ioWG.Done()
		if _, err := io.Copy(dst, src); err != nil {
			ioMu.Lock()
			ioErr = cmp.Or(ioErr, err)
			ioMu.Unlock()
		}
	}
	ioWG.Add(2)
	go fwd(os.Stdout, oR)
	go fwd(os.Stderr, eR)
	go func() { ioWG.Wait(); close(ioDone) }()

	grace, waitDelay := time.Duration(cfg.GraceNs), time.Duration(cfg.WaitDelayNs)
	killed, wdHit := false, false
	select {
	case <-waitCh:
		wdT := time.NewTimer(waitDelay)
		select {
		case <-ioDone:
			wdT.Stop()
		case <-pdCh:
			wdT.Stop()
			killed = true
		case <-gCh:
			wdT.Stop()
			killed = true
			sendTerm(pgid)
			waitPGGrace(pgid, time.Now().Add(grace), pdCh)
		case <-wdT.C:
			wdHit = true
		}
		if !killed && !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
			sendTerm(pgid)
			waitPGGrace(pgid, time.Now().Add(grace), pdCh)
		}
	case <-pdCh:
		killed = true
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-waitCh
	case <-gCh:
		killed = true
		graceDL := time.Now().Add(grace)
		sendTerm(pgid)
		timer := time.NewTimer(grace)
		select {
		case <-waitCh:
			timer.Stop()
			waitPGGrace(pgid, graceDL, pdCh)
		case <-pdCh:
			timer.Stop()
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-waitCh
		case <-timer.C:
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-waitCh
		}
	}
	myPID, myPGRP := os.Getpid(), syscall.Getpgrp()
	for {
		pgAlive := !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
		if pgAlive {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		reaped, noMore := reapAdoptedOnce()
		if !pgAlive && noMore {
			break
		}
		if !noMore {
			killAdoptedChildren(myPID, myPGRP)
		}
		if !reaped {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if killed || wdHit {
		now := time.Now()
		_ = oR.SetReadDeadline(now)
		_ = eR.SetReadDeadline(now)
	}
	<-ioDone
	closeFiles(oR, eR)

	mu.Lock()
	isPD := pd
	mu.Unlock()
	if isPD {
		os.Exit(137)
	}
	exitCode := -1
	if tCmd.ProcessState != nil {
		exitCode = tCmd.ProcessState.ExitCode()
	}
	ioErrStr := ""
	if !killed && !wdHit {
		ioMu.Lock()
		if ioErr != nil {
			ioErrStr = ioErr.Error()
		}
		ioMu.Unlock()
	}
	finish(wdResult{ExitCode: exitCode, WaitDelay: wdHit, Killed: killed, IOErr: ioErrStr})
}

func killAdoptedChildren(myPID, myPGRP int) {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return
	}
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 || pid == myPID {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		i := bytes.LastIndexByte(b, ')')
		if err != nil || i < 0 {
			continue
		}
		if fs := strings.Fields(string(b[i+1:])); len(fs) >= 3 {
			if pp, _ := strconv.Atoi(fs[1]); pp == myPID {
				if pg, _ := strconv.Atoi(fs[2]); pg > 0 && pg != myPGRP {
					_ = syscall.Kill(-pg, syscall.SIGKILL)
				}
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	}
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

func openDirNoFollow(parentFD int, name string) (int, error) {
	flags := syscall.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC | syscall.O_DIRECTORY
	var fd int
	var err error
	if parentFD < 0 {
		fd, err = syscall.Open(name, flags, 0)
	} else {
		fd, err = syscall.Openat(parentFD, name, flags, 0)
	}
	if errors.Is(err, syscall.ELOOP) {
		return -1, fmt.Errorf("symlink not allowed: %s", name)
	}
	return fd, err
}

type usageFH struct {
	dirFD, fileFD int
	dev, ino      uint64
	dirPath, path string
}

func createUsageFile(wsDir string) (*usageFH, error) {
	uDir, err := mkUsageDir(wsDir)
	if err != nil {
		return nil, err
	}
	dirFD, err := openDirNoFollow(-1, uDir)
	if err != nil {
		_ = os.Remove(uDir)
		return nil, err
	}
	failDir := func(e error) (*usageFH, error) { _ = syscall.Close(dirFD); _ = os.Remove(uDir); return nil, e }
	var dst syscall.Stat_t
	if err := syscall.Fstat(dirFD, &dst); err != nil || dst.Mode&syscall.S_IFMT != syscall.S_IFDIR || dst.Mode&0o777 != 0o700 || dst.Uid != uint32(os.Geteuid()) {
		return failDir(cmp.Or(err, errors.New("usage dir invalid")))
	}
	fileFD, err := syscall.Openat(dirFD, "usage.json", syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return failDir(err)
	}
	_ = syscall.Fchmod(fileFD, 0o600)
	var fst syscall.Stat_t
	if err := syscall.Fstat(fileFD, &fst); err != nil || fst.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(fileFD)
		_ = syscall.Unlinkat(dirFD, "usage.json")
		return failDir(cmp.Or(err, errors.New("usage file invalid")))
	}
	return &usageFH{dirFD: dirFD, fileFD: fileFD, dev: uint64(fst.Dev), ino: uint64(fst.Ino), dirPath: uDir, path: filepath.Join(uDir, "usage.json")}, nil
}

func (h *usageFH) Path() string {
	if h == nil {
		return ""
	}
	return h.path
}

func (h *usageFH) Read(maxBytes int64) ([]byte, string) {
	if h == nil || h.dirFD < 0 || h.fileFD < 0 {
		return nil, "usage_file_unconfigured"
	}
	var ost syscall.Stat_t
	if err := syscall.Fstat(h.fileFD, &ost); err != nil || uint64(ost.Dev) != h.dev || uint64(ost.Ino) != h.ino || ost.Nlink == 0 {
		return nil, "usage_file_unlinked"
	}
	f, info, err := openRegularFD(h.dirFD, "usage.json")
	if err != nil {
		return nil, "usage_file_open: " + err.Error()
	}
	defer f.Close()
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || uint64(st.Dev) != h.dev || uint64(st.Ino) != h.ino {
		return nil, "usage_file_replaced"
	} else if st.Mode&0o777 != 0o600 {
		return nil, "usage_file_bad_mode"
	}
	return readBoundedUsage(f, maxBytes)
}

func (h *usageFH) Close() {
	if h == nil {
		return
	}
	if h.fileFD >= 0 {
		_ = syscall.Close(h.fileFD)
		h.fileFD = -1
	}
	if h.dirFD >= 0 {
		_ = syscall.Unlinkat(h.dirFD, "usage.json")
		_ = syscall.Close(h.dirFD)
		h.dirFD = -1
	}
	if h.dirPath != "" {
		_ = os.Remove(h.dirPath)
		h.dirPath = ""
	}
}

type bundleHandle struct{ dirFD int }

func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	artFD, err := openDirNoFollow(-1, artRoot)
	if err != nil {
		return nil, fmt.Errorf("artifact root: %w", err)
	}
	defer syscall.Close(artFD)
	shaFD, err := openDirNoFollow(artFD, "sha256")
	if err != nil {
		return nil, fmt.Errorf("artifact sha256: %w", err)
	}
	defer syscall.Close(shaFD)
	bFD, err := openDirNoFollow(shaFD, digest)
	if err != nil {
		return nil, fmt.Errorf("bundle dir: %w", err)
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
