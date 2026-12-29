package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultTaskTimeout  = 30 * time.Minute
	reconcileMaxRetries = 2
	reconcileMaxWindow  = 5 * time.Second
	cleanupGraceTimeout = 5 * time.Second
)

type Config struct {
	Socket, AuthToken, GoalID, Owner, Adapter, CmdTemplate, Repo, Workdir string
	Channel, Role, NotifyOnDone                                           string
	RoleFilter, TagFilter                                                 string
	PreserveBranchPrefix, ArtifactDir                                     string
	RepoID, VerifierVersion                                               string
	Mode, GateID                                                          string
	NoWorktree, Once, DryRun, Board, AllowSharedWorkdir                   bool
	LeaseTTLMs, WatchTimeoutMs                                            int64
	ReserveUnits, MaxTasks, MaxHops, Workers                              int
	KillGrace, TaskTimeout, PreserveTimeout                               time.Duration
}

type RecoveryError struct {
	FailureClass, Stage, TaskID, TurnID, WorktreePath string
	Err                                               error
}

func (e *RecoveryError) Error() string {
	return fmt.Sprintf("%s: %s: %v", e.FailureClass, e.Stage, e.Err)
}

func (e *RecoveryError) Unwrap() error { return e.Err }

func isRecoveryError(err error) bool {
	var re *RecoveryError
	return errors.As(err, &re)
}

type Runner struct {
	Cfg    Config
	Client *Client
	Log    *log.Logger
	Stderr io.Writer
}

type idSt struct {
	ID, Status   string
	Owner        string `json:"owner"`
	AgentID      string `json:"agent_id"`
	FencingToken int64  `json:"fencing_token"`
}

type rpcResp struct {
	Goal, Lease, Turn idSt
	Task              *Task `json:"task"`
	Tasks             []Task
	Events            []M `json:"events"`
	Admitted          *bool
	NextSeq           *int64         `json:"next_seq"`
	CursorSeq         int64          `json:"cursor_seq"`
	HeadSeq           int64          `json:"head_seq"`
	TimedOut          bool           `json:"timed_out"`
	Messages          []BoardMessage `json:"messages"`
	RunawaySignal     *struct {
		Triggered bool   `json:"triggered"`
		Kind      string `json:"kind"`
		Streak    int    `json:"streak"`
	} `json:"runaway_signal"`
}

type poolState struct {
	limit     int64
	slots     atomic.Int64
	completed atomic.Int64
	repoMu    sync.Mutex
	cancel    context.CancelFunc
}

func (p *poolState) reserveSlot() bool {
	if p.limit <= 0 {
		return true
	}
	for cur := p.slots.Load(); cur < p.limit; cur = p.slots.Load() {
		if p.slots.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
	return false
}
func (p *poolState) releaseSlot() {
	if p.limit > 0 {
		p.slots.Add(-1)
	}
}
func (p *poolState) markDone() bool {
	if p.limit > 0 && p.completed.Add(1) >= p.limit {
		p.cancel()
		return true
	}
	return false
}

func main() {
	host, _ := os.Hostname()
	var cfg Config
	for _, s := range []struct {
		p    *string
		k, d string
	}{
		{&cfg.Socket, "socket", ""}, {&cfg.AuthToken, "auth-token", ""}, {&cfg.GoalID, "goal", ""}, {&cfg.Owner, "owner", ""},
		{&cfg.Adapter, "adapter", "codex"}, {&cfg.CmdTemplate, "cmd-template", ""}, {&cfg.Repo, "repo", ""}, {&cfg.Workdir, "workdir", ""},
		{&cfg.Channel, "channel", "main"}, {&cfg.Role, "role", ""}, {&cfg.NotifyOnDone, "notify-on-done", ""}, {&cfg.RoleFilter, "role-filter", ""},
		{&cfg.TagFilter, "tag-filter", ""}, {&cfg.PreserveBranchPrefix, "preserve-branch-prefix", ""}, {&cfg.ArtifactDir, "artifact-dir", ""},
		{&cfg.RepoID, "repo-id", ""}, {&cfg.VerifierVersion, "verifier-version", "v1"}, {&cfg.Mode, "mode", "builder"}, {&cfg.GateID, "gate-id", ""},
	} {
		flag.StringVar(s.p, s.k, s.d, "")
	}
	for _, b := range []struct {
		p *bool
		k string
	}{
		{&cfg.NoWorktree, "no-worktree"}, {&cfg.AllowSharedWorkdir, "allow-shared-workdir"},
		{&cfg.Once, "once"}, {&cfg.DryRun, "dry-run"}, {&cfg.Board, "board"},
	} {
		flag.BoolVar(b.p, b.k, false, "")
	}
	flag.Int64Var(&cfg.LeaseTTLMs, "lease-ttl-ms", 60000, "")
	flag.DurationVar(&cfg.TaskTimeout, "task-timeout", defaultTaskTimeout, "")
	flag.IntVar(&cfg.ReserveUnits, "reserve-units", 0, "")
	flag.Int64Var(&cfg.WatchTimeoutMs, "watch-timeout-ms", 25000, "")
	flag.IntVar(&cfg.MaxTasks, "max-tasks", 0, "")
	flag.IntVar(&cfg.MaxHops, "max-hops", 3, "")
	flag.IntVar(&cfg.Workers, "workers", 1, "")
	flag.Parse()

	cfg.AuthToken = ResolveAuthToken(cfg.AuthToken)
	if strings.TrimSpace(cfg.Owner) == "" && cfg.AuthToken == "" {
		cfg.Owner = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	fail2 := func(v any) { fmt.Fprintf(os.Stderr, "error: %v\n", v); os.Exit(2) }
	sock, err := ResolveSocket(cfg.Socket)
	if cfg.GoalID == "" {
		fail2("--goal is required")
	}
	if err != nil {
		fail2(err)
	}
	if cfg.Workers < 1 {
		fail2(fmt.Sprintf("--workers must be >= 1 (got %d)", cfg.Workers))
	}
	if cfg.TaskTimeout <= 0 {
		fail2(fmt.Sprintf("--task-timeout must be > 0 (got %s)", cfg.TaskTimeout))
	}
	if err := validateConfig(cfg); err != nil {
		fail2(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	r := &Runner{Cfg: cfg, Client: &Client{Socket: sock, AuthToken: cfg.AuthToken}, Log: log.New(os.Stderr, "[loop-runner] ", log.LstdFlags), Stderr: os.Stderr}
	if err := r.Run(ctx); err != nil && (ctx.Err() == nil || isRecoveryError(err)) {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func validateConfig(cfg Config) error {
	if cfg.Workers < 0 {
		return fmt.Errorf("--workers must be >= 1 (got %d)", cfg.Workers)
	}
	if cfg.TaskTimeout < 0 {
		return fmt.Errorf("--task-timeout must be > 0 (got %s)", cfg.TaskTimeout)
	}
	mode := cmp.Or(strings.TrimSpace(cfg.Mode), "builder")
	if mode != "builder" && mode != "reviewer" {
		return fmt.Errorf("--mode must be builder or reviewer (got %q)", mode)
	}
	if rid := strings.TrimSpace(cfg.RepoID); rid != "" {
		if err := ValidateRepoID(rid); err != nil {
			return fmt.Errorf("--repo-id: %w", err)
		}
	}
	if vv := strings.TrimSpace(cfg.VerifierVersion); vv != "" {
		if err := ValidateVerifierVersion(vv); err != nil {
			return fmt.Errorf("--verifier-version: %w", err)
		}
	}
	workers, isolated := cmp.Or(cfg.Workers, 1), strings.TrimSpace(cfg.Repo) != "" && !cfg.NoWorktree
	if !cfg.DryRun {
		if strings.TrimSpace(cfg.RepoID) != "" && !isolated {
			return errors.New("--repo-id requires isolated worktree (--repo without --no-worktree)")
		}
		if mode == "reviewer" && cfg.NoWorktree {
			return errors.New("--mode reviewer cannot use --no-worktree")
		}
		if workers > 1 && !isolated {
			if mode == "reviewer" {
				return errors.New("--mode reviewer with --workers > 1 requires --repo")
			}
			if !cfg.AllowSharedWorkdir {
				return fmt.Errorf("--workers=%d without worktree isolation requires explicit --allow-shared-workdir", workers)
			}
		}
	}
	return nil
}

func (r *Runner) isReviewer() bool {
	return strings.TrimSpace(r.Cfg.Mode) == "reviewer"
}

func (r *Runner) stderrWriter() io.Writer {
	if r.Stderr != nil {
		return r.Stderr
	}
	return os.Stderr
}

func (r *Runner) emitRecoveryRequired(taskID, turnID, fc, wtPath string) {
	if b, err := json.Marshal(M{"event": "recovery_required", "task_id": taskID, "turn_id": turnID, "failure_class": fc, "worktree_path": wtPath}); err == nil {
		if _, wErr := r.stderrWriter().Write(append(b, '\n')); wErr != nil && r.Log != nil {
			r.Log.Printf("recovery_required write error: %v (%s)", wErr, b)
		}
	}
}

func (r *Runner) rpc(ctx context.Context, timeout time.Duration, method string, params M) (rpcResp, error) {
	var out rpcResp
	return out, r.Client.Call(ctx, timeout, method, params, &out)
}

func pathWithinDir(dir, target string) bool {
	d, e1 := filepath.Abs(dir)
	t, e2 := filepath.Abs(target)
	if e1 != nil || e2 != nil {
		return true
	}
	if rd, err := filepath.EvalSymlinks(d); err == nil {
		d = rd
	}
	if rt, err := filepath.EvalSymlinks(t); err == nil {
		t = rt
	}
	rel, err := filepath.Rel(d, t)
	return err != nil || rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func isRPCError(err error) bool {
	var re *RPCError
	return errors.As(err, &re)
}

func isUnknownRPCError(err error) bool {
	if err == nil {
		return false
	}
	if !isRPCError(err) {
		return true
	}
	code := rpcCode(err)
	return code == "UNAVAILABLE" || code == "INTERNAL_ERROR"
}

func isRenewLeaseLossCode(code string) bool {
	return code == "LEASE_EXPIRED" || code == "CONFLICT" || code == "NOT_FOUND" || code == "UNAUTHENTICATED" || code == "PERMISSION_DENIED"
}

func isMutationLeaseLossCode(code string) bool {
	return code == "LEASE_EXPIRED" || code == "UNAUTHENTICATED" || code == "PERMISSION_DENIED"
}

func skipCode(err error, codes string) error {
	if err != nil && (errors.Is(err, context.Canceled) || strings.Contains(codes, "|"+rpcCode(err)+"|")) {
		return nil
	}
	return err
}

func effectID(turnID, method string) string {
	return "v05:" + turnID + ":" + method
}

func (r *Runner) addActorField(p M, key string) {
	if owner := strings.TrimSpace(r.Cfg.Owner); owner != "" {
		p[key] = owner
	}
}

var errLedgerIncomplete = errors.New("incomplete ledger scan")

func (r *Runner) scanLedgerEvents(ctx context.Context, kind string, visit func(M)) error {
	var afterSeq int64
	for range 200 {
		lr, err := r.rpc(ctx, 5*time.Second, "turn.ledger", M{"goal_id": r.Cfg.GoalID, "kind": kind, "after_seq": afterSeq, "limit": 500})
		if err != nil {
			return fmt.Errorf("%w: turn.ledger(%s): %w", errLedgerIncomplete, kind, err)
		}
		for _, ev := range lr.Events {
			if ev["kind"] == nil || fmt.Sprint(ev["kind"]) == kind {
				visit(ev)
			}
		}
		if len(lr.Events) < 500 {
			return nil
		}
		if lr.NextSeq == nil || *lr.NextSeq <= afterSeq {
			return fmt.Errorf("%w: turn.ledger(%s) non-advancing next_seq (%d->%v)", errLedgerIncomplete, kind, afterSeq, lr.NextSeq)
		}
		afterSeq = *lr.NextSeq
	}
	return fmt.Errorf("%w: turn.ledger(%s) page limit", errLedgerIncomplete, kind)
}

func (r *Runner) fetchCompletedTaskResult(ctx context.Context, targetID string) (M, error) {
	var latest M
	if err := r.scanLedgerEvents(ctx, "task.completed", func(ev M) {
		if pay, _ := ev["payload"].(map[string]any); fmt.Sprint(pay["task_id"]) == targetID {
			if res, ok := pay["result"].(map[string]any); ok {
				latest = res
			}
		}
	}); err != nil {
		return nil, err
	}
	if latest == nil {
		return nil, fmt.Errorf("no task.completed result for %q", targetID)
	}
	return latest, nil
}

func (r *Runner) fetchGateBinding(ctx context.Context, gateID string) (string, bool, error) {
	found, gateTaskID := false, ""
	if err := r.scanLedgerEvents(ctx, "verify.gate_registered", func(ev M) {
		if pay, _ := ev["payload"].(map[string]any); fmt.Sprint(pay["gate_id"]) == gateID {
			found = true
			s, _ := pay["task_id"].(string)
			gateTaskID = strings.TrimSpace(s)
		}
	}); err != nil {
		return "", false, err
	}
	if !found {
		return "", false, fmt.Errorf("gate %q not registered in %q", gateID, r.Cfg.GoalID)
	}
	return gateTaskID, gateTaskID != "", nil
}

func (r *Runner) callReconciled(ctx context.Context, isLeaseValid func() bool, method string, params M, out any) (error, bool) {
	err, unk, _ := r.callReconciledSplit(ctx, ctx, isLeaseValid, method, params, out)
	return err, unk
}

func (r *Runner) callReconciledSplit(initCtx, retryCtx context.Context, isLeaseValid func() bool, method string, params M, out any) (error, bool, bool) {
	var deadline time.Time
	var lastErr error
	for attempt := 0; attempt <= reconcileMaxRetries; attempt++ {
		if !isLeaseValid() {
			return cmp.Or(lastErr, ErrLeaseLostDuringPreserve), true, false
		}
		callCtx, callTimeout := retryCtx, 10*time.Second
		if attempt == 0 {
			callCtx = initCtx
			if initCtx != retryCtx && initCtx.Err() != nil {
				if !isLeaseValid() {
					return ErrLeaseLostDuringPreserve, true, false
				}
				return &PreTransmitError{Err: initCtx.Err()}, false, true
			}
		} else {
			rem := time.Until(deadline)
			if rem <= 0 {
				return lastErr, true, false
			}
			timer := time.NewTimer(min([]time.Duration{0, 150 * time.Millisecond, 350 * time.Millisecond}[attempt], rem))
			select {
			case <-retryCtx.Done():
				timer.Stop()
				return lastErr, true, false
			case <-timer.C:
			}
			if !isLeaseValid() {
				return cmp.Or(lastErr, ErrLeaseLostDuringPreserve), true, false
			}
			if rem = time.Until(deadline); rem <= 0 {
				return lastErr, true, false
			}
			callTimeout = min(callTimeout, rem)
		}
		err := r.Client.Call(callCtx, callTimeout, method, params, out)
		if err == nil {
			return nil, false, false
		}
		lastErr = err
		if attempt == 0 && initCtx != retryCtx && isPreTransmitError(err) && isLeaseValid() && initCtx.Err() != nil {
			return err, false, true
		}
		if !isUnknownRPCError(err) {
			return err, false, false
		}
		if attempt == 0 {
			deadline = time.Now().Add(reconcileMaxWindow)
		}
	}
	return lastErr, true, false
}

func (r *Runner) Run(ctx context.Context) error {
	if err := validateConfig(r.Cfg); err != nil {
		return err
	}
	authTok := cmp.Or(strings.TrimSpace(r.Cfg.AuthToken), strings.TrimSpace(r.Client.AuthToken))
	if r.Client != nil && r.Client.AuthToken == "" && authTok != "" {
		r.Client.AuthToken = authTok
	}

	mode := cmp.Or(strings.TrimSpace(r.Cfg.Mode), "builder")
	workers := cmp.Or(r.Cfg.Workers, 1)
	if r.Cfg.DryRun {
		workers = 1
	}
	if !r.Cfg.DryRun && strings.TrimSpace(r.Cfg.Repo) != "" && !r.Cfg.NoWorktree {
		if _, err := SweepOrphanWorktrees(ctx, r.Cfg.Repo, r.Log); err != nil && r.Log != nil {
			r.Log.Printf("startup orphan sweep warning: %v", err)
		}
	}

	limit := int64(r.Cfg.MaxTasks)
	if r.Cfg.Once {
		limit = 1
	}
	poolCtx, cancelPool := context.WithCancel(ctx)
	defer cancelPool()
	ps := &poolState{limit: limit, cancel: cancelPool}

	var errMu sync.Mutex
	var firstErr, recoveryErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		defer errMu.Unlock()
		if isRecoveryError(err) {
			if recoveryErr == nil {
				recoveryErr = err
				cancelPool()
			}
			return
		}
		if !errors.Is(err, context.Canceled) && ctx.Err() == nil && firstErr == nil {
			firstErr = err
			cancelPool()
		}
	}

	var wg sync.WaitGroup
	for i := range workers {
		wCfg := r.Cfg
		wCfg.Mode, wCfg.AuthToken = mode, authTok
		wCfg.VerifierVersion = cmp.Or(wCfg.VerifierVersion, "v1")
		wCfg.TaskTimeout = cmp.Or(wCfg.TaskTimeout, defaultTaskTimeout)
		if workers > 1 && authTok == "" && strings.TrimSpace(wCfg.Owner) != "" {
			wCfg.Owner = fmt.Sprintf("%s-w%d", r.Cfg.Owner, i+1)
		}
		if strings.TrimSpace(wCfg.Role) == "" && mode == "reviewer" {
			wCfg.Role = "reviewer"
		}
		wr := &Runner{Cfg: wCfg, Client: r.Client, Log: r.Log, Stderr: r.Stderr}
		wg.Add(1)
		go func(idx int, w *Runner) { defer wg.Done(); recordErr(w.runWorker(poolCtx, idx, workers, ps)) }(i, wr)
	}
	wg.Wait()
	if recoveryErr != nil {
		return recoveryErr
	}
	if ctx.Err() != nil {
		return nil
	}
	return firstErr
}

func (r *Runner) runWorker(ctx context.Context, workerIdx, workers int, ps *poolState) error {
	if r.Cfg.Board && !r.Cfg.DryRun {
		if err := r.boardRegister(ctx, "working"); err != nil {
			return skipCode(err, "")
		}
		defer func() { _ = r.boardRegister(context.Background(), "stopped") }()
	}
	var afterSeq int64
	bs := &boardState{}
	for ctx.Err() == nil {
		if ps.limit > 0 && ps.slots.Load() >= ps.limit {
			return nil
		}
		g, err := r.rpc(ctx, 0, "goal.get", M{"id": r.Cfg.GoalID})
		if err != nil {
			return skipCode(err, "")
		}
		if strings.Contains("|completed|failed|canceled|", "|"+g.Goal.Status+"|") {
			ps.cancel()
			return nil
		}
		listParams := M{"goal_id": r.Cfg.GoalID, "ready_only": true}
		if role := strings.TrimSpace(r.Cfg.RoleFilter); role != "" {
			listParams["role"] = role
		}
		if tag := strings.TrimSpace(r.Cfg.TagFilter); tag != "" {
			listParams["tag"] = tag
		}
		tl, err := r.rpc(ctx, 0, "task.list", listParams)
		if err != nil {
			return skipCode(err, "")
		}
		if r.Cfg.DryRun {
			if len(tl.Tasks) > 0 && r.Log != nil {
				r.Log.Printf("dry-run task=%s title=%q adapter=%s", tl.Tasks[0].ID, tl.Tasks[0].Title, r.Cfg.Adapter)
			}
			return nil
		}
		acted := false
		bs.prog, bs.unread = false, false
		if len(tl.Tasks) > 0 {
			if !ps.reserveSlot() {
				return nil
			}
			for k := 0; k < len(tl.Tasks); k++ {
				task := tl.Tasks[(workerIdx+k)%len(tl.Tasks)]
				ok, err := r.runTask(ctx, task, bs, &ps.repoMu)
				if err != nil {
					if !ok {
						ps.releaseSlot()
					} else {
						ps.markDone()
					}
					return err
				}
				if ok {
					acted = true
					ps.markDone()
					break
				}
			}
			if !acted {
				ps.releaseSlot()
			}
		}
		if r.Cfg.Board && r.boardCheckHops(acted, bs) || r.Cfg.Once || (ps.limit > 0 && (ps.slots.Load() >= ps.limit || ps.completed.Load() >= ps.limit)) {
			return nil
		}
		if !acted && r.Cfg.Board {
			if err := r.boardWatch(ctx, bs); err != nil {
				return err
			}
		} else if !acted {
			if w, err := r.rpc(ctx, time.Duration(r.Cfg.WatchTimeoutMs)*time.Millisecond+10*time.Second, "turn.watch", M{"goal_id": r.Cfg.GoalID, "after_seq": afterSeq, "timeout_ms": r.Cfg.WatchTimeoutMs}); err != nil {
				return skipCode(err, "|UNAVAILABLE|")
			} else if w.NextSeq != nil && *w.NextSeq > afterSeq {
				afterSeq = *w.NextSeq
			}
		}
	}
	return nil
}

func (r *Runner) runTask(ctx context.Context, task Task, bs *boardState, repoMu *sync.Mutex) (bool, error) {
	resKey := "task:" + task.ID
	ttl := cmp.Or(time.Duration(r.Cfg.LeaseTTLMs)*time.Millisecond, 60*time.Second)

	acqParams := M{"resource_key": resKey, "ttl_ms": ttl.Milliseconds()}
	r.addActorField(acqParams, "owner")
	leaseStart := time.Now() // monotonic send time per Sec 4.2
	lr, err := r.rpc(ctx, 0, "lease.acquire", acqParams)
	if err != nil {
		return false, skipCode(err, "|CONFLICT|")
	}
	tok := lr.Lease.FencingToken
	turnID := "turn_" + strings.ToLower(rand.Text()[:16])
	leaseRef := M{"resource_key": resKey, "fencing_token": tok}
	r.addActorField(leaseRef, "owner")

	leaseCtx, cancelLease := context.WithCancel(context.Background())
	hbCtx, stopHB := context.WithCancel(context.Background())
	var leaseLost, terminalInFlight, terminalConfirmed, hbSawRelease atomic.Bool
	var lastRenewNs atomic.Int64 // monotonic ns since leaseStart
	lastRenewElapsed := func() time.Duration {
		return time.Since(leaseStart) - time.Duration(lastRenewNs.Load())
	}
	isLeaseValid := func() bool {
		return !leaseLost.Load() && !hbSawRelease.Load() && leaseCtx.Err() == nil && lastRenewElapsed() < ttl
	}

	hbDone := make(chan struct{})
	var stopHBOnce sync.Once
	haltHeartbeat := func() {
		stopHBOnce.Do(func() {
			stopHB()
			<-hbDone
			cancelLease()
		})
	}
	defer haltHeartbeat()

	go func() {
		defer close(hbDone)
		interval := max(ttl/2, 10*time.Millisecond)
		for nextTarget := interval; ; {
			if wait := nextTarget - time.Since(leaseStart); wait > 0 {
				t := time.NewTimer(wait)
				select {
				case <-hbCtx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			} else if hbCtx.Err() != nil {
				return
			}
			if rem := ttl - lastRenewElapsed(); rem > 0 {
				at := time.Since(leaseStart)
				renewP := M{"resource_key": resKey, "fencing_token": tok, "ttl_ms": ttl.Milliseconds()}
				r.addActorField(renewP, "owner")
				if err := r.Client.Call(hbCtx, rem, "lease.renew", renewP, nil); err == nil {
					lastRenewNs.Store(int64(at))
					nextTarget = at + interval
					continue
				} else if hbCtx.Err() != nil || terminalConfirmed.Load() {
					return
				} else if !isRenewLeaseLossCode(rpcCode(err)) {
					if remNow := ttl - lastRenewElapsed(); remNow > 0 {
						nextTarget = time.Since(leaseStart) + min(max(ttl/4, 10*time.Millisecond), max(remNow/2, time.Millisecond))
						continue
					}
				} else if terminalInFlight.Load() && (rpcCode(err) == "LEASE_EXPIRED" || rpcCode(err) == "NOT_FOUND") {
					hbSawRelease.Store(true)
					if remNow := ttl - lastRenewElapsed(); remNow > 0 {
						t := time.NewTimer(remNow)
						select {
						case <-hbCtx.Done():
							t.Stop()
							return
						case <-t.C:
						}
					}
				}
			}
			if terminalConfirmed.Load() || hbCtx.Err() != nil {
				return
			}
			leaseLost.Store(true)
			cancelLease()
			return
		}
	}()

	var ws *workSession
	abortRecovery := func(fc, stage string, err error) (bool, error) {
		wtPath := ""
		var markerErr error
		if ws != nil && ws.Isolated {
			if fErr := ws.ForbidCleanup(); fErr != nil {
				markerErr = fmt.Errorf("forbid cleanup marker: %w", fErr)
			}
			wtPath = ws.Dir
		}
		r.emitRecoveryRequired(task.ID, turnID, fc, wtPath)
		haltHeartbeat()
		return true, &RecoveryError{FailureClass: fc, Stage: stage, TaskID: task.ID, TurnID: turnID, WorktreePath: wtPath, Err: errors.Join(err, markerErr)}
	}
	isLeaseErr := func(err error) bool { return isMutationLeaseLossCode(rpcCode(err)) }
	resolveUnknownClass := func(pf, leaseErr bool) string {
		if !isLeaseValid() || leaseLost.Load() || hbSawRelease.Load() || leaseErr {
			return "lease_lost"
		}
		if pf {
			return "preserve_failed"
		}
		return "rpc_outcome_unknown"
	}
	needsRecovery := func(err error, unk, checkRel bool) bool {
		return unk || !isLeaseValid() || (checkRel && hbSawRelease.Load()) || isLeaseErr(err)
	}
	abortErr := func(stage string, err error, pf bool) (bool, error) {
		return abortRecovery(resolveUnknownClass(pf, isLeaseErr(err)), stage, err)
	}

	releaseUnclaimedLease := func() (error, bool) {
		if !isLeaseValid() {
			return ErrLeaseLostDuringPreserve, true
		}
		relCtx, relCancel := context.WithTimeout(leaseCtx, cleanupGraceTimeout)
		defer relCancel()
		terminalInFlight.Store(true)
		err := r.Client.Call(relCtx, cleanupGraceTimeout, "lease.release", leaseRef, nil)
		if err == nil {
			terminalConfirmed.Store(true)
			haltHeartbeat()
			return nil, false
		}
		terminalInFlight.Store(false)
		return err, isUnknownRPCError(err)
	}

	opCtx, cancelOp := context.WithCancel(ctx)
	stopOpLink := context.AfterFunc(leaseCtx, cancelOp)
	defer func() {
		stopOpLink()
		cancelOp()
	}()

	releaseOrAbort := func(why string) (bool, error) {
		if rErr, rUnk := releaseUnclaimedLease(); rErr != nil {
			if needsRecovery(rErr, rUnk, true) {
				return abortErr("lease.release", rErr, false)
			}
			haltHeartbeat()
			return false, fmt.Errorf("lease.release after %s: %w", why, rErr)
		}
		return false, nil
	}
	if !isLeaseValid() {
		return false, nil
	}
	claimParams := M{"id": task.ID, "fencing_token": tok}
	r.addActorField(claimParams, "owner")
	if role := strings.TrimSpace(r.Cfg.RoleFilter); role != "" {
		claimParams["role"] = role
	}
	cr, err := r.rpc(opCtx, 0, "task.claim", claimParams)
	if err != nil {
		if isUnknownRPCError(err) {
			if ctx.Err() != nil && errors.Is(err, context.Canceled) && isPreTransmitError(err) {
				return releaseOrAbort("canceled claim")
			}
			return abortErr("task.claim", err, false)
		}
		if isLeaseValid() && !isLeaseErr(err) {
			if _, relErr := releaseOrAbort("claim conflict"); relErr != nil {
				return false, relErr
			}
		}
		return false, skipCode(err, "|CONFLICT|LEASE_EXPIRED|")
	}
	attempt := task.AttemptCount
	if cr.Task != nil && cr.Task.AttemptCount > 0 {
		attempt = cr.Task.AttemptCount
	}
	attempt = max(attempt, 1)

	failTaskOnly := func(fc, reason string, autoRequeue bool) (error, bool) {
		if !isLeaseValid() {
			return fmt.Errorf("lease lost before task.fail (%s)", fc), true
		}
		fp := M{
			"id": task.ID, "effect_id": effectID(turnID, "task.fail"), "fencing_token": tok,
			"failure_class": fc, "auto_requeue": autoRequeue, "error": reason, "reason": fc,
		}
		r.addActorField(fp, "owner")
		cctx, ccancel := context.WithTimeout(leaseCtx, cleanupGraceTimeout)
		defer ccancel()
		terminalInFlight.Store(true)
		fErr, fUnknown := r.callReconciled(cctx, isLeaseValid, "task.fail", fp, nil)
		if fErr == nil {
			terminalConfirmed.Store(true)
		} else {
			terminalInFlight.Store(false)
		}
		return fErr, fUnknown
	}

	// 2. turn.begin before budget.admit
	beginParams := M{"id": turnID, "goal_id": r.Cfg.GoalID, "task_id": task.ID, "effect_id": effectID(turnID, "turn.begin")}
	r.addActorField(beginParams, "agent_id")
	var br rpcResp
	beginErr, beginUnknown := r.callReconciled(opCtx, isLeaseValid, "turn.begin", beginParams, &br)
	if beginErr != nil && rpcCode(beginErr) == "CONFLICT" && isLeaseValid() {
		if lr2, lErr := r.rpc(leaseCtx, 5*time.Second, "turn.ledger", M{"goal_id": r.Cfg.GoalID, "turn_id": turnID, "limit": 10}); lErr == nil {
			var hasBegan, hasSettled bool
			for _, evRow := range lr2.Events {
				hasBegan = hasBegan || fmt.Sprint(evRow["kind"]) == "turn.began"
				hasSettled = hasSettled || fmt.Sprint(evRow["kind"]) == "turn.settled"
			}
			if hasBegan && !hasSettled {
				beginErr, beginUnknown = nil, false
			}
		}
	}
	if beginErr != nil {
		if needsRecovery(beginErr, beginUnknown, false) {
			return abortErr("turn.begin", beginErr, false)
		}
		if fErr, fUnknown := failTaskOnly("begin_rejected", "begin_rejected: "+beginErr.Error(), false); fErr != nil {
			if needsRecovery(fErr, fUnknown, true) {
				return abortErr("task.fail", fErr, false)
			}
			haltHeartbeat()
			return true, fmt.Errorf("begin_rejected: %w (task.fail: %v)", beginErr, fErr)
		}
		haltHeartbeat()
		return true, fmt.Errorf("begin_rejected: %w", beginErr)
	}
	turnID = cmp.Or(br.Turn.ID, turnID)

	resEff := effectID(turnID, "budget.admit")
	budgetReserved := false
	if r.Cfg.ReserveUnits > 0 {
		admitParams := M{"goal_id": r.Cfg.GoalID, "units": r.Cfg.ReserveUnits, "reserve": true, "effect_id": resEff, "turn_id": turnID}
		var ar rpcResp
		admitErr, admitUnknown := r.callReconciled(opCtx, isLeaseValid, "budget.admit", admitParams, &ar)
		if admitErr != nil || (ar.Admitted != nil && !*ar.Admitted) {
			if needsRecovery(admitErr, admitUnknown, false) {
				return abortErr("budget.admit", cmp.Or(admitErr, errors.New("ownership lost")), false)
			}
			reason := "admit_rejected"
			if admitErr != nil {
				reason = "admit_rejected: " + admitErr.Error()
			}
			cctx, ccancel := context.WithTimeout(leaseCtx, cleanupGraceTimeout)
			sErr, sUnknown := r.callReconciled(cctx, isLeaseValid, "turn.settle", M{
				"turn_id": turnID, "effect_id": effectID(turnID, "turn.settle"), "status": "failed",
				"failure_class": "admit_rejected", "progress": false, "fencing_token": tok, "result": M{"reason": reason},
			}, nil)
			ccancel()
			if sErr != nil && needsRecovery(sErr, sUnknown, false) {
				return abortErr("turn.settle", sErr, false)
			}
			fErr, fUnknown := failTaskOnly("admit_rejected", reason, false)
			if fErr != nil && needsRecovery(fErr, fUnknown, true) {
				return abortErr("task.fail", fErr, false)
			}
			haltHeartbeat()
			return true, fmt.Errorf("%s (settle=%v fail=%v)", reason, sErr, fErr)
		}
		budgetReserved = true
	}

	snap, boardHeader := BoardSnapshot{}, ""
	if r.Cfg.Board {
		snapP := M{"goal_id": r.Cfg.GoalID, "channel": cmp.Or(r.Cfg.Channel, "main"), "message_limit": 20, "max_bytes": 16384}
		r.addActorField(snapP, "agent_id")
		if r.Client.Call(opCtx, 0, "board.snapshot", snapP, &snap) == nil {
			boardHeader, bs.unread = FormatStatePanel(snap), len(snap.UnreadMessages) > 0
		}
	}

	errOwnLost := errors.New("ownership lost")
	out := Outcome{Status: "failed", FailureClass: "fatal", ExitCode: -1}
	var execArgv []string
	var execPrompt, reviewArtRoot string
	var reviewCtx ReviewContext
	var wsErr error
	var adapterRan, preCheckFailed, autoReqVal, hasAutoReq bool
	failPre := func(fc, reason string, autoReq bool) {
		preCheckFailed = true
		out.Status, out.FailureClass, out.Reason = "failed", fc, fc+": "+reason
		autoReqVal, hasAutoReq = autoReq, true
	}
	cleanupWS := func() {
		if ws != nil {
			if cErr := ws.Cleanup(); cErr != nil && r.Log != nil {
				r.Log.Printf("worktree cleanup warning (%s): %v", ws.Dir, cErr)
			}
		}
	}
	defer cleanupWS()

	if r.isReviewer() {
		var targetTask *Task
		var subjectSHA string
		gateID, gIDErr := extractReviewGateID(task, r.Cfg.GateID)
		targetID, tFC, tAuto, tErr := resolveReviewTargetID(task)
		if gIDErr != nil {
			failPre("verification_rejected", gIDErr.Error(), false)
		} else if tErr != nil {
			failPre(tFC, tErr.Error(), tAuto)
		} else {
			tg, gErr := r.rpc(opCtx, 5*time.Second, "task.get", M{"id": targetID})
			if gErr != nil || tg.Task == nil || tg.Task.ID != targetID || tg.Task.ID == task.ID {
				failPre("subject_unresolved", fmt.Sprintf("target %q lookup: %v", targetID, gErr), true)
			} else if tg.Task.Status != "completed" {
				failPre("subject_unresolved", fmt.Sprintf("target %q status=%q", targetID, tg.Task.Status), true)
			} else if tg.Task.GoalID != r.Cfg.GoalID {
				failPre("subject_mismatch", fmt.Sprintf("target %q goal=%q!=%q", targetID, tg.Task.GoalID, r.Cfg.GoalID), false)
			} else if gateTaskID, hasGateTask, gbErr := r.fetchGateBinding(opCtx, gateID); gbErr != nil {
				if errors.Is(gbErr, errLedgerIncomplete) {
					failPre("subject_unresolved", gbErr.Error(), true)
				} else {
					failPre("verification_rejected", gbErr.Error(), false)
				}
			} else if hasGateTask && gateTaskID != targetID {
				failPre("subject_mismatch", fmt.Sprintf("gate %q bound to %q!=%q", gateID, gateTaskID, targetID), false)
			} else if !hasGateTask && (tg.Task.Candidate == nil || len(tg.Task.Candidate.IntegrationOf) == 0) {
				failPre("subject_mismatch", fmt.Sprintf("goal gate %q cannot bind non-integrated %q", gateID, targetID), false)
			} else {
				targetTask = tg.Task
				if targetTask.Candidate == nil && targetTask.Result == nil {
					if resMap, lErr := r.fetchCompletedTaskResult(opCtx, targetID); lErr != nil {
						failPre("subject_unresolved", lErr.Error(), true)
					} else {
						targetTask.Result = resMap
					}
				}
			}
		}
		if !preCheckFailed {
			if s, sFC, sAuto, sErr := extractReviewSubject(task, targetTask); sErr != nil {
				failPre(sFC, sErr.Error(), sAuto)
			} else {
				subjectSHA = s
			}
		}
		if !preCheckFailed {
			ws, wsErr = prepareWorkSession(opCtx, repoMu, WorkSessionOpts{
				Repo: r.Cfg.Repo, Workdir: r.Cfg.Workdir, NoWorktree: r.Cfg.NoWorktree,
				StartRef: subjectSHA, RequireExactSHA: true, TaskID: task.ID, TurnID: turnID,
			})
			if wsErr != nil {
				if !isTargetRefError(wsErr) && strings.Contains(wsErr.Error(), "HEAD mismatch") {
					failPre("subject_mismatch", wsErr.Error(), false)
				} else {
					failPre("subject_unresolved", wsErr.Error(), true)
				}
			}
		}
		if !preCheckFailed {
			if rc, rcFC, rcAuto, rcErr := extractReviewContext(task, r.Cfg.GateID, targetTask, strings.TrimSpace(r.Cfg.RepoID) != ""); rcErr != nil {
				failPre(rcFC, rcErr.Error(), rcAuto)
			} else {
				reviewCtx = rc
				artRoot, artRootErr := ResolveArtifactDir(opCtx, r.Cfg.Repo, r.Cfg.ArtifactDir)
				reviewArtRoot = artRoot
				if artRootErr != nil {
					failPre("artifact_invalid", artRootErr.Error(), false)
				} else if len(reviewCtx.ArtifactRefs) != 1 {
					failPre("artifact_invalid", fmt.Sprintf("expected 1 artifact URI, got %d", len(reviewCtx.ArtifactRefs)), false)
				} else if _, vErr := VerifyReviewBundle(opCtx, r.Cfg.Repo, reviewArtRoot, reviewCtx.SubjectSHA, reviewCtx.ArtifactRefs[0], reviewCtx.Candidate, r.Cfg.RepoID, reviewCtx.BaseSHA, r.Cfg.VerifierVersion); vErr != nil {
					failPre("artifact_invalid", vErr.Error(), false)
				} else if actualHEAD, headStderr, headErr := gitRunStdout(opCtx, ws.Dir, "rev-parse", "HEAD"); headErr != nil || actualHEAD != reviewCtx.SubjectSHA {
					failPre("subject_mismatch", fmt.Sprintf("pre-run HEAD=%q want=%s (%v %s)", actualHEAD, reviewCtx.SubjectSHA, headErr, headStderr), false)
				}
			}
		}
	} else {
		ws, wsErr = prepareWorkSession(opCtx, repoMu, WorkSessionOpts{Repo: r.Cfg.Repo, Workdir: r.Cfg.Workdir, NoWorktree: r.Cfg.NoWorktree, TaskID: task.ID, TurnID: turnID})
		if wsErr != nil {
			preCheckFailed = true
			out.Status, out.FailureClass, out.Reason = "failed", "fatal", wsErr.Error()
		}
	}

	var procRes ProcResult
	var adapterStream AdapterStream
	var usageAcct UsageAccounting
	var hasUsageAcct, adapterStartFailed bool
	if !preCheckFailed {
		if argv, prompt, err := BuildAdapterCmd(r.Cfg.Adapter, ws.Dir, r.Cfg.CmdTemplate, task); err != nil {
			out.Status, out.FailureClass, out.Reason = "failed", "fatal", err.Error()
		} else {
			extraEnv := []string{
				"LOOP_GOAL_ID=" + r.Cfg.GoalID, "LOOP_TASK_ID=" + task.ID, "LOOP_TURN_ID=" + turnID,
				"LOOP_TASK_TITLE=" + task.Title, "LOOP_MODE=" + cmp.Or(r.Cfg.Mode, "builder"), "LOOP_WORKTREE_PATH=" + ws.Dir,
			}
			var usageHandle *usageFH
			if r.Cfg.Adapter == "cmd" {
				if h, uErr := createUsageFile(ws.Dir); uErr == nil {
					usageHandle = h
					defer usageHandle.Close()
					extraEnv = append(extraEnv, "LOOPD_USAGE_FILE="+usageHandle.Path())
				}
			}
			if r.isReviewer() {
				extraEnv = append(extraEnv,
					"LOOP_REVIEW_GATE_ID="+reviewCtx.GateID, "LOOP_REVIEW_SUBJECT_SHA="+reviewCtx.SubjectSHA,
					"LOOP_REVIEW_BRANCH="+reviewCtx.Branch, "LOOP_REVIEW_ARTIFACTS="+strings.Join(reviewCtx.ArtifactRefs, ","),
				)
				prompt = FormatReviewFrame(reviewCtx) + "\n" + prompt
			}
			if r.Cfg.Board {
				if strings.TrimSpace(r.Cfg.Owner) != "" {
					extraEnv = append(extraEnv, "LOOP_AGENT_ID="+r.Cfg.Owner)
				}
				extraEnv = append(extraEnv, "LOOP_BOARD_CHANNEL="+cmp.Or(r.Cfg.Channel, "main"))
				if boardHeader != "" {
					prompt = boardHeader + "\n" + prompt
					r.boardAdvance(opCtx, snap.UnreadMessages, bs)
				}
			}
			baseEnv := make([]string, 0, len(os.Environ()))
			for _, kv := range os.Environ() {
				if k, _, _ := strings.Cut(kv, "="); k != "LOOPD_USAGE_FILE" {
					baseEnv = append(baseEnv, kv)
				}
			}
			env := filterCredentialEnv(baseEnv, extraEnv...)
			execArgv, execPrompt = argv, prompt
			adapterStream = newAdapterStream(r.Cfg.Adapter)

			taskTimeout := cmp.Or(r.Cfg.TaskTimeout, defaultTaskTimeout)
			runCtx, cancelTaskTimeout := context.WithTimeout(opCtx, taskTimeout)
			adapterRan = true
			procRes = RunProcess(runCtx, argv, ProcOpts{
				Dir: ws.Dir, Stdin: prompt, Env: env, KillGrace: r.Cfg.KillGrace, StdoutSink: adapterStream,
			})
			if adapterStream != nil {
				adapterStream.Finalize()
			}
			taskTimedOut := runCtx.Err() == context.DeadlineExceeded && opCtx.Err() == nil
			cancelTaskTimeout()
			adapterStartFailed = !procRes.Killed && procRes.ExitCode == -1 &&
				(errors.Is(procRes.Err, exec.ErrNotFound) || errors.Is(procRes.Err, os.ErrNotExist) || errors.Is(procRes.Err, os.ErrPermission))
			out = ClassifyOutcome(procRes)
			if taskTimedOut {
				out.Status = "failed"
				if r.isReviewer() {
					out.FailureClass, out.Reason = "task_timeout", "task_timeout"
					autoReqVal, hasAutoReq = false, true
				}
			}
			if !adapterStartFailed {
				var au AdapterUsage
				switch {
				case taskTimedOut:
					au = AdapterUsage{Reason: "task_timeout"}
				case procRes.Killed:
					au = AdapterUsage{Reason: "process_killed"}
				case errors.Is(procRes.Err, exec.ErrWaitDelay):
					au = AdapterUsage{Reason: "stream_incomplete_wait_delay"}
				case procRes.Err != nil:
					au = AdapterUsage{Reason: "process_io_error: " + procRes.Err.Error()}
				case adapterStream != nil:
					au = adapterStream.Usage()
				default:
					au = readCmdUsageFile(usageHandle)
				}
				usageAcct, hasUsageAcct = ResolveUsageAccounting(r.Cfg.Adapter, r.Cfg.ReserveUnits, au), true
			}
		}
	}

	if !isLeaseValid() {
		return abortRecovery("lease_lost", "exec", errOwnLost)
	}

	var ev EvidenceResult
	var preserveErr, markerErr error
	forbidWSMarker := func() {
		if ws != nil && ws.Isolated {
			if fErr := ws.ForbidCleanup(); fErr != nil {
				markerErr = errors.Join(markerErr, fmt.Errorf("forbid cleanup marker: %w", fErr))
			}
		}
	}
	setupRetained := wsErr != nil && ws != nil && ws.Isolated
	if setupRetained {
		forbidWSMarker()
		ev.WorktreeDir, ev.RecoverablePath = ws.Dir, ws.Dir
	}
	if !r.isReviewer() {
		preserveWS := ws
		if !adapterRan {
			preserveWS = nil
		}
		ev, preserveErr = preserveWorktreeAndBundle(leaseCtx, preserveWS, repoMu, PreserveOpts{
			ArtifactDir: r.Cfg.ArtifactDir, RepoID: r.Cfg.RepoID, VerifierVersion: r.Cfg.VerifierVersion,
			TaskID: task.ID, TurnID: turnID, Attempt: attempt, IsBuilder: true, IsLeaseValid: isLeaseValid, PreserveTimeout: r.Cfg.PreserveTimeout,
		}, out)
		if setupRetained {
			ev.PreserveConfirmed, ev.WorktreeDir, ev.RecoverablePath = false, ws.Dir, ws.Dir
		}
	} else if ws != nil && ws.Isolated {
		ev.WorktreeDir, ev.BaseSHA, ev.SubjectSHA = ws.Dir, ws.BaseSHA, reviewCtx.SubjectSHA
	}

	if !isLeaseValid() || errors.Is(preserveErr, ErrLeaseLostDuringPreserve) {
		return abortRecovery("lease_lost", "preserve", cmp.Or(preserveErr, errOwnLost))
	}

	failNoRequeue := func(fc, reason string) {
		out.Status, out.FailureClass, out.Reason = "failed", fc, reason
		autoReqVal, hasAutoReq = false, true
	}
	preserveFailed := !r.isReviewer() && (preserveErr != nil || (adapterRan && ws != nil && ws.Isolated && !ev.PreserveConfirmed))
	if preserveFailed {
		forbidWSMarker()
		if ws != nil && ws.Isolated {
			ev.RecoverablePath = cmp.Or(ev.RecoverablePath, ws.Dir)
		}
		preserveErr = errors.Join(preserveErr, markerErr)
		pMsg := "preserve_failed"
		if preserveErr != nil {
			pMsg = "preserve_failed: " + preserveErr.Error()
		}
		failNoRequeue("preserve_failed", pMsg)
	}

	var reviewVerdict *ReviewVerdict
	reviewPostChecked := false
	if r.isReviewer() && adapterRan && ws != nil && ws.Isolated {
		postCtx, cancelPost := context.WithTimeout(leaseCtx, cleanupGraceTimeout)
		postHEAD, postStderr, postErr := gitRunStdout(postCtx, ws.Dir, "rev-parse", "HEAD")
		postSt, postStStderr, postStErr := gitRunStdout(postCtx, ws.Dir, "status", "--porcelain", "--untracked-files=all")
		headOK := postErr == nil && postHEAD == reviewCtx.SubjectSHA
		cleanOK := postStErr == nil && postSt == ""
		ev.PreserveConfirmed = headOK && cleanOK
		if !ev.PreserveConfirmed {
			forbidWSMarker()
			ev.RecoverablePath = ws.Dir
		}
		if out.FailureClass == "task_timeout" {
		} else if ctx.Err() != nil {
			out.Status, out.FailureClass, out.Reason = "outcome_unknown", "outcome_unknown", "runner_interrupted"
		} else if procRes.ExitCode != 0 || procRes.Err != nil || procRes.Killed || errors.Is(procRes.Err, exec.ErrWaitDelay) {
			failNoRequeue("review_exec_failed", fmt.Sprintf("review_exec_failed: exit=%d err=%v", procRes.ExitCode, procRes.Err))
		} else if !headOK {
			failNoRequeue("subject_mismatch", fmt.Sprintf("subject_mismatch: post-run HEAD=%q want=%s (%v %s)", postHEAD, reviewCtx.SubjectSHA, postErr, postStderr))
		} else if !cleanOK {
			preserveFailed = true
			failNoRequeue("preserve_failed", fmt.Sprintf("preserve_failed: reviewer dirtied worktree (%v %s)", postStErr, postStStderr))
		} else if _, reVerErr := VerifyReviewBundle(postCtx, r.Cfg.Repo, reviewArtRoot, reviewCtx.SubjectSHA, reviewCtx.ArtifactRefs[0], reviewCtx.Candidate, r.Cfg.RepoID, reviewCtx.BaseSHA, r.Cfg.VerifierVersion); reVerErr != nil {
			failNoRequeue("artifact_invalid", "artifact_invalid: post-run recheck: "+reVerErr.Error())
		} else {
			verdictOut := out
			var extractErr error
			if adapterStream != nil {
				if payload, err := adapterStream.ReviewPayload(); err != nil {
					extractErr = err
				} else {
					verdictOut.Output, verdictOut.Truncated = payload, false
				}
			}
			if extractErr != nil {
				failNoRequeue("invalid_verdict", "invalid_verdict: "+extractErr.Error())
			} else if v := ParseReviewVerdict(verdictOut); !v.Valid {
				failNoRequeue("invalid_verdict", "invalid_verdict: "+v.ParseErr)
			} else {
				reviewVerdict, reviewPostChecked = &v, true
			}
		}
		cancelPost()
	}

	if ctx.Err() != nil && !preserveFailed && (r.isReviewer() || out.Status != "completed") {
		out.Status, out.FailureClass, out.Reason = "outcome_unknown", "outcome_unknown", "runner_interrupted"
	}

	resObj := M{"adapter": r.Cfg.Adapter, "exit_code": out.ExitCode, "stdout": out.Output, "stderr": out.Stderr, "reason": out.Reason, "truncated": out.Truncated}
	for k, v := range map[string]string{
		"base_sha": ev.BaseSHA, "subject_sha": ev.SubjectSHA, "recovery_ref": ev.RecoveryRef,
		"recoverable_worktree": ev.RecoverablePath, "bundle_dir": ev.BundleDir,
		"artifact_digest": ev.ArtifactDigest, "preserve_err": ev.PreserveErr,
	} {
		if v != "" {
			resObj[k] = v
		}
	}
	if len(ev.FilesChanged) > 0 {
		resObj["files_changed"] = ev.FilesChanged
	}
	if ev.FilesChangedTotal > len(ev.FilesChanged) {
		resObj["files_changed_total"] = ev.FilesChangedTotal
	}
	if len(ev.ArtifactRefs) > 0 {
		resObj["artifact_refs"] = ev.ArtifactRefs
	}
	if reviewVerdict != nil {
		resObj["review_verdict"] = M{"passed": reviewVerdict.Passed, "summary": reviewVerdict.Summary, "issues": reviewVerdict.Issues, "from_json": reviewVerdict.FromJSON, "valid": reviewVerdict.Valid}
	}
	if hasUsageAcct {
		resObj["usage_accounting"] = usageAcct.ToMap()
	}

	callClean := func(m string, p M) (error, bool) {
		if ctx.Err() != nil {
			c, cancel := context.WithTimeout(leaseCtx, cleanupGraceTimeout)
			defer cancel()
			return r.callReconciled(c, isLeaseValid, m, p, nil)
		}
		return r.callReconciled(leaseCtx, isLeaseValid, m, p, nil)
	}
	markReviewInterrupted := func() {
		out.Status, out.FailureClass, out.Reason = "outcome_unknown", "outcome_unknown", "runner_interrupted"
		resObj["reason"] = out.Reason
		autoReqVal, hasAutoReq = false, true
	}
	interruptReviewIfCanceled := func() {
		if r.isReviewer() && ctx.Err() != nil && !preserveFailed && out.Status == "completed" {
			markReviewInterrupted()
		}
	}

	if budgetReserved && adapterRan && !adapterStartFailed && !(ctx.Err() != nil && out.Status == "outcome_unknown") {
		spendUnits := int64(r.Cfg.ReserveUnits)
		spendParams := M{
			"effect_id":             effectID(turnID, "budget.spend"),
			"goal_id":               r.Cfg.GoalID,
			"units":                 spendUnits,
			"turn_id":               turnID,
			"reservation_effect_id": resEff,
			"allow_overrun":         true,
		}
		if hasUsageAcct {
			spendUnits = usageAcct.ChargedUnits
			spendParams["units"], spendParams["meta"] = spendUnits, usageAcct.ToMap()
		}
		if spendErr, spendUnknown := callClean("budget.spend", spendParams); spendErr != nil {
			if needsRecovery(spendErr, spendUnknown, false) {
				return abortErr("budget.spend", spendErr, preserveFailed)
			}
			if hasUsageAcct {
				usageAcct.Unreconciled = true
				resObj["usage_accounting"] = usageAcct.ToMap()
			}
			resObj["budget_spend_error"], resObj["unreconciled_spend"], resObj["unreconciled_units"] = spendErr.Error(), true, spendUnits
			if preserveFailed {
				out.Status = "outcome_unknown"
			} else {
				out.Status, out.FailureClass, out.Reason = "outcome_unknown", "spend_rejected", "spend_rejected: "+spendErr.Error()
				resObj["reason"] = out.Reason
				autoReqVal, hasAutoReq = false, true
			}
		}
	}

	interruptReviewIfCanceled()
	verifyRecorded := false
	if r.isReviewer() && reviewPostChecked && reviewVerdict != nil && reviewCtx.GateID != "" && out.Status == "completed" {
		if !isLeaseValid() {
			return abortRecovery("lease_lost", "verify.record_result", errOwnLost)
		}
		vp := M{
			"effect_id": effectID(turnID, "verify.record_result"), "gate_id": reviewCtx.GateID, "goal_id": r.Cfg.GoalID,
			"turn_id": turnID, "passed": reviewVerdict.Passed, "subject_sha": reviewCtx.SubjectSHA,
			"artifact_refs": reviewCtx.ArtifactRefs,
			"evidence":      M{"summary": reviewVerdict.Summary, "issues": reviewVerdict.Issues, "task_id": task.ID},
		}
		r.addActorField(vp, "actor")
		if reviewCtx.Candidate != nil {
			vp["candidate"] = reviewCtx.Candidate
		}
		vErr, vUnknown, vCanceledUnsent := r.callReconciledSplit(opCtx, leaseCtx, isLeaseValid, "verify.record_result", vp, nil)
		if vCanceledUnsent {
			markReviewInterrupted()
		} else if vErr != nil {
			if needsRecovery(vErr, vUnknown, false) {
				return abortErr("verify.record_result", vErr, false)
			}
			resObj["verify_error"] = vErr.Error()
			failNoRequeue("verification_rejected", "verification_rejected: "+vErr.Error())
			resObj["reason"] = out.Reason
		} else {
			verifyRecorded, resObj["verify_recorded"] = true, true
			if !reviewVerdict.Passed {
				failNoRequeue("review_rejected", cmp.Or(reviewVerdict.Summary, "review_rejected"))
				resObj["reason"] = out.Reason
			}
		}
	}
	if r.isReviewer() && out.Status == "completed" && (!reviewPostChecked || reviewVerdict == nil || !reviewVerdict.Valid || !reviewVerdict.Passed || !verifyRecorded || reviewCtx.GateID == "") {
		failNoRequeue("verification_rejected", "verification_rejected: incomplete formal review verification")
		resObj["reason"] = out.Reason
	}

	runawayTriggered := false
	if isLeaseValid() && !preserveFailed && ctx.Err() == nil {
		probe := buildProgressProbe(r.Cfg.Adapter, execArgv, execPrompt, out, ev)
		var evResp rpcResp
		if err := r.Client.Call(opCtx, 5*time.Second, "turn.record_event", M{"goal_id": r.Cfg.GoalID, "turn_id": turnID, "kind": "progress_probe", "payload": probe, "progress_probe": probe}, &evResp); err == nil && evResp.RunawaySignal != nil && evResp.RunawaySignal.Triggered {
			runawayTriggered = true
		}
	}

	interruptReviewIfCanceled()
	if !isLeaseValid() {
		return abortRecovery("lease_lost", "turn.settle", errOwnLost)
	}
	buildSettleParams := func() M {
		bs.prog = (out.Status == "completed" || out.Status == "handover") && !runawayTriggered
		p := M{"turn_id": turnID, "effect_id": effectID(turnID, "turn.settle"), "status": out.Status, "progress": bs.prog, "fencing_token": tok, "result": resObj}
		if out.FailureClass != "" {
			p["failure_class"] = out.FailureClass
		}
		if ws != nil && ws.Dir != "" && (preserveFailed || setupRetained || (r.isReviewer() && adapterRan && !ev.PreserveConfirmed)) {
			p["worktree_path"] = ws.Dir
		}
		return p
	}
	var settleErr error
	var settleUnknown bool
	if r.isReviewer() && out.Status == "completed" {
		if err, unk, unsent := r.callReconciledSplit(opCtx, leaseCtx, isLeaseValid, "turn.settle", buildSettleParams(), nil); unsent {
			markReviewInterrupted()
			settleErr, settleUnknown = callClean("turn.settle", buildSettleParams())
		} else {
			settleErr, settleUnknown = err, unk
		}
	} else {
		settleErr, settleUnknown = callClean("turn.settle", buildSettleParams())
	}
	if settleErr != nil {
		if needsRecovery(settleErr, settleUnknown, false) {
			return abortErr("turn.settle", settleErr, preserveFailed)
		}
		forbidWSMarker()
		fErr, fUnknown := failTaskOnly("settle_rejected", "settle_rejected: "+settleErr.Error(), false)
		if fErr != nil && needsRecovery(fErr, fUnknown, true) {
			return abortErr("task.fail", errors.Join(fErr, markerErr), preserveFailed)
		}
		if preserveFailed || markerErr != nil {
			return abortRecovery("preserve_failed", "turn.settle", errors.Join(settleErr, markerErr))
		}
		haltHeartbeat()
		return true, fmt.Errorf("settle_rejected: %w (task.fail=%v)", settleErr, fErr)
	}

	interruptReviewIfCanceled()
	buildTerm := func() (string, M) {
		m, p := "task.fail", M{"id": task.ID, "fencing_token": tok}
		r.addActorField(p, "owner")
		if out.Status == "completed" {
			m, p["effect_id"], p["result"] = "task.complete", effectID(turnID, "task.complete"), resObj
			if !r.isReviewer() && ev.Candidate != nil {
				p["candidate"] = ev.Candidate
			}
		} else if out.Status == "handover" {
			m, p["handover"], p["reason"] = "task.requeue", true, "context_handover"
		} else {
			autoReq := out.FailureClass == "retryable"
			if hasAutoReq {
				autoReq = autoReqVal
			}
			p["effect_id"], p["failure_class"], p["auto_requeue"] = effectID(turnID, "task.fail"), out.FailureClass, autoReq
			p["error"], p["reason"] = out.Reason, cmp.Or(out.FailureClass, out.Reason)
			if out.RetryAfterS > 0 {
				p["delay_ms"], p["not_before_ms"] = int64(out.RetryAfterS)*1000, time.Now().UnixMilli()+int64(out.RetryAfterS)*1000
			}
		}
		return m, p
	}
	method, tp := buildTerm()

	terminalInFlight.Store(true)
	var termErr error
	var termUnknown bool
	if r.isReviewer() && method == "task.complete" {
		if err, unk, unsent := r.callReconciledSplit(opCtx, leaseCtx, isLeaseValid, method, tp, nil); unsent {
			terminalInFlight.Store(false)
			markReviewInterrupted()
			method, tp = buildTerm()
			terminalInFlight.Store(true)
			termErr, termUnknown = callClean(method, tp)
		} else {
			termErr, termUnknown = err, unk
		}
	} else {
		termErr, termUnknown = callClean(method, tp)
	}
	if termErr != nil {
		terminalInFlight.Store(false)
		if needsRecovery(termErr, termUnknown, true) {
			if hbSawRelease.Load() || isLeaseErr(termErr) {
				leaseLost.Store(true)
			}
			return abortRecovery(resolveUnknownClass(preserveFailed, leaseLost.Load() || isLeaseErr(termErr)), method, termErr)
		}
		forbidWSMarker()
		var fErr error
		if method == "task.complete" {
			var fUnknown bool
			if fErr, fUnknown = failTaskOnly("fatal", "task_complete_rejected: "+termErr.Error(), false); fErr != nil && needsRecovery(fErr, fUnknown, true) {
				return abortErr("task.fail", errors.Join(fErr, markerErr), preserveFailed)
			}
		}
		if preserveFailed || markerErr != nil {
			return abortRecovery("preserve_failed", method, errors.Join(termErr, markerErr))
		}
		haltHeartbeat()
		return true, fmt.Errorf("%s rejected: %w (task.fail=%v)", method, termErr, fErr)
	}
	terminalConfirmed.Store(true)
	haltHeartbeat()

	if preserveFailed {
		return abortRecovery("preserve_failed", "preserve", errors.Join(errors.New(out.Reason), markerErr))
	}
	if setupRetained {
		return abortRecovery(cmp.Or(out.FailureClass, "preserve_failed"), "worktree_setup", errors.Join(wsErr, markerErr))
	}
	if markerErr != nil {
		return abortRecovery("preserve_failed", "forbid_cleanup", markerErr)
	}
	if ws != nil && ws.Isolated && wsErr == nil && !leaseLost.Load() && (!adapterRan || ev.PreserveConfirmed) {
		if aErr := ws.AllowCleanup(); aErr != nil {
			return abortRecovery("preserve_failed", "allow_cleanup", aErr)
		}
		cleanupWS()
	}
	if r.Cfg.Board {
		_ = r.boardPostOutcome(task.ID, turnID, out, ev, reviewVerdict, reviewCtx.ArtifactRefs)
	}
	if r.Cfg.Once && out.Status != "completed" && out.Status != "handover" {
		return true, fmt.Errorf("task %s failed (%s): %s", task.ID, out.FailureClass, out.Reason)
	}
	return true, nil
}
