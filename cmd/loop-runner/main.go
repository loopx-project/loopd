package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Config struct {
	Socket, GoalID, Owner, Adapter, CmdTemplate, Repo, Workdir string
	Channel, Role, NotifyOnDone                                string
	RoleFilter, TagFilter                                      string
	PreserveBranchPrefix, ArtifactDir                          string
	Mode, GateID                                               string
	NoWorktree, Once, DryRun, Board, AllowSharedWorkdir        bool
	LeaseTTLMs, WatchTimeoutMs                                 int64
	ReserveUnits, MaxTasks, MaxHops, Workers                   int
	KillGrace, TaskTimeout                                     time.Duration
}
type Runner struct {
	Cfg    Config
	Client *Client
	Log    *log.Logger
}
type idSt struct {
	ID, Status   string
	FencingToken int64 `json:"fencing_token"`
}
type rpcResp struct {
	Goal, Lease, Turn idSt
	Task              *Task `json:"task"`
	Tasks             []Task
	Events            []M            `json:"events"`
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
	for {
		cur := p.slots.Load()
		if cur >= p.limit {
			return false
		}
		if p.slots.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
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
	flag.StringVar(&cfg.Socket, "socket", "", "loopd UDS socket path")
	flag.StringVar(&cfg.GoalID, "goal", "", "goal ID (required)")
	flag.StringVar(&cfg.Owner, "owner", fmt.Sprintf("%s-%d", host, os.Getpid()), "lease owner / agent ID")
	flag.StringVar(&cfg.Adapter, "adapter", "codex", "adapter: codex|claude|cmd")
	flag.StringVar(&cfg.CmdTemplate, "cmd-template", "", "shell command for --adapter cmd")
	flag.StringVar(&cfg.Repo, "repo", "", "git repo for detached worktree isolation")
	flag.StringVar(&cfg.Workdir, "workdir", "", "working directory")
	flag.BoolVar(&cfg.NoWorktree, "no-worktree", false, "disable worktree isolation")
	flag.BoolVar(&cfg.AllowSharedWorkdir, "allow-shared-workdir", false, "explicitly allow --workers > 1 without worktree isolation")
	flag.Int64Var(&cfg.LeaseTTLMs, "lease-ttl-ms", 60000, "lease TTL ms")
	flag.DurationVar(&cfg.TaskTimeout, "task-timeout", 0, "per-task execution timeout (0 = unlimited)")
	flag.IntVar(&cfg.ReserveUnits, "reserve-units", 0, "budget units per turn (0 = skip)")
	flag.Int64Var(&cfg.WatchTimeoutMs, "watch-timeout-ms", 25000, "turn.watch timeout ms")
	flag.BoolVar(&cfg.Once, "once", false, "run at most 1 ready task then exit")
	flag.IntVar(&cfg.MaxTasks, "max-tasks", 0, "max tasks to run (0 = unlimited)")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "print ready task without mutating loopd")
	flag.BoolVar(&cfg.Board, "board", false, "enable opt-in board perception, registration, and posting")
	flag.StringVar(&cfg.Channel, "channel", "main", "board channel name")
	flag.StringVar(&cfg.Role, "role", "", "board member role (default: worker in builder mode, reviewer in reviewer mode)")
	flag.StringVar(&cfg.NotifyOnDone, "notify-on-done", "", "comma-separated board mention targets on task settle")
	flag.IntVar(&cfg.MaxHops, "max-hops", 3, "max consecutive no-progress board-triggered rounds before escalating")
	flag.IntVar(&cfg.Workers, "workers", 1, "number of concurrent worker goroutines (>= 1)")
	flag.StringVar(&cfg.RoleFilter, "role-filter", "", "filter tasks by role in task.list and task.claim")
	flag.StringVar(&cfg.TagFilter, "tag-filter", "", "filter tasks by tag in task.list")
	flag.StringVar(&cfg.PreserveBranchPrefix, "preserve-branch-prefix", "loopd-work/", "local branch prefix for preserving worktree changes (empty disables)")
	flag.StringVar(&cfg.ArtifactDir, "artifact-dir", ".loopd/artifacts", "directory for immutable evidence bundles")
	flag.StringVar(&cfg.Mode, "mode", "builder", "execution mode: builder|reviewer")
	flag.StringVar(&cfg.GateID, "gate-id", "", "default verifier gate ID for reviewer mode")
	flag.Parse()
	sock, err := ResolveSocket(cfg.Socket)
	if cfg.GoalID == "" || err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", map[bool]any{true: "--goal is required", false: err}[cfg.GoalID == ""])
		os.Exit(2)
	}
	if cfg.Workers < 1 {
		fmt.Fprintf(os.Stderr, "error: --workers must be >= 1 (got %d)\n", cfg.Workers)
		os.Exit(2)
	}
	if err := validateConfig(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	r := &Runner{Cfg: cfg, Client: &Client{Socket: sock}, Log: log.New(os.Stderr, "[loop-runner] ", log.LstdFlags)}
	if err := r.Run(ctx); err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func validateConfig(cfg Config) error {
	if cfg.Workers < 0 {
		return fmt.Errorf("--workers must be >= 1 (got %d)", cfg.Workers)
	}
	if cfg.TaskTimeout < 0 {
		return fmt.Errorf("--task-timeout must be >= 0 (got %s)", cfg.TaskTimeout)
	}
	mode := cmp.Or(strings.TrimSpace(cfg.Mode), "builder")
	if mode != "builder" && mode != "reviewer" {
		return fmt.Errorf("--mode must be builder or reviewer (got %q)", mode)
	}
	workers := cmp.Or(cfg.Workers, 1)
	isolated := strings.TrimSpace(cfg.Repo) != "" && !cfg.NoWorktree
	if !cfg.DryRun && workers > 1 && !isolated && !cfg.AllowSharedWorkdir {
		return fmt.Errorf("--workers=%d without worktree isolation (--repo empty or --no-worktree) requires explicit --allow-shared-workdir", workers)
	}
	return nil
}

func (r *Runner) isReviewer() bool {
	return strings.TrimSpace(r.Cfg.Mode) == "reviewer"
}

func (r *Runner) rpc(ctx context.Context, timeout time.Duration, method string, params M) (rpcResp, error) {
	var out rpcResp
	return out, r.Client.Call(ctx, timeout, method, params, &out)
}

func isRPCError(err error) bool {
	var re *RPCError
	return errors.As(err, &re)
}

func skipCode(err error, codes string) error {
	if err != nil && (errors.Is(err, context.Canceled) || strings.Contains(codes, "|"+rpcCode(err)+"|")) {
		return nil
	}
	return err
}

func (r *Runner) Run(ctx context.Context) error {
	if err := validateConfig(r.Cfg); err != nil {
		return err
	}
	mode := cmp.Or(strings.TrimSpace(r.Cfg.Mode), "builder")
	workers := cmp.Or(r.Cfg.Workers, 1)
	if r.Cfg.DryRun {
		workers = 1
	}
	if !r.Cfg.DryRun && strings.TrimSpace(r.Cfg.Repo) != "" && !r.Cfg.NoWorktree {
		if _, err := SweepOrphanWorktrees(ctx, r.Cfg.Repo, "", r.Log); err != nil && r.Log != nil {
			r.Log.Printf("orphan worktree sweep warning: %v", err)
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
	var firstErr error
	recordErr := func(err error) {
		if err == nil || errors.Is(err, context.Canceled) || poolCtx.Err() != nil || ctx.Err() != nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancelPool()
		}
		errMu.Unlock()
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wCfg := r.Cfg
		wCfg.Mode = mode
		if workers > 1 {
			wCfg.Owner = fmt.Sprintf("%s-w%d", r.Cfg.Owner, i+1)
		}
		if strings.TrimSpace(wCfg.Role) == "" {
			if mode == "reviewer" {
				wCfg.Role = "reviewer"
			} else {
				wCfg.Role = "worker"
			}
		}
		wr := &Runner{Cfg: wCfg, Client: r.Client, Log: r.Log}
		wg.Add(1)
		go func(idx int, worker *Runner) {
			defer wg.Done()
			recordErr(worker.runWorker(poolCtx, idx, workers, ps))
		}(i, wr)
	}
	wg.Wait()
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
		if r.Cfg.Board && r.boardCheckHops(acted, bs) {
			return nil
		}
		if r.Cfg.Once {
			return nil
		}
		if ps.limit > 0 && (ps.slots.Load() >= ps.limit || ps.completed.Load() >= ps.limit) {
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
	leaseStart := time.Now()
	lr, err := r.rpc(ctx, 0, "lease.acquire", M{"resource_key": resKey, "owner": r.Cfg.Owner, "ttl_ms": ttl.Milliseconds()})
	if err != nil {
		return false, skipCode(err, "|CONFLICT|")
	}
	tok := lr.Lease.FencingToken
	turnID := "turn_" + strings.ToLower(rand.Text()[:16])
	resEff := "res-" + turnID
	leaseRef := M{"resource_key": resKey, "owner": r.Cfg.Owner, "fencing_token": tok}

	// Start lease heartbeat immediately upon acquire using absolute monotonic lastRenew + TTL/2 schedule,
	// and keep it running until all ownership-requiring RPCs complete.
	leaseCtx, cancelLease := context.WithCancel(context.Background())
	hbCtx, stopHB := context.WithCancel(context.Background())
	var leaseLost atomic.Bool
	var lastRenewNs atomic.Int64 // monotonic nanoseconds elapsed since leaseStart
	lastRenewElapsed := func() time.Duration {
		return time.Since(leaseStart) - time.Duration(lastRenewNs.Load())
	}
	isLeaseValid := func() bool {
		return !leaseLost.Load() && leaseCtx.Err() == nil && lastRenewElapsed() < ttl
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
		nextTarget := interval
		for {
			wait := nextTarget - time.Since(leaseStart)
			if wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-hbCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			} else if hbCtx.Err() != nil {
				return
			}
			rem := ttl - lastRenewElapsed()
			if rem > 0 {
				attemptAt := time.Since(leaseStart)
				if err := r.Client.Call(hbCtx, rem, "lease.renew", M{
					"resource_key":  resKey,
					"owner":         r.Cfg.Owner,
					"fencing_token": tok,
					"ttl_ms":        ttl.Milliseconds(),
				}, nil); err == nil {
					lastRenewNs.Store(int64(attemptAt))
					nextTarget = attemptAt + interval
					continue
				} else if hbCtx.Err() != nil {
					return
				} else if !strings.Contains("|LEASE_EXPIRED|CONFLICT|NOT_FOUND|", "|"+rpcCode(err)+"|") {
					remNow := ttl - lastRenewElapsed()
					if remNow > 0 {
						retryWait := min(max(ttl/4, 10*time.Millisecond), max(remNow/2, time.Millisecond))
						nextTarget = time.Since(leaseStart) + retryWait
						continue
					}
				}
			}
			leaseLost.Store(true)
			cancelLease()
			return
		}
	}()

	call := func(cctx context.Context, m string, p M) error {
		return r.Client.Call(cctx, 10*time.Second, m, p, nil)
	}
	releaseLeaseIfHeld := func() {
		if isLeaseValid() {
			haltHeartbeat()
			_ = call(context.Background(), "lease.release", leaseRef)
		}
	}
	abort := func(reason string, relBudget bool) {
		if !isLeaseValid() {
			return
		}
		if relBudget {
			_ = call(leaseCtx, "budget.release", M{"effect_id": resEff, "reason": reason})
		}
		_ = call(leaseCtx, "task.requeue", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok, "reason": reason})
		releaseLeaseIfHeld()
	}

	opCtx, cancelOp := context.WithCancel(ctx)
	stopOpLink := context.AfterFunc(leaseCtx, cancelOp)
	defer func() {
		stopOpLink()
		cancelOp()
	}()

	claimParams := M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok}
	if role := strings.TrimSpace(r.Cfg.RoleFilter); role != "" {
		claimParams["role"] = role
	}
	cr, err := r.rpc(opCtx, 0, "task.claim", claimParams)
	if err != nil {
		if isRPCError(err) && isLeaseValid() {
			releaseLeaseIfHeld()
		}
		return false, skipCode(err, "|CONFLICT|LEASE_EXPIRED|")
	}
	attempt := task.AttemptCount
	if cr.Task != nil && cr.Task.AttemptCount > 0 {
		attempt = cr.Task.AttemptCount
	}
	if attempt <= 0 {
		attempt = 1
	}

	budgetReserved := false
	if r.Cfg.ReserveUnits > 0 {
		admitParams := M{"goal_id": r.Cfg.GoalID, "units": r.Cfg.ReserveUnits, "reserve": true, "effect_id": resEff, "turn_id": turnID}
		ar, aErr := r.rpc(opCtx, 0, "budget.admit", admitParams)
		if aErr != nil && !isRPCError(aErr) && isLeaseValid() && ctx.Err() == nil {
			// Transport/unknown error: reconcile via idempotent replay with exact same effect_id.
			ar, aErr = r.rpc(opCtx, 0, "budget.admit", admitParams)
		}
		if aErr != nil {
			if isRPCError(aErr) {
				abort("budget_exceeded", false)
				return false, skipCode(aErr, "|BUDGET_EXCEEDED|")
			}
			// Outcome unknown: if interrupted, reconcile via budget.release(effect_id) before releasing lease.
			if isLeaseValid() {
				relErr := call(leaseCtx, "budget.release", M{"effect_id": resEff, "reason": "admit_unknown_abort"})
				if relErr == nil || rpcCode(relErr) == "NOT_FOUND" {
					_ = call(leaseCtx, "task.requeue", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok, "reason": "budget_admit_unknown"})
					releaseLeaseIfHeld()
				}
			}
			return false, skipCode(aErr, "|BUDGET_EXCEEDED|")
		}
		if ar.Admitted != nil && !*ar.Admitted {
			abort("budget_exceeded", false)
			return false, nil
		}
		budgetReserved = true
	}

	beginParams := M{"id": turnID, "goal_id": r.Cfg.GoalID, "task_id": task.ID, "agent_id": r.Cfg.Owner}
	br, err := r.rpc(opCtx, 0, "turn.begin", beginParams)
	if err != nil {
		if isRPCError(err) {
			abort("turn_begin_failed", budgetReserved)
			return false, err
		}
		// Transport/unknown error on turn.begin: reconcile using the same turnID before deciding to abort or continue.
		reconciled := false
		if isLeaseValid() {
			br2, err2 := r.rpc(leaseCtx, 0, "turn.begin", beginParams)
			if err2 == nil {
				br, err, reconciled = br2, nil, true
			} else if rpcCode(err2) == "CONFLICT" {
				// Confirm turn.began exists (and is not already settled) in ledger for this turnID.
				if lr2, lErr := r.rpc(leaseCtx, 0, "turn.ledger", M{"goal_id": r.Cfg.GoalID, "turn_id": turnID, "limit": 10}); lErr == nil {
					hasBegan, hasSettled := false, false
					for _, evRow := range lr2.Events {
						switch fmt.Sprint(evRow["kind"]) {
						case "turn.began":
							hasBegan = true
						case "turn.settled":
							hasSettled = true
						}
					}
					if hasBegan && !hasSettled {
						reconciled, err = true, nil
					}
				}
			}
		}
		if !reconciled {
			// Still unknown whether turn exists; do not blindly release/requeue.
			return false, err
		}
		if ctx.Err() != nil {
			// Turn exists and runner was canceled: settle turn canceled (releasing reservation) cleanly.
			if isLeaseValid() {
				_ = call(leaseCtx, "turn.settle", M{"turn_id": turnID, "effect_id": "cancel-" + turnID, "status": "canceled", "progress": false, "fencing_token": tok, "result": M{"reason": "runner_canceled_after_begin"}})
				_ = call(leaseCtx, "task.requeue", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok, "reason": "runner_canceled"})
				releaseLeaseIfHeld()
			}
			return false, nil
		}
	}
	turnID = cmp.Or(br.Turn.ID, turnID)

	snap, boardHeader := BoardSnapshot{}, ""
	if r.Cfg.Board && r.Client.Call(opCtx, 0, "board.snapshot", M{"goal_id": r.Cfg.GoalID, "agent_id": r.Cfg.Owner, "channel": cmp.Or(r.Cfg.Channel, "main"), "message_limit": 20, "max_bytes": 16384}, &snap) == nil {
		boardHeader, bs.unread = FormatStatePanel(snap), len(snap.UnreadMessages) > 0
	}
	var reviewCtx ReviewContext
	if r.isReviewer() {
		reviewCtx = extractReviewContext(task, r.Cfg.GateID, snap, r.Cfg.Repo)
	}

	out := Outcome{Status: "failed", FailureClass: "fatal", ExitCode: -1}
	var execArgv []string
	var execPrompt string
	startRef := ""
	requireTargetRef := false
	if r.isReviewer() {
		startRef = cmp.Or(reviewCtx.SubjectSHA, reviewCtx.Branch)
		requireTargetRef = startRef != ""
	}
	ws, wsErr := prepareWorkSession(opCtx, repoMu, WorkSessionOpts{
		Repo:             r.Cfg.Repo,
		Workdir:          r.Cfg.Workdir,
		NoWorktree:       r.Cfg.NoWorktree,
		StartRef:         startRef,
		ExpectedSHA:      reviewCtx.SubjectSHA,
		RequireTargetRef: requireTargetRef,
		GoalID:           r.Cfg.GoalID,
		TaskID:           task.ID,
		TurnID:           turnID,
		Owner:            r.Cfg.Owner,
	})
	if ws != nil {
		defer func() {
			if cErr := ws.Cleanup(); cErr != nil && r.Log != nil {
				r.Log.Printf("worktree cleanup warning (%s): %v", ws.Dir, cErr)
			}
		}()
	}
	if ws != nil && ws.VerifiedSHA != "" {
		reviewCtx.SubjectSHA = ws.VerifiedSHA
	}

	adapterRan := false
	if wsErr != nil {
		if isTargetRefError(wsErr) {
			out.FailureClass = "retryable"
			out.Reason = "review_target_ref_unavailable: " + wsErr.Error()
		} else {
			out.Reason = wsErr.Error()
		}
	} else if r.isReviewer() && len(reviewCtx.ArtifactRefs) > 0 {
		if artErr := VerifyReviewArtifacts(reviewCtx, r.Cfg.ArtifactDir); artErr != nil {
			out.Status, out.FailureClass, out.Reason = "failed", "fatal", "artifact_verification_failed: "+artErr.Error()
			ws.AllowCleanup()
		} else {
			adapterRan = true
		}
	} else {
		adapterRan = true
	}

	if adapterRan {
		// Pre-run HEAD assertion for reviewer target SHA.
		if r.isReviewer() && reviewCtx.SubjectSHA != "" {
			actualHEAD, headStderr, headErr := gitRunStdout(opCtx, ws.Dir, "rev-parse", "HEAD")
			if headErr != nil || actualHEAD != reviewCtx.SubjectSHA {
				adapterRan = false
				out.Status, out.FailureClass, out.Reason = "failed", "retryable", fmt.Sprintf("review_head_mismatch: got %q want %s (%v %s)", actualHEAD, reviewCtx.SubjectSHA, headErr, headStderr)
				ws.AllowCleanup()
			}
		}
	}

	if adapterRan {
		if argv, prompt, err := BuildAdapterCmd(r.Cfg.Adapter, ws.Dir, r.Cfg.CmdTemplate, task); err != nil {
			out.Reason = err.Error()
			adapterRan = false
			ws.AllowCleanup()
		} else {
			env := append(os.Environ(),
				"LOOP_GOAL_ID="+r.Cfg.GoalID,
				"LOOP_TASK_ID="+task.ID,
				"LOOP_TASK_TITLE="+task.Title,
				"LOOP_MODE="+cmp.Or(r.Cfg.Mode, "builder"),
			)
			if r.isReviewer() {
				env = append(env,
					"LOOP_REVIEW_GATE_ID="+reviewCtx.GateID,
					"LOOP_REVIEW_SUBJECT_SHA="+reviewCtx.SubjectSHA,
					"LOOP_REVIEW_BRANCH="+reviewCtx.Branch,
					"LOOP_REVIEW_ARTIFACTS="+strings.Join(reviewCtx.ArtifactRefs, ","),
				)
				prompt = FormatReviewFrame(reviewCtx) + "\n" + prompt
			}
			if r.Cfg.Board {
				env = append(env, "LOOP_AGENT_ID="+r.Cfg.Owner, "LOOP_BOARD_CHANNEL="+cmp.Or(r.Cfg.Channel, "main"))
				if boardHeader != "" {
					prompt = boardHeader + "\n" + prompt
					r.boardAdvance(opCtx, snap.UnreadMessages, bs)
				}
			}
			execArgv, execPrompt = argv, prompt
			runCtx := opCtx
			var cancelTaskTimeout context.CancelFunc
			if r.Cfg.TaskTimeout > 0 {
				runCtx, cancelTaskTimeout = context.WithTimeout(opCtx, r.Cfg.TaskTimeout)
			}
			procRes := RunProcess(runCtx, argv, ProcOpts{
				Dir:           ws.Dir,
				Stdin:         prompt,
				Env:           env,
				KillGrace:     r.Cfg.KillGrace,
				FastKillCheck: func() bool { return leaseLost.Load() },
			})
			if cancelTaskTimeout != nil {
				cancelTaskTimeout()
			}
			out = ClassifyOutcome(procRes)
		}
	}

	// If adapter never ran (setup/pre-check failure), release untouched worktree cleanly before bundling.
	preserveWS := ws
	if !adapterRan && ws != nil && ws.Isolated {
		ws.AllowCleanup()
		if cErr := ws.Cleanup(); cErr != nil && r.Log != nil {
			r.Log.Printf("worktree cleanup warning (%s): %v", ws.Dir, cErr)
		}
		preserveWS = nil
	}

	// Preserve worktree and build evidence bundle while heartbeat is STILL active, propagating leaseCtx.
	createBranch := r.Cfg.PreserveBranchPrefix != "" && !r.isReviewer()
	ev, preserveErr := preserveWorktreeAndBundle(leaseCtx, preserveWS, repoMu, PreserveOpts{
		PreservePrefix: r.Cfg.PreserveBranchPrefix,
		ArtifactDir:    r.Cfg.ArtifactDir,
		TaskID:         task.ID,
		TurnID:         turnID,
		Attempt:        attempt,
		CreateBranch:   createBranch,
		IsLeaseValid:   isLeaseValid,
	}, out)

	// Pre-submit reviewer HEAD check while worktree still exists (or via verified base/subject SHA).
	var reviewerPostHEAD string
	if r.isReviewer() && ws != nil && reviewCtx.SubjectSHA != "" && out.Status == "completed" {
		if h, _, err := gitRunStdout(leaseCtx, ws.Dir, "rev-parse", "HEAD"); err == nil {
			reviewerPostHEAD = h
		}
	}

	// P0-01: ONLY allow deleting isolated worktree if preservation is explicitly confirmed (or setup failed cleanly).
	if preserveWS != nil && preserveWS.Isolated {
		if preserveErr == nil && ev.PreserveConfirmed {
			preserveWS.AllowCleanup()
			if cErr := preserveWS.Cleanup(); cErr != nil && r.Log != nil {
				r.Log.Printf("worktree cleanup warning (%s): %v", preserveWS.Dir, cErr)
			}
		} else if errors.Is(preserveErr, ErrLeaseLostDuringPreserve) && ev.PreserveConfirmed {
			// Lease lost, but worktree had zero changes or was confirmed saved to isolated recovery ref.
			preserveWS.AllowCleanup()
			if cErr := preserveWS.Cleanup(); cErr != nil && r.Log != nil {
				r.Log.Printf("worktree cleanup warning (%s): %v", preserveWS.Dir, cErr)
			}
		} else {
			preserveWS.MarkKeepForRecovery()
			if ev.RecoverablePath == "" {
				ev.RecoverablePath = preserveWS.Dir
			}
		}
	}

	resObj := M{
		"adapter":   r.Cfg.Adapter,
		"exit_code": out.ExitCode,
		"stdout":    out.Output,
		"stderr":    out.Stderr,
		"reason":    out.Reason,
		"truncated": out.Truncated,
	}
	if ev.BaseSHA != "" {
		resObj["base_sha"] = ev.BaseSHA
	}
	if ev.SubjectSHA != "" {
		resObj["subject_sha"] = ev.SubjectSHA
	}
	if ev.Branch != "" {
		resObj["branch"] = ev.Branch
	}
	if ev.RecoveryRef != "" {
		resObj["recovery_ref"] = ev.RecoveryRef
	}
	if ev.RecoverablePath != "" {
		resObj["recoverable_worktree"] = ev.RecoverablePath
	}
	if len(ev.FilesChanged) > 0 {
		resObj["files_changed"] = ev.FilesChanged
	}
	if ev.FilesChangedTotal > len(ev.FilesChanged) {
		resObj["files_changed_total"] = ev.FilesChangedTotal
	}
	if ev.BundleDir != "" {
		resObj["bundle_dir"] = ev.BundleDir
	}
	if len(ev.ArtifactRefs) > 0 {
		resObj["artifact_refs"] = ev.ArtifactRefs
	}
	if ev.PreserveErr != "" {
		resObj["preserve_err"] = ev.PreserveErr
	}

	late := func(e string) error {
		haltHeartbeat()
		return call(context.Background(), "turn.settle", M{"turn_id": turnID, "effect_id": e, "status": "outcome_unknown", "failure_class": "outcome_unknown", "progress": false, "late_outcome": true, "result": resObj})
	}
	if !isLeaseValid() || errors.Is(preserveErr, ErrLeaseLostDuringPreserve) {
		return true, late("settle-" + turnID)
	}

	// P0-01: If worktree/evidence preservation failed or is unconfirmed, FORBID task.complete!
	if preserveErr != nil || (preserveWS != nil && preserveWS.Isolated && !ev.PreserveConfirmed) {
		pReason := "worktree_preserve_failed"
		if preserveErr != nil {
			pReason += ": " + preserveErr.Error()
		}
		if out.Status == "completed" || out.Status == "handover" || out.Reason == "" {
			out.Status, out.FailureClass, out.Reason = "failed", "fatal", pReason
		} else {
			out.Reason = out.Reason + "; " + pReason
		}
		resObj["reason"] = out.Reason
		if ev.PreserveErr == "" && preserveErr != nil {
			resObj["preserve_err"] = preserveErr.Error()
		}
	}

	if ctx.Err() != nil && out.Status != "completed" {
		out.Status, out.FailureClass, out.Reason = "outcome_unknown", "outcome_unknown", "runner_interrupted"
		resObj["reason"] = out.Reason
	}

	var reviewVerdict *ReviewVerdict
	if r.isReviewer() && ctx.Err() == nil && out.Status == "completed" {
		v := ParseReviewVerdict(out)
		resObj["review_verdict"] = M{
			"passed":    v.Passed,
			"summary":   v.Summary,
			"issues":    v.Issues,
			"from_json": v.FromJSON,
			"valid":     v.Valid,
		}
		if !v.Valid {
			// P1-05: Formal reviewer mode refuses exit-0 without valid explicit JSON verdict.
			resObj["review_parse_error"] = v.ParseErr
			out.Status, out.FailureClass, out.Reason = "failed", "fatal", "invalid_review_verdict: "+v.ParseErr
			resObj["reason"] = out.Reason
		} else if reviewCtx.SubjectSHA != "" && (ws == nil || ws.VerifiedSHA != reviewCtx.SubjectSHA || (reviewerPostHEAD != "" && reviewerPostHEAD != reviewCtx.SubjectSHA)) {
			// P1-03: Pre-submit HEAD verification failed.
			out.Status, out.FailureClass, out.Reason = "failed", "retryable", fmt.Sprintf("review_head_verification_failed: target=%s post_head=%s", reviewCtx.SubjectSHA, reviewerPostHEAD)
			resObj["reason"] = out.Reason
		} else {
			reviewVerdict = &v
			if reviewCtx.GateID != "" {
				if !isLeaseValid() {
					return true, late("settle-" + turnID)
				}
				vp := M{
					"gate_id": reviewCtx.GateID,
					"goal_id": r.Cfg.GoalID,
					"turn_id": turnID,
					"passed":  v.Passed,
					"actor":   r.Cfg.Owner,
					"evidence": M{
						"summary":   v.Summary,
						"issues":    v.Issues,
						"task_id":   task.ID,
						"branch":    reviewCtx.Branch,
						"from_json": v.FromJSON,
					},
				}
				if reviewCtx.SubjectSHA != "" {
					vp["subject_sha"] = reviewCtx.SubjectSHA
				}
				// P1-04: Never fall back to reviewer's own ev.ArtifactRefs; attach ONLY verified target artifact_refs.
				if len(reviewCtx.ArtifactRefs) > 0 {
					vp["artifact_refs"] = reviewCtx.ArtifactRefs
				}
				if vErr := call(leaseCtx, "verify.record_result", vp); vErr != nil {
					if !isLeaseValid() {
						return true, late("settle-" + turnID)
					}
					resObj["verify_error"] = vErr.Error()
					out.Status, out.FailureClass, out.Reason = "failed", "fatal", "verify_record_failed: "+vErr.Error()
					resObj["reason"] = out.Reason
				} else {
					resObj["verify_recorded"] = true
				}
			}
		}
	}

	if !isLeaseValid() {
		return true, late("settle-" + turnID)
	}

	probe := buildProgressProbe(r.Cfg.Adapter, execArgv, execPrompt, out, ev)
	var evResp rpcResp
	_ = r.Client.Call(leaseCtx, 10*time.Second, "turn.record_event", M{
		"goal_id":        r.Cfg.GoalID,
		"turn_id":        turnID,
		"kind":           "progress_probe",
		"payload":        probe,
		"progress_probe": probe,
	}, &evResp)
	runawayTriggered := evResp.RunawaySignal != nil && evResp.RunawaySignal.Triggered

	if !isLeaseValid() {
		return true, late("settle-" + turnID)
	}

	if out.Status == "completed" && budgetReserved {
		spendParams := M{"effect_id": "spend-" + turnID, "goal_id": r.Cfg.GoalID, "units": r.Cfg.ReserveUnits, "turn_id": turnID, "reservation_effect_id": resEff}
		spendErr := call(leaseCtx, "budget.spend", spendParams)
		if spendErr != nil && !isRPCError(spendErr) && isLeaseValid() {
			// Transport/unknown error: idempotent replay with exact same effect_id.
			spendErr = call(leaseCtx, "budget.spend", spendParams)
		}
		if spendErr != nil {
			if !isLeaseValid() {
				return true, late("settle-" + turnID)
			}
			resObj["budget_spend_error"] = spendErr.Error()
			if isRPCError(spendErr) {
				out.Status, out.FailureClass, out.Reason = "failed", "fatal", "budget_spend_failed: "+spendErr.Error()
				resObj["reason"] = out.Reason
			} else {
				// Spend outcome unknown: settle turn outcome_unknown if possible, never call task.complete or blind lease.release.
				_ = call(leaseCtx, "turn.settle", M{"turn_id": turnID, "effect_id": "settle-" + turnID, "status": "outcome_unknown", "failure_class": "outcome_unknown", "progress": false, "fencing_token": tok, "result": resObj})
				return true, spendErr
			}
		}
	}

	if !isLeaseValid() {
		return true, late("settle-" + turnID)
	}

	bs.prog = (out.Status == "completed" || out.Status == "handover") && !runawayTriggered
	sp := M{"turn_id": turnID, "effect_id": "settle-" + turnID, "status": out.Status, "progress": bs.prog, "fencing_token": tok, "result": resObj}
	if out.FailureClass != "" {
		sp["failure_class"] = out.FailureClass
	}
	settleErr := call(leaseCtx, "turn.settle", sp)
	if settleErr != nil && !isRPCError(settleErr) && isLeaseValid() {
		// Transport/unknown error: idempotent replay with exact same effect_id.
		settleErr = call(leaseCtx, "turn.settle", sp)
	}
	if strings.Contains("|CONFLICT|LEASE_EXPIRED|", "|"+rpcCode(settleErr)+"|") || !isLeaseValid() {
		return true, late("late-" + turnID)
	}
	if settleErr != nil {
		if isRPCError(settleErr) && isLeaseValid() {
			_ = call(leaseCtx, "task.fail", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok, "failure_class": "outcome_unknown", "auto_requeue": false, "error": "turn_settle_failed: " + settleErr.Error()})
			releaseLeaseIfHeld()
		}
		return true, settleErr
	}

	method, tp := "task.fail", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok}
	if out.Status == "completed" {
		method, tp["result"] = "task.complete", resObj
	} else if out.Status == "handover" {
		method, tp["handover"], tp["reason"] = "task.requeue", true, "context_handover"
	} else {
		tp["failure_class"], tp["auto_requeue"], tp["error"] = out.FailureClass, out.FailureClass == "retryable", out.Reason
		if out.RetryAfterS > 0 {
			tp["delay_ms"], tp["not_before_ms"] = int64(out.RetryAfterS)*1000, time.Now().UnixMilli()+int64(out.RetryAfterS)*1000
		}
	}
	termErr := call(leaseCtx, method, tp)
	if termErr != nil && !isRPCError(termErr) && isLeaseValid() {
		// Reconcile unknown task terminal RPC via task.get before deciding whether to retry or leave lease.
		if tg, gErr := r.rpc(leaseCtx, 0, "task.get", M{"id": task.ID}); gErr == nil && tg.Task != nil {
			if tg.Task.Status != "claimed" {
				termErr = nil
			} else if isLeaseValid() {
				termErr = call(leaseCtx, method, tp)
			}
		}
	}

	if termErr == nil || (isRPCError(termErr) && !strings.Contains("|LEASE_EXPIRED|CONFLICT|", "|"+rpcCode(termErr)+"|")) {
		releaseLeaseIfHeld()
	} else {
		haltHeartbeat()
	}
	if r.Cfg.Board && termErr == nil {
		_ = r.boardPostOutcome(task.ID, turnID, out, ev, reviewVerdict, reviewCtx.ArtifactRefs)
	}
	return true, termErr
}
