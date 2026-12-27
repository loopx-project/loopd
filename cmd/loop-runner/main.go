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
	NoWorktree, Once, DryRun, Board                            bool
	LeaseTTLMs, WatchTimeoutMs                                 int64
	ReserveUnits, MaxTasks, MaxHops, Workers                   int
	KillGrace                                                  time.Duration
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
	flag.Int64Var(&cfg.LeaseTTLMs, "lease-ttl-ms", 60000, "lease TTL ms")
	flag.IntVar(&cfg.ReserveUnits, "reserve-units", 0, "budget units per turn (0 = skip)")
	flag.Int64Var(&cfg.WatchTimeoutMs, "watch-timeout-ms", 25000, "turn.watch timeout ms")
	flag.BoolVar(&cfg.Once, "once", false, "run at most 1 ready task then exit")
	flag.IntVar(&cfg.MaxTasks, "max-tasks", 0, "max tasks to run (0 = unlimited)")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "print ready task without mutating loopd")
	flag.BoolVar(&cfg.Board, "board", false, "enable opt-in board perception, registration, and posting")
	flag.StringVar(&cfg.Channel, "channel", "main", "board channel name")
	flag.StringVar(&cfg.Role, "role", "worker", "board member role")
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
	if cfg.Mode != "builder" && cfg.Mode != "reviewer" {
		fmt.Fprintf(os.Stderr, "error: --mode must be builder or reviewer (got %q)\n", cfg.Mode)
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

func (r *Runner) isReviewer() bool {
	return strings.TrimSpace(r.Cfg.Mode) == "reviewer"
}

func (r *Runner) rpc(ctx context.Context, timeout time.Duration, method string, params M) (rpcResp, error) {
	var out rpcResp
	return out, r.Client.Call(ctx, timeout, method, params, &out)
}

func skipCode(err error, codes string) error {
	if err != nil && (errors.Is(err, context.Canceled) || strings.Contains(codes, "|"+rpcCode(err)+"|")) {
		return nil
	}
	return err
}

func (r *Runner) Run(ctx context.Context) error {
	if r.Cfg.Workers < 0 {
		return fmt.Errorf("--workers must be >= 1 (got %d)", r.Cfg.Workers)
	}
	mode := cmp.Or(strings.TrimSpace(r.Cfg.Mode), "builder")
	if mode != "builder" && mode != "reviewer" {
		return fmt.Errorf("--mode must be builder or reviewer (got %q)", mode)
	}
	workers := cmp.Or(r.Cfg.Workers, 1)
	if r.Cfg.DryRun {
		workers = 1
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
		if wCfg.Role == "" && mode == "reviewer" {
			wCfg.Role = "reviewer"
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
		if r.Cfg.Once && (acted || workers == 1 || len(tl.Tasks) == 0 || ps.slots.Load() >= ps.limit) {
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
	resKey, ttl, leaseStart := "task:"+task.ID, cmp.Or(time.Duration(r.Cfg.LeaseTTLMs)*time.Millisecond, 60*time.Second), time.Now()
	lr, err := r.rpc(ctx, 0, "lease.acquire", M{"resource_key": resKey, "owner": r.Cfg.Owner, "ttl_ms": ttl.Milliseconds()})
	if err != nil {
		return false, skipCode(err, "|CONFLICT|")
	}
	tok, turnID := lr.Lease.FencingToken, "turn_"+strings.ToLower(rand.Text()[:16])
	resEff, leaseRef := "res-"+turnID, M{"resource_key": resKey, "owner": r.Cfg.Owner, "fencing_token": tok}
	call := func(m string, p M) error { return r.Client.Call(context.Background(), 10*time.Second, m, p, nil) }
	abort := func(reason string, relBudget bool) {
		if relBudget {
			_ = call("budget.release", M{"effect_id": resEff, "reason": reason})
		}
		_ = call("task.requeue", M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok, "reason": reason})
		_ = call("lease.release", leaseRef)
	}
	claimParams := M{"id": task.ID, "owner": r.Cfg.Owner, "fencing_token": tok}
	if role := strings.TrimSpace(r.Cfg.RoleFilter); role != "" {
		claimParams["role"] = role
	}
	cr, err := r.rpc(ctx, 0, "task.claim", claimParams)
	if err != nil {
		_ = call("lease.release", leaseRef)
		return false, skipCode(err, "|CONFLICT|LEASE_EXPIRED|")
	}
	attempt := task.AttemptCount
	if cr.Task != nil && cr.Task.AttemptCount > 0 {
		attempt = cr.Task.AttemptCount
	}
	if attempt <= 0 {
		attempt = 1
	}
	if r.Cfg.ReserveUnits > 0 {
		if ar, err := r.rpc(ctx, 0, "budget.admit", M{"goal_id": r.Cfg.GoalID, "units": r.Cfg.ReserveUnits, "reserve": true, "effect_id": resEff, "turn_id": turnID}); err != nil || (ar.Admitted != nil && !*ar.Admitted) {
			abort("budget_exceeded", false)
			return false, skipCode(err, "|BUDGET_EXCEEDED|")
		}
	}
	br, err := r.rpc(ctx, 0, "turn.begin", M{"id": turnID, "goal_id": r.Cfg.GoalID, "task_id": task.ID, "agent_id": r.Cfg.Owner})
	if err != nil {
		abort("turn_begin_failed", r.Cfg.ReserveUnits > 0)
		return false, err
	}
	turnID = cmp.Or(br.Turn.ID, turnID)
	snap, boardHeader := BoardSnapshot{}, ""
	if r.Cfg.Board && r.Client.Call(ctx, 0, "board.snapshot", M{"goal_id": r.Cfg.GoalID, "agent_id": r.Cfg.Owner, "channel": cmp.Or(r.Cfg.Channel, "main"), "message_limit": 20, "max_bytes": 16384}, &snap) == nil {
		boardHeader, bs.unread = FormatStatePanel(snap), len(snap.UnreadMessages) > 0
	}
	var reviewCtx ReviewContext
	if r.isReviewer() {
		reviewCtx = extractReviewContext(task, r.Cfg.GateID, snap, r.Cfg.Repo)
	}
	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()
	hbCtx, stopHB := context.WithCancel(ctx)
	var leaseLost atomic.Bool
	lastRenew, hbDone := leaseStart, make(chan struct{})
	go func() {
		defer close(hbDone)
		for wait := max(ttl/2, 10*time.Millisecond); ; {
			select {
			case <-hbCtx.Done():
				return
			case <-time.After(max(min(ttl-time.Since(lastRenew), wait), 0)):
			}
			if rem, at := ttl-time.Since(lastRenew), time.Now(); rem > 0 {
				if err := r.Client.Call(hbCtx, rem, "lease.renew", M{"resource_key": resKey, "owner": r.Cfg.Owner, "fencing_token": tok, "ttl_ms": ttl.Milliseconds()}, nil); err == nil {
					lastRenew, wait = at, max(ttl/2, 10*time.Millisecond)
					continue
				} else if hbCtx.Err() != nil {
					return
				} else if !strings.Contains("|LEASE_EXPIRED|CONFLICT|NOT_FOUND|", "|"+rpcCode(err)+"|") && time.Since(lastRenew) < ttl {
					wait = max(ttl/4, 10*time.Millisecond)
					continue
				}
			}
			leaseLost.Store(true)
			cancelExec()
			return
		}
	}()

	out := Outcome{Status: "failed", FailureClass: "fatal", ExitCode: -1}
	var execArgv []string
	var execPrompt string
	startRef := ""
	if r.isReviewer() {
		startRef = cmp.Or(reviewCtx.SubjectSHA, reviewCtx.Branch)
	}
	ws, wsErr := prepareWorkSession(execCtx, repoMu, r.Cfg.Repo, r.Cfg.Workdir, r.Cfg.NoWorktree, startRef)
	if ws != nil {
		defer ws.Cleanup()
	}
	if wsErr != nil {
		out.Reason = wsErr.Error()
	} else if argv, prompt, err := BuildAdapterCmd(r.Cfg.Adapter, ws.Dir, r.Cfg.CmdTemplate, task); err != nil {
		out.Reason = err.Error()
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
				r.boardAdvance(execCtx, snap.UnreadMessages, bs)
			}
		}
		execArgv, execPrompt = argv, prompt
		out = ClassifyOutcome(RunProcess(execCtx, argv, ProcOpts{Dir: ws.Dir, Stdin: prompt, Env: env, KillGrace: r.Cfg.KillGrace}))
	}
	stopHB()
	<-hbDone

	createBranch := r.Cfg.PreserveBranchPrefix != "" && !r.isReviewer()
	ev := preserveWorktreeAndBundle(ws, repoMu, r.Cfg.PreserveBranchPrefix, r.Cfg.ArtifactDir, task.ID, turnID, attempt, out, createBranch)
	if ws != nil {
		ws.Cleanup()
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
	if len(ev.FilesChanged) > 0 {
		resObj["files_changed"] = ev.FilesChanged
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
		return call("turn.settle", M{"turn_id": turnID, "effect_id": e, "status": "outcome_unknown", "failure_class": "outcome_unknown", "progress": false, "late_outcome": true, "result": resObj})
	}
	if leaseLost.Load() || time.Since(lastRenew) >= ttl {
		return true, late("settle-" + turnID)
	}
	if ctx.Err() != nil && out.Status != "completed" {
		out.Status, out.FailureClass, out.Reason = "outcome_unknown", "outcome_unknown", "runner_interrupted"
		resObj["reason"] = out.Reason
	}

	var reviewVerdict *ReviewVerdict
	if r.isReviewer() && ctx.Err() == nil {
		v := ParseReviewVerdict(out)
		reviewVerdict = &v
		resObj["review_verdict"] = M{
			"passed":    v.Passed,
			"summary":   v.Summary,
			"issues":    v.Issues,
			"from_json": v.FromJSON,
		}
		eligible := reviewCtx.GateID != "" && (v.FromJSON || (out.Status != "handover" &&
			out.Reason != "rate_limited" && out.Reason != "transient_host_error" && out.Reason != "fatal_host_error"))
		if eligible {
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
			if sha := cmp.Or(reviewCtx.SubjectSHA, ev.SubjectSHA); sha != "" {
				vp["subject_sha"] = sha
			}
			refs := reviewCtx.ArtifactRefs
			if len(refs) == 0 {
				refs = ev.ArtifactRefs
			}
			if len(refs) > 0 {
				vp["artifact_refs"] = refs
			}
			if vErr := call("verify.record_result", vp); vErr != nil {
				resObj["verify_error"] = vErr.Error()
				out.Status, out.FailureClass, out.Reason = "failed", "fatal", "verify_record_failed: "+vErr.Error()
				resObj["reason"] = out.Reason
			} else {
				resObj["verify_recorded"] = true
			}
		}
	}

	probe := buildProgressProbe(r.Cfg.Adapter, execArgv, execPrompt, out, ev)
	var evResp rpcResp
	_ = r.Client.Call(context.Background(), 10*time.Second, "turn.record_event", M{
		"goal_id":        r.Cfg.GoalID,
		"turn_id":        turnID,
		"kind":           "progress_probe",
		"payload":        probe,
		"progress_probe": probe,
	}, &evResp)
	runawayTriggered := evResp.RunawaySignal != nil && evResp.RunawaySignal.Triggered

	if out.Status == "completed" && r.Cfg.ReserveUnits > 0 {
		if err := call("budget.spend", M{"effect_id": "spend-" + turnID, "goal_id": r.Cfg.GoalID, "units": r.Cfg.ReserveUnits, "turn_id": turnID, "reservation_effect_id": resEff}); err != nil {
			return true, err
		}
	}
	bs.prog = (out.Status == "completed" || out.Status == "handover") && !runawayTriggered
	sp := M{"turn_id": turnID, "effect_id": "settle-" + turnID, "status": out.Status, "progress": bs.prog, "fencing_token": tok, "result": resObj}
	if out.FailureClass != "" {
		sp["failure_class"] = out.FailureClass
	}
	if err := call("turn.settle", sp); strings.Contains("|CONFLICT|LEASE_EXPIRED|", "|"+rpcCode(err)+"|") {
		return true, late("late-" + turnID)
	} else if err != nil {
		return true, err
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
	err = call(method, tp)
	_ = call("lease.release", leaseRef)
	if r.Cfg.Board && err == nil {
		r.boardPostOutcome(task.ID, turnID, out, ev, reviewVerdict, reviewCtx.ArtifactRefs)
	}
	return true, err
}
