package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	maxGitMetaOutputBytes = 4 << 20
	maxGitStderrBytes     = 16 << 10
	maxRPCFilesChanged    = 500
	keepRecoverySentinel  = "KEEP_RECOVERY"
)

var ErrLeaseLostDuringPreserve = errors.New("lease lost before worktree preservation completed")

type TargetRefError struct {
	Ref string
	Err error
}

func (e *TargetRefError) Error() string {
	return fmt.Sprintf("target ref %q unavailable: %v", e.Ref, e.Err)
}

func (e *TargetRefError) Unwrap() error { return e.Err }

type EvidenceResult struct {
	BaseSHA           string   `json:"base_sha,omitempty"`
	SubjectSHA        string   `json:"subject_sha,omitempty"`
	Branch            string   `json:"branch,omitempty"`
	RecoveryRef       string   `json:"recovery_ref,omitempty"`
	RecoverablePath   string   `json:"recoverable_path,omitempty"`
	FilesChanged      []string `json:"files_changed,omitempty"`
	FilesChangedTotal int      `json:"files_changed_total,omitempty"`
	BundleDir         string   `json:"bundle_dir,omitempty"`
	ArtifactRefs      []string `json:"artifact_refs,omitempty"`
	DiffBytes         int64    `json:"-"`
	StateChanged      bool     `json:"-"`
	ArtChanged        bool     `json:"-"`
	PreserveErr       string   `json:"preserve_err,omitempty"`
	PreserveConfirmed bool     `json:"-"`
	WorktreeDir       string   `json:"-"`
}

type EvidenceManifest struct {
	TaskID       string            `json:"task_id"`
	TurnID       string            `json:"turn_id"`
	Branch       string            `json:"branch"`
	BaseSHA      string            `json:"base_sha"`
	SubjectSHA   string            `json:"subject_sha"`
	ExitCode     int               `json:"exit_code"`
	FilesChanged []string          `json:"files_changed"`
	SHA256       map[string]string `json:"sha256"`
}

type worktreeMeta struct {
	PID         int    `json:"pid"`
	Repo        string `json:"repo"`
	Worktree    string `json:"worktree"`
	BaseDir     string `json:"base_dir"`
	GoalID      string `json:"goal_id,omitempty"`
	TaskID      string `json:"task_id,omitempty"`
	TurnID      string `json:"turn_id,omitempty"`
	Owner       string `json:"owner,omitempty"`
	CreatedAtMS int64  `json:"created_at_ms"`
}

type WorkSessionOpts struct {
	Repo             string
	Workdir          string
	NoWorktree       bool
	StartRef         string
	ExpectedSHA      string
	RequireTargetRef bool
	GoalID           string
	TaskID           string
	TurnID           string
	Owner            string
	TempRoot         string
}

type PreserveOpts struct {
	PreservePrefix string
	ArtifactDir    string
	TaskID         string
	TurnID         string
	Attempt        int
	CreateBranch   bool
	IsLeaseValid   func() bool
}

type workSession struct {
	Dir         string
	Repo        string
	BaseDir     string
	BaseSHA     string
	VerifiedSHA string
	Isolated    bool
	Keep        bool
	repoMu      *sync.Mutex
	mu          sync.Mutex
	cleaned     bool
}

func (ws *workSession) MarkKeepForRecovery() {
	if ws == nil {
		return
	}
	ws.mu.Lock()
	ws.Keep = true
	baseDir := ws.BaseDir
	ws.mu.Unlock()
	if ws.Isolated && baseDir != "" {
		_ = os.WriteFile(filepath.Join(baseDir, keepRecoverySentinel), []byte("keep\n"), 0o644)
	}
}

func (ws *workSession) AllowCleanup() {
	if ws == nil {
		return
	}
	ws.mu.Lock()
	ws.Keep = false
	ws.mu.Unlock()
}

func (ws *workSession) Cleanup() error {
	if ws == nil || !ws.Isolated {
		return nil
	}
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if ws.Keep || ws.cleaned {
		return nil
	}
	if ws.repoMu != nil {
		ws.repoMu.Lock()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	_, stderr, rmErr := gitRunStdout(ctx, ws.Repo, "worktree", "remove", "--force", ws.Dir)
	cancel()
	if ws.repoMu != nil {
		ws.repoMu.Unlock()
	}
	if rmErr != nil {
		if _, statErr := os.Stat(ws.Dir); !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("git worktree remove %s: %v: %s", ws.Dir, rmErr, stderr)
		}
	}
	if err := os.RemoveAll(ws.BaseDir); err != nil {
		return fmt.Errorf("remove worktree base %s: %w", ws.BaseDir, err)
	}
	ws.cleaned = true
	return nil
}

func canonicalPath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		return eval
	}
	return abs
}

func writeWorktreeMeta(base, repo, wt string, opts WorkSessionOpts) error {
	meta := worktreeMeta{
		PID:         os.Getpid(),
		Repo:        canonicalPath(repo),
		Worktree:    wt,
		BaseDir:     base,
		GoalID:      opts.GoalID,
		TaskID:      opts.TaskID,
		TurnID:      opts.TurnID,
		Owner:       opts.Owner,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(base, "meta.json"), append(b, '\n'), 0o644)
}

// SweepOrphanWorktrees removes ONLY confirmed dead-PID orphan worktrees belonging to repo
// that are not marked KEEP_RECOVERY, using targeted git worktree remove (never global prune).
func SweepOrphanWorktrees(ctx context.Context, repo, tempRoot string, logger *log.Logger) (int, error) {
	if strings.TrimSpace(repo) == "" {
		return 0, nil
	}
	if strings.TrimSpace(tempRoot) == "" {
		tempRoot = os.TempDir()
	}
	entries, err := os.ReadDir(tempRoot)
	if err != nil {
		return 0, err
	}
	wantRepo := canonicalPath(repo)
	selfPID := os.Getpid()
	swept := 0
	var errs []error
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "loop-runner-wt-") {
			continue
		}
		base := filepath.Join(tempRoot, entry.Name())
		if _, err := os.Stat(filepath.Join(base, keepRecoverySentinel)); err == nil {
			if logger != nil {
				logger.Printf("orphan sweep: preserving recovery worktree %s", base)
			}
			continue
		}
		raw, err := os.ReadFile(filepath.Join(base, "meta.json"))
		if err != nil {
			continue
		}
		var meta worktreeMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			continue
		}
		if meta.PID <= 0 || meta.PID == selfPID || meta.Repo != wantRepo {
			continue
		}
		if !errors.Is(syscall.Kill(meta.PID, 0), syscall.ESRCH) {
			continue
		}
		wtPath := cmp.Or(meta.Worktree, filepath.Join(base, "wt"))
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, stderr, rmErr := gitRunStdout(rctx, repo, "worktree", "remove", "--force", wtPath)
		cancel()
		if rmErr != nil {
			if _, statErr := os.Stat(wtPath); !errors.Is(statErr, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("sweep %s (pid %d): %v: %s", wtPath, meta.PID, rmErr, stderr))
				continue
			}
		}
		if err := os.RemoveAll(base); err != nil {
			errs = append(errs, fmt.Errorf("sweep remove %s: %w", base, err))
			continue
		}
		swept++
		if logger != nil {
			logger.Printf("orphan sweep: removed dead-pid=%d worktree %s (task=%s turn=%s)", meta.PID, wtPath, meta.TaskID, meta.TurnID)
		}
	}
	return swept, errors.Join(errs...)
}

func shaMatchesExpected(resolved, expected string) bool {
	r := strings.ToLower(strings.TrimSpace(resolved))
	e := strings.ToLower(strings.TrimSpace(expected))
	if e == "" {
		return true
	}
	return r == e || (len(e) >= 7 && len(e) < len(r) && strings.HasPrefix(r, e))
}

func prepareWorkSession(ctx context.Context, repoMu *sync.Mutex, opts WorkSessionOpts) (*workSession, error) {
	ref := strings.TrimSpace(opts.StartRef)
	needTarget := opts.RequireTargetRef || ref != ""
	repo := strings.TrimSpace(opts.Repo)
	workdir := strings.TrimSpace(opts.Workdir)

	if needTarget {
		gitDir := cmp.Or(repo, workdir)
		if gitDir == "" {
			return nil, &TargetRefError{Ref: ref, Err: errors.New("no git repository configured (--repo)")}
		}
		if repoMu != nil && repo != "" {
			repoMu.Lock()
		}
		resolvedSHA, stderr, err := gitRunStdout(ctx, gitDir, "rev-parse", "--verify", ref+"^{commit}")
		if err != nil {
			if repoMu != nil && repo != "" {
				repoMu.Unlock()
			}
			return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("%v: %s", err, stderr)}
		}
		if !shaMatchesExpected(resolvedSHA, opts.ExpectedSHA) {
			if repoMu != nil && repo != "" {
				repoMu.Unlock()
			}
			return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("resolved %s does not match expected %s", resolvedSHA, opts.ExpectedSHA)}
		}
		if repo == "" || opts.NoWorktree {
			if repoMu != nil && repo != "" {
				repoMu.Unlock()
			}
			dir := cmp.Or(workdir, repo, ".")
			actualHEAD, headStderr, headErr := gitRunStdout(ctx, dir, "rev-parse", "HEAD")
			if headErr != nil {
				return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("read workdir HEAD: %v: %s", headErr, headStderr)}
			}
			if actualHEAD != resolvedSHA {
				return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("workdir HEAD %s != required %s", actualHEAD, resolvedSHA)}
			}
			return &workSession{Dir: dir, Repo: repo, BaseSHA: actualHEAD, VerifiedSHA: resolvedSHA, Isolated: false}, nil
		}

		base, mkErr := os.MkdirTemp(opts.TempRoot, "loop-runner-wt-*")
		if mkErr != nil {
			if repoMu != nil {
				repoMu.Unlock()
			}
			return nil, mkErr
		}
		wt := filepath.Join(base, "wt")
		_ = writeWorktreeMeta(base, repo, wt, opts)
		_, addStderr, addErr := gitRunStdout(ctx, repo, "worktree", "add", "--detach", wt, resolvedSHA)
		if repoMu != nil {
			repoMu.Unlock()
		}
		if addErr != nil {
			cleanupFailedWorktreeAdd(repoMu, repo, wt, base)
			return nil, fmt.Errorf("git worktree add: %v: %s", addErr, addStderr)
		}
		actualHEAD, headStderr, headErr := gitRunStdout(ctx, wt, "rev-parse", "HEAD")
		if headErr != nil || actualHEAD != resolvedSHA {
			cleanupFailedWorktreeAdd(repoMu, repo, wt, base)
			return nil, fmt.Errorf("worktree HEAD verification failed: got %q want %s (err=%v %s)", actualHEAD, resolvedSHA, headErr, headStderr)
		}
		return &workSession{
			Dir:         wt,
			Repo:        repo,
			BaseDir:     base,
			BaseSHA:     actualHEAD,
			VerifiedSHA: resolvedSHA,
			Isolated:    true,
			Keep:        true,
			repoMu:      repoMu,
		}, nil
	}

	if repo == "" || opts.NoWorktree {
		return &workSession{Dir: cmp.Or(workdir, repo, "."), Repo: repo, Isolated: false}, nil
	}
	base, err := os.MkdirTemp(opts.TempRoot, "loop-runner-wt-*")
	if err != nil {
		return nil, err
	}
	wt := filepath.Join(base, "wt")
	_ = writeWorktreeMeta(base, repo, wt, opts)
	if repoMu != nil {
		repoMu.Lock()
	}
	_, stderr, err := gitRunStdout(ctx, repo, "worktree", "add", "--detach", wt, "HEAD")
	if repoMu != nil {
		repoMu.Unlock()
	}
	if err != nil {
		cleanupFailedWorktreeAdd(repoMu, repo, wt, base)
		return nil, fmt.Errorf("git worktree add: %v: %s", err, stderr)
	}
	baseSHA, headStderr, shaErr := gitRunStdout(ctx, wt, "rev-parse", "HEAD")
	if shaErr != nil || baseSHA == "" {
		cleanupFailedWorktreeAdd(repoMu, repo, wt, base)
		return nil, fmt.Errorf("git rev-parse HEAD in worktree: %v: %s", shaErr, headStderr)
	}
	return &workSession{
		Dir:      wt,
		Repo:     repo,
		BaseDir:  base,
		BaseSHA:  baseSHA,
		Isolated: true,
		Keep:     true,
		repoMu:   repoMu,
	}, nil
}

func cleanupFailedWorktreeAdd(repoMu *sync.Mutex, repo, wt, base string) {
	if repoMu != nil {
		repoMu.Lock()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, _, _ = gitRunStdout(ctx, repo, "worktree", "remove", "--force", wt)
	cancel()
	if repoMu != nil {
		repoMu.Unlock()
	}
	_ = os.RemoveAll(base)
}

func commitDirtyWorktree(ctx context.Context, dir, taskID, turnID string, attempt int) (string, error) {
	if _, stderr, err := gitRunStdout(ctx, dir, "add", "-A"); err != nil {
		return "", fmt.Errorf("git add -A: %v: %s", err, stderr)
	}
	_, diffStderr, diffErr := gitRunStdout(ctx, dir, "diff", "--cached", "--quiet")
	if diffErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(diffErr, &exitErr) || exitErr.ExitCode() != 1 {
			return "", fmt.Errorf("git diff --cached --quiet: %v: %s", diffErr, diffStderr)
		}
		commitArgs := []string{"-c", "commit.gpgsign=false"}
		if nameOut, _, err := gitRunStdout(ctx, dir, "config", "user.name"); err != nil || nameOut == "" {
			commitArgs = append(commitArgs, "-c", "user.name=loop-runner")
		}
		if emailOut, _, err := gitRunStdout(ctx, dir, "config", "user.email"); err != nil || emailOut == "" {
			commitArgs = append(commitArgs, "-c", "user.email=loop-runner@local")
		}
		commitArgs = append(commitArgs, "commit", "--no-verify", "-m",
			fmt.Sprintf("loop-runner: preserve %s attempt %d (%s)", taskID, max(attempt, 1), turnID))
		if _, cStderr, err := gitRunStdout(ctx, dir, commitArgs...); err != nil {
			return "", fmt.Errorf("git commit: %v: %s", err, cStderr)
		}
	}
	headSHA, hStderr, err := gitRunStdout(ctx, dir, "rev-parse", "HEAD")
	if err != nil || headSHA == "" {
		return "", fmt.Errorf("git rev-parse HEAD after commit: %v: %s", err, hStderr)
	}
	st2, stStderr, err := gitRunStdout(ctx, dir, "status", "--porcelain")
	if err != nil {
		return "", fmt.Errorf("git status after commit: %v: %s", err, stStderr)
	}
	if strings.TrimSpace(st2) != "" {
		return "", fmt.Errorf("worktree remains dirty after commit: %s", strings.TrimSpace(st2))
	}
	return headSHA, nil
}

// recoverLostLeaseWorktree preserves uncommitted/committed work ONLY to an isolated per-turn recovery
// ref (refs/loopd-recovery/<task>-<turn>) via create-only CAS or leaves the worktree intact on disk.
// It NEVER updates any shared refs/heads/* branch.
func recoverLostLeaseWorktree(ws *workSession, repoMu *sync.Mutex, opts PreserveOpts, ev EvidenceResult) (EvidenceResult, error) {
	ev.PreserveErr = ErrLeaseLostDuringPreserve.Error()
	if ws == nil || !ws.Isolated {
		return ev, ErrLeaseLostDuringPreserve
	}
	rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	headSHA, _, headErr := gitRunStdout(rctx, ws.Dir, "rev-parse", "HEAD")
	stOut, _, stErr := gitRunStdout(rctx, ws.Dir, "status", "--porcelain")
	if headErr != nil || stErr != nil {
		ws.MarkKeepForRecovery()
		ev.RecoverablePath = ws.Dir
		ev.PreserveConfirmed = false
		return ev, ErrLeaseLostDuringPreserve
	}
	ev.SubjectSHA = headSHA
	hasDirty := strings.TrimSpace(stOut) != ""
	headMoved := ev.BaseSHA != "" && headSHA != "" && headSHA != ev.BaseSHA
	if !hasDirty && !headMoved {
		// Worktree has zero uncommitted or committed changes; safe to remove.
		ev.PreserveConfirmed = true
		return ev, ErrLeaseLostDuringPreserve
	}
	if hasDirty {
		newSHA, err := commitDirtyWorktree(rctx, ws.Dir, opts.TaskID, opts.TurnID, opts.Attempt)
		if err != nil {
			ws.MarkKeepForRecovery()
			ev.RecoverablePath = ws.Dir
			ev.PreserveErr = fmt.Sprintf("%s (recovery commit failed: %v)", ErrLeaseLostDuringPreserve, err)
			ev.PreserveConfirmed = false
			return ev, ErrLeaseLostDuringPreserve
		}
		ev.SubjectSHA = newSHA
	}
	if ev.SubjectSHA != "" && ev.SubjectSHA != ev.BaseSHA {
		recRef := "refs/loopd-recovery/" + sanitizeRefPart(opts.TaskID) + "-" + sanitizeRefPart(opts.TurnID)
		zeroOID := strings.Repeat("0", len(ev.SubjectSHA))
		if repoMu != nil {
			repoMu.Lock()
		}
		_, refStderr, refErr := gitRunStdout(rctx, ws.Repo, "update-ref", recRef, ev.SubjectSHA, zeroOID)
		if repoMu != nil {
			repoMu.Unlock()
		}
		if refErr != nil {
			ws.MarkKeepForRecovery()
			ev.RecoverablePath = ws.Dir
			ev.PreserveErr = fmt.Sprintf("%s (recovery ref failed: %v: %s)", ErrLeaseLostDuringPreserve, refErr, refStderr)
			ev.PreserveConfirmed = false
			return ev, ErrLeaseLostDuringPreserve
		}
		ev.RecoveryRef = recRef
		ev.PreserveConfirmed = true
		return ev, ErrLeaseLostDuringPreserve
	}
	ws.MarkKeepForRecovery()
	ev.RecoverablePath = ws.Dir
	ev.PreserveConfirmed = false
	return ev, ErrLeaseLostDuringPreserve
}

func updateBranchCAS(ctx context.Context, repo, baseBranch, turnID, subjectSHA string) (string, error) {
	zeroOID := strings.Repeat("0", len(subjectSHA))
	fullRef := "refs/heads/" + baseBranch

	existingSHA, _, existsErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", fullRef)
	if existsErr != nil {
		// Create-only CAS: old-value must be zero OID.
		_, refStderr, refErr := gitRunStdout(ctx, repo, "update-ref", fullRef, subjectSHA, zeroOID)
		if refErr == nil {
			return baseBranch, nil
		}
		// Re-check for race: if another writer created exact same SHA, treat as idempotent.
		if racedSHA, _, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", fullRef); rErr == nil && racedSHA == subjectSHA {
			return baseBranch, nil
		}
		// Existing branch now exists with a different SHA or race occurred; try turn-scoped branch.
		turnBranch := baseBranch + "-" + sanitizeRefPart(turnID)
		if _, tStderr, tErr := gitRunStdout(ctx, repo, "update-ref", "refs/heads/"+turnBranch, subjectSHA, zeroOID); tErr != nil {
			return "", fmt.Errorf("git update-ref %s: %v (%s); fallback %s: %v (%s)", fullRef, refErr, refStderr, turnBranch, tErr, tStderr)
		}
		return turnBranch, nil
	}
	if existingSHA == subjectSHA {
		return baseBranch, nil
	}
	// Existing branch points to a different commit SHA: preserve existing ref and create turn-scoped branch via CAS.
	turnBranch := baseBranch + "-" + sanitizeRefPart(turnID)
	turnRef := "refs/heads/" + turnBranch
	if _, tStderr, tErr := gitRunStdout(ctx, repo, "update-ref", turnRef, subjectSHA, zeroOID); tErr != nil {
		if racedSHA, _, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", turnRef); rErr == nil && racedSHA == subjectSHA {
			return turnBranch, nil
		}
		return "", fmt.Errorf("git update-ref %s (create-only CAS): %v: %s", turnRef, tErr, tStderr)
	}
	return turnBranch, nil
}

func preserveWorktreeAndBundle(ctx context.Context, ws *workSession, repoMu *sync.Mutex, opts PreserveOpts, out Outcome) (EvidenceResult, error) {
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	leaseOK := func() bool {
		return pctx.Err() == nil && (opts.IsLeaseValid == nil || opts.IsLeaseValid())
	}

	ev := EvidenceResult{}
	if ws != nil && ws.Isolated {
		ev.WorktreeDir = ws.Dir
		ev.BaseSHA = ws.BaseSHA
	}

	failPreserve := func(err error) (EvidenceResult, error) {
		if opts.IsLeaseValid != nil && !opts.IsLeaseValid() {
			return recoverLostLeaseWorktree(ws, repoMu, opts, ev)
		}
		ev.PreserveErr = err.Error()
		ev.PreserveConfirmed = false
		if ws != nil && ws.Isolated {
			ws.MarkKeepForRecovery()
			ev.RecoverablePath = ws.Dir
		}
		return ev, err
	}

	var diffArgs, nameArgs []string
	var allFilesChanged []string

	if ws != nil && ws.Isolated {
		if !leaseOK() {
			return recoverLostLeaseWorktree(ws, repoMu, opts, ev)
		}
		headSHA, hStderr, err := gitRunStdout(pctx, ws.Dir, "rev-parse", "HEAD")
		if err != nil {
			return failPreserve(fmt.Errorf("git rev-parse HEAD: %v: %s", err, hStderr))
		}
		ev.SubjectSHA = headSHA

		statusOut, stStderr, statusErr := gitRunStdout(pctx, ws.Dir, "status", "--porcelain")
		if statusErr != nil {
			return failPreserve(fmt.Errorf("git status --porcelain: %v: %s", statusErr, stStderr))
		}
		hasDirty := strings.TrimSpace(statusOut) != ""

		if hasDirty && opts.CreateBranch {
			if !leaseOK() {
				return recoverLostLeaseWorktree(ws, repoMu, opts, ev)
			}
			newSHA, err := commitDirtyWorktree(pctx, ws.Dir, opts.TaskID, opts.TurnID, opts.Attempt)
			if err != nil {
				return failPreserve(err)
			}
			ev.SubjectSHA = newSHA
			hasDirty = false
		}

		committedPastBase := ev.BaseSHA != "" && ev.SubjectSHA != "" && ev.SubjectSHA != ev.BaseSHA
		if committedPastBase && opts.CreateBranch && opts.PreservePrefix != "" {
			if !leaseOK() {
				return recoverLostLeaseWorktree(ws, repoMu, opts, ev)
			}
			baseBranch := opts.PreservePrefix + sanitizeRefPart(opts.TaskID) + "-a" + strconv.Itoa(max(opts.Attempt, 1))
			if repoMu != nil {
				repoMu.Lock()
			}
			if !leaseOK() {
				if repoMu != nil {
					repoMu.Unlock()
				}
				return recoverLostLeaseWorktree(ws, repoMu, opts, ev)
			}
			branch, refErr := updateBranchCAS(pctx, ws.Repo, baseBranch, opts.TurnID, ev.SubjectSHA)
			if repoMu != nil {
				repoMu.Unlock()
			}
			if refErr != nil {
				return failPreserve(refErr)
			}
			ev.Branch = branch
		}

		if hasDirty && !opts.CreateBranch {
			ev.StateChanged = true
			if _, addStderr, err := gitRunStdout(pctx, ws.Dir, "add", "-A"); err != nil {
				return failPreserve(fmt.Errorf("git add -A (diff capture): %v: %s", err, addStderr))
			}
			if ev.BaseSHA != "" {
				diffArgs = []string{"diff", "--cached", ev.BaseSHA}
				nameArgs = []string{"diff", "--cached", "--name-only", ev.BaseSHA}
			}
		} else if committedPastBase {
			ev.StateChanged = true
			diffArgs = []string{"diff", ev.BaseSHA + ".." + ev.SubjectSHA}
			nameArgs = []string{"diff", "--name-only", ev.BaseSHA + ".." + ev.SubjectSHA}
		}

		if len(nameArgs) > 0 {
			files, err := gitRunLines(pctx, ws.Dir, nameArgs...)
			if err != nil {
				return failPreserve(fmt.Errorf("git %s: %w", strings.Join(nameArgs, " "), err))
			}
			slices.Sort(files)
			allFilesChanged = files
			ev.FilesChangedTotal = len(files)
			if len(files) > maxRPCFilesChanged {
				ev.FilesChanged = append([]string(nil), files[:maxRPCFilesChanged]...)
			} else {
				ev.FilesChanged = files
			}
		}
	}

	if strings.TrimSpace(opts.ArtifactDir) != "" {
		bundleDir := filepath.Join(opts.ArtifactDir, sanitizeRefPart(opts.TaskID)+"-"+sanitizeRefPart(opts.TurnID))
		if err := os.MkdirAll(bundleDir, 0o755); err != nil {
			return failPreserve(fmt.Errorf("mkdir artifact bundle %s: %w", bundleDir, err))
		}

		diffPath := filepath.Join(bundleDir, "diff.patch")
		var diffSHA string
		var diffBytes int64
		if ws != nil && ws.Isolated && len(diffArgs) > 0 {
			var err error
			diffSHA, diffBytes, err = streamGitDiffToFile(pctx, ws.Dir, diffArgs, diffPath)
			if err != nil {
				return failPreserve(fmt.Errorf("stream diff.patch: %w", err))
			}
		} else {
			if err := os.WriteFile(diffPath, nil, 0o644); err != nil {
				return failPreserve(fmt.Errorf("write diff.patch: %w", err))
			}
			diffSHA = sha256HexBytes(nil)
		}
		ev.DiffBytes = diffBytes

		stdoutBytes := []byte(out.Output)
		stderrBytes := []byte(out.Stderr)
		stdoutSHA := sha256HexBytes(stdoutBytes)
		stderrSHA := sha256HexBytes(stderrBytes)

		if err := os.WriteFile(filepath.Join(bundleDir, "stdout.log"), stdoutBytes, 0o644); err != nil {
			return failPreserve(fmt.Errorf("write stdout.log: %w", err))
		}
		if err := os.WriteFile(filepath.Join(bundleDir, "stderr.log"), stderrBytes, 0o644); err != nil {
			return failPreserve(fmt.Errorf("write stderr.log: %w", err))
		}

		filesChanged := allFilesChanged
		if filesChanged == nil {
			filesChanged = []string{}
		}
		manifest := EvidenceManifest{
			TaskID:       opts.TaskID,
			TurnID:       opts.TurnID,
			Branch:       ev.Branch,
			BaseSHA:      ev.BaseSHA,
			SubjectSHA:   ev.SubjectSHA,
			ExitCode:     out.ExitCode,
			FilesChanged: filesChanged,
			SHA256: map[string]string{
				"diff.patch": diffSHA,
				"stdout.log": stdoutSHA,
				"stderr.log": stderrSHA,
			},
		}
		manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return failPreserve(fmt.Errorf("marshal manifest.json: %w", err))
		}
		manifestBytes = append(manifestBytes, '\n')
		manifestSHA := sha256HexBytes(manifestBytes)
		if err := os.WriteFile(filepath.Join(bundleDir, "manifest.json"), manifestBytes, 0o644); err != nil {
			return failPreserve(fmt.Errorf("write manifest.json: %w", err))
		}
		ev.BundleDir = bundleDir
		ev.ArtifactRefs = []string{
			"artifact://sha256/" + manifestSHA + "/manifest.json",
			"artifact://sha256/" + diffSHA + "/diff.patch",
		}
	} else if ws != nil && ws.Isolated && len(diffArgs) > 0 {
		_, diffBytes, err := streamGitDiffToWriter(pctx, ws.Dir, diffArgs, io.Discard)
		if err != nil {
			return failPreserve(fmt.Errorf("stream diff size: %w", err))
		}
		ev.DiffBytes = diffBytes
	}

	ev.ArtChanged = ev.DiffBytes > 0 || len(allFilesChanged) > 0
	ev.PreserveConfirmed = true
	return ev, nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func streamGitDiffToFile(ctx context.Context, dir string, args []string, destPath string) (string, int64, error) {
	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, err
	}
	shaHex, n, runErr := streamGitDiffToWriter(ctx, dir, args, f)
	closeErr := f.Close()
	if runErr != nil {
		_ = os.Remove(destPath)
		return "", 0, runErr
	}
	if closeErr != nil {
		_ = os.Remove(destPath)
		return "", 0, closeErr
	}
	return shaHex, n, nil
}

func streamGitDiffToWriter(ctx context.Context, dir string, args []string, dst io.Writer) (string, int64, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	h := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(dst, h)}
	errBuf := &cappedBuf{cap: maxGitStderrBytes}
	cmd.Stdout = cw
	cmd.Stderr = errBuf
	if err := cmd.Run(); err != nil {
		return "", cw.n, fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(errBuf.buf)))
	}
	return hex.EncodeToString(h.Sum(nil)), cw.n, nil
}

func gitRunLines(ctx context.Context, dir string, args ...string) ([]string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	errBuf := &cappedBuf{cap: maxGitStderrBytes}
	cmd.Stderr = errBuf
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	var lines []string
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		if t := strings.TrimSpace(sc.Text()); t != "" {
			lines = append(lines, t)
		}
	}
	scanErr := sc.Err()
	waitErr := cmd.Wait()
	if waitErr != nil {
		return nil, fmt.Errorf("%v: %s", waitErr, strings.TrimSpace(string(errBuf.buf)))
	}
	if scanErr != nil {
		return nil, scanErr
	}
	return lines, nil
}

func gitRunStdout(ctx context.Context, dir string, args ...string) (string, string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	var outBuf bytes.Buffer
	errBuf := &cappedBuf{cap: maxGitStderrBytes}
	cmd.Stdout = &limitedBuffer{buf: &outBuf, limit: maxGitMetaOutputBytes}
	cmd.Stderr = errBuf
	err := cmd.Run()
	return strings.TrimSpace(outBuf.String()), strings.TrimSpace(string(errBuf.buf)), err
}

type limitedBuffer struct {
	buf   *bytes.Buffer
	limit int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.limit - l.buf.Len()
	if rem > 0 {
		if len(p) <= rem {
			_, _ = l.buf.Write(p)
		} else {
			_, _ = l.buf.Write(p[:rem])
		}
	}
	return len(p), nil
}

func gitRun(ctx context.Context, dir string, args ...string) ([]byte, error) {
	stdout, stderr, err := gitRunStdout(ctx, dir, args...)
	if err != nil && stderr != "" {
		if stdout != "" {
			return []byte(stdout + "\n" + stderr), err
		}
		return []byte(stderr), err
	}
	return []byte(stdout), err
}

func normalizeProbeArgv(argv []string, worktreeDir string) []string {
	if worktreeDir == "" {
		return argv
	}
	norm := make([]string, len(argv))
	for i, a := range argv {
		norm[i] = strings.ReplaceAll(a, worktreeDir, "<worktree>")
	}
	return norm
}

func buildProgressProbe(adapter string, argv []string, prompt string, out Outcome, ev EvidenceResult) M {
	normArgv := normalizeProbeArgv(argv, ev.WorktreeDir)
	actionKey := sha256HexBytes([]byte(adapter + "\x00" + ev.BaseSHA + "\x00" + strings.Join(normArgv, "\x00") + "\x00" + prompt))
	resultKey := sha256HexBytes([]byte(strconv.Itoa(out.ExitCode) + "\x00" + out.Output + "\x00" + out.Stderr))
	probe := M{
		"action_key":       actionKey,
		"result_key":       resultKey,
		"state_changed":    ev.StateChanged,
		"artifact_changed": ev.ArtChanged,
	}
	if out.Status != "completed" || out.ExitCode != 0 {
		ef := strings.TrimSpace(out.Reason)
		if ef == "" {
			ef = strings.TrimSpace(out.FailureClass)
		}
		if ef == "" {
			ef = fmt.Sprintf("exit_%d", out.ExitCode)
		}
		probe["error_family"] = ef
	}
	return probe
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func sha256HexFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func splitNonEmptyLines(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func sanitizeRefPart(s string) string {
	mapped := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			return r
		}
		return '-'
	}, s)
	for strings.Contains(mapped, "..") {
		mapped = strings.ReplaceAll(mapped, "..", "-")
	}
	mapped = strings.Trim(mapped, ".-/")
	if mapped == "" {
		return "task"
	}
	return mapped
}
