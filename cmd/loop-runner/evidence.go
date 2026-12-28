package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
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
	"regexp"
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
	runStateFilename      = "state.json"
)

var (
	ErrLeaseLostDuringPreserve = errors.New("lease lost before worktree preservation completed")

	reRepoID          = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/:-]{0,127}$`)
	reVerifierVersion = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:+-]{0,63}$`)
	reTaskID          = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	reGitOID40        = regexp.MustCompile(`^[0-9a-f]{40}$`)
	reGitOID64        = regexp.MustCompile(`^[0-9a-f]{64}$`)
	reSHA256Hex       = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type TargetRefError struct {
	Ref string
	Err error
}

func (e *TargetRefError) Error() string {
	return fmt.Sprintf("target ref %q unavailable: %v", e.Ref, e.Err)
}

func (e *TargetRefError) Unwrap() error { return e.Err }

type IntegrationInput struct {
	CandidateSHA string `json:"candidate_sha"`
	TaskID       string `json:"task_id"`
}

type CandidateManifest struct {
	ArtifactDigest  string             `json:"artifact_digest"`
	BaseSHA         string             `json:"base_sha"`
	CandidateSHA    string             `json:"candidate_sha"`
	IntegrationOf   []IntegrationInput `json:"integration_of,omitempty"`
	RepoID          string             `json:"repo_id"`
	VerifierVersion string             `json:"verifier_version"`
}

// EvidenceManifest is serialized as canonical JSON (lexicographical key order, no extra whitespace, single LF).
type EvidenceManifest struct {
	BaseSHA         string             `json:"base_sha"`
	CandidateSHA    string             `json:"candidate_sha"`
	DiffBytes       int64              `json:"diff_bytes"`
	DiffSHA256      string             `json:"diff_sha256"`
	Format          int                `json:"format"`
	IntegrationOf   []IntegrationInput `json:"integration_of,omitempty"`
	RepoID          string             `json:"repo_id"`
	VerifierVersion string             `json:"verifier_version"`
}

type EvidenceResult struct {
	BaseSHA           string             `json:"base_sha,omitempty"`
	SubjectSHA        string             `json:"subject_sha,omitempty"`
	RecoveryRef       string             `json:"recovery_ref,omitempty"`
	RecoverablePath   string             `json:"recoverable_path,omitempty"`
	FilesChanged      []string           `json:"files_changed,omitempty"`
	FilesChangedTotal int                `json:"files_changed_total,omitempty"`
	BundleDir         string             `json:"bundle_dir,omitempty"`
	ArtifactDigest    string             `json:"artifact_digest,omitempty"`
	ArtifactRefs      []string           `json:"artifact_refs,omitempty"`
	Candidate         *CandidateManifest `json:"-"`
	DiffBytes         int64              `json:"-"`
	StateChanged      bool               `json:"-"`
	ArtChanged        bool               `json:"-"`
	PreserveErr       string             `json:"preserve_err,omitempty"`
	PreserveConfirmed bool               `json:"-"`
	WorktreeDir       string             `json:"-"`
}

type runStateMarker struct {
	PID            int    `json:"pid"`
	TaskID         string `json:"task_id"`
	TurnID         string `json:"turn_id"`
	WorktreePath   string `json:"worktree_path"`
	CleanupAllowed bool   `json:"cleanup_allowed"`
}

type WorkSessionOpts struct {
	Repo             string
	Workdir          string
	NoWorktree       bool
	StartRef         string
	RequireExactSHA  bool
	TaskID           string
	TurnID           string
}

type PreserveOpts struct {
	ArtifactDir     string
	RepoID          string
	VerifierVersion string
	TaskID          string
	TurnID          string
	Attempt         int
	IsBuilder       bool
	IsLeaseValid    func() bool
}

type workSession struct {
	Dir            string
	Repo           string
	GitCommonDir   string
	RunDir         string
	RunKey         string
	TaskID         string
	TurnID         string
	BaseSHA        string
	VerifiedSHA    string
	Isolated       bool
	CleanupAllowed bool
	repoMu         *sync.Mutex
	mu             sync.Mutex
	cleaned        bool
}

func ValidateRepoID(s string) error {
	if !reRepoID.MatchString(s) {
		return fmt.Errorf("invalid repo_id %q", s)
	}
	return nil
}

func ValidateVerifierVersion(s string) error {
	if !reVerifierVersion.MatchString(s) {
		return fmt.Errorf("invalid verifier_version %q", s)
	}
	return nil
}

func ValidateGitOID(s string) error {
	if !reGitOID40.MatchString(s) && !reGitOID64.MatchString(s) {
		return fmt.Errorf("invalid git OID %q (must be 40 or 64 lowercase hex)", s)
	}
	if strings.Trim(s, "0") == "" {
		return fmt.Errorf("git OID must be nonzero: %q", s)
	}
	return nil
}

func ValidateSHA256Hex(s string) error {
	if !reSHA256Hex.MatchString(s) {
		return fmt.Errorf("invalid sha256 hex %q", s)
	}
	return nil
}

func ValidateIntegrationInputs(inputs []IntegrationInput, oidWidth int) error {
	if len(inputs) == 0 || len(inputs) > 256 {
		return fmt.Errorf("integration_of must contain 1..256 entries (got %d)", len(inputs))
	}
	for i, in := range inputs {
		if !reTaskID.MatchString(in.TaskID) {
			return fmt.Errorf("invalid integration_of[%d].task_id %q", i, in.TaskID)
		}
		if err := ValidateGitOID(in.CandidateSHA); err != nil {
			return fmt.Errorf("invalid integration_of[%d].candidate_sha: %w", i, err)
		}
		if len(in.CandidateSHA) != oidWidth {
			return fmt.Errorf("integration_of[%d].candidate_sha width %d != %d", i, len(in.CandidateSHA), oidWidth)
		}
		if i > 0 && in.TaskID <= inputs[i-1].TaskID {
			return fmt.Errorf("integration_of must be strictly ascending unique ASCII task_id (%q <= %q)", in.TaskID, inputs[i-1].TaskID)
		}
	}
	return nil
}

func ValidateCandidateManifest(m CandidateManifest, allowIntegrated bool) error {
	if err := ValidateRepoID(m.RepoID); err != nil {
		return err
	}
	if err := ValidateGitOID(m.BaseSHA); err != nil {
		return fmt.Errorf("base_sha: %w", err)
	}
	if err := ValidateGitOID(m.CandidateSHA); err != nil {
		return fmt.Errorf("candidate_sha: %w", err)
	}
	if len(m.BaseSHA) != len(m.CandidateSHA) {
		return fmt.Errorf("base_sha and candidate_sha OID widths differ (%d vs %d)", len(m.BaseSHA), len(m.CandidateSHA))
	}
	if err := ValidateSHA256Hex(m.ArtifactDigest); err != nil {
		return fmt.Errorf("artifact_digest: %w", err)
	}
	if err := ValidateVerifierVersion(m.VerifierVersion); err != nil {
		return err
	}
	if len(m.IntegrationOf) > 0 {
		if !allowIntegrated {
			return errors.New("integration_of is forbidden on leaf candidate")
		}
		if err := ValidateIntegrationInputs(m.IntegrationOf, len(m.CandidateSHA)); err != nil {
			return err
		}
	}
	return nil
}

// SerializeCanonicalManifest encodes EvidenceManifest as canonical JSON (sorted keys,
// no insignificant whitespace, UTF-8, single trailing LF).
func SerializeCanonicalManifest(m EvidenceManifest) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ComputeRunKey returns lowercase hex SHA256(UTF8(task_id) || 0x00 || UTF8(turn_id)).
func ComputeRunKey(taskID, turnID string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(taskID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(turnID))
	return hex.EncodeToString(h.Sum(nil))
}

func RecoveryRefName(runKey string) string {
	return "refs/loopd/recovery/" + runKey
}

func ResolveGitCommonDir(ctx context.Context, repo string) (string, error) {
	out, stderr, err := gitRunStdout(ctx, repo, "rev-parse", "--git-common-dir")
	if err != nil || out == "" {
		return "", fmt.Errorf("git rev-parse --git-common-dir: %v: %s", err, stderr)
	}
	if !filepath.IsAbs(out) {
		out = filepath.Join(repo, out)
	}
	return canonicalPath(out), nil
}

func ResolveArtifactDir(ctx context.Context, repo, explicitDir string) (string, error) {
	if d := strings.TrimSpace(explicitDir); d != "" {
		return filepath.Abs(d)
	}
	if r := strings.TrimSpace(repo); r != "" {
		g, err := ResolveGitCommonDir(ctx, r)
		if err != nil {
			return "", err
		}
		return filepath.Join(g, "loopd", "artifacts"), nil
	}
	return "", nil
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

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmpPath := filepath.Join(dir, ".tmp-"+strings.ToLower(rand.Text()[:12]))
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func writeRunStateMarker(runDir string, marker runStateMarker) error {
	b, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(runDir, runStateFilename), append(b, '\n'), 0o644)
}

func (ws *workSession) setCleanupAllowed(allowed bool) error {
	if ws == nil || !ws.Isolated {
		return nil
	}
	ws.mu.Lock()
	ws.CleanupAllowed = allowed
	runDir := ws.RunDir
	marker := runStateMarker{
		PID:            os.Getpid(),
		TaskID:         ws.TaskID,
		TurnID:         ws.TurnID,
		WorktreePath:   ws.Dir,
		CleanupAllowed: allowed,
	}
	ws.mu.Unlock()
	if runDir == "" {
		return nil
	}
	return writeRunStateMarker(runDir, marker)
}

func (ws *workSession) AllowCleanup() {
	_ = ws.setCleanupAllowed(true)
}

func (ws *workSession) ForbidCleanup() {
	_ = ws.setCleanupAllowed(false)
}

// Cleanup removes the managed worktree ONLY when cleanup_allowed is positively true
// both in memory and in state.json AND the worktree contains no unpreserved changes.
func (ws *workSession) Cleanup() error {
	if ws == nil || !ws.Isolated {
		return nil
	}
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if !ws.CleanupAllowed || ws.cleaned {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(ws.RunDir, runStateFilename))
	if err != nil {
		return fmt.Errorf("refusing cleanup without readable state.json: %w", err)
	}
	var marker runStateMarker
	if err := json.Unmarshal(raw, &marker); err != nil || !marker.CleanupAllowed {
		return errors.New("refusing cleanup: state.json cleanup_allowed is not true")
	}
	if _, statErr := os.Stat(ws.Dir); statErr == nil {
		stCtx, stCancel := context.WithTimeout(context.Background(), 10*time.Second)
		stOut, stStderr, stErr := gitRunStdout(stCtx, ws.Dir, "status", "--porcelain")
		stCancel()
		if stErr != nil {
			return fmt.Errorf("refusing cleanup: git status failed: %v: %s", stErr, stStderr)
		}
		if strings.TrimSpace(stOut) != "" {
			return errors.New("refusing cleanup: worktree has unpreserved dirty files")
		}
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
	if err := os.RemoveAll(ws.RunDir); err != nil {
		return fmt.Errorf("remove run dir %s: %w", ws.RunDir, err)
	}
	ws.cleaned = true
	return nil
}

// SweepOrphanWorktrees reaps ONLY dead-PID, positively cleanup_allowed, clean worktrees
// under <git-common-dir>/loopd/runs/. Missing, corrupt, ambiguous, dirty, live-PID, or
// unconfirmed markers are ALWAYS retained and reported.
func SweepOrphanWorktrees(ctx context.Context, repo string, logger *log.Logger) (int, error) {
	if strings.TrimSpace(repo) == "" {
		return 0, nil
	}
	g, err := ResolveGitCommonDir(ctx, repo)
	if err != nil {
		return 0, err
	}
	runsRoot := filepath.Join(g, "loopd", "runs")
	entries, err := os.ReadDir(runsRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	selfPID := os.Getpid()
	swept := 0
	var errs []error
	for _, entry := range entries {
		runDir := filepath.Join(runsRoot, entry.Name())
		lst, lErr := os.Lstat(runDir)
		if lErr != nil || !lst.IsDir() || lst.Mode()&os.ModeSymlink != 0 {
			continue
		}
		statePath := filepath.Join(runDir, runStateFilename)
		stInfo, stErr := os.Lstat(statePath)
		if stErr != nil || !stInfo.Mode().IsRegular() {
			if logger != nil {
				logger.Printf("startup sweep: retaining run dir without valid state.json: %s", runDir)
			}
			continue
		}
		raw, err := os.ReadFile(statePath)
		if err != nil {
			if logger != nil {
				logger.Printf("startup sweep: retaining unreadable run dir %s: %v", runDir, err)
			}
			continue
		}
		var marker runStateMarker
		if err := json.Unmarshal(raw, &marker); err != nil {
			if logger != nil {
				logger.Printf("startup sweep: retaining corrupt state.json in %s", runDir)
			}
			continue
		}
		if !marker.CleanupAllowed {
			if logger != nil {
				logger.Printf("startup sweep: retaining unconfirmed/recovery worktree %s (task=%s turn=%s)", marker.WorktreePath, marker.TaskID, marker.TurnID)
			}
			continue
		}
		if marker.PID <= 0 || marker.PID == selfPID || !errors.Is(syscall.Kill(marker.PID, 0), syscall.ESRCH) {
			continue
		}
		expectedWT := filepath.Join(runDir, "worktree")
		if marker.WorktreePath != expectedWT {
			if logger != nil {
				logger.Printf("startup sweep: retaining ambiguous worktree_path %q (want %q)", marker.WorktreePath, expectedWT)
			}
			continue
		}
		wtInfo, wtStatErr := os.Lstat(expectedWT)
		if wtStatErr == nil {
			if !wtInfo.IsDir() || wtInfo.Mode()&os.ModeSymlink != 0 {
				continue
			}
			sctx, scancel := context.WithTimeout(ctx, 10*time.Second)
			stOut, _, gitStErr := gitRunStdout(sctx, expectedWT, "status", "--porcelain")
			scancel()
			if gitStErr != nil || strings.TrimSpace(stOut) != "" {
				if logger != nil {
					logger.Printf("startup sweep: retaining dirty or unreadable worktree %s", expectedWT)
				}
				continue
			}
			rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
			_, stderr, rmErr := gitRunStdout(rctx, repo, "worktree", "remove", "--force", expectedWT)
			rcancel()
			if rmErr != nil {
				if _, e := os.Stat(expectedWT); !errors.Is(e, os.ErrNotExist) {
					errs = append(errs, fmt.Errorf("sweep %s: %v: %s", expectedWT, rmErr, stderr))
					continue
				}
			}
		} else if !errors.Is(wtStatErr, os.ErrNotExist) {
			continue
		}
		if err := os.RemoveAll(runDir); err != nil {
			errs = append(errs, fmt.Errorf("sweep remove %s: %w", runDir, err))
			continue
		}
		swept++
		if logger != nil {
			logger.Printf("startup sweep: removed clean dead-pid=%d worktree %s", marker.PID, expectedWT)
		}
	}
	return swept, errors.Join(errs...)
}

func prepareWorkSession(ctx context.Context, repoMu *sync.Mutex, opts WorkSessionOpts) (*workSession, error) {
	ref := strings.TrimSpace(opts.StartRef)
	repo := strings.TrimSpace(opts.Repo)
	workdir := strings.TrimSpace(opts.Workdir)

	if opts.RequireExactSHA {
		if err := ValidateGitOID(ref); err != nil {
			return nil, &TargetRefError{Ref: ref, Err: err}
		}
		if repo == "" {
			return nil, &TargetRefError{Ref: ref, Err: errors.New("no git repository configured (--repo)")}
		}
		if opts.NoWorktree {
			return nil, &TargetRefError{Ref: ref, Err: errors.New("formal review requires isolated Git worktree")}
		}
	}

	if repo == "" || opts.NoWorktree {
		return &workSession{Dir: cmp.Or(workdir, repo, "."), Repo: repo, Isolated: false}, nil
	}

	gitCommonDir, err := ResolveGitCommonDir(ctx, repo)
	if err != nil {
		if opts.RequireExactSHA {
			return nil, &TargetRefError{Ref: ref, Err: err}
		}
		return nil, err
	}

	targetCommit := "HEAD"
	if opts.RequireExactSHA {
		if repoMu != nil {
			repoMu.Lock()
		}
		resolvedSHA, stderr, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
		if repoMu != nil {
			repoMu.Unlock()
		}
		if rErr != nil || resolvedSHA != ref {
			return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("commit unresolved or mismatched (got %q err=%v %s)", resolvedSHA, rErr, stderr)}
		}
		targetCommit = resolvedSHA
	} else if ref != "" {
		if repoMu != nil {
			repoMu.Lock()
		}
		resolvedSHA, stderr, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
		if repoMu != nil {
			repoMu.Unlock()
		}
		if rErr != nil || resolvedSHA == "" {
			return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("%v: %s", rErr, stderr)}
		}
		targetCommit = resolvedSHA
	}

	runKey := ComputeRunKey(opts.TaskID, opts.TurnID)
	runDir := filepath.Join(gitCommonDir, "loopd", "runs", runKey)
	wt := filepath.Join(runDir, "worktree")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir run dir %s: %w", runDir, err)
	}
	if err := writeRunStateMarker(runDir, runStateMarker{
		PID:            os.Getpid(),
		TaskID:         opts.TaskID,
		TurnID:         opts.TurnID,
		WorktreePath:   wt,
		CleanupAllowed: false,
	}); err != nil {
		return nil, fmt.Errorf("write run state marker: %w", err)
	}

	if repoMu != nil {
		repoMu.Lock()
	}
	_, stderr, addErr := gitRunStdout(ctx, repo, "worktree", "add", "--detach", wt, targetCommit)
	if repoMu != nil {
		repoMu.Unlock()
	}
	if addErr != nil {
		cleanupFailedWorktreeAdd(repoMu, repo, wt, runDir)
		return nil, fmt.Errorf("git worktree add: %v: %s", addErr, stderr)
	}

	actualHEAD, headStderr, headErr := gitRunStdout(ctx, wt, "rev-parse", "HEAD")
	if headErr != nil || actualHEAD == "" {
		cleanupFailedWorktreeAdd(repoMu, repo, wt, runDir)
		return nil, fmt.Errorf("git rev-parse HEAD in worktree: %v: %s", headErr, headStderr)
	}
	if opts.RequireExactSHA && actualHEAD != targetCommit {
		cleanupFailedWorktreeAdd(repoMu, repo, wt, runDir)
		return nil, fmt.Errorf("worktree HEAD mismatch: got %s want %s", actualHEAD, targetCommit)
	}
	verifiedSHA := ""
	if opts.RequireExactSHA {
		verifiedSHA = actualHEAD
	}
	return &workSession{
		Dir:            wt,
		Repo:           repo,
		GitCommonDir:   gitCommonDir,
		RunDir:         runDir,
		RunKey:         runKey,
		TaskID:         opts.TaskID,
		TurnID:         opts.TurnID,
		BaseSHA:        actualHEAD,
		VerifiedSHA:    verifiedSHA,
		Isolated:       true,
		CleanupAllowed: false,
		repoMu:         repoMu,
	}, nil
}

func cleanupFailedWorktreeAdd(repoMu *sync.Mutex, repo, wt, runDir string) {
	if repoMu != nil {
		repoMu.Lock()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, _, _ = gitRunStdout(ctx, repo, "worktree", "remove", "--force", wt)
	cancel()
	if repoMu != nil {
		repoMu.Unlock()
	}
	_ = os.RemoveAll(runDir)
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

// createPrivateRecoveryRef creates refs/loopd/recovery/<K> using strict create-only CAS
// (git update-ref --no-deref R <sha> <ZERO_OID>) and independently verifies the resulting OID.
// Existing ref is acceptable ONLY if already equal to <sha>; a collision with a different SHA FAILS.
func createPrivateRecoveryRef(ctx context.Context, repoMu *sync.Mutex, repo, runKey, candidateSHA string) (string, error) {
	if err := ValidateGitOID(candidateSHA); err != nil {
		return "", fmt.Errorf("invalid candidate_sha for recovery ref: %w", err)
	}
	recRef := RecoveryRefName(runKey)
	zeroOID := strings.Repeat("0", len(candidateSHA))

	if repoMu != nil {
		repoMu.Lock()
	}
	defer func() {
		if repoMu != nil {
			repoMu.Unlock()
		}
	}()

	_, refStderr, refErr := gitRunStdout(ctx, repo, "update-ref", "--no-deref", recRef, candidateSHA, zeroOID)
	if refErr != nil {
		// Acceptable ONLY if independently read and already equal to the exact intended commit.
		existing, _, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", recRef)
		if rErr == nil && existing == candidateSHA {
			return recRef, nil
		}
		return "", fmt.Errorf("git update-ref --no-deref %s failed (existing=%q): %v: %s", recRef, existing, refErr, refStderr)
	}
	verified, vStderr, vErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", recRef)
	if vErr != nil || verified != candidateSHA {
		return "", fmt.Errorf("verify recovery ref %s: got %q want %s (%v %s)", recRef, verified, candidateSHA, vErr, vStderr)
	}
	return recRef, nil
}

// recoverLostLeaseWorktree cancels shared work and NEVER deletes the worktree or mutates shared refs.
// If an exact committed OID is already known, bounded recovery creates only the private ref R;
// otherwise the worktree is retained untouched.
func recoverLostLeaseWorktree(ws *workSession, repoMu *sync.Mutex, ev EvidenceResult) (EvidenceResult, error) {
	ev.PreserveErr = ErrLeaseLostDuringPreserve.Error()
	ev.PreserveConfirmed = false
	if ws == nil || !ws.Isolated {
		return ev, ErrLeaseLostDuringPreserve
	}
	ws.ForbidCleanup()
	ev.RecoverablePath = ws.Dir

	if ev.SubjectSHA != "" && ValidateGitOID(ev.SubjectSHA) == nil {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		recRef, err := createPrivateRecoveryRef(rctx, repoMu, ws.Repo, ws.RunKey, ev.SubjectSHA)
		cancel()
		if err == nil {
			ev.RecoveryRef = recRef
		}
	}
	return ev, ErrLeaseLostDuringPreserve
}

func canonicalDiffArgs(baseSHA, candidateSHA string) []string {
	return []string{"diff", "--binary", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", baseSHA, candidateSHA, "--"}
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
			return recoverLostLeaseWorktree(ws, repoMu, ev)
		}
		ev.PreserveErr = err.Error()
		ev.PreserveConfirmed = false
		if ws != nil && ws.Isolated {
			ws.ForbidCleanup()
			ev.RecoverablePath = ws.Dir
		}
		return ev, err
	}

	if ws == nil || !ws.Isolated {
		ev.PreserveConfirmed = true
		return ev, nil
	}

	if !leaseOK() {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	}

	headSHA, hStderr, err := gitRunStdout(pctx, ws.Dir, "rev-parse", "HEAD")
	if err != nil || ValidateGitOID(headSHA) != nil {
		return failPreserve(fmt.Errorf("git rev-parse HEAD: %v: %s", err, hStderr))
	}
	ev.SubjectSHA = headSHA

	statusOut, stStderr, statusErr := gitRunStdout(pctx, ws.Dir, "status", "--porcelain")
	if statusErr != nil {
		return failPreserve(fmt.Errorf("git status --porcelain: %v: %s", statusErr, stStderr))
	}
	hasDirty := strings.TrimSpace(statusOut) != ""

	if !opts.IsBuilder {
		// Reviewer mode never creates builder commits or recovery refs.
		ev.PreserveConfirmed = !hasDirty
		if hasDirty {
			return failPreserve(errors.New("reviewer worktree was dirtied during execution"))
		}
		return ev, nil
	}

	if hasDirty {
		if !leaseOK() {
			return recoverLostLeaseWorktree(ws, repoMu, ev)
		}
		newSHA, err := commitDirtyWorktree(pctx, ws.Dir, opts.TaskID, opts.TurnID, opts.Attempt)
		if err != nil {
			return failPreserve(err)
		}
		ev.SubjectSHA = newSHA
		hasDirty = false
	}

	if !leaseOK() {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	}

	// Create private immutable recovery ref R = refs/loopd/recovery/<K> via --no-deref ZERO_OID CAS.
	// Runner NEVER updates refs/heads/loopd-work/* in v0.5.
	recRef, err := createPrivateRecoveryRef(pctx, repoMu, ws.Repo, ws.RunKey, ev.SubjectSHA)
	if err != nil {
		return failPreserve(err)
	}
	ev.RecoveryRef = recRef

	committedPastBase := ev.BaseSHA != "" && ev.SubjectSHA != "" && ev.SubjectSHA != ev.BaseSHA
	var allFilesChanged []string
	if committedPastBase {
		ev.StateChanged = true
		files, err := gitRunLines(pctx, ws.Dir, "diff", "--name-only", ev.BaseSHA, ev.SubjectSHA, "--")
		if err != nil {
			return failPreserve(fmt.Errorf("git diff --name-only: %w", err))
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

	artRoot, err := ResolveArtifactDir(pctx, ws.Repo, opts.ArtifactDir)
	if err != nil {
		return failPreserve(fmt.Errorf("resolve artifact dir: %w", err))
	}
	if artRoot == "" {
		return failPreserve(errors.New("artifact directory is empty"))
	}

	if !leaseOK() {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	}

	manifestRepoID := cmp.Or(strings.TrimSpace(opts.RepoID), "local")
	verVersion := cmp.Or(strings.TrimSpace(opts.VerifierVersion), "v1")
	digest, bundleDir, diffBytes, err := publishArtifactBundle(pctx, ws.Repo, ws.Dir, artRoot, ev.BaseSHA, ev.SubjectSHA, manifestRepoID, verVersion)
	if err != nil {
		return failPreserve(err)
	}
	ev.ArtifactDigest = digest
	ev.BundleDir = bundleDir
	ev.DiffBytes = diffBytes
	ev.ArtifactRefs = []string{"artifact://sha256/" + digest}
	ev.ArtChanged = ev.DiffBytes > 0 || len(allFilesChanged) > 0
	if strings.TrimSpace(opts.RepoID) != "" {
		ev.Candidate = &CandidateManifest{
			ArtifactDigest:  digest,
			BaseSHA:         ev.BaseSHA,
			CandidateSHA:    ev.SubjectSHA,
			RepoID:          strings.TrimSpace(opts.RepoID),
			VerifierVersion: verVersion,
		}
	}

	// Final lease check before declaring preservation confirmed.
	if !leaseOK() {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	}
	ev.PreserveConfirmed = true
	return ev, nil
}

// publishArtifactBundle writes diff.patch and canonical manifest.json into a private staging dir
// on the same filesystem, syncs/closes/verifies all writes, and atomically publishes to
// <artRoot>/sha256/<D>/ without ever overwriting an existing different bundle.
func publishArtifactBundle(ctx context.Context, repo, wtDir, artRoot, baseSHA, candidateSHA, repoID, verifierVersion string) (string, string, int64, error) {
	sha256Root := filepath.Join(artRoot, "sha256")
	if err := os.MkdirAll(sha256Root, 0o755); err != nil {
		return "", "", 0, fmt.Errorf("mkdir artifact sha256 root %s: %w", sha256Root, err)
	}
	stagingDir, err := os.MkdirTemp(sha256Root, ".staging-*")
	if err != nil {
		return "", "", 0, fmt.Errorf("mkdirtemp artifact staging: %w", err)
	}
	defer func() {
		if stagingDir != "" {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	diffPath := filepath.Join(stagingDir, "diff.patch")
	diffSHA, diffBytes, err := streamGitDiffToFile(ctx, wtDir, canonicalDiffArgs(baseSHA, candidateSHA), diffPath)
	if err != nil {
		return "", "", 0, fmt.Errorf("stream diff.patch: %w", err)
	}

	manifest := EvidenceManifest{
		BaseSHA:         baseSHA,
		CandidateSHA:    candidateSHA,
		DiffBytes:       diffBytes,
		DiffSHA256:      diffSHA,
		Format:          1,
		RepoID:          repoID,
		VerifierVersion: verifierVersion,
	}
	manifestBytes, err := SerializeCanonicalManifest(manifest)
	if err != nil {
		return "", "", 0, fmt.Errorf("serialize canonical manifest: %w", err)
	}
	digest := sha256HexBytes(manifestBytes)

	manifestPath := filepath.Join(stagingDir, "manifest.json")
	mf, err := os.OpenFile(manifestPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return "", "", 0, fmt.Errorf("create manifest.json: %w", err)
	}
	if _, err := mf.Write(manifestBytes); err != nil {
		_ = mf.Close()
		return "", "", 0, fmt.Errorf("write manifest.json: %w", err)
	}
	if err := mf.Sync(); err != nil {
		_ = mf.Close()
		return "", "", 0, fmt.Errorf("sync manifest.json: %w", err)
	}
	if err := mf.Close(); err != nil {
		return "", "", 0, fmt.Errorf("close manifest.json: %w", err)
	}

	finalDir := filepath.Join(sha256Root, digest)
	if err := os.Rename(stagingDir, finalDir); err != nil {
		// Target bundle already exists: NEVER replace it; independently verify it in full before reuse!
		if _, statErr := os.Lstat(finalDir); statErr == nil {
			if _, vErr := VerifyReviewBundle(ctx, repo, artRoot, candidateSHA, "artifact://sha256/"+digest, nil, repoID, baseSHA, verifierVersion); vErr != nil {
				return "", "", 0, fmt.Errorf("existing bundle %s failed verification: %w", finalDir, vErr)
			}
			existingRaw, rErr := os.ReadFile(filepath.Join(finalDir, "manifest.json"))
			if rErr != nil || !bytes.Equal(existingRaw, manifestBytes) {
				return "", "", 0, fmt.Errorf("existing bundle %s manifest mismatch", finalDir)
			}
			return digest, finalDir, diffBytes, nil
		}
		return "", "", 0, fmt.Errorf("publish artifact bundle %s: %w", finalDir, err)
	}
	stagingDir = "" // published cleanly
	return digest, finalDir, diffBytes, nil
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
	var syncErr error
	if runErr == nil {
		syncErr = f.Sync()
	}
	closeErr := f.Close()
	if runErr != nil {
		_ = os.Remove(destPath)
		return "", 0, runErr
	}
	if syncErr != nil {
		_ = os.Remove(destPath)
		return "", 0, syncErr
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

func normalizeProbeArgv(argv []string, worktreeDir string) []string {
	if worktreeDir == "" {
		return argv
	}
	norm := make([]string, len(argv))
	for i, a := range argv {
		norm[i] = strings.ReplaceAll(a, worktreeDir, "$WORKTREE")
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

func sha256HexFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", n, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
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
