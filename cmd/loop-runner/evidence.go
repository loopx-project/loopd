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
	Repo, Workdir, StartRef, TaskID, TurnID string
	NoWorktree, RequireExactSHA             bool
}
type PreserveOpts struct {
	ArtifactDir, RepoID, VerifierVersion, TaskID, TurnID string
	Attempt                                              int
	IsBuilder                                            bool
	IsLeaseValid                                         func() bool
	PreserveTimeout                                      time.Duration
}
type workSession struct {
	Dir, Repo, GitCommonDir, RunDir, RunKey, TaskID, TurnID, BaseSHA, VerifiedSHA string
	Isolated, CleanupAllowed, cleaned                                             bool
	repoMu                                                                        *sync.Mutex
	mu                                                                            sync.Mutex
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
	if (!reGitOID40.MatchString(s) && !reGitOID64.MatchString(s)) || strings.Trim(s, "0") == "" {
		return fmt.Errorf("invalid git OID %q", s)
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
		if err := ValidateGitOID(in.CandidateSHA); err != nil || len(in.CandidateSHA) != oidWidth {
			return fmt.Errorf("invalid integration_of[%d].candidate_sha: %v", i, err)
		}
		if i > 0 && in.TaskID <= inputs[i-1].TaskID {
			return fmt.Errorf("integration_of must be strictly ascending unique ASCII task_id (%q <= %q)", in.TaskID, inputs[i-1].TaskID)
		}
	}
	return nil
}
func ValidateCandidateManifest(m CandidateManifest, allowIntegrated bool) error {
	if err := errors.Join(ValidateRepoID(m.RepoID), ValidateGitOID(m.BaseSHA), ValidateGitOID(m.CandidateSHA), ValidateSHA256Hex(m.ArtifactDigest), ValidateVerifierVersion(m.VerifierVersion)); err != nil {
		return err
	}
	if len(m.BaseSHA) != len(m.CandidateSHA) {
		return fmt.Errorf("base_sha and candidate_sha OID widths differ (%d vs %d)", len(m.BaseSHA), len(m.CandidateSHA))
	}
	if m.IntegrationOf != nil {
		if !allowIntegrated {
			return errors.New("integration_of is forbidden on leaf candidate")
		}
		return ValidateIntegrationInputs(m.IntegrationOf, len(m.CandidateSHA))
	}
	return nil
}

// UnmarshalJSON enforces strict CandidateManifest JSON shape (no extra/duplicate keys,
// exact string field types, strict 2-key integration_of entries) before accepting a candidate.
func (m *CandidateManifest) UnmarshalJSON(data []byte) error {
	cm, err := parseStrictCandidateJSON(data)
	if err != nil {
		return err
	}
	*m = *cm
	return nil
}
func SerializeCanonicalManifest(m EvidenceManifest) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
func ComputeRunKey(taskID, turnID string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(taskID + "\x00" + turnID))
	return hex.EncodeToString(h.Sum(nil))
}
func RecoveryRefName(runKey string) string { return "refs/loopd/recovery/" + runKey }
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
	tmpPath := filepath.Join(filepath.Dir(path), ".tmp-"+strings.ToLower(rand.Text()[:12]))
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	_, wErr := f.Write(data)
	var sErr error
	if wErr == nil {
		sErr = f.Sync()
	}
	cErr := f.Close()
	if err := cmp.Or(wErr, sErr, cErr); err != nil {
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
	defer ws.mu.Unlock()
	if !allowed {
		ws.CleanupAllowed = false
	}
	if ws.RunDir == "" {
		return errors.New("isolated workSession missing run dir")
	}
	marker := runStateMarker{PID: os.Getpid(), TaskID: ws.TaskID, TurnID: ws.TurnID, WorktreePath: ws.Dir, CleanupAllowed: allowed}
	if err := writeRunStateMarker(ws.RunDir, marker); err != nil {
		ws.CleanupAllowed = false
		return err
	}
	ws.CleanupAllowed = allowed
	return nil
}

func parseRunStateMarker(raw []byte, wantRunKey, wantWT string) (runStateMarker, error) {
	if err := ValidateSHA256Hex(wantRunKey); err != nil {
		return runStateMarker{}, fmt.Errorf("invalid run key %q", wantRunKey)
	}
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		return runStateMarker{}, err
	}
	if len(obj) != 5 {
		return runStateMarker{}, fmt.Errorf("state.json expected 5 fields, got %d", len(obj))
	}
	pidNum, ok := obj["pid"].(json.Number)
	if !ok {
		return runStateMarker{}, errors.New("state.json invalid pid")
	}
	pid, err := pidNum.Int64()
	if err != nil || pid <= 0 {
		return runStateMarker{}, errors.New("state.json pid must be positive integer")
	}
	taskID, ok1 := obj["task_id"].(string)
	turnID, ok2 := obj["turn_id"].(string)
	wtPath, ok3 := obj["worktree_path"].(string)
	allowed, ok4 := obj["cleanup_allowed"].(bool)
	if !ok1 || !ok2 || !ok3 || !ok4 || taskID == "" || turnID == "" || wtPath == "" {
		return runStateMarker{}, errors.New("state.json missing or invalid fields")
	}
	if wtPath != wantWT {
		return runStateMarker{}, fmt.Errorf("state.json worktree_path %q != %q", wtPath, wantWT)
	}
	if ComputeRunKey(taskID, turnID) != wantRunKey {
		return runStateMarker{}, errors.New("state.json task_id/turn_id run-key mismatch")
	}
	return runStateMarker{PID: int(pid), TaskID: taskID, TurnID: turnID, WorktreePath: wtPath, CleanupAllowed: allowed}, nil
}

func (ws *workSession) AllowCleanup() error {
	return ws.setCleanupAllowed(true)
}

func (ws *workSession) ForbidCleanup() error {
	return ws.setCleanupAllowed(false)
}

// Cleanup removes the managed worktree ONLY when cleanup_allowed is positively true
// both in memory and in strictly validated state.json AND the worktree is clean.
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
	marker, err := parseRunStateMarker(raw, ws.RunKey, ws.Dir)
	if err != nil || !marker.CleanupAllowed || marker.TaskID != ws.TaskID || marker.TurnID != ws.TurnID {
		return fmt.Errorf("refusing cleanup: invalid or unconfirmed state.json (%v)", err)
	}
	wtInfo, statErr := os.Lstat(ws.Dir)
	if statErr == nil {
		if !wtInfo.IsDir() || wtInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("refusing cleanup: worktree path is not a regular directory")
		}
		stCtx, stCancel := context.WithTimeout(context.Background(), 10*time.Second)
		stOut, stStderr, stErr := gitRunStdout(stCtx, ws.Dir, "status", "--porcelain", "--untracked-files=all")
		stCancel()
		if stErr != nil {
			return fmt.Errorf("refusing cleanup: git status failed: %v: %s", stErr, stStderr)
		}
		if stOut != "" {
			return errors.New("refusing cleanup: worktree has unpreserved dirty files")
		}
		if ws.VerifiedSHA != "" {
			hCtx, hCancel := context.WithTimeout(context.Background(), 5*time.Second)
			headSHA, hStderr, hErr := gitRunStdout(hCtx, ws.Dir, "rev-parse", "HEAD")
			hCancel()
			if hErr != nil || headSHA != ws.VerifiedSHA {
				return fmt.Errorf("refusing cleanup: reviewer worktree HEAD %q != %s (%v %s)", headSHA, ws.VerifiedSHA, hErr, hStderr)
			}
		}
		if ws.repoMu != nil {
			ws.repoMu.Lock()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_, stderr, rmErr := gitRunStdout(ctx, ws.Repo, "worktree", "remove", ws.Dir)
		cancel()
		if ws.repoMu != nil {
			ws.repoMu.Unlock()
		}
		if rmErr != nil {
			return fmt.Errorf("git worktree remove %s: %v: %s", ws.Dir, rmErr, stderr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("refusing cleanup: lstat worktree %s: %w", ws.Dir, statErr)
	}
	if err := os.RemoveAll(ws.RunDir); err != nil {
		return fmt.Errorf("remove run dir %s: %w", ws.RunDir, err)
	}
	ws.cleaned = true
	return nil
}

// SweepOrphanWorktrees reaps ONLY dead-PID, strictly validated cleanup_allowed, clean worktrees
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
	logRetain := func(format string, args ...any) {
		if logger != nil {
			logger.Printf("startup sweep: retaining "+format, args...)
		}
	}
	for _, entry := range entries {
		runDir := filepath.Join(runsRoot, entry.Name())
		lst, lErr := os.Lstat(runDir)
		if lErr != nil || !lst.IsDir() || lst.Mode()&os.ModeSymlink != 0 {
			continue
		}
		expectedWT := filepath.Join(runDir, "worktree")
		statePath := filepath.Join(runDir, runStateFilename)
		stInfo, stErr := os.Lstat(statePath)
		if stErr != nil || !stInfo.Mode().IsRegular() {
			logRetain("run dir without valid state.json: %s", runDir)
			continue
		}
		raw, err := os.ReadFile(statePath)
		if err != nil {
			logRetain("unreadable state.json in %s: %v", runDir, err)
			continue
		}
		marker, err := parseRunStateMarker(raw, entry.Name(), expectedWT)
		if err != nil {
			logRetain("invalid state.json in %s: %v", runDir, err)
			continue
		}
		if !marker.CleanupAllowed {
			logRetain("unconfirmed/recovery worktree %s (task=%s turn=%s)", marker.WorktreePath, marker.TaskID, marker.TurnID)
			continue
		}
		if marker.PID == selfPID || !errors.Is(syscall.Kill(marker.PID, 0), syscall.ESRCH) {
			continue
		}
		wtInfo, wtStatErr := os.Lstat(expectedWT)
		if wtStatErr == nil {
			if !wtInfo.IsDir() || wtInfo.Mode()&os.ModeSymlink != 0 {
				logRetain("non-dir/symlink worktree %s", expectedWT)
				continue
			}
			sctx, scancel := context.WithTimeout(ctx, 10*time.Second)
			stOut, _, gitStErr := gitRunStdout(sctx, expectedWT, "status", "--porcelain", "--untracked-files=all")
			scancel()
			if gitStErr != nil || stOut != "" {
				logRetain("dirty or unreadable worktree %s", expectedWT)
				continue
			}
			rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
			_, stderr, rmErr := gitRunStdout(rctx, repo, "worktree", "remove", expectedWT)
			rcancel()
			if rmErr != nil {
				errs = append(errs, fmt.Errorf("sweep %s: %v: %s", expectedWT, rmErr, stderr))
				continue
			}
		} else if !errors.Is(wtStatErr, os.ErrNotExist) {
			logRetain("unreadable worktree path %s: %v", expectedWT, wtStatErr)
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
	if opts.RequireExactSHA || ref != "" {
		if repoMu != nil {
			repoMu.Lock()
		}
		resolvedSHA, stderr, rErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
		if repoMu != nil {
			repoMu.Unlock()
		}
		if rErr != nil || resolvedSHA == "" || (opts.RequireExactSHA && resolvedSHA != ref) {
			return nil, &TargetRefError{Ref: ref, Err: fmt.Errorf("commit unresolved or mismatched (got %q err=%v %s)", resolvedSHA, rErr, stderr)}
		}
		targetCommit = resolvedSHA
	}

	runsRoot := filepath.Join(gitCommonDir, "loopd", "runs")
	if err := os.MkdirAll(runsRoot, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir runs root %s: %w", runsRoot, err)
	}
	runKey := ComputeRunKey(opts.TaskID, opts.TurnID)
	runDir := filepath.Join(runsRoot, runKey)
	wt := filepath.Join(runDir, "worktree")
	if err := os.Mkdir(runDir, 0o755); err != nil {
		return nil, fmt.Errorf("reserve run dir %s: %w", runDir, err)
	}
	if err := writeRunStateMarker(runDir, runStateMarker{PID: os.Getpid(), TaskID: opts.TaskID, TurnID: opts.TurnID, WorktreePath: wt}); err != nil {
		_ = os.Remove(runDir)
		return nil, fmt.Errorf("write run state marker: %w", err)
	}
	ws := &workSession{Dir: wt, Repo: repo, GitCommonDir: gitCommonDir, RunDir: runDir, RunKey: runKey, TaskID: opts.TaskID, TurnID: opts.TurnID, Isolated: true, repoMu: repoMu}

	if repoMu != nil {
		repoMu.Lock()
	}
	_, stderr, addErr := gitRunStdout(ctx, repo, "worktree", "add", "--detach", wt, targetCommit)
	if repoMu != nil {
		repoMu.Unlock()
	}
	if addErr != nil {
		// Remove ONLY a provably never-created empty run directory; retain ambiguous setup failures!
		if _, lErr := os.Lstat(wt); errors.Is(lErr, os.ErrNotExist) {
			_ = os.Remove(filepath.Join(runDir, runStateFilename))
			_ = os.Remove(runDir)
			return nil, fmt.Errorf("git worktree add: %v: %s", addErr, stderr)
		}
		return ws, fmt.Errorf("git worktree add (retained %s): %v: %s", wt, addErr, stderr)
	}

	actualHEAD, headStderr, headErr := gitRunStdout(ctx, wt, "rev-parse", "HEAD")
	if headErr != nil || ValidateGitOID(actualHEAD) != nil {
		return ws, fmt.Errorf("git rev-parse HEAD in worktree (retained %s): %v: %s", wt, headErr, headStderr)
	}
	if opts.RequireExactSHA && actualHEAD != targetCommit {
		return ws, fmt.Errorf("worktree HEAD mismatch: got %s want %s", actualHEAD, targetCommit)
	}
	ws.BaseSHA = actualHEAD
	if opts.RequireExactSHA {
		ws.VerifiedSHA = actualHEAD
	}
	return ws, nil
}

func isGitExitCode(err error, code int) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() == code
}

func gitConfigGet(ctx context.Context, dir, key string) (string, error) {
	out, stderr, err := gitRunStdout(ctx, dir, "config", "--get", key)
	if err != nil {
		if isGitExitCode(err, 1) && stderr == "" {
			return "", nil
		}
		return "", fmt.Errorf("git config --get %s: %v: %s", key, err, stderr)
	}
	return out, nil
}

// ensureDetachedHEAD guarantees HEAD is strictly detached before committing so an adapter
// that switched branches can NEVER advance an attached branch ref.
func ensureDetachedHEAD(ctx context.Context, dir, fallbackOID string) error {
	sym, symStderr, symErr := gitRunStdout(ctx, dir, "symbolic-ref", "--quiet", "HEAD")
	if symErr != nil {
		if isGitExitCode(symErr, 1) && symStderr == "" {
			return nil
		}
		return fmt.Errorf("git symbolic-ref HEAD: %v: %s", symErr, symStderr)
	}
	curOID, _, curErr := gitRunStdout(ctx, dir, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
	if curErr != nil || ValidateGitOID(curOID) != nil {
		if ValidateGitOID(fallbackOID) != nil {
			return fmt.Errorf("worktree HEAD attached to unborn branch %q with no base OID", sym)
		}
		curOID = fallbackOID
	}
	if _, uStderr, uErr := gitRunStdout(ctx, dir, "update-ref", "--no-deref", "HEAD", curOID); uErr != nil {
		return fmt.Errorf("detach HEAD from %q: %v: %s", sym, uErr, uStderr)
	}
	if sym2, s2Stderr, s2Err := gitRunStdout(ctx, dir, "symbolic-ref", "--quiet", "HEAD"); s2Err == nil || !isGitExitCode(s2Err, 1) || s2Stderr != "" {
		return fmt.Errorf("HEAD still attached (%q) after detach: %v: %s", sym2, s2Err, s2Stderr)
	}
	return nil
}

func commitDirtyWorktree(ctx context.Context, dir, baseSHA, taskID, turnID string, attempt int) (string, error) {
	if err := ensureDetachedHEAD(ctx, dir, baseSHA); err != nil {
		return "", err
	}
	if _, stderr, err := gitRunStdout(ctx, dir, "add", "-A"); err != nil {
		return "", fmt.Errorf("git add -A: %v: %s", err, stderr)
	}
	_, diffStderr, diffErr := gitRunStdout(ctx, dir, "diff", "--cached", "--quiet")
	if diffErr != nil {
		if !isGitExitCode(diffErr, 1) {
			return "", fmt.Errorf("git diff --cached --quiet: %v: %s", diffErr, diffStderr)
		}
		commitArgs := []string{"-c", "commit.gpgsign=false"}
		nameVal, err := gitConfigGet(ctx, dir, "user.name")
		if err != nil {
			return "", err
		}
		if nameVal == "" {
			commitArgs = append(commitArgs, "-c", "user.name=loop-runner")
		}
		emailVal, err := gitConfigGet(ctx, dir, "user.email")
		if err != nil {
			return "", err
		}
		if emailVal == "" {
			commitArgs = append(commitArgs, "-c", "user.email=loop-runner@local")
		}
		commitArgs = append(commitArgs, "commit", "--no-verify", "-m",
			fmt.Sprintf("loop-runner: preserve %s attempt %d (%s)", taskID, max(attempt, 1), turnID))
		if _, cStderr, err := gitRunStdout(ctx, dir, commitArgs...); err != nil {
			return "", fmt.Errorf("git commit: %v: %s", err, cStderr)
		}
	}
	headSHA, hStderr, err := gitRunStdout(ctx, dir, "rev-parse", "HEAD")
	if err != nil || ValidateGitOID(headSHA) != nil {
		return "", fmt.Errorf("git rev-parse HEAD after commit: %v: %s", err, hStderr)
	}
	st2, stStderr, err := gitRunStdout(ctx, dir, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return "", fmt.Errorf("git status after commit: %v: %s", err, stStderr)
	}
	if st2 != "" {
		return "", fmt.Errorf("worktree remains dirty after commit: %s", st2)
	}
	return headSHA, nil
}

func verifyDirectRef(ctx context.Context, repo, recRef, wantSHA string) error {
	sym, symStderr, symErr := gitRunStdout(ctx, repo, "symbolic-ref", "--quiet", recRef)
	if symErr == nil {
		return fmt.Errorf("recovery ref %s is symbolic (-> %s)", recRef, sym)
	}
	if !isGitExitCode(symErr, 1) || symStderr != "" {
		return fmt.Errorf("git symbolic-ref %s: %v: %s", recRef, symErr, symStderr)
	}
	got, vStderr, vErr := gitRunStdout(ctx, repo, "rev-parse", "--verify", "--quiet", recRef)
	if vErr != nil || got != wantSHA {
		return fmt.Errorf("verify recovery ref %s: got %q want %s (%v %s)", recRef, got, wantSHA, vErr, vStderr)
	}
	return nil
}

// createPrivateRecoveryRef creates refs/loopd/recovery/<K> using strict create-only CAS
// (git update-ref --no-deref R <sha> <ZERO_OID>) and independently verifies the direct ref OID.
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
		if vErr := verifyDirectRef(ctx, repo, recRef, candidateSHA); vErr == nil {
			return recRef, nil
		}
		return "", fmt.Errorf("git update-ref --no-deref %s failed: %v: %s", recRef, refErr, refStderr)
	}
	if err := verifyDirectRef(ctx, repo, recRef, candidateSHA); err != nil {
		return "", err
	}
	return recRef, nil
}

// recoverLostLeaseWorktree cancels shared work and NEVER deletes the worktree or mutates shared refs.
func recoverLostLeaseWorktree(ws *workSession, repoMu *sync.Mutex, ev EvidenceResult) (EvidenceResult, error) {
	ev.PreserveErr = ErrLeaseLostDuringPreserve.Error()
	ev.PreserveConfirmed = false
	if ws == nil || !ws.Isolated {
		return ev, ErrLeaseLostDuringPreserve
	}
	var markerErr error
	if err := ws.ForbidCleanup(); err != nil {
		markerErr = fmt.Errorf("forbid cleanup marker: %w", err)
		ev.PreserveErr += "; " + markerErr.Error()
	}
	ev.RecoverablePath = ws.Dir

	if ev.SubjectSHA != "" && ValidateGitOID(ev.SubjectSHA) == nil {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		recRef, err := createPrivateRecoveryRef(rctx, repoMu, ws.Repo, ws.RunKey, ev.SubjectSHA)
		cancel()
		if err == nil {
			ev.RecoveryRef = recRef
		}
	}
	return ev, errors.Join(ErrLeaseLostDuringPreserve, markerErr)
}

func canonicalDiffArgs(baseSHA, candidateSHA string) []string {
	return []string{"diff", "--binary", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", baseSHA, candidateSHA, "--"}
}

func preserveWorktreeAndBundle(ctx context.Context, ws *workSession, repoMu *sync.Mutex, opts PreserveOpts, out Outcome) (EvidenceResult, error) {
	pctx, cancel := context.WithTimeout(ctx, cmp.Or(opts.PreserveTimeout, 20*time.Second))
	defer cancel()

	// Separate fence ownership (ctx + IsLeaseValid) from the local preservation deadline (pctx).
	leaseValid := func() bool {
		return ctx.Err() == nil && (opts.IsLeaseValid == nil || opts.IsLeaseValid())
	}

	ev := EvidenceResult{}
	if ws != nil && ws.Isolated {
		ev.WorktreeDir = ws.Dir
		ev.BaseSHA = ws.BaseSHA
	}

	failPreserve := func(err error) (EvidenceResult, error) {
		if !leaseValid() {
			return recoverLostLeaseWorktree(ws, repoMu, ev)
		}
		ev.PreserveConfirmed = false
		if ws != nil && ws.Isolated {
			if mErr := ws.ForbidCleanup(); mErr != nil {
				err = errors.Join(err, fmt.Errorf("forbid cleanup marker: %w", mErr))
			}
			ev.RecoverablePath = ws.Dir
		}
		ev.PreserveErr = err.Error()
		return ev, err
	}
	checkStage := func() (bool, error) {
		if !leaseValid() {
			return false, ErrLeaseLostDuringPreserve
		}
		if pctx.Err() != nil {
			return true, fmt.Errorf("preserve deadline exceeded: %w", pctx.Err())
		}
		return true, nil
	}

	if ws == nil || !ws.Isolated {
		ev.PreserveConfirmed = true
		return ev, nil
	}
	if ok, err := checkStage(); !ok {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	} else if err != nil {
		return failPreserve(err)
	}

	headSHA, hStderr, err := gitRunStdout(pctx, ws.Dir, "rev-parse", "HEAD")
	if err != nil || ValidateGitOID(headSHA) != nil {
		return failPreserve(fmt.Errorf("git rev-parse HEAD: %v: %s", err, hStderr))
	}
	ev.SubjectSHA = headSHA

	statusOut, stStderr, statusErr := gitRunStdout(pctx, ws.Dir, "status", "--porcelain", "--untracked-files=all")
	if statusErr != nil {
		return failPreserve(fmt.Errorf("git status --porcelain --untracked-files=all: %v: %s", statusErr, stStderr))
	}
	hasDirty := statusOut != ""

	if !opts.IsBuilder {
		if hasDirty {
			return failPreserve(errors.New("reviewer worktree was dirtied during execution"))
		}
		ev.PreserveConfirmed = true
		return ev, nil
	}

	if hasDirty {
		if ok, err := checkStage(); !ok {
			return recoverLostLeaseWorktree(ws, repoMu, ev)
		} else if err != nil {
			return failPreserve(err)
		}
		newSHA, err := commitDirtyWorktree(pctx, ws.Dir, ev.BaseSHA, opts.TaskID, opts.TurnID, opts.Attempt)
		if err != nil {
			return failPreserve(err)
		}
		ev.SubjectSHA = newSHA
	}

	if ok, err := checkStage(); !ok {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	} else if err != nil {
		return failPreserve(err)
	}

	// Create private immutable recovery ref R = refs/loopd/recovery/<K> via --no-deref ZERO_OID CAS.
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

	if ok, err := checkStage(); !ok {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	} else if err != nil {
		return failPreserve(err)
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

	if ok, err := checkStage(); !ok {
		return recoverLostLeaseWorktree(ws, repoMu, ev)
	} else if err != nil {
		return failPreserve(err)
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
		BaseSHA: baseSHA, CandidateSHA: candidateSHA, DiffBytes: diffBytes, DiffSHA256: diffSHA,
		Format: 1, RepoID: repoID, VerifierVersion: verifierVersion,
	}
	manifestBytes, err := SerializeCanonicalManifest(manifest)
	if err != nil {
		return "", "", 0, fmt.Errorf("serialize canonical manifest: %w", err)
	}
	digest := sha256HexBytes(manifestBytes)
	if err := writeFileAtomic(filepath.Join(stagingDir, "manifest.json"), manifestBytes, 0o644); err != nil {
		return "", "", 0, fmt.Errorf("write manifest.json: %w", err)
	}

	finalDir := filepath.Join(sha256Root, digest)
	if err := os.Rename(stagingDir, finalDir); err != nil {
		// Target bundle already exists: NEVER replace it; independently verify it in full before reuse!
		if _, statErr := os.Lstat(finalDir); statErr == nil {
			existingM, vErr := VerifyReviewBundle(ctx, repo, artRoot, candidateSHA, "artifact://sha256/"+digest, nil, repoID, baseSHA, verifierVersion)
			if vErr != nil {
				return "", "", 0, fmt.Errorf("existing bundle %s failed verification: %w", finalDir, vErr)
			}
			existingCanon, cErr := SerializeCanonicalManifest(*existingM)
			if cErr != nil || !bytes.Equal(existingCanon, manifestBytes) {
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

func newGitCmd(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = sanitizedSubprocessEnv()
	return cmd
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
	cmd := newGitCmd(ctx, dir, args...)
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
	cmd := newGitCmd(ctx, dir, args...)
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
	cmd := newGitCmd(ctx, dir, args...)
	var outBuf bytes.Buffer
	lb := &limitedBuffer{buf: &outBuf, limit: maxGitMetaOutputBytes}
	errBuf := &cappedBuf{cap: maxGitStderrBytes}
	cmd.Stdout = lb
	cmd.Stderr = errBuf
	err := cmd.Run()
	if err == nil && lb.truncated {
		err = fmt.Errorf("git %s output exceeded %d bytes", strings.Join(args, " "), maxGitMetaOutputBytes)
	}
	return strings.TrimSpace(outBuf.String()), strings.TrimSpace(string(errBuf.buf)), err
}

type limitedBuffer struct {
	buf       *bytes.Buffer
	limit     int
	truncated bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.limit - l.buf.Len()
	if rem > 0 {
		if len(p) <= rem {
			_, _ = l.buf.Write(p)
		} else {
			_, _ = l.buf.Write(p[:rem])
			l.truncated = true
		}
	} else if len(p) > 0 {
		l.truncated = true
	}
	return len(p), nil
}

func normalizeWorktreePathArg(arg, wt string) string {
	var b strings.Builder
	for i := 0; i < len(arg); {
		idx := strings.Index(arg[i:], wt)
		if idx < 0 {
			b.WriteString(arg[i:])
			break
		}
		pos := i + idx
		end := pos + len(wt)
		leftOK := pos == 0 || arg[pos-1] == '=' || arg[pos-1] == ':' || arg[pos-1] == ' ' || arg[pos-1] == '\t'
		rightOK := end == len(arg) || arg[end] == '/' || arg[end] == '\\' || arg[end] == ':'
		if leftOK && rightOK {
			b.WriteString(arg[i:pos])
			b.WriteString("$WORKTREE")
			i = end
		} else {
			b.WriteString(arg[i : pos+1])
			i = pos + 1
		}
	}
	return b.String()
}

func normalizeProbeArgv(argv []string, worktreeDir string) []string {
	wt := filepath.Clean(worktreeDir)
	if worktreeDir == "" || wt == "." || wt == string(filepath.Separator) {
		return argv
	}
	norm := make([]string, len(argv))
	for i, a := range argv {
		norm[i] = normalizeWorktreePathArg(a, wt)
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

func sha256HexOpenedFile(f *os.File) (string, int64, error) {
	h := sha256.New()
	n, copyErr := io.Copy(h, f)
	closeErr := f.Close()
	if copyErr != nil {
		return "", n, copyErr
	}
	if closeErr != nil {
		return "", n, closeErr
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
