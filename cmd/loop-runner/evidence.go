package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type EvidenceResult struct {
	BaseSHA      string   `json:"base_sha,omitempty"`
	SubjectSHA   string   `json:"subject_sha,omitempty"`
	Branch       string   `json:"branch,omitempty"`
	FilesChanged []string `json:"files_changed,omitempty"`
	BundleDir    string   `json:"bundle_dir,omitempty"`
	ArtifactRefs []string `json:"artifact_refs,omitempty"`
	DiffBytes    int      `json:"-"`
	StateChanged bool     `json:"-"`
	ArtChanged   bool     `json:"-"`
	PreserveErr  string   `json:"preserve_err,omitempty"`
}

type workSession struct {
	Dir      string
	Repo     string
	BaseDir  string
	BaseSHA  string
	Isolated bool
	repoMu   *sync.Mutex
	once     sync.Once
}

func (ws *workSession) Cleanup() {
	if ws == nil || !ws.Isolated {
		return
	}
	ws.once.Do(func() {
		if ws.repoMu != nil {
			ws.repoMu.Lock()
			defer ws.repoMu.Unlock()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "git", "-C", ws.Repo, "worktree", "remove", "--force", ws.Dir).Run()
		_ = os.RemoveAll(ws.BaseDir)
	})
}

func prepareWorkSession(ctx context.Context, repoMu *sync.Mutex, repo, workdir string, noWorktree bool, startRef string) (*workSession, error) {
	if repo == "" || noWorktree {
		return &workSession{Dir: cmp.Or(workdir, repo, "."), Repo: repo, Isolated: false}, nil
	}
	base, err := os.MkdirTemp("", "loop-runner-wt-*")
	if err != nil {
		return nil, err
	}
	wt := filepath.Join(base, "wt")
	if repoMu != nil {
		repoMu.Lock()
	}
	targetRef := "HEAD"
	if ref := strings.TrimSpace(startRef); ref != "" {
		if _, err := gitRun(ctx, repo, "rev-parse", "--verify", ref+"^{commit}"); err == nil {
			targetRef = ref
		}
	}
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "worktree", "add", "--detach", wt, targetRef).CombinedOutput()
	if repoMu != nil {
		repoMu.Unlock()
	}
	if err != nil {
		_ = os.RemoveAll(base)
		return nil, fmt.Errorf("git worktree add: %v: %s", err, strings.TrimSpace(string(out)))
	}
	baseSHA := ""
	if shaOut, shaErr := gitRun(ctx, wt, "rev-parse", "HEAD"); shaErr == nil {
		baseSHA = strings.TrimSpace(string(shaOut))
	}
	return &workSession{Dir: wt, Repo: repo, BaseDir: base, BaseSHA: baseSHA, Isolated: true, repoMu: repoMu}, nil
}

func preserveWorktreeAndBundle(ws *workSession, repoMu *sync.Mutex, preservePrefix, artifactDir, taskID, turnID string, attempt int, out Outcome, createBranch bool) EvidenceResult {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ev := EvidenceResult{}
	var diffBytes []byte

	if ws != nil && ws.Isolated {
		ev.BaseSHA = ws.BaseSHA
		if headOut, err := gitRun(ctx, ws.Dir, "rev-parse", "HEAD"); err == nil {
			ev.SubjectSHA = strings.TrimSpace(string(headOut))
		}
		statusOut, statusErr := gitRun(ctx, ws.Dir, "status", "--porcelain")
		hasDirty := statusErr == nil && len(strings.TrimSpace(string(statusOut))) > 0

		if hasDirty && createBranch {
			if _, err := gitRun(ctx, ws.Dir, "add", "-A"); err == nil {
				if _, diffErr := gitRun(ctx, ws.Dir, "diff", "--cached", "--quiet"); diffErr != nil {
					commitArgs := []string{"-c", "commit.gpgsign=false"}
					if nameOut, err := gitRun(ctx, ws.Dir, "config", "user.name"); err != nil || strings.TrimSpace(string(nameOut)) == "" {
						commitArgs = append(commitArgs, "-c", "user.name=loop-runner")
					}
					if emailOut, err := gitRun(ctx, ws.Dir, "config", "user.email"); err != nil || strings.TrimSpace(string(emailOut)) == "" {
						commitArgs = append(commitArgs, "-c", "user.email=loop-runner@local")
					}
					commitArgs = append(commitArgs, "commit", "--no-verify", "-m",
						fmt.Sprintf("loop-runner: preserve %s attempt %d (%s)", taskID, max(attempt, 1), turnID))
					if cOut, err := gitRun(ctx, ws.Dir, commitArgs...); err != nil {
						ev.PreserveErr = fmt.Sprintf("git commit: %v: %s", err, strings.TrimSpace(string(cOut)))
					}
				}
			}
			if headOut, err := gitRun(ctx, ws.Dir, "rev-parse", "HEAD"); err == nil {
				ev.SubjectSHA = strings.TrimSpace(string(headOut))
			}
			// Re-check dirtiness after commit.
			if st2, err := gitRun(ctx, ws.Dir, "status", "--porcelain"); err == nil {
				hasDirty = len(strings.TrimSpace(string(st2))) > 0
			}
		}

		committedPastBase := ev.BaseSHA != "" && ev.SubjectSHA != "" && ev.SubjectSHA != ev.BaseSHA
		if committedPastBase && createBranch && preservePrefix != "" {
			branch := preservePrefix + sanitizeRefPart(taskID) + "-a" + strconv.Itoa(max(attempt, 1))
			if repoMu != nil {
				repoMu.Lock()
			}
			refOut, refErr := gitRun(ctx, ws.Repo, "update-ref", "refs/heads/"+branch, ev.SubjectSHA)
			if repoMu != nil {
				repoMu.Unlock()
			}
			if refErr == nil {
				ev.Branch = branch
			} else if ev.PreserveErr == "" {
				ev.PreserveErr = fmt.Sprintf("git update-ref: %v: %s", refErr, strings.TrimSpace(string(refOut)))
			}
		}

		if hasDirty && !createBranch {
			ev.StateChanged = true
			_, _ = gitRun(ctx, ws.Dir, "add", "-A")
			if ev.BaseSHA != "" {
				if d, err := gitRun(ctx, ws.Dir, "diff", "--cached", ev.BaseSHA); err == nil {
					diffBytes = d
				}
				if names, err := gitRun(ctx, ws.Dir, "diff", "--cached", "--name-only", ev.BaseSHA); err == nil {
					ev.FilesChanged = splitNonEmptyLines(string(names))
					slices.Sort(ev.FilesChanged)
				}
			}
		} else if committedPastBase {
			ev.StateChanged = true
			if d, err := gitRun(ctx, ws.Dir, "diff", ev.BaseSHA+".."+ev.SubjectSHA); err == nil {
				diffBytes = d
			}
			if names, err := gitRun(ctx, ws.Dir, "diff", "--name-only", ev.BaseSHA+".."+ev.SubjectSHA); err == nil {
				ev.FilesChanged = splitNonEmptyLines(string(names))
				slices.Sort(ev.FilesChanged)
			}
		}
		ev.DiffBytes = len(diffBytes)
		ev.ArtChanged = ev.DiffBytes > 0 || len(ev.FilesChanged) > 0
	}

	if strings.TrimSpace(artifactDir) != "" {
		bundleDir := filepath.Join(artifactDir, sanitizeRefPart(taskID)+"-"+sanitizeRefPart(turnID))
		if err := os.MkdirAll(bundleDir, 0o755); err == nil {
			stdoutBytes := []byte(out.Output)
			stderrBytes := []byte(out.Stderr)
			diffSHA := sha256HexBytes(diffBytes)
			stdoutSHA := sha256HexBytes(stdoutBytes)
			stderrSHA := sha256HexBytes(stderrBytes)

			_ = os.WriteFile(filepath.Join(bundleDir, "diff.patch"), diffBytes, 0o644)
			_ = os.WriteFile(filepath.Join(bundleDir, "stdout.log"), stdoutBytes, 0o644)
			_ = os.WriteFile(filepath.Join(bundleDir, "stderr.log"), stderrBytes, 0o644)

			filesChanged := ev.FilesChanged
			if filesChanged == nil {
				filesChanged = []string{}
			}
			manifest := struct {
				TaskID       string            `json:"task_id"`
				TurnID       string            `json:"turn_id"`
				Branch       string            `json:"branch"`
				BaseSHA      string            `json:"base_sha"`
				SubjectSHA   string            `json:"subject_sha"`
				ExitCode     int               `json:"exit_code"`
				FilesChanged []string          `json:"files_changed"`
				SHA256       map[string]string `json:"sha256"`
			}{
				TaskID:       taskID,
				TurnID:       turnID,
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
			if manifestBytes, err := json.MarshalIndent(manifest, "", "  "); err == nil {
				manifestBytes = append(manifestBytes, '\n')
				manifestSHA := sha256HexBytes(manifestBytes)
				_ = os.WriteFile(filepath.Join(bundleDir, "manifest.json"), manifestBytes, 0o644)
				ev.BundleDir = bundleDir
				ev.ArtifactRefs = []string{
					"artifact://sha256/" + manifestSHA + "/manifest.json",
					"artifact://sha256/" + diffSHA + "/diff.patch",
				}
			}
		}
	}
	return ev
}

func buildProgressProbe(adapter string, argv []string, prompt string, out Outcome, ev EvidenceResult) M {
	actionKey := sha256HexBytes([]byte(adapter + "\x00" + strings.Join(argv, "\x00") + "\x00" + prompt))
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

func gitRun(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	return cmd.CombinedOutput()
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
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
