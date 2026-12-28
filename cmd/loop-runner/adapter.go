package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

type Task struct {
	ID, Title, Status, Role string
	GoalID                  string             `json:"goal_id"`
	Tags                    []string           `json:"tags"`
	DependsOn               []string           `json:"depends_on"`
	AttemptCount            int                `json:"attempt_count"`
	Payload                 M                  `json:"payload"`
	Result                  M                  `json:"result"`
	Candidate               *CandidateManifest `json:"candidate"`
}
type Outcome struct {
	Status, FailureClass, Reason, Output, Stderr string
	RetryAfterS, ExitCode                        int
	Truncated                                    bool
}

var (
	reRetryAfter = regexp.MustCompile(`(?i)retry-after\s*[:=]\s*(\d+)`)
	reResetsIn   = regexp.MustCompile(`(?i)resets\s+in\s+((?:\d+\s*[hms]\s*)+)`)
	reDurPart    = regexp.MustCompile(`(?i)(\d+)\s*([hms])`)
	failRules    = []struct {
		re          *regexp.Regexp
		st, fc, rsn string
	}{
		{regexp.MustCompile(`(?i)context_length|maximum context length|max_tokens|output_budget_exhausted`), "handover", "retryable", "context_handover"},
		{regexp.MustCompile(`(?i)(?:http(?:/\d(?:\.\d)?)?\s+401\b|status(?:\s+code)?\s*[:=]?\s*401\b|\b401\s+(?:unauthorized|invalid_api_key|authentication))|invalid_api_key|insufficient_quota|usage_limit_exceeded|unsupported_model|failed to authenticate|oauth.*expired|model.*is not supported`), "failed", "fatal", "fatal_host_error"},
		{regexp.MustCompile(`(?i)(?:http(?:/\d(?:\.\d)?)?\s+429\b|status(?:\s+code)?\s*[:=]?\s*429\b|\b429\s+(?:rate|too many))|rate[ _]limit|too many requests`), "failed", "retryable", "rate_limited"},
		{regexp.MustCompile(`(?i)(?:http(?:/\d(?:\.\d)?)?\s+50[0-4]\b|status(?:\s+code)?\s*[:=]?\s*50[0-4]\b)|-32001|overloaded|at capacity|stream_disconnected|executor_timeout|timed? ?out`), "failed", "retryable", "transient_host_error"},
	}
)

// filterCredentialEnv strips daemon/client credential variables from any env slice.
func filterCredentialEnv(base []string, extra ...string) []string {
	env := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if k == "LOOPD_AUTH_TOKEN" || k == "LOOPD_ADMIN_TOKEN" {
			continue
		}
		env = append(env, kv)
	}
	return append(env, extra...)
}

// sanitizedSubprocessEnv copies os.Environ() while stripping daemon/client credential variables.
func sanitizedSubprocessEnv(extra ...string) []string {
	return filterCredentialEnv(os.Environ(), extra...)
}

func BuildAdapterCmd(adapter, dir, cmdTpl string, task Task) ([]string, string, error) {
	p, _ := task.Payload["prompt"].(string)
	if strings.TrimSpace(p) == "" && len(task.Payload) > 0 {
		b, _ := json.Marshal(task.Payload)
		p = string(b)
	}
	prompt := strings.TrimSpace(task.Title + "\n\n" + p)
	switch adapter {
	case "codex":
		args := []string{"codex", "exec", "--sandbox", cmp.Or(os.Getenv("LOOP_CODEX_SANDBOX"), "workspace-write"), "-C", dir}
		if m := strings.TrimSpace(os.Getenv("LOOP_CODEX_MODEL")); m != "" {
			args = append(args, "-m", m)
		}
		return append(args, "--json", "--ephemeral", "-"), prompt, nil
	case "claude":
		args := []string{"claude", "-p", "--output-format", "json", "--no-session-persistence", "--permission-mode", "acceptEdits"}
		if m := strings.TrimSpace(os.Getenv("LOOP_CLAUDE_MODEL")); m != "" {
			args = append(args, "--model", m)
		}
		return args, prompt, nil
	case "cmd":
		if c, _ := task.Payload["cmd"].(string); strings.TrimSpace(cmp.Or(c, cmdTpl)) != "" {
			return []string{"sh", "-c", strings.TrimSpace(cmp.Or(c, cmdTpl))}, prompt, nil
		}
		return nil, "", errors.New("cmd adapter requires --cmd-template or task.payload.cmd")
	}
	return nil, "", fmt.Errorf("unsupported adapter %q (want codex|claude|cmd)", adapter)
}

func ParseRetryAfterS(text string) int {
	if m := reRetryAfter.FindStringSubmatch(text); len(m) == 2 {
		n, _ := strconv.Atoi(m[1])
		return max(n, 0)
	} else if m := reResetsIn.FindStringSubmatch(text); len(m) == 2 {
		total := 0
		for _, p := range reDurPart.FindAllStringSubmatch(m[1], -1) {
			n, _ := strconv.Atoi(p[1])
			total += n * map[string]int{"h": 3600, "m": 60, "s": 1}[strings.ToLower(p[2])]
		}
		return total
	}
	return 0
}

// extractStructuredErrorText pulls error fields from JSON / NDJSON stdout lines so
// random numbers in ordinary stdout prose (e.g., "401 items") do not poison host error classification.
func extractStructuredErrorText(stdout string) string {
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		return ""
	}
	var parts []string
	collectObj := func(obj map[string]any) {
		isErrObj := false
		if b, ok := obj["is_error"].(bool); ok && b {
			isErrObj = true
		}
		if t, ok := obj["type"].(string); ok && strings.Contains(strings.ToLower(t), "error") {
			isErrObj = true
		}
		if _, ok := obj["error"]; ok {
			isErrObj = true
		}
		if _, ok := obj["code"]; ok {
			isErrObj = true
		}
		if _, ok := obj["reason"]; ok {
			isErrObj = true
		}
		if !isErrObj {
			return
		}
		for _, k := range []string{"error", "code", "reason", "message", "detail", "result"} {
			v, exists := obj[k]
			if !exists || v == nil {
				continue
			}
			switch x := v.(type) {
			case string:
				if strings.TrimSpace(x) != "" {
					parts = append(parts, x)
				}
			case float64:
				parts = append(parts, strconv.FormatInt(int64(x), 10))
			default:
				if b, err := json.Marshal(x); err == nil {
					parts = append(parts, string(b))
				}
			}
		}
	}

	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		var obj map[string]any
		if json.Unmarshal([]byte(trimmed), &obj) == nil {
			collectObj(obj)
		}
	}
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var obj map[string]any
		if json.Unmarshal([]byte(line), &obj) == nil {
			collectObj(obj)
		}
	}
	return strings.Join(parts, "\n")
}

func ClassifyOutcome(res ProcResult) Outcome {
	if res.ExitCode == 0 && res.Err == nil && !res.Killed {
		return Outcome{Status: "completed", Reason: "ok", Output: res.Stdout, Stderr: res.Stderr, Truncated: res.Truncated}
	}
	out := Outcome{
		Status:       "outcome_unknown",
		FailureClass: "outcome_unknown",
		Reason:       "unrecognized_host_outcome",
		Output:       res.Stdout,
		Stderr:       res.Stderr,
		ExitCode:     res.ExitCode,
		Truncated:    res.Truncated,
	}
	if !res.Killed && res.ExitCode == -1 && (errors.Is(res.Err, exec.ErrNotFound) || errors.Is(res.Err, os.ErrNotExist) || errors.Is(res.Err, os.ErrPermission)) {
		out.Status, out.FailureClass, out.Reason = "failed", "fatal", "fatal_host_error"
		return out
	}
	if errors.Is(res.Err, exec.ErrWaitDelay) {
		out.Reason = "wait_delay_exceeded"
		return out
	}

	errStr := ""
	if res.Err != nil {
		errStr = res.Err.Error()
	}
	structuredOut := extractStructuredErrorText(res.Stdout)
	errSurface := strings.TrimSpace(strings.Join([]string{res.Stderr, errStr, structuredOut}, "\n"))
	out.RetryAfterS = ParseRetryAfterS(errSurface)
	if errors.Is(res.Err, context.DeadlineExceeded) {
		out.Status, out.FailureClass, out.Reason = "failed", "retryable", "transient_host_error"
		return out
	}
	for _, r := range failRules {
		if r.re.MatchString(errSurface) || (r.rsn == "rate_limited" && out.RetryAfterS > 0) {
			out.Status, out.FailureClass, out.Reason = r.st, r.fc, r.rsn
			return out
		}
	}
	return out
}
