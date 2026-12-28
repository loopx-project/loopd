package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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

const (
	maxAdapterStreamLineBytes = 4 << 20
	maxUsageFileBytes         = 4 << 10
	maxSafeJSInt              = (int64(1) << 53) - 1
)

type AdapterUsage struct {
	Tokens int64
	Reason string
}

type AdapterStream interface {
	io.Writer
	Finalize()
	ReviewPayload() (string, error)
	Usage() AdapterUsage
}

type UsageAccounting struct {
	Meter, Reason, Source                            string
	AdapterReported, Overrun, Unreconciled           bool
	TotalTokens, ReservedUnits, ChargedUnits, OverUn int64
}

func newAdapterStream(adapter string) AdapterStream {
	if adapter == "codex" {
		return &codexStream{}
	}
	if adapter == "claude" {
		return &claudeStream{}
	}
	return nil
}

func parseStrictNonNegInt64(v any) (int64, error) {
	num, ok := v.(json.Number)
	if !ok {
		return 0, errors.New("expected integer")
	}
	s := num.String()
	if s == "" {
		return 0, errors.New("empty integer")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("non-negative integer required, got %q", s)
		}
	}
	return strconv.ParseInt(s, 10, 64)
}

func parseOptNonNegInt64(obj map[string]any, key string) (int64, error) {
	if v, ok := obj[key]; ok {
		return parseStrictNonNegInt64(v)
	}
	return 0, nil
}

func safeSumPositiveTokens(vals ...int64) (int64, error) {
	var sum int64
	for _, v := range vals {
		if v < 0 || sum > math.MaxInt64-v {
			return 0, errors.New("token sum overflow")
		}
		sum += v
	}
	if sum <= 0 {
		return 0, errors.New("total tokens must be positive")
	}
	if (sum-1)/1000+1 > maxSafeJSInt {
		return 0, errors.New("billable units exceed safe integer range")
	}
	return sum, nil
}

type codexStream struct {
	buf                                      []byte
	lineCount, completedCount                int
	streamErr, agentMsgErr, usageErr         error
	failed, eventsAfterComplete, hasAgentMsg bool
	agentMsgText                             string
	usageTokens                              int64
}

func (c *codexStream) Write(p []byte) (int, error) {
	for rem := p; c.streamErr == nil && len(rem) > 0; {
		nl := bytes.IndexByte(rem, '\n')
		chunk := rem
		if nl >= 0 {
			chunk = rem[:nl]
		}
		if len(c.buf)+len(chunk) > maxAdapterStreamLineBytes {
			c.streamErr, c.buf = errors.New("codex NDJSON line exceeds 4 MiB"), nil
			break
		}
		c.buf = append(c.buf, chunk...)
		if nl < 0 {
			break
		}
		c.processLine(c.buf)
		c.buf = c.buf[:0]
		rem = rem[nl+1:]
	}
	return len(p), nil
}

func (c *codexStream) Finalize() {
	if c.streamErr == nil && len(c.buf) > 0 {
		c.processLine(c.buf)
	}
	c.buf = nil
}

func (c *codexStream) processLine(raw []byte) {
	if len(bytes.Trim(raw, " \t\r\n")) == 0 {
		return
	}
	c.lineCount++
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		c.streamErr = fmt.Errorf("invalid codex NDJSON line %d: %w", c.lineCount, err)
		return
	}
	etype, ok := obj["type"].(string)
	if !ok || etype == "" {
		c.streamErr = fmt.Errorf("codex event %d missing string type", c.lineCount)
		return
	}
	if c.completedCount > 0 {
		c.eventsAfterComplete = true
	}
	switch etype {
	case "error", "turn.failed":
		c.failed = true
	case "item.completed":
		if item, ok := obj["item"].(map[string]any); ok && item["type"] == "agent_message" {
			c.hasAgentMsg = true
			if txt, ok := item["text"].(string); ok {
				c.agentMsgText, c.agentMsgErr = txt, nil
			} else {
				c.agentMsgText, c.agentMsgErr = "", errors.New("final codex agent_message missing string text")
			}
		}
	case "turn.completed":
		c.completedCount++
		u, ok := obj["usage"].(map[string]any)
		if !ok {
			c.usageErr = errors.New("turn.completed missing usage object")
			return
		}
		inTok, e1 := parseStrictNonNegInt64(u["input_tokens"])
		outTok, e2 := parseStrictNonNegInt64(u["output_tokens"])
		if err := cmp.Or(e1, e2); err != nil {
			c.usageErr = fmt.Errorf("codex usage: %w", err)
		} else if tot, err := safeSumPositiveTokens(inTok, outTok); err != nil {
			c.usageErr = fmt.Errorf("codex usage: %w", err)
		} else {
			c.usageTokens, c.usageErr = tot, nil
		}
	}
}

func (c *codexStream) ReviewPayload() (string, error) {
	switch {
	case c.streamErr != nil:
		return "", c.streamErr
	case c.lineCount == 0:
		return "", errors.New("empty codex NDJSON stream")
	case c.failed:
		return "", errors.New("codex stream reported error/turn.failed")
	case c.completedCount != 1 || c.eventsAfterComplete:
		return "", errors.New("codex stream missing unambiguous terminal turn.completed")
	case !c.hasAgentMsg:
		return "", errors.New("codex stream missing completed agent_message")
	case c.agentMsgErr != nil:
		return "", c.agentMsgErr
	}
	return c.agentMsgText, nil
}

func (c *codexStream) Usage() AdapterUsage {
	switch {
	case c.streamErr != nil:
		return AdapterUsage{Reason: "stream_invalid: " + c.streamErr.Error()}
	case c.failed:
		return AdapterUsage{Reason: "codex_turn_failed"}
	case c.completedCount != 1 || c.eventsAfterComplete:
		return AdapterUsage{Reason: "missing_or_ambiguous_turn_completed"}
	case c.usageErr != nil:
		return AdapterUsage{Reason: c.usageErr.Error()}
	}
	return AdapterUsage{Tokens: c.usageTokens}
}

type claudeStream struct {
	buf                              []byte
	truncated                        bool
	decodeErr, successErr, resultErr error
	usageErr                         error
	resultText                       string
	usageTokens                      int64
}

func (c *claudeStream) Write(p []byte) (int, error) {
	if !c.truncated {
		if len(c.buf)+len(p) > maxAdapterStreamLineBytes {
			c.truncated, c.buf = true, nil
		} else {
			c.buf = append(c.buf, p...)
		}
	}
	return len(p), nil
}

func (c *claudeStream) Finalize() {
	raw := c.buf
	c.buf = nil
	if c.truncated {
		c.decodeErr = errors.New("claude output exceeds 4 MiB")
		return
	}
	if len(bytes.Trim(raw, " \t\r\n")) == 0 {
		c.decodeErr = errors.New("empty claude output")
		return
	}
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		c.decodeErr = fmt.Errorf("invalid claude JSON envelope: %w", err)
		return
	}
	if t, ok := obj["type"].(string); !ok || t != "result" {
		c.decodeErr = errors.New("claude envelope missing type=result")
		return
	}
	if isErr, ok := obj["is_error"].(bool); !ok || isErr {
		c.successErr = errors.New("claude result envelope is_error!=false")
	} else if sub, ok := obj["subtype"].(string); !ok || sub != "success" {
		c.successErr = fmt.Errorf("claude result envelope subtype=%v (want success)", obj["subtype"])
	}
	if s, ok := obj["result"].(string); ok {
		c.resultText = s
	} else {
		c.resultErr = errors.New("claude result envelope missing string result")
	}
	u, ok := obj["usage"].(map[string]any)
	if !ok {
		c.usageErr = errors.New("claude envelope missing usage object")
		return
	}
	inTok, e1 := parseStrictNonNegInt64(u["input_tokens"])
	outTok, e2 := parseStrictNonNegInt64(u["output_tokens"])
	crTok, e3 := parseOptNonNegInt64(u, "cache_read_input_tokens")
	ccTok, e4 := parseOptNonNegInt64(u, "cache_creation_input_tokens")
	if err := cmp.Or(e1, e2, e3, e4); err != nil {
		c.usageErr = fmt.Errorf("claude usage: %w", err)
	} else if tot, err := safeSumPositiveTokens(inTok, crTok, ccTok, outTok); err != nil {
		c.usageErr = fmt.Errorf("claude usage: %w", err)
	} else {
		c.usageTokens = tot
	}
}

func (c *claudeStream) ReviewPayload() (string, error) {
	if err := cmp.Or(c.decodeErr, c.successErr, c.resultErr); err != nil {
		return "", err
	}
	return c.resultText, nil
}

func (c *claudeStream) Usage() AdapterUsage {
	if err := cmp.Or(c.decodeErr, c.usageErr); err != nil {
		return AdapterUsage{Reason: err.Error()}
	}
	return AdapterUsage{Tokens: c.usageTokens}
}

func readCmdUsageFile(path string) AdapterUsage {
	if strings.TrimSpace(path) == "" {
		return AdapterUsage{Reason: "usage_file_unconfigured"}
	}
	f, _, err := openRegularNoFollow(path)
	if err != nil {
		return AdapterUsage{Reason: "usage_file_open: " + err.Error()}
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxUsageFileBytes+1))
	if err != nil {
		return AdapterUsage{Reason: "usage_file_read: " + err.Error()}
	}
	if len(raw) == 0 {
		return AdapterUsage{Reason: "usage_file_empty"}
	}
	if len(raw) > maxUsageFileBytes {
		return AdapterUsage{Reason: "usage_file_too_large"}
	}
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		return AdapterUsage{Reason: "usage_file_invalid_json: " + err.Error()}
	}
	if len(obj) != 1 {
		return AdapterUsage{Reason: "usage_file_unexpected_fields"}
	}
	n, err := parseStrictNonNegInt64(obj["total_tokens"])
	if err != nil {
		return AdapterUsage{Reason: "usage_file_invalid_total_tokens: " + err.Error()}
	}
	tot, err := safeSumPositiveTokens(n)
	if err != nil {
		return AdapterUsage{Reason: "usage_file_invalid_total_tokens: " + err.Error()}
	}
	return AdapterUsage{Tokens: tot}
}

func ResolveUsageAccounting(adapter string, reserveUnits int, au AdapterUsage) UsageAccounting {
	res := int64(max(reserveUnits, 0))
	if au.Reason == "" && au.Tokens > 0 {
		u := (au.Tokens-1)/1000 + 1
		overrun := res > 0 && u > res
		var overU int64
		if overrun {
			overU = u - res
		}
		return UsageAccounting{
			Meter: "measured", Source: cmp.Or(map[string]string{"codex": "codex_json", "claude": "claude_json", "cmd": "cmd_usage_file"}[adapter], adapter),
			AdapterReported: true, TotalTokens: au.Tokens, ReservedUnits: res, ChargedUnits: u, Overrun: overrun, OverUn: overU,
		}
	}
	return UsageAccounting{
		Meter: "reserve_fallback", Reason: cmp.Or(au.Reason, "usage_unavailable"),
		Source: "reserve_fallback", ReservedUnits: res, ChargedUnits: res,
	}
}

func (u UsageAccounting) ToMap() M {
	m := M{
		"meter": u.Meter, "source": u.Source, "adapter_reported": u.AdapterReported,
		"reserved_units": u.ReservedUnits, "charged_units": u.ChargedUnits, "overrun": u.Overrun,
	}
	if u.TotalTokens > 0 {
		m["total_tokens"] = u.TotalTokens
	}
	if u.OverUn > 0 {
		m["overrun_units"] = u.OverUn
	}
	if u.Reason != "" {
		m["reason"] = u.Reason
	}
	if u.Unreconciled {
		m["unreconciled_exposure"] = true
	}
	return m
}
