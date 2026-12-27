package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

type ReviewContext struct {
	GateID       string
	SubjectSHA   string
	Branch       string
	BaseSHA      string
	ArtifactRefs []string
}

type ReviewVerdict struct {
	Passed   bool     `json:"passed"`
	Summary  string   `json:"summary"`
	Issues   []string `json:"issues"`
	FromJSON bool     `json:"-"`
}

var (
	reBoardSubjectSHA = regexp.MustCompile(`\bsubject_sha=([0-9a-fA-F]{7,64})\b`)
	reBoardBranch     = regexp.MustCompile(`\bbranch=([A-Za-z0-9._/-]+)\b`)
)

func extractStringSlice(v any) []string {
	var out []string
	switch x := v.(type) {
	case []string:
		for _, s := range x {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
	case []any:
		for _, item := range x {
			if s, ok := item.(string); ok {
				if t := strings.TrimSpace(s); t != "" {
					out = append(out, t)
				}
			}
		}
	case string:
		for _, part := range strings.Split(x, ",") {
			if t := strings.TrimSpace(part); t != "" {
				out = append(out, t)
			}
		}
	}
	return out
}

func extractReviewContext(task Task, defaultGateID string, snap BoardSnapshot, repo string) ReviewContext {
	var rc ReviewContext
	if task.Payload != nil {
		if s, ok := task.Payload["gate_id"].(string); ok {
			rc.GateID = strings.TrimSpace(s)
		}
		if s, ok := task.Payload["subject_sha"].(string); ok {
			rc.SubjectSHA = strings.TrimSpace(s)
		}
		if s, ok := task.Payload["branch"].(string); ok {
			rc.Branch = strings.TrimSpace(s)
		}
		if s, ok := task.Payload["base_sha"].(string); ok {
			rc.BaseSHA = strings.TrimSpace(s)
		}
		rc.ArtifactRefs = append(rc.ArtifactRefs, extractStringSlice(task.Payload["artifact_refs"])...)
		if len(rc.ArtifactRefs) == 0 {
			rc.ArtifactRefs = append(rc.ArtifactRefs, extractStringSlice(task.Payload["artifacts"])...)
		}
	}
	if rc.GateID == "" {
		rc.GateID = strings.TrimSpace(defaultGateID)
	}
	for i := len(snap.UnreadMessages) - 1; i >= 0; i-- {
		m := snap.UnreadMessages[i]
		if len(rc.ArtifactRefs) == 0 && len(m.Artifacts) > 0 {
			for _, a := range m.Artifacts {
				if t := strings.TrimSpace(a); t != "" {
					rc.ArtifactRefs = append(rc.ArtifactRefs, t)
				}
			}
		}
		if rc.SubjectSHA == "" {
			if match := reBoardSubjectSHA.FindStringSubmatch(m.Body); len(match) == 2 {
				rc.SubjectSHA = match[1]
			}
		}
		if rc.Branch == "" {
			if match := reBoardBranch.FindStringSubmatch(m.Body); len(match) == 2 {
				rc.Branch = match[1]
			}
		}
	}
	if rc.SubjectSHA == "" && rc.Branch != "" && strings.TrimSpace(repo) != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if out, err := gitRun(ctx, repo, "rev-parse", "--verify", rc.Branch+"^{commit}"); err == nil {
			rc.SubjectSHA = strings.TrimSpace(string(out))
		}
		cancel()
	}
	dedup := make([]string, 0, len(rc.ArtifactRefs))
	for _, ref := range rc.ArtifactRefs {
		if !slices.Contains(dedup, ref) {
			dedup = append(dedup, ref)
		}
	}
	rc.ArtifactRefs = dedup
	return rc
}

func formatGutterField(b *strings.Builder, label, value string) {
	norm := lineBreakReplacer.Replace(value)
	lines := strings.Split(norm, "\n")
	fmt.Fprintf(b, "\n│ %s: %s", label, lines[0])
	for _, ln := range lines[1:] {
		b.WriteString("\n│   " + ln)
	}
}

func FormatReviewFrame(rc ReviewContext) string {
	var b strings.Builder
	b.WriteString("=== REVIEW TARGET ===")
	if rc.GateID != "" {
		formatGutterField(&b, "gate_id", rc.GateID)
	}
	if rc.SubjectSHA != "" {
		formatGutterField(&b, "subject_sha", rc.SubjectSHA)
	}
	if rc.Branch != "" {
		formatGutterField(&b, "branch", rc.Branch)
	}
	if rc.BaseSHA != "" {
		formatGutterField(&b, "base_sha", rc.BaseSHA)
	}
	if len(rc.ArtifactRefs) > 0 {
		formatGutterField(&b, "artifact_refs", strings.Join(rc.ArtifactRefs, ", "))
	}
	b.WriteString("\n│ instructions: Review the target commit/artifacts independently and emit JSON verdict: {\"passed\": true|false, \"summary\": \"...\", \"issues\": [...]}")
	b.WriteString("\n=== END REVIEW TARGET ===")
	return b.String()
}

func tryParseVerdictJSON(raw string) (ReviewVerdict, bool) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return ReviewVerdict{}, false
	}
	var obj struct {
		Passed  *bool  `json:"passed"`
		Summary string `json:"summary"`
		Issues  []any  `json:"issues"`
	}
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj.Passed == nil {
		return ReviewVerdict{}, false
	}
	issues := make([]string, 0, len(obj.Issues))
	for _, item := range obj.Issues {
		if s, ok := item.(string); ok {
			issues = append(issues, s)
		} else if b, err := json.Marshal(item); err == nil {
			issues = append(issues, string(b))
		}
	}
	return ReviewVerdict{
		Passed:   *obj.Passed,
		Summary:  strings.TrimSpace(obj.Summary),
		Issues:   issues,
		FromJSON: true,
	}, true
}

func extractBalancedJSONObjects(text string) []string {
	var objs []string
	depth := 0
	start := -1
	inStr := false
	escaped := false
	for i := 0; i < len(text); i++ {
		c := text[i]
		if inStr {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			if depth == 0 {
				start = i
			}
			depth++
		case '}':
			if depth > 0 {
				depth--
				if depth == 0 && start >= 0 {
					objs = append(objs, text[start:i+1])
					start = -1
				}
			}
		}
	}
	return objs
}

func extractVerdictFromEnvelope(env map[string]any, depth int) (ReviewVerdict, bool) {
	for _, key := range []string{"result", "text", "message", "output"} {
		if s, ok := env[key].(string); ok {
			if v, ok := extractVerdictFromText(s, depth+1); ok {
				return v, true
			}
		}
	}
	if item, ok := env["item"].(map[string]any); ok {
		for _, key := range []string{"text", "message", "content"} {
			if s, ok := item[key].(string); ok {
				if v, ok := extractVerdictFromText(s, depth+1); ok {
					return v, true
				}
			}
		}
	}
	return ReviewVerdict{}, false
}

func extractVerdictFromText(text string, depth int) (ReviewVerdict, bool) {
	if depth > 3 {
		return ReviewVerdict{}, false
	}
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ReviewVerdict{}, false
	}
	if v, ok := tryParseVerdictJSON(trimmed); ok {
		return v, true
	}
	// Check whole-document JSON envelope (e.g. pretty-printed or single-object claude -p --output-format json).
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		var env map[string]any
		if json.Unmarshal([]byte(trimmed), &env) == nil {
			if v, ok := extractVerdictFromEnvelope(env, depth); ok {
				return v, true
			}
		}
	}
	// Check NDJSON lines from bottom to top, including claude/codex JSON envelopes.
	lines := strings.Split(trimmed, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if !strings.HasPrefix(line, "{") {
			continue
		}
		if v, ok := tryParseVerdictJSON(line); ok {
			return v, true
		}
		var env map[string]any
		if json.Unmarshal([]byte(line), &env) == nil {
			if v, ok := extractVerdictFromEnvelope(env, depth); ok {
				return v, true
			}
		}
	}
	// Scan embedded or markdown-fenced balanced JSON objects from last to first.
	objs := extractBalancedJSONObjects(trimmed)
	for i := len(objs) - 1; i >= 0; i-- {
		if v, ok := tryParseVerdictJSON(objs[i]); ok {
			return v, true
		}
	}
	return ReviewVerdict{}, false
}

func ParseReviewVerdict(out Outcome) ReviewVerdict {
	if v, ok := extractVerdictFromText(out.Output, 0); ok {
		return v
	}
	passed := out.Status == "completed" && out.ExitCode == 0
	s := strings.TrimSpace(strings.ReplaceAll(lineBreakReplacer.Replace(cmp.Or(out.Output, out.Reason, out.Stderr)), "\n", " "))
	if runes := []rune(s); len(runes) > 240 {
		s = string(append(runes[:240], '.', '.', '.'))
	}
	return ReviewVerdict{
		Passed:   passed,
		Summary:  s,
		Issues:   []string{},
		FromJSON: false,
	}
}
