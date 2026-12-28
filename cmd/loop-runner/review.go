package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	BundleDir    string
	ArtifactRefs []string
}

type ReviewVerdict struct {
	Passed   bool     `json:"passed"`
	Summary  string   `json:"summary"`
	Issues   []string `json:"issues"`
	FromJSON bool     `json:"-"`
	Valid    bool     `json:"-"`
	ParseErr string   `json:"-"`
}

var (
	reBoardSubjectSHA = regexp.MustCompile(`\bsubject_sha=([0-9a-fA-F]{7,64})\b`)
	reBoardBranch     = regexp.MustCompile(`\bbranch=([A-Za-z0-9._/-]+)\b`)
	reStrictArtifact  = regexp.MustCompile(`^artifact://sha256/([0-9a-f]{64})(?:/([A-Za-z0-9._-]+))?$`)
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
		if s, ok := task.Payload["bundle_dir"].(string); ok {
			rc.BundleDir = strings.TrimSpace(s)
		}
		rc.ArtifactRefs = append(rc.ArtifactRefs, extractStringSlice(task.Payload["artifact_refs"])...)
		if len(rc.ArtifactRefs) == 0 {
			rc.ArtifactRefs = append(rc.ArtifactRefs, extractStringSlice(task.Payload["artifacts"])...)
		}
	}
	if rc.GateID == "" {
		rc.GateID = strings.TrimSpace(defaultGateID)
	}
	// Pull fallback metadata from a SINGLE consistent source board message to prevent cross-turn mixing.
	if rc.SubjectSHA == "" || rc.Branch == "" || len(rc.ArtifactRefs) == 0 {
		for i := len(snap.UnreadMessages) - 1; i >= 0; i-- {
			m := snap.UnreadMessages[i]
			var msgSHA, msgBranch string
			if match := reBoardSubjectSHA.FindStringSubmatch(m.Body); len(match) == 2 {
				msgSHA = match[1]
			}
			if match := reBoardBranch.FindStringSubmatch(m.Body); len(match) == 2 {
				msgBranch = match[1]
			}
			var msgArts []string
			for _, a := range m.Artifacts {
				if t := strings.TrimSpace(a); t != "" {
					msgArts = append(msgArts, t)
				}
			}
			if msgSHA == "" && msgBranch == "" && len(msgArts) == 0 {
				continue
			}
			// If payload already constrained SubjectSHA or Branch, only accept matching source message.
			if rc.SubjectSHA != "" && msgSHA != "" && !strings.EqualFold(rc.SubjectSHA, msgSHA) {
				continue
			}
			if rc.Branch != "" && msgBranch != "" && rc.Branch != msgBranch {
				continue
			}
			if rc.SubjectSHA == "" {
				rc.SubjectSHA = msgSHA
			}
			if rc.Branch == "" {
				rc.Branch = msgBranch
			}
			if len(rc.ArtifactRefs) == 0 {
				rc.ArtifactRefs = append(rc.ArtifactRefs, msgArts...)
			}
			break
		}
	}
	if rc.SubjectSHA == "" && rc.Branch != "" && strings.TrimSpace(repo) != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if sha, _, err := gitRunStdout(ctx, repo, "rev-parse", "--verify", rc.Branch+"^{commit}"); err == nil && sha != "" {
			rc.SubjectSHA = sha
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

type parsedArtifactRef struct {
	URI      string
	Digest   string
	Filename string
}

func parseArtifactRefURI(uri string) (parsedArtifactRef, error) {
	m := reStrictArtifact.FindStringSubmatch(strings.TrimSpace(uri))
	if len(m) != 3 {
		return parsedArtifactRef{}, fmt.Errorf("invalid artifact URI %q", uri)
	}
	fname := m[2]
	if fname != "" && (fname == "." || fname == ".." || strings.Contains(fname, "..") || filepath.Base(fname) != fname) {
		return parsedArtifactRef{}, fmt.Errorf("unsafe artifact filename in URI %q", uri)
	}
	return parsedArtifactRef{URI: strings.TrimSpace(uri), Digest: m[1], Filename: fname}, nil
}

// VerifyReviewArtifacts locates every target artifact URI on disk, recomputes its SHA-256
// digest, checks exact equality against the URI, and verifies manifest.json subject_sha
// and declared file digests when present.
func VerifyReviewArtifacts(rc ReviewContext, artifactDir string) error {
	if len(rc.ArtifactRefs) == 0 {
		return nil
	}
	parsed := make([]parsedArtifactRef, 0, len(rc.ArtifactRefs))
	for _, uri := range rc.ArtifactRefs {
		p, err := parseArtifactRefURI(uri)
		if err != nil {
			return err
		}
		parsed = append(parsed, p)
	}

	var candidateDirs []string
	if bd := strings.TrimSpace(rc.BundleDir); bd != "" {
		st, err := os.Stat(bd)
		if err != nil || !st.IsDir() {
			return fmt.Errorf("target bundle_dir %q not found", bd)
		}
		candidateDirs = []string{bd}
	} else if ad := strings.TrimSpace(artifactDir); ad != "" {
		st, err := os.Stat(ad)
		if err != nil || !st.IsDir() {
			return fmt.Errorf("artifact directory %q not found while verifying %d artifact_refs", ad, len(parsed))
		}
		candidateDirs = append(candidateDirs, ad)
		entries, err := os.ReadDir(ad)
		if err != nil {
			return fmt.Errorf("read artifact directory %q: %w", ad, err)
		}
		var subdirs []string
		for _, e := range entries {
			if e.IsDir() {
				subdirs = append(subdirs, filepath.Join(ad, e.Name()))
			}
		}
		slices.Sort(subdirs)
		candidateDirs = append(candidateDirs, subdirs...)
	} else {
		return fmt.Errorf("cannot verify %d artifact_refs: neither bundle_dir nor --artifact-dir is configured", len(parsed))
	}

	var matchedDir string
	var manifestFoundPath string
	var lastMismatch string

	for _, dir := range candidateDirs {
		allMatch := true
		var dirManifest string
		for _, ref := range parsed {
			path, ok, mismatch := matchArtifactInDir(dir, ref)
			if !ok {
				allMatch = false
				if mismatch != "" {
					lastMismatch = mismatch
				}
				break
			}
			if ref.Filename == "manifest.json" {
				dirManifest = path
			}
		}
		if allMatch {
			matchedDir = dir
			manifestFoundPath = dirManifest
			break
		}
	}

	if matchedDir == "" {
		if lastMismatch != "" {
			return fmt.Errorf("artifact SHA-256 verification failed: %s", lastMismatch)
		}
		return fmt.Errorf("artifact bundle not found on disk for refs: %s", strings.Join(rc.ArtifactRefs, ", "))
	}

	// If manifest.json is in the verified bundle (explicitly referenced or sibling in matched bundle),
	// verify its subject_sha matches reviewCtx.SubjectSHA and all declared hashes match disk files.
	if manifestFoundPath == "" {
		candidateManifest := filepath.Join(matchedDir, "manifest.json")
		if st, err := os.Stat(candidateManifest); err == nil && !st.IsDir() {
			manifestFoundPath = candidateManifest
		}
	}
	if manifestFoundPath != "" {
		raw, err := os.ReadFile(manifestFoundPath)
		if err != nil {
			return fmt.Errorf("read manifest %s: %w", manifestFoundPath, err)
		}
		var manifest EvidenceManifest
		if err := json.Unmarshal(raw, &manifest); err != nil {
			return fmt.Errorf("parse manifest %s: %w", manifestFoundPath, err)
		}
		if rc.SubjectSHA != "" {
			if strings.TrimSpace(manifest.SubjectSHA) == "" {
				return fmt.Errorf("manifest %s missing subject_sha (expected %s)", manifestFoundPath, rc.SubjectSHA)
			}
			if !shaMatchesExpected(manifest.SubjectSHA, rc.SubjectSHA) && !shaMatchesExpected(rc.SubjectSHA, manifest.SubjectSHA) {
				return fmt.Errorf("manifest subject_sha mismatch: manifest=%s target=%s", manifest.SubjectSHA, rc.SubjectSHA)
			}
		}
		for fname, wantHex := range manifest.SHA256 {
			if fname == "" || fname == "." || fname == ".." || strings.Contains(fname, "..") || filepath.Base(fname) != fname {
				return fmt.Errorf("manifest %s contains unsafe filename %q", manifestFoundPath, fname)
			}
			full := filepath.Join(matchedDir, fname)
			gotHex, err := sha256HexFile(full)
			if err != nil {
				return fmt.Errorf("manifest file %s unreadable: %w", fname, err)
			}
			if gotHex != wantHex {
				return fmt.Errorf("manifest file %s sha256 mismatch: disk=%s manifest=%s", fname, gotHex, wantHex)
			}
		}
	}
	return nil
}

func matchArtifactInDir(dir string, ref parsedArtifactRef) (string, bool, string) {
	if ref.Filename != "" {
		full := filepath.Join(dir, ref.Filename)
		st, err := os.Stat(full)
		if err != nil || st.IsDir() {
			return "", false, ""
		}
		got, err := sha256HexFile(full)
		if err != nil {
			return "", false, fmt.Sprintf("%s: read error: %v", ref.URI, err)
		}
		if got != ref.Digest {
			return "", false, fmt.Sprintf("%s: disk=%s want=%s (%s)", ref.URI, got, ref.Digest, full)
		}
		return full, true, ""
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false, ""
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		full := filepath.Join(dir, e.Name())
		if got, err := sha256HexFile(full); err == nil && got == ref.Digest {
			return full, true, ""
		}
	}
	return "", false, ""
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
		Valid:    true,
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
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		var env map[string]any
		if json.Unmarshal([]byte(trimmed), &env) == nil {
			if v, ok := extractVerdictFromEnvelope(env, depth); ok {
				return v, true
			}
		}
	}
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
	objs := extractBalancedJSONObjects(trimmed)
	for i := len(objs) - 1; i >= 0; i-- {
		if v, ok := tryParseVerdictJSON(objs[i]); ok {
			return v, true
		}
	}
	return ReviewVerdict{}, false
}

// ParseReviewVerdict enforces formal structured JSON review verdicts:
// a verdict is valid ONLY when the reviewer host exited cleanly (status=="completed", exit_code==0)
// AND emitted an explicit JSON object with a boolean "passed" field.
// Empty, truncated/unparseable, or plain-text stdout with exit 0 NEVER produces Passed=true.
func ParseReviewVerdict(out Outcome) ReviewVerdict {
	s := strings.TrimSpace(strings.ReplaceAll(lineBreakReplacer.Replace(cmp.Or(out.Output, out.Reason, out.Stderr)), "\n", " "))
	if runes := []rune(s); len(runes) > 240 {
		s = string(append(runes[:240], '.', '.', '.'))
	}
	if out.Status != "completed" || out.ExitCode != 0 {
		return ReviewVerdict{
			Passed:   false,
			Summary:  s,
			Issues:   []string{},
			FromJSON: false,
			Valid:    false,
			ParseErr: fmt.Sprintf("reviewer host did not exit cleanly (status=%s exit_code=%d)", out.Status, out.ExitCode),
		}
	}
	if v, ok := extractVerdictFromText(out.Output, 0); ok {
		return v
	}
	parseErr := "missing explicit structured JSON review verdict"
	if out.Truncated {
		parseErr = "reviewer stdout truncated without valid structured JSON verdict"
	} else if strings.TrimSpace(out.Output) == "" {
		parseErr = "empty reviewer stdout (missing structured JSON verdict)"
	}
	return ReviewVerdict{
		Passed:   false,
		Summary:  s,
		Issues:   []string{},
		FromJSON: false,
		Valid:    false,
		ParseErr: parseErr,
	}
}

func isTargetRefError(err error) bool {
	var te *TargetRefError
	return errors.As(err, &te)
}
