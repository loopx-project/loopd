package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxFormalVerdictBytes = 65536
	maxManifestFileBytes  = 1 << 20
)

type ReviewContext struct {
	GateID       string
	TargetTaskID string
	SubjectSHA   string
	Branch       string
	BaseSHA      string
	ArtifactRefs []string
	Candidate    *CandidateManifest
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
	reBoardSubjectSHA    = regexp.MustCompile(`\bsubject_sha=([0-9a-f]{40}|[0-9a-f]{64})\b`)
	reBoardBranch        = regexp.MustCompile(`\bbranch=([A-Za-z0-9._/-]+)\b`)
	reStrictArtifactRoot = regexp.MustCompile(`^artifact://sha256/([0-9a-f]{64})$`)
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

func parseCandidateFromAny(v any) *CandidateManifest {
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var cm CandidateManifest
	if err := json.Unmarshal(b, &cm); err != nil {
		return nil
	}
	if cm.CandidateSHA == "" && cm.RepoID == "" && cm.ArtifactDigest == "" {
		return nil
	}
	return &cm
}

func extractReviewContext(task Task, defaultGateID string, targetTask *Task, snap BoardSnapshot) ReviewContext {
	var rc ReviewContext
	if task.Payload != nil {
		if s, ok := task.Payload["gate_id"].(string); ok {
			rc.GateID = strings.TrimSpace(s)
		}
		for _, k := range []string{"target_task_id", "subject_task_id", "review_task_id", "task_id"} {
			if s, ok := task.Payload[k].(string); ok && strings.TrimSpace(s) != "" && strings.TrimSpace(s) != task.ID {
				rc.TargetTaskID = strings.TrimSpace(s)
				break
			}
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
		if cm := parseCandidateFromAny(task.Payload["candidate"]); cm != nil {
			rc.Candidate = cm
		}
	}
	if rc.GateID == "" {
		rc.GateID = strings.TrimSpace(defaultGateID)
	}

	// Authoritative target task binding (Sec 4.5): target task result.subject_sha,
	// result.artifact_refs, and stored top-level candidate.
	if targetTask != nil && targetTask.ID != task.ID {
		if targetTask.Candidate != nil && rc.Candidate == nil {
			cp := *targetTask.Candidate
			rc.Candidate = &cp
		}
		if rc.SubjectSHA == "" {
			if targetTask.Result != nil {
				if s, ok := targetTask.Result["subject_sha"].(string); ok {
					rc.SubjectSHA = strings.TrimSpace(s)
				}
			}
			if rc.SubjectSHA == "" && rc.Candidate != nil {
				rc.SubjectSHA = rc.Candidate.CandidateSHA
			}
		}
		if rc.BaseSHA == "" {
			if targetTask.Result != nil {
				if s, ok := targetTask.Result["base_sha"].(string); ok {
					rc.BaseSHA = strings.TrimSpace(s)
				}
			}
			if rc.BaseSHA == "" && rc.Candidate != nil {
				rc.BaseSHA = rc.Candidate.BaseSHA
			}
		}
		if len(rc.ArtifactRefs) == 0 {
			if targetTask.Result != nil {
				rc.ArtifactRefs = append(rc.ArtifactRefs, extractStringSlice(targetTask.Result["artifact_refs"])...)
			}
			if len(rc.ArtifactRefs) == 0 && rc.Candidate != nil && rc.Candidate.ArtifactDigest != "" {
				rc.ArtifactRefs = []string{"artifact://sha256/" + rc.Candidate.ArtifactDigest}
			}
		}
	}

	// Single-source board fallback only if no target task was specified and payload lacked target fields.
	if targetTask == nil && (rc.SubjectSHA == "" || len(rc.ArtifactRefs) == 0) {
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
			if msgSHA == "" && len(msgArts) == 0 {
				continue
			}
			if rc.SubjectSHA != "" && msgSHA != "" && rc.SubjectSHA != msgSHA {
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

	if rc.Candidate != nil {
		if rc.SubjectSHA == "" {
			rc.SubjectSHA = rc.Candidate.CandidateSHA
		}
		if rc.BaseSHA == "" {
			rc.BaseSHA = rc.Candidate.BaseSHA
		}
		if len(rc.ArtifactRefs) == 0 && rc.Candidate.ArtifactDigest != "" {
			rc.ArtifactRefs = []string{"artifact://sha256/" + rc.Candidate.ArtifactDigest}
		}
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

// decodeStrictSingleJSONObject parses raw as exactly one UTF-8 JSON object with no duplicate keys
// at any nesting depth and no trailing JSON tokens/prose.
func decodeStrictSingleJSONObject(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, errors.New("output must be a single JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	val, err := decodeStrictJSONValue(dec, 0)
	if err != nil {
		return nil, err
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, errors.New("top-level JSON value must be an object")
	}
	if tok, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON token %v (err=%v)", tok, err)
	}
	return obj, nil
}

func decodeStrictJSONValue(dec *json.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, errors.New("JSON nesting too deep")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			obj := make(map[string]any)
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyTok.(string)
				if !ok {
					return nil, errors.New("non-string JSON object key")
				}
				if _, dup := obj[key]; dup {
					return nil, fmt.Errorf("duplicate JSON key %q", key)
				}
				val, err := decodeStrictJSONValue(dec, depth+1)
				if err != nil {
					return nil, err
				}
				obj[key] = val
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim('}') {
				return nil, errors.New("unterminated JSON object")
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				val, err := decodeStrictJSONValue(dec, depth+1)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim(']') {
				return nil, errors.New("unterminated JSON array")
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected delimiter %q", t)
		}
	default:
		return tok, nil
	}
}

func checkNoSymlinkDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink not allowed: %s", path)
	}
	if !info.IsDir() {
		return fmt.Errorf("not a directory: %s", path)
	}
	return nil
}

func checkNoSymlinkRegularFile(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("symlink not allowed: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file: %s", path)
	}
	return info, nil
}

func parseStrictManifestBytes(raw []byte) (*EvidenceManifest, error) {
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		return nil, errors.New("manifest.json must end with single LF")
	}
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		return nil, fmt.Errorf("manifest.json invalid JSON: %w", err)
	}
	allowed := map[string]bool{
		"base_sha": true, "candidate_sha": true, "diff_bytes": true,
		"diff_sha256": true, "format": true, "integration_of": true,
		"repo_id": true, "verifier_version": true,
	}
	for k := range obj {
		if !allowed[k] {
			return nil, fmt.Errorf("manifest.json unexpected field %q", k)
		}
	}
	getStr := func(k string) (string, error) {
		v, ok := obj[k]
		if !ok {
			return "", fmt.Errorf("manifest.json missing %q", k)
		}
		s, ok := v.(string)
		if !ok {
			return "", fmt.Errorf("manifest.json %q must be string", k)
		}
		return s, nil
	}
	getInt64 := func(k string) (int64, error) {
		v, ok := obj[k]
		if !ok {
			return 0, fmt.Errorf("manifest.json missing %q", k)
		}
		num, ok := v.(json.Number)
		if !ok {
			return 0, fmt.Errorf("manifest.json %q must be integer", k)
		}
		n, err := num.Int64()
		if err != nil {
			return 0, fmt.Errorf("manifest.json %q invalid integer: %w", k, err)
		}
		return n, nil
	}

	baseSHA, err := getStr("base_sha")
	if err != nil {
		return nil, err
	}
	candSHA, err := getStr("candidate_sha")
	if err != nil {
		return nil, err
	}
	diffSHA, err := getStr("diff_sha256")
	if err != nil {
		return nil, err
	}
	repoID, err := getStr("repo_id")
	if err != nil {
		return nil, err
	}
	verVersion, err := getStr("verifier_version")
	if err != nil {
		return nil, err
	}
	diffBytes, err := getInt64("diff_bytes")
	if err != nil {
		return nil, err
	}
	formatNum, err := getInt64("format")
	if err != nil {
		return nil, err
	}
	if formatNum != 1 {
		return nil, fmt.Errorf("manifest.json unsupported format %d (want 1)", formatNum)
	}
	if diffBytes < 0 {
		return nil, fmt.Errorf("manifest.json negative diff_bytes %d", diffBytes)
	}
	if err := ValidateGitOID(baseSHA); err != nil {
		return nil, fmt.Errorf("manifest.json base_sha: %w", err)
	}
	if err := ValidateGitOID(candSHA); err != nil {
		return nil, fmt.Errorf("manifest.json candidate_sha: %w", err)
	}
	if len(baseSHA) != len(candSHA) {
		return nil, errors.New("manifest.json base_sha and candidate_sha OID widths differ")
	}
	if err := ValidateSHA256Hex(diffSHA); err != nil {
		return nil, fmt.Errorf("manifest.json diff_sha256: %w", err)
	}
	if err := ValidateRepoID(repoID); err != nil {
		return nil, fmt.Errorf("manifest.json repo_id: %w", err)
	}
	if err := ValidateVerifierVersion(verVersion); err != nil {
		return nil, fmt.Errorf("manifest.json verifier_version: %w", err)
	}

	var integrationOf []IntegrationInput
	if rawInt, hasInt := obj["integration_of"]; hasInt {
		arr, ok := rawInt.([]any)
		if !ok {
			return nil, errors.New("manifest.json integration_of must be array")
		}
		integrationOf = make([]IntegrationInput, 0, len(arr))
		for i, item := range arr {
			mObj, ok := item.(map[string]any)
			if !ok || len(mObj) != 2 {
				return nil, fmt.Errorf("manifest.json integration_of[%d] must be 2-key object", i)
			}
			tid, ok1 := mObj["task_id"].(string)
			csha, ok2 := mObj["candidate_sha"].(string)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("manifest.json integration_of[%d] requires string task_id and candidate_sha", i)
			}
			integrationOf = append(integrationOf, IntegrationInput{CandidateSHA: csha, TaskID: tid})
		}
		if err := ValidateIntegrationInputs(integrationOf, len(candSHA)); err != nil {
			return nil, fmt.Errorf("manifest.json %w", err)
		}
	}

	m := &EvidenceManifest{
		BaseSHA:         baseSHA,
		CandidateSHA:    candSHA,
		DiffBytes:       diffBytes,
		DiffSHA256:      diffSHA,
		Format:          1,
		IntegrationOf:   integrationOf,
		RepoID:          repoID,
		VerifierVersion: verVersion,
	}
	canon, err := SerializeCanonicalManifest(*m)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(raw, canon) {
		return nil, errors.New("manifest.json is not canonical JSON with single trailing LF")
	}
	return m, nil
}

// VerifyReviewBundle executes Sec 4.5 steps 3–7:
// - strict single URI artifact://sha256/<64-hex>
// - symlink/path-escape-safe bundle resolution under <artifactDir>/sha256/<D>
// - SHA-256 verification of raw manifest.json bytes == D (and Candidate.ArtifactDigest)
// - strict canonical manifest validation + subject/repo/base/verifier_version/integration_of match
// - streaming SHA-256 & byte-count check of diff.patch
// - streaming verification of actual Git diff against base_sha..subject_sha
func VerifyReviewBundle(
	ctx context.Context,
	repo, artifactDir, subjectSHA, uri string,
	expectedCandidate *CandidateManifest,
	expectedRepoID, expectedBaseSHA, expectedVerifierVersion string,
) (*EvidenceManifest, error) {
	m := reStrictArtifactRoot.FindStringSubmatch(strings.TrimSpace(uri))
	if len(m) != 2 {
		return nil, fmt.Errorf("invalid artifact URI %q (expected artifact://sha256/<64-hex>)", uri)
	}
	digest := m[1]
	if expectedCandidate != nil && expectedCandidate.ArtifactDigest != digest {
		return nil, fmt.Errorf("artifact URI digest %s != candidate.artifact_digest %s", digest, expectedCandidate.ArtifactDigest)
	}

	artRoot, err := filepath.Abs(strings.TrimSpace(artifactDir))
	if err != nil || strings.TrimSpace(artifactDir) == "" {
		return nil, errors.New("artifact directory must be configured for bundle verification")
	}
	if err := checkNoSymlinkDir(artRoot); err != nil {
		return nil, fmt.Errorf("artifact root invalid: %w", err)
	}
	shaDir := filepath.Join(artRoot, "sha256")
	if err := checkNoSymlinkDir(shaDir); err != nil {
		return nil, fmt.Errorf("artifact sha256 dir invalid: %w", err)
	}
	bundleDir := filepath.Join(shaDir, digest)
	rel, err := filepath.Rel(artRoot, bundleDir)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return nil, fmt.Errorf("bundle path escape detected: %s", bundleDir)
	}
	if err := checkNoSymlinkDir(bundleDir); err != nil {
		return nil, fmt.Errorf("bundle dir invalid: %w", err)
	}

	manifestPath := filepath.Join(bundleDir, "manifest.json")
	mInfo, err := checkNoSymlinkRegularFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("manifest.json invalid: %w", err)
	}
	if mInfo.Size() > maxManifestFileBytes {
		return nil, fmt.Errorf("manifest.json exceeds %d bytes", maxManifestFileBytes)
	}
	manifestRaw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("read manifest.json: %w", err)
	}
	if gotDigest := sha256HexBytes(manifestRaw); gotDigest != digest {
		return nil, fmt.Errorf("manifest.json sha256 mismatch: disk=%s uri=%s", gotDigest, digest)
	}

	manifest, err := parseStrictManifestBytes(manifestRaw)
	if err != nil {
		return nil, err
	}
	if manifest.CandidateSHA != subjectSHA {
		return nil, fmt.Errorf("manifest candidate_sha %s != SubjectSHA %s", manifest.CandidateSHA, subjectSHA)
	}
	if expectedBaseSHA != "" && manifest.BaseSHA != expectedBaseSHA {
		return nil, fmt.Errorf("manifest base_sha %s != expected %s", manifest.BaseSHA, expectedBaseSHA)
	}
	if expectedRepoID != "" && manifest.RepoID != expectedRepoID {
		return nil, fmt.Errorf("manifest repo_id %s != expected %s", manifest.RepoID, expectedRepoID)
	}
	if expectedVerifierVersion != "" && manifest.VerifierVersion != expectedVerifierVersion {
		return nil, fmt.Errorf("manifest verifier_version %s != expected %s", manifest.VerifierVersion, expectedVerifierVersion)
	}
	if expectedCandidate != nil {
		if err := ValidateCandidateManifest(*expectedCandidate, true); err != nil {
			return nil, fmt.Errorf("invalid target candidate manifest: %w", err)
		}
		if manifest.RepoID != expectedCandidate.RepoID ||
			manifest.BaseSHA != expectedCandidate.BaseSHA ||
			manifest.CandidateSHA != expectedCandidate.CandidateSHA ||
			manifest.VerifierVersion != expectedCandidate.VerifierVersion {
			return nil, errors.New("manifest fields disagree with target candidate manifest")
		}
		if len(manifest.IntegrationOf) != len(expectedCandidate.IntegrationOf) {
			return nil, errors.New("manifest integration_of length disagrees with target candidate")
		}
		for i := range manifest.IntegrationOf {
			if manifest.IntegrationOf[i] != expectedCandidate.IntegrationOf[i] {
				return nil, fmt.Errorf("manifest integration_of[%d] disagrees with target candidate", i)
			}
		}
	}

	diffPath := filepath.Join(bundleDir, "diff.patch")
	if _, err := checkNoSymlinkRegularFile(diffPath); err != nil {
		return nil, fmt.Errorf("diff.patch invalid: %w", err)
	}
	diskDiffSHA, diskDiffBytes, err := sha256HexFile(diffPath)
	if err != nil {
		return nil, fmt.Errorf("hash diff.patch: %w", err)
	}
	if diskDiffBytes != manifest.DiffBytes || diskDiffSHA != manifest.DiffSHA256 {
		return nil, fmt.Errorf("diff.patch mismatch: disk=(%d,%s) manifest=(%d,%s)", diskDiffBytes, diskDiffSHA, manifest.DiffBytes, manifest.DiffSHA256)
	}

	// Verify actual Git diff matches diff.patch digest and length.
	gitDiffSHA, gitDiffBytes, err := streamGitDiffToWriter(ctx, repo, canonicalDiffArgs(manifest.BaseSHA, subjectSHA), io.Discard)
	if err != nil {
		return nil, fmt.Errorf("recompute git diff for verification: %w", err)
	}
	if gitDiffBytes != manifest.DiffBytes || gitDiffSHA != manifest.DiffSHA256 {
		return nil, fmt.Errorf("git diff mismatch vs bundle diff.patch: git=(%d,%s) manifest=(%d,%s)", gitDiffBytes, gitDiffSHA, manifest.DiffBytes, manifest.DiffSHA256)
	}

	return manifest, nil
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
	b.WriteString("\n│ instructions: Review the target commit/artifacts independently and emit ONLY a single JSON object: {\"passed\": true|false, \"summary\": \"...\", \"issues\": [...]}")
	b.WriteString("\n=== END REVIEW TARGET ===")
	return b.String()
}

// ParseReviewVerdict enforces Sec 4.6 strict formal JSON verdict rules:
// - clean exit 0, no truncation, valid UTF-8, <= 65536 bytes
// - exactly one JSON object with optional surrounding whitespace (no fences/prose/trailing tokens)
// - no duplicate JSON keys at any depth
// - exact case-sensitive boolean "passed" field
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
	if out.Truncated || len(out.Output) > maxFormalVerdictBytes {
		return ReviewVerdict{
			Passed:   false,
			Summary:  s,
			Issues:   []string{},
			FromJSON: false,
			Valid:    false,
			ParseErr: "reviewer stdout truncated or exceeds 65536 bytes",
		}
	}
	obj, err := decodeStrictSingleJSONObject([]byte(out.Output))
	if err != nil {
		return ReviewVerdict{
			Passed:   false,
			Summary:  s,
			Issues:   []string{},
			FromJSON: false,
			Valid:    false,
			ParseErr: err.Error(),
		}
	}
	passedRaw, exists := obj["passed"]
	if !exists {
		return ReviewVerdict{
			Passed:   false,
			Summary:  s,
			Issues:   []string{},
			FromJSON: false,
			Valid:    false,
			ParseErr: "verdict JSON missing required boolean field \"passed\"",
		}
	}
	passedBool, ok := passedRaw.(bool)
	if !ok {
		return ReviewVerdict{
			Passed:   false,
			Summary:  s,
			Issues:   []string{},
			FromJSON: false,
			Valid:    false,
			ParseErr: "verdict JSON \"passed\" field must be a boolean",
		}
	}
	summary := ""
	if v, ok := obj["summary"].(string); ok {
		summary = strings.TrimSpace(v)
	}
	issues := make([]string, 0)
	if arr, ok := obj["issues"].([]any); ok {
		for _, item := range arr {
			if str, ok := item.(string); ok {
				issues = append(issues, str)
			} else if b, err := json.Marshal(item); err == nil {
				issues = append(issues, string(b))
			}
		}
	}
	return ReviewVerdict{
		Passed:   passedBool,
		Summary:  summary,
		Issues:   issues,
		FromJSON: true,
		Valid:    true,
	}
}

func isTargetRefError(err error) bool {
	var te *TargetRefError
	return errors.As(err, &te)
}
