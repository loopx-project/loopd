package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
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

var reStrictArtifactRoot = regexp.MustCompile(`^artifact://sha256/([0-9a-f]{64})$`)

// extractStrictArtifactRefs validates raw artifact_refs cardinality and element types BEFORE any normalization.
func extractStrictArtifactRefs(v any) ([]string, error) {
	var raw []string
	switch x := v.(type) {
	case []string:
		raw = x
	case []any:
		raw = make([]string, len(x))
		for i, item := range x {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("artifact_refs[%d] must be a string", i)
			}
			raw[i] = s
		}
	default:
		return nil, errors.New("artifact_refs must be a JSON string array")
	}
	if len(raw) != 1 {
		return nil, fmt.Errorf("expected exactly 1 artifact URI, got %d", len(raw))
	}
	if !reStrictArtifactRoot.MatchString(raw[0]) {
		return nil, fmt.Errorf("invalid artifact URI %q (expected artifact://sha256/<64-hex>)", raw[0])
	}
	return []string{raw[0]}, nil
}

func parseStrictCandidateJSON(b []byte) (*CandidateManifest, error) {
	obj, err := decodeStrictSingleJSONObject(b)
	if err != nil {
		return nil, fmt.Errorf("candidate invalid JSON: %w", err)
	}
	allowed := map[string]bool{
		"repo_id": true, "base_sha": true, "candidate_sha": true,
		"artifact_digest": true, "verifier_version": true, "integration_of": true,
	}
	for k := range obj {
		if !allowed[k] {
			return nil, fmt.Errorf("candidate unexpected field %q", k)
		}
	}
	reqStr := func(k string) (string, error) {
		s, ok := obj[k].(string)
		if !ok {
			return "", fmt.Errorf("candidate missing/non-string %q", k)
		}
		return s, nil
	}
	repoID, e1 := reqStr("repo_id")
	baseSHA, e2 := reqStr("base_sha")
	candSHA, e3 := reqStr("candidate_sha")
	digest, e4 := reqStr("artifact_digest")
	verVer, e5 := reqStr("verifier_version")
	if err := cmp.Or(e1, e2, e3, e4, e5); err != nil {
		return nil, err
	}
	var integrationOf []IntegrationInput
	if rawInt, hasInt := obj["integration_of"]; hasInt {
		arr, ok := rawInt.([]any)
		if !ok {
			return nil, errors.New("candidate integration_of must be an array")
		}
		integrationOf = make([]IntegrationInput, 0, len(arr))
		for i, item := range arr {
			mObj, ok := item.(map[string]any)
			if !ok || len(mObj) != 2 {
				return nil, fmt.Errorf("candidate integration_of[%d] must be 2-key object", i)
			}
			tid, ok1 := mObj["task_id"].(string)
			csha, ok2 := mObj["candidate_sha"].(string)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("candidate integration_of[%d] requires string task_id and candidate_sha", i)
			}
			integrationOf = append(integrationOf, IntegrationInput{CandidateSHA: csha, TaskID: tid})
		}
	}
	cm := CandidateManifest{
		ArtifactDigest: digest, BaseSHA: baseSHA, CandidateSHA: candSHA,
		IntegrationOf: integrationOf, RepoID: repoID, VerifierVersion: verVer,
	}
	if err := ValidateCandidateManifest(cm, true); err != nil {
		return nil, err
	}
	return &cm, nil
}

func parseStrictCandidateFromAny(v any) (*CandidateManifest, error) {
	if v == nil {
		return nil, errors.New("candidate is null")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal candidate: %w", err)
	}
	return parseStrictCandidateJSON(b)
}

func candidatesEqual(a, b *CandidateManifest) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.RepoID != b.RepoID || a.BaseSHA != b.BaseSHA || a.CandidateSHA != b.CandidateSHA ||
		a.ArtifactDigest != b.ArtifactDigest || a.VerifierVersion != b.VerifierVersion ||
		len(a.IntegrationOf) != len(b.IntegrationOf) {
		return false
	}
	for i := range a.IntegrationOf {
		if a.IntegrationOf[i] != b.IntegrationOf[i] {
			return false
		}
	}
	return true
}

func extractReviewGateID(task Task, defaultGateID string) (string, error) {
	gateID := ""
	if task.Payload != nil {
		if v, exists := task.Payload["gate_id"]; exists {
			s, ok := v.(string)
			if !ok {
				return "", errors.New("payload.gate_id must be a string")
			}
			gateID = strings.TrimSpace(s)
		}
	}
	if gateID == "" {
		gateID = strings.TrimSpace(defaultGateID)
	}
	if gateID == "" {
		return "", errors.New("formal review requires non-empty gate_id")
	}
	return gateID, nil
}

// resolveReviewTargetID requires an unambiguous target task ID from payload or a single depends_on entry.
func resolveReviewTargetID(task Task) (string, string, bool, error) {
	targetID := ""
	if task.Payload != nil {
		for _, k := range []string{"target_task_id", "subject_task_id", "review_task_id", "task_id"} {
			v, exists := task.Payload[k]
			if !exists {
				continue
			}
			s, ok := v.(string)
			s = strings.TrimSpace(s)
			if !ok || s == "" {
				return "", "subject_unresolved", false, fmt.Errorf("payload.%s must be a non-empty string", k)
			}
			if s == task.ID {
				return "", "subject_mismatch", false, fmt.Errorf("payload.%s cannot reference self (%s)", k, task.ID)
			}
			if targetID != "" && targetID != s {
				return "", "subject_mismatch", false, fmt.Errorf("conflicting target task IDs (%q vs %q)", targetID, s)
			}
			targetID = s
		}
	}
	if targetID == "" && len(task.DependsOn) == 1 {
		if task.DependsOn[0] == task.ID {
			return "", "subject_mismatch", false, errors.New("depends_on cannot reference self")
		}
		targetID = strings.TrimSpace(task.DependsOn[0])
	}
	if targetID == "" {
		return "", "subject_unresolved", false, errors.New("formal review requires an unambiguous target task (target_task_id or single depends_on)")
	}
	return targetID, "", false, nil
}

// extractReviewSubject performs Sec 4.5 Step 1 authoritative target subject validation before checkout.
func extractReviewSubject(task Task, targetTask *Task) (string, string, bool, error) {
	if targetTask == nil {
		return "", "subject_unresolved", false, errors.New("authoritative target task is required")
	}
	if targetTask.ID == task.ID {
		return "", "subject_mismatch", false, errors.New("review target task cannot be self")
	}
	var authSubj string
	if targetTask.Candidate != nil {
		if err := ValidateCandidateManifest(*targetTask.Candidate, true); err != nil {
			return "", "artifact_invalid", false, fmt.Errorf("target task candidate invalid: %w", err)
		}
		authSubj = targetTask.Candidate.CandidateSHA
	}
	if targetTask.Result != nil {
		resSubj, ok := targetTask.Result["subject_sha"].(string)
		if !ok || ValidateGitOID(resSubj) != nil {
			return "", "subject_unresolved", true, errors.New("target task missing valid result.subject_sha")
		}
		if authSubj != "" && resSubj != authSubj {
			return "", "subject_mismatch", false, errors.New("target task result.subject_sha != target candidate.candidate_sha")
		}
		authSubj = resSubj
	}
	if authSubj == "" {
		return "", "subject_unresolved", true, errors.New("target task has neither candidate nor result")
	}
	if task.Payload != nil {
		if v, exists := task.Payload["subject_sha"]; exists {
			s, ok := v.(string)
			if !ok || s != authSubj {
				return "", "subject_mismatch", false, fmt.Errorf("payload subject_sha %v disagrees with target %s", v, authSubj)
			}
		}
	}
	return authSubj, "", false, nil
}

// extractReviewContext binds formal review strictly to the authoritative target task record
// (never payload-only, board messages, or candidate synthesis) and rejects any disagreement in payload.
func extractReviewContext(task Task, defaultGateID string, targetTask *Task, requireCandidate bool) (ReviewContext, string, bool, error) {
	var rc ReviewContext
	gateID, gErr := extractReviewGateID(task, defaultGateID)
	if gErr != nil {
		return rc, "verification_rejected", false, gErr
	}
	rc.GateID = gateID
	if task.Payload != nil {
		if s, ok := task.Payload["branch"].(string); ok {
			rc.Branch = strings.TrimSpace(s)
		}
	}
	if targetTask == nil {
		return rc, "subject_unresolved", false, errors.New("authoritative target task is required")
	}
	if targetTask.ID == task.ID {
		return rc, "subject_mismatch", false, errors.New("review target task cannot be self")
	}
	rc.TargetTaskID = targetTask.ID

	var authSubj, authBase string
	var authArts []string
	var authCand *CandidateManifest
	if targetTask.Candidate != nil {
		if err := ValidateCandidateManifest(*targetTask.Candidate, true); err != nil {
			return rc, "artifact_invalid", false, fmt.Errorf("target task candidate invalid: %w", err)
		}
		cp := *targetTask.Candidate
		authSubj, authBase, authArts, authCand = cp.CandidateSHA, cp.BaseSHA, []string{"artifact://sha256/" + cp.ArtifactDigest}, &cp
	}
	if targetTask.Result != nil {
		resSubj, ok := targetTask.Result["subject_sha"].(string)
		if !ok || ValidateGitOID(resSubj) != nil {
			return rc, "subject_unresolved", true, errors.New("target task missing valid result.subject_sha")
		}
		resArts, aErr := extractStrictArtifactRefs(targetTask.Result["artifact_refs"])
		if aErr != nil {
			return rc, "artifact_invalid", false, fmt.Errorf("target task result.artifact_refs invalid: %w", aErr)
		}
		resBase := ""
		if v, exists := targetTask.Result["base_sha"]; exists && v != nil {
			s, ok := v.(string)
			if !ok || ValidateGitOID(s) != nil {
				return rc, "artifact_invalid", false, errors.New("target task result.base_sha invalid")
			}
			resBase = s
		}
		if authCand != nil {
			if resSubj != authSubj {
				return rc, "subject_mismatch", false, errors.New("target task result.subject_sha != target candidate.candidate_sha")
			}
			if resArts[0] != authArts[0] {
				return rc, "artifact_invalid", false, errors.New("target task result.artifact_refs != target candidate.artifact_digest")
			}
			if resBase != "" && resBase != authBase {
				return rc, "artifact_invalid", false, errors.New("target task result.base_sha != target candidate.base_sha")
			}
		} else {
			authSubj, authBase, authArts = resSubj, resBase, resArts
		}
	}
	if authSubj == "" || len(authArts) == 0 {
		return rc, "subject_unresolved", true, errors.New("target task has neither candidate nor result")
	}

	// Compare every payload-supplied field strictly against the authoritative target task record.
	if task.Payload != nil {
		if v, exists := task.Payload["subject_sha"]; exists {
			s, ok := v.(string)
			if !ok || s != authSubj {
				return rc, "subject_mismatch", false, fmt.Errorf("payload subject_sha %v disagrees with target %s", v, authSubj)
			}
		}
		if v, exists := task.Payload["base_sha"]; exists {
			s, ok := v.(string)
			if !ok || authBase == "" || ValidateGitOID(s) != nil || s != authBase {
				return rc, "artifact_invalid", false, fmt.Errorf("payload base_sha %v unverifiable or disagrees with target %q", v, authBase)
			}
		}
		vRefs, hasRefs := task.Payload["artifact_refs"]
		vArts, hasArts := task.Payload["artifacts"]
		for _, pair := range []struct {
			has bool
			val any
		}{{hasRefs, vRefs}, {hasArts, vArts}} {
			if !pair.has {
				continue
			}
			pArts, err := extractStrictArtifactRefs(pair.val)
			if err != nil {
				return rc, "artifact_invalid", false, fmt.Errorf("payload artifact_refs invalid: %w", err)
			}
			if pArts[0] != authArts[0] {
				return rc, "artifact_invalid", false, fmt.Errorf("payload artifact_refs %q disagrees with target %q", pArts[0], authArts[0])
			}
		}
		if v, exists := task.Payload["candidate"]; exists {
			pCand, err := parseStrictCandidateFromAny(v)
			if err != nil {
				return rc, "artifact_invalid", false, fmt.Errorf("payload candidate invalid: %w", err)
			}
			if authCand == nil || !candidatesEqual(pCand, authCand) {
				return rc, "artifact_invalid", false, errors.New("payload candidate disagrees with target task candidate")
			}
		}
	}
	rc.SubjectSHA, rc.BaseSHA, rc.ArtifactRefs, rc.Candidate = authSubj, authBase, authArts, authCand
	if requireCandidate && rc.Candidate == nil {
		return rc, "artifact_invalid", false, errors.New("typed review requires authoritative candidate manifest")
	}
	return rc, "", false, nil
}

// decodeStrictSingleJSONObject parses raw as exactly one UTF-8 JSON object with optional
// RFC 8259 JSON whitespace only (' ', '\t', '\r', '\n'), no duplicate keys, and no trailing tokens.
func decodeStrictSingleJSONObject(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8")
	}
	trimmed := bytes.Trim(raw, " \t\r\n")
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

func parseStrictManifestBytes(raw []byte, allowIntegration bool) (*EvidenceManifest, error) {
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		return nil, errors.New("manifest.json must end with single LF")
	}
	obj, err := decodeStrictSingleJSONObject(raw)
	if err != nil {
		return nil, fmt.Errorf("manifest.json invalid JSON: %w", err)
	}
	allowed := map[string]bool{
		"base_sha": true, "candidate_sha": true, "diff_bytes": true,
		"diff_sha256": true, "format": true, "repo_id": true, "verifier_version": true,
	}
	if allowIntegration {
		allowed["integration_of"] = true
	}
	for k := range obj {
		if !allowed[k] {
			return nil, fmt.Errorf("manifest.json unexpected field %q", k)
		}
	}
	getStr := func(k string) (string, error) {
		if s, ok := obj[k].(string); ok {
			return s, nil
		}
		return "", fmt.Errorf("manifest.json missing/non-string %q", k)
	}
	getInt64 := func(k string) (int64, error) {
		num, ok := obj[k].(json.Number)
		if !ok {
			return 0, fmt.Errorf("manifest.json missing/non-integer %q", k)
		}
		return num.Int64()
	}
	baseSHA, e1 := getStr("base_sha")
	candSHA, e2 := getStr("candidate_sha")
	diffSHA, e3 := getStr("diff_sha256")
	repoID, e4 := getStr("repo_id")
	verVersion, e5 := getStr("verifier_version")
	diffBytes, e6 := getInt64("diff_bytes")
	formatNum, e7 := getInt64("format")
	if err := cmp.Or(e1, e2, e3, e4, e5, e6, e7); err != nil {
		return nil, err
	}
	if formatNum != 1 || diffBytes < 0 || len(baseSHA) != len(candSHA) {
		return nil, fmt.Errorf("manifest.json invalid format/diff_bytes/OID widths")
	}
	if err := errors.Join(ValidateGitOID(baseSHA), ValidateGitOID(candSHA), ValidateSHA256Hex(diffSHA), ValidateRepoID(repoID), ValidateVerifierVersion(verVersion)); err != nil {
		return nil, fmt.Errorf("manifest.json invalid field: %w", err)
	}

	var integrationOf []IntegrationInput
	if allowIntegration {
		rawInt, hasInt := obj["integration_of"]
		if !hasInt {
			return nil, errors.New("manifest.json missing integration_of for integrated bundle")
		}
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
		BaseSHA: baseSHA, CandidateSHA: candSHA, DiffBytes: diffBytes, DiffSHA256: diffSHA,
		Format: 1, IntegrationOf: integrationOf, RepoID: repoID, VerifierVersion: verVersion,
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

// VerifyReviewBundle executes Sec 4.5 steps 3–7 using capability-FD no-follow opens
// so validated file descriptors are the exact descriptors read and hashed.
func VerifyReviewBundle(
	ctx context.Context,
	repo, artifactDir, subjectSHA, uri string,
	expectedCandidate *CandidateManifest,
	expectedRepoID, expectedBaseSHA, expectedVerifierVersion string,
) (*EvidenceManifest, error) {
	m := reStrictArtifactRoot.FindStringSubmatch(uri)
	if len(m) != 2 {
		return nil, fmt.Errorf("invalid artifact URI %q (expected artifact://sha256/<64-hex>)", uri)
	}
	digest := m[1]
	if expectedCandidate != nil && expectedCandidate.ArtifactDigest != digest {
		return nil, fmt.Errorf("artifact URI digest %s != candidate.artifact_digest %s", digest, expectedCandidate.ArtifactDigest)
	}
	if strings.TrimSpace(artifactDir) == "" {
		return nil, errors.New("artifact directory must be configured for bundle verification")
	}
	artRoot, err := filepath.Abs(strings.TrimSpace(artifactDir))
	if err != nil {
		return nil, fmt.Errorf("resolve artifact root: %w", err)
	}

	bh, err := openBundleHandle(artRoot, digest)
	if err != nil {
		return nil, err
	}
	defer bh.Close()

	mf, mInfo, err := bh.OpenRegularFile("manifest.json")
	if err != nil {
		return nil, fmt.Errorf("manifest.json invalid: %w", err)
	}
	if mInfo.Size() > maxManifestFileBytes {
		_ = mf.Close()
		return nil, fmt.Errorf("manifest.json exceeds %d bytes", maxManifestFileBytes)
	}
	manifestRaw, readErr := io.ReadAll(io.LimitReader(mf, maxManifestFileBytes+1))
	closeErr := mf.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read manifest.json: %w", readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close manifest.json: %w", closeErr)
	}
	if len(manifestRaw) > maxManifestFileBytes {
		return nil, fmt.Errorf("manifest.json exceeds %d bytes", maxManifestFileBytes)
	}
	if gotDigest := sha256HexBytes(manifestRaw); gotDigest != digest {
		return nil, fmt.Errorf("manifest.json sha256 mismatch: disk=%s uri=%s", gotDigest, digest)
	}

	allowIntegration := expectedCandidate != nil && len(expectedCandidate.IntegrationOf) > 0
	manifest, err := parseStrictManifestBytes(manifestRaw, allowIntegration)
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
			manifest.VerifierVersion != expectedCandidate.VerifierVersion ||
			len(manifest.IntegrationOf) != len(expectedCandidate.IntegrationOf) {
			return nil, errors.New("manifest fields disagree with target candidate manifest")
		}
		for i := range manifest.IntegrationOf {
			if manifest.IntegrationOf[i] != expectedCandidate.IntegrationOf[i] {
				return nil, fmt.Errorf("manifest integration_of[%d] disagrees with target candidate", i)
			}
		}
	}

	df, _, err := bh.OpenRegularFile("diff.patch")
	if err != nil {
		return nil, fmt.Errorf("diff.patch invalid: %w", err)
	}
	diskDiffSHA, diskDiffBytes, err := sha256HexOpenedFile(df)
	if err != nil {
		return nil, fmt.Errorf("hash diff.patch: %w", err)
	}
	if diskDiffBytes != manifest.DiffBytes || diskDiffSHA != manifest.DiffSHA256 {
		return nil, fmt.Errorf("diff.patch mismatch: disk=(%d,%s) manifest=(%d,%s)", diskDiffBytes, diskDiffSHA, manifest.DiffBytes, manifest.DiffSHA256)
	}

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
	for _, kv := range [][2]string{
		{"gate_id", rc.GateID}, {"subject_sha", rc.SubjectSHA}, {"branch", rc.Branch},
		{"base_sha", rc.BaseSHA}, {"artifact_refs", strings.Join(rc.ArtifactRefs, ", ")},
	} {
		if kv[1] != "" {
			formatGutterField(&b, kv[0], kv[1])
		}
	}
	b.WriteString("\n│ instructions: Review the target commit/artifacts independently and emit ONLY a single JSON object: {\"passed\": true|false, \"summary\": \"...\", \"issues\": [...]}")
	b.WriteString("\n=== END REVIEW TARGET ===")
	return b.String()
}

// ParseReviewVerdict enforces Sec 4.6 strict formal JSON verdict rules.
func ParseReviewVerdict(out Outcome) ReviewVerdict {
	s := strings.TrimSpace(strings.ReplaceAll(lineBreakReplacer.Replace(cmp.Or(out.Output, out.Reason, out.Stderr)), "\n", " "))
	if runes := []rune(s); len(runes) > 240 {
		s = string(append(runes[:240], '.', '.', '.'))
	}
	failV := func(msg string) ReviewVerdict {
		return ReviewVerdict{Summary: s, Issues: []string{}, ParseErr: msg}
	}
	if out.Status != "completed" || out.ExitCode != 0 {
		return failV(fmt.Sprintf("reviewer host did not exit cleanly (status=%s exit_code=%d)", out.Status, out.ExitCode))
	}
	if out.Truncated || len(out.Output) > maxFormalVerdictBytes {
		return failV("reviewer stdout truncated or exceeds 65536 bytes")
	}
	obj, err := decodeStrictSingleJSONObject([]byte(out.Output))
	if err != nil {
		return failV(err.Error())
	}
	passedRaw, exists := obj["passed"]
	if !exists {
		return failV(`verdict JSON missing required boolean field "passed"`)
	}
	passedBool, ok := passedRaw.(bool)
	if !ok {
		return failV(`verdict JSON "passed" field must be a boolean`)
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
	return ReviewVerdict{Passed: passedBool, Summary: summary, Issues: issues, FromJSON: true, Valid: true}
}

func isTargetRefError(err error) bool {
	var te *TargetRefError
	return errors.As(err, &te)
}
