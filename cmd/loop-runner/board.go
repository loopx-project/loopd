package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

type BoardMessage struct {
	Seq                         int64
	Channel, Sender, Kind, Body string
	Artifacts                   []string
	BodyCut                     bool `json:"body_cut"`
}
type BoardSnapshot struct {
	Goal         struct{ ID, Status string }
	BoardHeadSeq int64 `json:"board_head_seq"`
	Roster       []struct {
		AgentID        string `json:"agent_id"`
		Role, State    string
		ClaimedTaskIDs []string `json:"claimed_task_ids"`
	}
	AllWaiting bool `json:"all_waiting"`
	Tasks      struct {
		CountsByStatus map[string]int `json:"counts_by_status"`
		ReadyIDs       []string       `json:"ready_ids"`
	}
	Budget *struct {
		LimitUnits     int64 `json:"limit_units"`
		SpentUnits     int64 `json:"spent_units"`
		ReservedUnits  int64 `json:"reserved_units"`
		RemainingUnits int64 `json:"remaining_units"`
	}
	UnreadMessages []BoardMessage `json:"unread_messages"`
}
type boardState struct {
	seq, hops          int64
	trig, prog, unread bool
}

// lineBreakReplacer normalizes all 10 Unicode line breaks (+ CRLF) to \n before │ gutter framing.
var lineBreakReplacer = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\v", "\n", "\f", "\n", "\u001c", "\n", "\u001d", "\n", "\u001e", "\n", "\u0085", "\n", "\u2028", "\n", "\u2029", "\n")

func cleanASCII(s string) string {
	return strings.Map(func(r rune) rune {
		return map[bool]rune{true: r, false: '_'}[r >= 0x21 && r <= 0x7e && r != '[' && r != ']']
	}, s)
}
func FormatBoardFrame(m BoardMessage) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[board seq=%d ch=%s from=%s kind=%s]", m.Seq, cmp.Or(cleanASCII(m.Channel), "main"), cmp.Or(cleanASCII(m.Sender), "-"), cmp.Or(cleanASCII(m.Kind), "update"))
	for _, line := range strings.Split(lineBreakReplacer.Replace(m.Body), "\n") {
		b.WriteString("\n│ " + line)
	}
	if len(m.Artifacts) > 0 {
		b.WriteString("\n│ artifacts: " + strings.ReplaceAll(lineBreakReplacer.Replace(strings.Join(m.Artifacts, ", ")), "\n", " "))
	}
	if m.BodyCut {
		fmt.Fprintf(&b, "\n│ [body_cut: use loopctl board read --seqs %d]", m.Seq)
	}
	return b.String()
}
func FormatStatePanel(snap BoardSnapshot) string {
	var b strings.Builder
	fmt.Fprintf(&b, "=== STATE PANEL (goal=%s status=%s head=#%d) ===", cmp.Or(cleanASCII(snap.Goal.ID), "-"), cmp.Or(cleanASCII(snap.Goal.Status), "-"), snap.BoardHeadSeq)
	if len(snap.Roster) > 0 {
		b.WriteString("\nRoster:")
		for i, m := range snap.Roster {
			extra := map[bool]string{true: fmt.Sprintf("[tasks=%d]", len(m.ClaimedTaskIDs))}[len(m.ClaimedTaskIDs) > 0]
			fmt.Fprintf(&b, "%s%s(%s:%s)%s", map[bool]string{true: " ", false: ", "}[i == 0], cleanASCII(m.AgentID), cmp.Or(cleanASCII(m.Role), "worker"), cmp.Or(cleanASCII(m.State), "-"), extra)
		}
		fmt.Fprintf(&b, " [all_waiting=%t]", snap.AllWaiting)
	}
	if len(snap.Tasks.CountsByStatus) > 0 || len(snap.Tasks.ReadyIDs) > 0 {
		b.WriteString("\nDAG:")
		for _, k := range slices.Sorted(maps.Keys(snap.Tasks.CountsByStatus)) {
			fmt.Fprintf(&b, " %s=%d", cleanASCII(k), snap.Tasks.CountsByStatus[k])
		}
		fmt.Fprintf(&b, " ready=%d", len(snap.Tasks.ReadyIDs))
	}
	if snap.Budget != nil {
		fmt.Fprintf(&b, "\nBudget: remaining=%d/%d (spent=%d reserved=%d)", snap.Budget.RemainingUnits, snap.Budget.LimitUnits, snap.Budget.SpentUnits, snap.Budget.ReservedUnits)
	}
	if len(snap.UnreadMessages) > 0 {
		b.WriteString("\nUnread Board Notes:")
		for _, m := range snap.UnreadMessages {
			b.WriteString("\n" + FormatBoardFrame(m))
		}
	}
	return b.String() + "\n=== TASK ==="
}
func (r *Runner) boardRegister(ctx context.Context, state string) error {
	p := M{"goal_id": r.Cfg.GoalID, "role": cmp.Or(r.Cfg.Role, "worker"), "state": state, "channels": []string{cmp.Or(r.Cfg.Channel, "main")}, "mentions_only": true}
	if strings.TrimSpace(r.Cfg.Owner) != "" {
		p["agent_id"] = r.Cfg.Owner
	}
	return r.Client.Call(ctx, 5*time.Second, "board.register", p, nil)
}
func (r *Runner) boardAdvance(ctx context.Context, msgs []BoardMessage, bs *boardState) {
	if whole := slices.IndexFunc(msgs, func(m BoardMessage) bool { return m.BodyCut }); whole != 0 && len(msgs) > 0 {
		if whole < 0 {
			whole = len(msgs)
		}
		p := M{"goal_id": r.Cfg.GoalID, "channel": cmp.Or(r.Cfg.Channel, "main"), "after_seq": max(msgs[0].Seq-1, 0), "limit": whole, "max_bytes": 16384, "advance_cursor": true}
		if strings.TrimSpace(r.Cfg.Owner) != "" {
			p["agent_id"] = r.Cfg.Owner
		}
		if out, err := r.rpc(ctx, 5*time.Second, "board.read", p); err == nil {
			bs.seq = max(bs.seq, out.CursorSeq)
		}
	}
}
func (r *Runner) boardPost(kind, effectID, body, mentionsRaw string, artifacts []string) error {
	p := M{"goal_id": r.Cfg.GoalID, "channel": cmp.Or(r.Cfg.Channel, "main"), "kind": kind, "body": body, "effect_id": effectID}
	if strings.TrimSpace(r.Cfg.Owner) != "" {
		p["sender"] = r.Cfg.Owner
	}
	if m := strings.FieldsFunc(mentionsRaw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '@' }); len(m) > 0 {
		p["mentions"] = m
	}
	if len(artifacts) > 0 {
		p["artifacts"] = artifacts
	}
	var lastErr error
	backoffs := []time.Duration{0, 100 * time.Millisecond, 250 * time.Millisecond}
	for attempt, delay := range backoffs {
		if delay > 0 {
			time.Sleep(delay)
		}
		err := r.Client.Call(context.Background(), 5*time.Second, "board.post", p, nil)
		if err == nil {
			return nil
		}
		lastErr = err
		if r.Log != nil {
			r.Log.Printf("board.post failed (kind=%s attempt=%d): %v", kind, attempt+1, err)
		}
		var re *RPCError
		if errors.As(err, &re) {
			if re.Code == "INVALID_ARGUMENT" && p["mentions"] != nil && p["strict_mentions"] == nil {
				p["strict_mentions"] = false
				if err2 := r.Client.Call(context.Background(), 5*time.Second, "board.post", p, nil); err2 != nil {
					if r.Log != nil {
						r.Log.Printf("board.post retry (strict_mentions=false) failed (kind=%s): %v", kind, err2)
					}
					return err2
				}
				return nil
			}
			return err
		}
	}
	return lastErr
}
func (r *Runner) boardPostOutcome(taskID, turnID string, out Outcome, ev EvidenceResult, reviewVerdict *ReviewVerdict, fallbackArtifacts []string) error {
	snippetSrc := cmp.Or(out.Output, out.Reason, out.Stderr)
	if reviewVerdict != nil && strings.TrimSpace(reviewVerdict.Summary) != "" {
		snippetSrc = reviewVerdict.Summary
	}
	s := []rune(strings.TrimSpace(strings.ReplaceAll(lineBreakReplacer.Replace(snippetSrc), "\n", " ")))
	if len(s) > 200 {
		s = append(s[:200], '.', '.', '.')
	}
	kind := cmp.Or(map[string]string{"completed": "done", "handover": "handoff"}[out.Status], "blocker")
	if reviewVerdict != nil && out.Status == "completed" {
		kind = "review"
	}
	meta := ""
	if ev.RecoveryRef != "" {
		meta += " recovery_ref=" + ev.RecoveryRef
	}
	if ev.SubjectSHA != "" {
		meta += " subject_sha=" + ev.SubjectSHA
	}
	if reviewVerdict != nil {
		meta += fmt.Sprintf(" passed=%t", reviewVerdict.Passed)
	}
	artifacts := ev.ArtifactRefs
	if len(artifacts) == 0 {
		artifacts = fallbackArtifacts
	}
	return r.boardPost(kind, "board-post-"+turnID, fmt.Sprintf("task=%s turn=%s status=%s reason=%s%s: %s", taskID, turnID, out.Status, cmp.Or(out.Reason, "-"), meta, string(s)), r.Cfg.NotifyOnDone, artifacts)
}
func (r *Runner) boardCheckHops(acted bool, bs *boardState) bool {
	if acted && bs.prog {
		bs.hops, bs.trig = 0, false
	} else if (acted && (bs.trig || bs.unread)) || (!acted && bs.trig) {
		bs.hops, bs.trig = bs.hops+1, false
		if maxHops := int64(cmp.Or(r.Cfg.MaxHops, 3)); bs.hops >= maxHops {
			_ = r.boardPost("blocker", fmt.Sprintf("board-hop-%s-%s-%d-%d", r.Cfg.GoalID, r.Cfg.Owner, bs.seq, bs.hops), fmt.Sprintf("wake-loop guard triggered: %d consecutive no-progress board rounds (max_hops=%d); stopping", bs.hops, maxHops), cmp.Or(r.Cfg.NotifyOnDone, "all"), nil)
			return true
		}
	}
	return false
}
func (r *Runner) boardWatch(ctx context.Context, bs *boardState) error {
	wMs := cmp.Or(r.Cfg.WatchTimeoutMs, int64(25000))
	p := M{"goal_id": r.Cfg.GoalID, "channels": []string{cmp.Or(r.Cfg.Channel, "main")}, "mentions_only": true, "timeout_ms": wMs}
	if strings.TrimSpace(r.Cfg.Owner) != "" {
		p["agent_id"] = r.Cfg.Owner
	}
	if bs.seq > 0 {
		p["after_seq"] = bs.seq
	}
	out, err := r.rpc(ctx, time.Duration(wMs)*time.Millisecond+10*time.Second, "board.watch", p)
	if err != nil {
		return skipCode(err, "|UNAVAILABLE|")
	}
	if len(out.Messages) > 0 {
		bs.trig = !out.TimedOut
		for _, m := range out.Messages {
			bs.seq = max(bs.seq, m.Seq)
		}
	} else {
		bs.seq, bs.trig = max(bs.seq, out.HeadSeq), false
	}
	return nil
}
