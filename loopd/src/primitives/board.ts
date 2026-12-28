import type { DatabaseSync } from "node:sqlite";
import { BOOTSTRAP_PRINCIPAL, resolveBoundPrincipal } from "./auth.ts";
import {
  LoopdError, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalPositiveInt,
  optionalString, requireNonEmptyString, requirePositiveInt, validateArtifactRefs,
} from "./errors.ts";
import { isGoalRunnable, parseStoredWaitSpec } from "./tx_helpers.ts";
import {
  BOARD_MEMBER_STATES, BOARD_MESSAGE_KINDS, BOARD_VISIBILITIES, BOARD_VISIBILITY_FILTERS,
  TRUSTED_LOCAL_CTX, canonicalJson, checkIdempotencyReceipt, codePointCompare, prepareCached as stmt,
  receiptBindingFromCtx, requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type BoardCommitNotice, type BoardMemberRecord, type BoardMemberState, type BoardMessageKind,
  type BoardMessageRecord, type BoardVisibility, type BoardVisibilityFilter, type Clock, type GoalStatus,
  type RpcExecContext, type StorageBackend, type TaskStatus, type WaitSpec, type WatchHub,
} from "./types.ts";
import { LedgerWatchHub, bindWatchHubToStorage, matchesBoardTarget } from "./watch.ts";

const NAME_RE = /^[a-zA-Z0-9._-]{1,64}$/;
const MAX_BODY_BYTES = 65_536;
const MAX_LIMIT = 200;

interface MemberRow { goal_id: string; agent_id: string; role: string; state: BoardMemberState; channels_json: string; parked_since_seq: number | null; mentions_only: number; last_read_seq: number; last_post_seq: number; updated_at_ms: number; }
interface MessageRow { seq: number; goal_id: string; channel: string; sender: string; mentions_json: string; kind: BoardMessageKind; refs_json: string; artifacts_json: string; visibility: BoardVisibility; body: string; effect_id: string | null; created_at_ms: number; }
interface SnapGoalRow { id: string; title: string; status: GoalStatus; version: number; no_progress_streak: number; max_no_progress_turns: number; wait_spec_json: string | null; }
interface SnapTaskRow { id: string; title: string; status: TaskStatus; owner: string | null; wait_spec_json: string | null; attempt_count: number; max_attempts: number; not_before_ms: number; }

const MSG_COLS = "seq, goal_id, channel, sender, mentions_json, kind, refs_json, artifacts_json, visibility, body, effect_id, created_at_ms";
const SQL_GET_MEMBER = "SELECT * FROM board_members WHERE goal_id = ? AND agent_id = ?";
const SQL_GOAL_MEMBERS = "SELECT * FROM board_members WHERE goal_id = ? ORDER BY agent_id ASC";
const SQL_SCAN_GOAL = `SELECT ${MSG_COLS} FROM board_messages WHERE goal_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?`;
const SQL_SCAN_GOAL_PUBLIC = `SELECT ${MSG_COLS} FROM board_messages WHERE goal_id = ? AND seq > ? AND visibility = 'public' ORDER BY seq ASC LIMIT ?`;
const SQL_SCAN_CH = `SELECT ${MSG_COLS} FROM board_messages WHERE goal_id = ? AND seq > ? AND channel = ? ORDER BY seq ASC LIMIT ?`;
const SQL_SCAN_CH_PUBLIC = `SELECT ${MSG_COLS} FROM board_messages WHERE goal_id = ? AND seq > ? AND channel = ? AND visibility = 'public' ORDER BY seq ASC LIMIT ?`;
const SQL_UPSERT_MEMBER = "INSERT INTO board_members (goal_id, agent_id, role, state, channels_json, parked_since_seq, mentions_only, last_read_seq, last_post_seq, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(goal_id, agent_id) DO UPDATE SET role = excluded.role, state = excluded.state, channels_json = excluded.channels_json, parked_since_seq = excluded.parked_since_seq, mentions_only = excluded.mentions_only, last_read_seq = excluded.last_read_seq, last_post_seq = excluded.last_post_seq, updated_at_ms = excluded.updated_at_ms";

const requireName = (v: unknown, f: string, wc = false): string => {
  const s = requireNonEmptyString(v, f);
  if (wc && s === "*") return s;
  if (!NAME_RE.test(s)) throw new LoopdError("INVALID_ARGUMENT", `${f} must match ^[a-zA-Z0-9._-]{1,64}$`, { field: f, value: s });
  return s;
};
const validateBoundActor = (s: string, f: string, ctx: RpcExecContext): string => {
  if (ctx.authMode === "enforce" && s === BOOTSTRAP_PRINCIPAL) return s;
  if (!NAME_RE.test(s)) throw new LoopdError("INVALID_ARGUMENT", `${f} must match ^[a-zA-Z0-9._-]{1,64}$`, { field: f, value: s });
  return s;
};
const optName = (v: unknown, f: string, wc = false): string | null => (v === undefined || v === null ? null : requireName(v, f, wc));
const optBool = (v: unknown, f: string): boolean | undefined => (v === undefined || v === null ? undefined : optionalBoolean(v, f, true));
const parseArr = <T>(raw: string): T[] => { try { const v = JSON.parse(raw) as unknown; return Array.isArray(v) ? (v as T[]) : []; } catch { return []; } };
const headSeqOf = (db: DatabaseSync, goalId: string): number => Number((stmt(db, "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM board_messages WHERE goal_id = ?").get(goalId) as { max_seq?: unknown } | undefined)?.max_seq ?? 0);
const pushMap = <K, V>(map: Map<K, V[]>, key: K, val: V): void => { const l = map.get(key); if (l) l.push(val); else map.set(key, [val]); };

function parseUnique<T>(raw: unknown, field: string, parseItem: (v: unknown, f: string) => T, opts?: { nonEmpty?: boolean; maxLen?: number }): T[] | undefined {
  if (raw === undefined || raw === null) return undefined;
  if (!Array.isArray(raw)) throw new LoopdError("INVALID_ARGUMENT", `${field} must be an array`, { field });
  if (opts?.nonEmpty && raw.length === 0) throw new LoopdError("INVALID_ARGUMENT", `${field} must be non-empty`, { field });
  if (opts?.maxLen !== undefined && raw.length > opts.maxLen) throw new LoopdError("INVALID_ARGUMENT", `${field} exceeds maximum length ${opts.maxLen}`, { field });
  const out: T[] = [];
  const seen = new Set<T>();
  for (let i = 0; i < raw.length; i++) {
    const item = parseItem(raw[i], `${field}[${i}]`);
    if (!seen.has(item)) { seen.add(item); out.push(item); }
  }
  return out;
}

const parseMention = (v: unknown, f: string): string => {
  const raw = requireNonEmptyString(v, f).trim();
  const norm = raw.startsWith("@") ? raw.slice(1) : raw;
  if (norm !== "all" && !(norm.startsWith("#") ? NAME_RE.test(norm.slice(1)) : NAME_RE.test(norm))) {
    throw new LoopdError("INVALID_ARGUMENT", `Invalid mention target: ${raw}`, { field: "mentions", value: raw });
  }
  return norm;
};

function upsertMember(db: DatabaseSync, m: BoardMemberRecord): BoardMemberRecord {
  stmt(db, SQL_UPSERT_MEMBER).run(m.goal_id, m.agent_id, m.role, m.state, canonicalJson(m.channels), m.parked_since_seq, m.mentions_only ? 1 : 0, m.last_read_seq, m.last_post_seq, m.updated_at_ms);
  return m;
}
const rowToMember = (r: MemberRow): BoardMemberRecord => ({
  goal_id: r.goal_id, agent_id: r.agent_id, role: r.role, state: r.state, channels: parseArr<string>(r.channels_json),
  parked_since_seq: r.parked_since_seq, mentions_only: r.mentions_only === 1, last_read_seq: r.last_read_seq, last_post_seq: r.last_post_seq, updated_at_ms: r.updated_at_ms,
});
const rowToMessage = (r: MessageRow, bodyCut?: boolean): BoardMessageRecord => {
  const rec: BoardMessageRecord = {
    seq: r.seq, goal_id: r.goal_id, channel: r.channel, sender: r.sender, mentions: parseArr<string>(r.mentions_json),
    kind: r.kind, refs: parseArr<number>(r.refs_json), artifacts: parseArr<string>(r.artifacts_json),
    visibility: r.visibility, body: r.body, effect_id: r.effect_id, created_at_ms: r.created_at_ms,
  };
  if (bodyCut !== undefined) rec.body_cut = bodyCut;
  return rec;
};

function applyByteBudget(rows: readonly MessageRow[], limit: number, maxBytes: number) {
  const messages: BoardMessageRecord[] = [];
  const wholeSeqs = new Set<number>();
  let maxWholeSeq: number | null = null, usedBytes = 0, truncated = false;
  for (let i = 0; i < Math.min(rows.length, limit); i++) {
    const row = rows[i]!;
    const bytes = Buffer.byteLength(row.body, "utf8");
    if (usedBytes + bytes <= maxBytes) {
      messages.push(rowToMessage(row, false)); usedBytes += bytes; wholeSeqs.add(row.seq); maxWholeSeq = row.seq;
    } else {
      const rem = Math.max(0, maxBytes - usedBytes);
      if (rem > 0 || messages.length === 0) {
        const buf = Buffer.from(row.body, "utf8");
        let end = Math.min(rem, buf.length);
        while (end > 0 && (buf[end]! & 0xc0) === 0x80) end -= 1;
        messages.push({ ...rowToMessage(row, true), body: rem > 0 ? buf.subarray(0, end).toString("utf8") : "" });
      }
      truncated = true; break;
    }
  }
  return { messages, hasMore: rows.length > limit || truncated, maxWholeSeq, wholeSeqs };
}

function readMatchingMessages(
  db: DatabaseSync, goalId: string, agentId: string, channels: ReadonlySet<string>,
  mentionsOnly: boolean, afterSeq: number, limit: number, visibilityFilter: BoardVisibilityFilter = "all",
): BoardMessageRecord[] {
  const target = { goalId, agentId, channels, mentionsOnly, visibilityFilter };
  const matched: BoardMessageRecord[] = [];
  const chunk = Math.max(limit * 4, 256);
  const scanSql = visibilityFilter === "human" ? SQL_SCAN_GOAL_PUBLIC : SQL_SCAN_GOAL;
  for (let cursor = afterSeq; matched.length < limit; ) {
    const rows = stmt(db, scanSql).all(goalId, cursor, chunk) as unknown as MessageRow[];
    if (rows.length === 0) break;
    for (const r of rows) {
      cursor = r.seq;
      if (matchesBoardTarget(target, { goal_id: r.goal_id, channel: r.channel, mentions: parseArr<string>(r.mentions_json), visibility: r.visibility })) {
        matched.push(rowToMessage(r));
        if (matched.length >= limit) break;
      }
    }
    if (rows.length < chunk) break;
  }
  return matched;
}

export function createBoardHandlers(storage: StorageBackend, clock: Clock, watchHub?: WatchHub) {
  let activeWatchHub = watchHub;
  if (!activeWatchHub) { const localHub = new LedgerWatchHub(); bindWatchHubToStorage(storage, localHub); activeWatchHub = localHub; }
  return {
    "board.register": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ member: BoardMemberRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const rawAgentId = optionalString(params.agent_id, "agent_id");
      const agentId = validateBoundActor(resolveBoundPrincipal(ctx, rawAgentId, "agent_id", true)!, "agent_id", ctx);
      const role = optName(params.role, "role"), state = optionalEnum(params.state, "state", BOARD_MEMBER_STATES);
      const channels = parseUnique(params.channels, "channels", (v, f) => requireName(v, f, true), { nonEmpty: true });
      const mentionsOnly = optBool(params.mentions_only, "mentions_only");
      const member = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        requireGoalExists(db, goalId);
        const cur = stmt(db, SQL_GET_MEMBER).get(goalId, agentId) as unknown as MemberRow | undefined;
        const nextState: BoardMemberState = state ?? cur?.state ?? "working";
        return upsertMember(db, {
          goal_id: goalId, agent_id: agentId, role: role ?? cur?.role ?? "worker", state: nextState,
          channels: channels ?? (cur ? parseArr<string>(cur.channels_json) : ["main"]),
          parked_since_seq: nextState === "waiting" ? (cur?.parked_since_seq ?? null) : null,
          mentions_only: mentionsOnly ?? (cur ? cur.mentions_only === 1 : true),
          last_read_seq: cur?.last_read_seq ?? 0, last_post_seq: cur?.last_post_seq ?? 0, updated_at_ms: clock(),
        });
      });
      return { member };
    },

    "board.post": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ message: BoardMessageRecord; replayed: boolean }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const rawSender = optionalString(params.sender, "sender");
      const sender = validateBoundActor(resolveBoundPrincipal(ctx, rawSender, "sender", true)!, "sender", ctx);
      const channel = optName(params.channel, "channel") ?? "main";
      const mentions = parseUnique(params.mentions, "mentions", parseMention) ?? [];
      const kind = optionalEnum(params.kind, "kind", BOARD_MESSAGE_KINDS) ?? "update";
      const refs = parseUnique(params.refs, "refs", requirePositiveInt, { maxLen: MAX_LIMIT }) ?? [];
      const artifacts = validateArtifactRefs(params.artifacts, "artifacts");
      const visibility = optionalEnum(params.visibility, "visibility", BOARD_VISIBILITIES) ?? "public";
      const body = requireNonEmptyString(params.body, "body");
      const bodyBytes = Buffer.byteLength(body, "utf8");
      if (bodyBytes > MAX_BODY_BYTES) throw new LoopdError("INVALID_ARGUMENT", `body exceeds maximum size of ${MAX_BODY_BYTES} bytes`, { field: "body", max_bytes: MAX_BODY_BYTES, actual_bytes: bodyBytes });
      const ifChannelSeq = optionalNonNegativeInt(params.if_channel_seq, "if_channel_seq");
      const effectId = optionalString(params.effect_id, "effect_id");
      const strictMentions = optionalBoolean(params.strict_mentions, "strict_mentions", true);
      const digestInput: Record<string, unknown> = {
        op: "board.post", goal_id: goalId, channel, mentions, kind, refs, artifacts, visibility, body,
      };
      if (rawSender !== null) digestInput.sender = rawSender;
      const digest = effectId !== null ? sha256Hex(canonicalJson(digestInput)) : null;
      const binding = receiptBindingFromCtx("board.post", ctx);

      let committedNotice: BoardCommitNotice | null = null;
      const result = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        if (effectId !== null && digest !== null) {
          const replayed = checkIdempotencyReceipt<{ message: BoardMessageRecord }>(db, effectId, digest, binding);
          if (replayed) return { message: replayed.message, replayed: true };
        }
        requireGoalExists(db, goalId);
        if (ifChannelSeq !== undefined) {
          const curSeq = Number((stmt(db, "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM board_messages WHERE goal_id = ? AND channel = ?").get(goalId, channel) as { max_seq?: unknown } | undefined)?.max_seq ?? 0);
          if (curSeq > ifChannelSeq) {
            const missed = Number((stmt(db, "SELECT COUNT(*) AS cnt FROM board_messages WHERE goal_id = ? AND channel = ? AND seq > ?").get(goalId, channel, ifChannelSeq) as { cnt?: unknown } | undefined)?.cnt ?? 0);
            throw new LoopdError("CONFLICT", `Stale board channel ${channel} for goal ${goalId}: expected <= ${ifChannelSeq}, current ${curSeq}`, { goal_id: goalId, channel, expected_seq: ifChannelSeq, current_seq: curSeq, missed_count: missed });
          }
        }
        const agentTargets = mentions.filter((m) => m !== "all" && !m.startsWith("#"));
        if (agentTargets.length > 0) {
          const states = new Map((stmt(db, SQL_GOAL_MEMBERS).all(goalId) as unknown as MemberRow[]).map((r) => [r.agent_id, r.state]));
          const invalid = agentTargets.filter((t) => states.get(t) === "killed" || (states.get(t) === undefined && states.size > 0 && strictMentions));
          if (invalid.length > 0) throw new LoopdError("INVALID_ARGUMENT", `Invalid or killed @mention target(s): ${invalid.join(", ")}`, { goal_id: goalId, invalid_mentions: invalid });
        }
        const now = clock();
        const seq = Number(stmt(db, "INSERT INTO board_messages (goal_id, channel, sender, mentions_json, kind, refs_json, artifacts_json, visibility, body, effect_id, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
          goalId, channel, sender, canonicalJson(mentions), kind, canonicalJson(refs), canonicalJson(artifacts), visibility, body, effectId, now,
        ).lastInsertRowid);
        stmt(db, "INSERT INTO board_members (goal_id, agent_id, role, state, channels_json, parked_since_seq, mentions_only, last_read_seq, last_post_seq, updated_at_ms) VALUES (?, ?, 'worker', 'working', ?, NULL, 1, 0, ?, ?) ON CONFLICT(goal_id, agent_id) DO UPDATE SET state = 'working', parked_since_seq = NULL, last_post_seq = excluded.last_post_seq, updated_at_ms = excluded.updated_at_ms")
          .run(goalId, sender, canonicalJson([channel]), seq, now);
        const message: BoardMessageRecord = { seq, goal_id: goalId, channel, sender, mentions, kind, refs, artifacts, visibility, body, effect_id: effectId, created_at_ms: now };
        committedNotice = { type: "board.posted", seq, goal_id: goalId, channel, sender, mentions, visibility };
        storage.recordCommitNotice?.(committedNotice);
        if (effectId !== null && digest !== null) storeIdempotencyReceipt(db, effectId, digest, { message }, now, binding);
        return { message, replayed: false };
      });
      if (!result.replayed && committedNotice !== null && typeof storage.recordCommitNotice !== "function") activeWatchHub.notifyBoardCommit([committedNotice]);
      return result;
    },

    "board.read": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX) => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const agentId = optName(params.agent_id, "agent_id");
      const channel = optName(params.channel, "channel", true) ?? "*";
      const afterSeq = optionalNonNegativeInt(params.after_seq, "after_seq") ?? 0;
      const seqs = parseUnique(params.seqs, "seqs", requirePositiveInt, { maxLen: MAX_LIMIT });
      const kinds = parseUnique(params.kinds, "kinds", (v, f) => {
        const s = requireNonEmptyString(v, f);
        if (!BOARD_MESSAGE_KINDS.includes(s as BoardMessageKind)) throw new LoopdError("INVALID_ARGUMENT", `Invalid ${f}: ${s}`, { field: "kinds", value: s });
        return s as BoardMessageKind;
      });
      const limit = Math.min(optionalPositiveInt(params.limit, "limit") ?? 50, MAX_LIMIT);
      const maxBytes = optionalPositiveInt(params.max_bytes, "max_bytes") ?? 32_768;
      const advanceCursor = optionalBoolean(params.advance_cursor, "advance_cursor", false);
      const visibilityFilter = optionalEnum(params.visibility_filter, "visibility_filter", BOARD_VISIBILITY_FILTERS) ?? "all";
      const isHumanOnly = visibilityFilter === "human";
      const isSeqsMode = seqs !== undefined;

      const execRead = (db: DatabaseSync) => {
        requireGoalExists(db, goalId);
        const headSeq = headSeqOf(db, goalId);
        let rows: MessageRow[];
        if (isSeqsMode) {
          const visSql = isHumanOnly ? " AND visibility = 'public'" : "";
          rows = seqs.length === 0 ? [] : (db.prepare(`SELECT ${MSG_COLS} FROM board_messages WHERE goal_id = ? AND seq IN (${seqs.map(() => "?").join(", ")})${visSql} ORDER BY seq ASC`).all(goalId, ...seqs) as unknown as MessageRow[]);
        } else if (!kinds || kinds.length === 0) {
          rows = (channel === "*"
            ? stmt(db, isHumanOnly ? SQL_SCAN_GOAL_PUBLIC : SQL_SCAN_GOAL).all(goalId, afterSeq, limit + 1)
            : stmt(db, isHumanOnly ? SQL_SCAN_CH_PUBLIC : SQL_SCAN_CH).all(goalId, afterSeq, channel, limit + 1)) as unknown as MessageRow[];
        } else {
          const where = ["goal_id = ?", "seq > ?", ...(channel === "*" ? [] : ["channel = ?"]), ...(isHumanOnly ? ["visibility = 'public'"] : []), `kind IN (${kinds.map(() => "?").join(", ")})`];
          rows = db.prepare(`SELECT ${MSG_COLS} FROM board_messages WHERE ${where.join(" AND ")} ORDER BY seq ASC LIMIT ?`).all(goalId, afterSeq, ...(channel === "*" ? [] : [channel]), ...kinds, limit + 1) as unknown as MessageRow[];
        }
        const { messages, hasMore, maxWholeSeq, wholeSeqs } = applyByteBudget(rows, isSeqsMode ? Math.max(seqs.length, 1) : limit, maxBytes);
        const member = agentId !== null ? (stmt(db, SQL_GET_MEMBER).get(goalId, agentId) as unknown as MemberRow | undefined) : undefined;
        let cursorSeq = member?.last_read_seq ?? 0;

        if (advanceCursor && agentId !== null && !isSeqsMode && maxWholeSeq !== null && maxWholeSeq > cursorSeq) {
          const chSet = new Set(member ? parseArr<string>(member.channels_json) : ["main"]);
          const betweenSql = isHumanOnly
            ? "SELECT seq, mentions_json FROM board_messages WHERE goal_id = ? AND seq > ? AND seq <= ? AND visibility = 'public' ORDER BY seq ASC"
            : "SELECT seq, mentions_json FROM board_messages WHERE goal_id = ? AND seq > ? AND seq <= ? ORDER BY seq ASC";
          const between = stmt(db, betweenSql).all(goalId, cursorSeq, maxWholeSeq) as unknown as Array<{ seq: number; mentions_json: string }>;
          const blocked = between.find((r) => !wholeSeqs.has(r.seq) && parseArr<string>(r.mentions_json).some((m) => m === agentId || m === "all" || (m.startsWith("#") && (chSet.has("*") || chSet.has(m.slice(1))))));
          let candidate = blocked ? cursorSeq : maxWholeSeq;
          if (blocked) for (const s of wholeSeqs) if (s < blocked.seq && s > candidate) candidate = s;
          if (candidate > cursorSeq) {
            const now = clock();
            if (member) stmt(db, "UPDATE board_members SET last_read_seq = ?, updated_at_ms = ? WHERE goal_id = ? AND agent_id = ?").run(candidate, now, goalId, agentId);
            else upsertMember(db, { goal_id: goalId, agent_id: agentId, role: "worker", state: "working", channels: ["main"], parked_since_seq: null, mentions_only: true, last_read_seq: candidate, last_post_seq: 0, updated_at_ms: now });
            cursorSeq = candidate;
          }
        }
        return { messages, head_seq: headSeq, cursor_seq: cursorSeq, has_more: hasMore };
      };
      return advanceCursor && agentId !== null && !isSeqsMode
        ? storage.enqueueWrite((db) => { ctx.verifyInTx?.(db); return execRead(db); })
        : storage.read(execRead);
    },

    "board.watch": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX) => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const rawAgentId = requireNonEmptyString(params.agent_id, "agent_id");
      const agentId = validateBoundActor(rawAgentId, "agent_id", ctx);
      const explicitCh = parseUnique(params.channels, "channels", (v, f) => requireName(v, f, true), { nonEmpty: true });
      const explicitAfter = optionalNonNegativeInt(params.after_seq, "after_seq"), explicitMO = optBool(params.mentions_only, "mentions_only");
      const visibilityFilter = optionalEnum(params.visibility_filter, "visibility_filter", BOARD_VISIBILITY_FILTERS) ?? "all";
      const rawTimeout = optionalNonNegativeInt(params.timeout_ms, "timeout_ms");
      const timeoutMs = rawTimeout === undefined ? 25_000 : Math.min(60_000, rawTimeout);
      const limit = Math.min(optionalPositiveInt(params.limit, "limit") ?? 50, MAX_LIMIT);
      if (activeWatchHub.isAborted) throw new LoopdError("UNAVAILABLE", "Daemon is shutting down");
      if (activeWatchHub.activeCount >= activeWatchHub.maxWaiters) throw new LoopdError("UNAVAILABLE", `Maximum concurrent watchers (${activeWatchHub.maxWaiters}) reached`, { max_waiters: activeWatchHub.maxWaiters });

      const parked = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        requireGoalExists(db, goalId);
        const cur = stmt(db, SQL_GET_MEMBER).get(goalId, agentId) as unknown as MemberRow | undefined;
        if (cur?.state === "killed") throw new LoopdError("CONFLICT", `Board member ${agentId} is killed`, { goal_id: goalId, agent_id: agentId });
        const afterSeq = explicitAfter ?? cur?.last_read_seq ?? 0;
        const channels = explicitCh ?? (cur ? parseArr<string>(cur.channels_json) : ["main"]);
        const mentionsOnly = explicitMO ?? (cur ? cur.mentions_only === 1 : true);
        const headSeq = headSeqOf(db, goalId);
        const initial = readMatchingMessages(db, goalId, agentId, new Set(channels), mentionsOnly, afterSeq, limit, visibilityFilter);
        const base = { goal_id: goalId, agent_id: agentId, role: cur?.role ?? "worker", channels, mentions_only: mentionsOnly, last_read_seq: cur?.last_read_seq ?? 0, last_post_seq: cur?.last_post_seq ?? 0, updated_at_ms: clock() };
        if (initial.length > 0) { upsertMember(db, { ...base, state: "working", parked_since_seq: null }); return { done: true as const, result: { messages: initial, head_seq: headSeq, timed_out: false } }; }
        upsertMember(db, { ...base, state: "waiting", parked_since_seq: afterSeq });
        if (timeoutMs <= 0) return { done: true as const, result: { messages: [] as BoardMessageRecord[], head_seq: headSeq, timed_out: true } };
        return { done: false as const, afterSeq, channels, mentionsOnly };
      });
      if (parked.done) return parked.result;
      const chSet = new Set(parked.channels);
      const res = await activeWatchHub.watchBoard(
        { goal_id: goalId, agent_id: agentId, channels: parked.channels, after_seq: parked.afterSeq, mentions_only: parked.mentionsOnly, timeout_ms: timeoutMs, limit, visibility_filter: visibilityFilter },
        () => storage.read((db) => readMatchingMessages(db, goalId, agentId, chSet, parked.mentionsOnly, parked.afterSeq, limit, visibilityFilter)),
        undefined, undefined, () => storage.read((db) => headSeqOf(db, goalId)),
      );
      if (!res.timed_out) await storage.enqueueWrite((db) => { stmt(db, "UPDATE board_members SET state = 'working', parked_since_seq = NULL, updated_at_ms = ? WHERE goal_id = ? AND agent_id = ? AND state != 'killed'").run(clock(), goalId, agentId); });
      return res;
    },

    "board.snapshot": (params: Record<string, unknown>) => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id"), agentId = optName(params.agent_id, "agent_id");
      const channel = optName(params.channel, "channel", true) ?? "*", explicitSince = optionalNonNegativeInt(params.since_seq, "since_seq");
      const includeMessages = optionalBoolean(params.include_messages, "include_messages", true);
      const msgLimit = Math.min(optionalPositiveInt(params.message_limit, "message_limit") ?? 20, MAX_LIMIT);
      const maxBytes = optionalPositiveInt(params.max_bytes, "max_bytes") ?? 16_384;
      const visibilityFilter = optionalEnum(params.visibility_filter, "visibility_filter", BOARD_VISIBILITY_FILTERS) ?? "all";
      const isHumanOnly = visibilityFilter === "human";
      return storage.read((db) => {
        const g = stmt(db, "SELECT id, title, status, version, no_progress_streak, max_no_progress_turns, wait_spec_json FROM goals WHERE id = ?").get(goalId) as unknown as SnapGoalRow | undefined;
        if (!g) throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });
        const now = clock();
        const taskRows = stmt(db, "SELECT id, title, status, owner, wait_spec_json, attempt_count, max_attempts, not_before_ms FROM tasks WHERE goal_id = ? ORDER BY created_at_ms ASC, id ASC").all(goalId) as unknown as SnapTaskRow[];
        const depRows = stmt(db, "SELECT d.task_id, d.depends_on_id FROM task_deps d JOIN tasks t ON t.id = d.task_id WHERE t.goal_id = ?").all(goalId) as unknown as Array<{ task_id: string; depends_on_id: string }>;
        const leaseRows = stmt(db, "SELECT resource_key, owner, fencing_token, expires_at_ms FROM leases WHERE owner IS NOT NULL AND expires_at_ms > ? ORDER BY resource_key ASC").all(now) as unknown as Array<{ resource_key: string; owner: string; fencing_token: number; expires_at_ms: number }>;
        const memberRows = stmt(db, SQL_GOAL_MEMBERS).all(goalId) as unknown as MemberRow[];
        const budgetRow = stmt(db, "SELECT limit_units, spent_units, reserved_units FROM budgets WHERE goal_id = ?").get(goalId) as unknown as { limit_units: number; spent_units: number; reserved_units: number } | undefined;

        const statusById = new Map(taskRows.map((t) => [t.id, t.status]));
        const depsByTask = new Map<string, string[]>();
        for (const d of depRows) pushMap(depsByTask, d.task_id, d.depends_on_id);
        const counts: Record<TaskStatus, number> = { pending: 0, claimed: 0, waiting_external: 0, waiting_human: 0, completed: 0, failed: 0, superseded: 0 };
        const readyIds: string[] = [], failedIds: string[] = [];
        const claimed: Array<{ id: string; title: string; owner: string | null }> = [];
        const waitingHuman: Array<{ id: string; title: string; wait_spec: WaitSpec | null }> = [];
        const waitingExternal: Array<{ id: string; title: string; wait_spec: WaitSpec | null }> = [];
        const claimedByOwner = new Map<string, string[]>();
        const goalRunnable = isGoalRunnable(g.status);
        for (const t of taskRows) {
          counts[t.status] += 1;
          if (goalRunnable && t.status === "pending" && t.not_before_ms <= now && t.attempt_count < t.max_attempts && !(depsByTask.get(t.id) ?? []).some((d) => statusById.get(d) !== "completed")) readyIds.push(t.id);
          else if (t.status === "claimed") { claimed.push({ id: t.id, title: t.title, owner: t.owner }); if (t.owner) pushMap(claimedByOwner, t.owner, t.id); }
          else if (t.status === "waiting_human") waitingHuman.push({ id: t.id, title: t.title, wait_spec: parseStoredWaitSpec(t.wait_spec_json) });
          else if (t.status === "waiting_external") waitingExternal.push({ id: t.id, title: t.title, wait_spec: parseStoredWaitSpec(t.wait_spec_json) });
          else if (t.status === "failed") failedIds.push(t.id);
        }
        const leasesByOwner = new Map<string, Array<{ resource_key: string; fencing_token: number; expires_at_ms: number }>>();
        for (const l of leaseRows) if (!l.resource_key.startsWith("task:") || statusById.has(l.resource_key.slice(5))) pushMap(leasesByOwner, l.owner, { resource_key: l.resource_key, fencing_token: l.fencing_token, expires_at_ms: l.expires_at_ms });
        const roster = memberRows.map((m) => ({ ...rowToMember(m), claimed_task_ids: (claimedByOwner.get(m.agent_id) ?? []).sort(codePointCompare), active_leases: leasesByOwner.get(m.agent_id) ?? [] }));
        const live = roster.filter((m) => m.state !== "killed" && m.state !== "stopped");
        const sinceSeq = explicitSince ?? (agentId ? memberRows.find((m) => m.agent_id === agentId)?.last_read_seq ?? 0 : 0);
        const unread = !includeMessages ? [] : applyByteBudget((channel === "*"
          ? stmt(db, isHumanOnly ? SQL_SCAN_GOAL_PUBLIC : SQL_SCAN_GOAL).all(goalId, sinceSeq, msgLimit + 1)
          : stmt(db, isHumanOnly ? SQL_SCAN_CH_PUBLIC : SQL_SCAN_CH).all(goalId, sinceSeq, channel, msgLimit + 1)) as unknown as MessageRow[], msgLimit, maxBytes).messages;
        return {
          goal: { id: g.id, title: g.title, status: g.status, version: g.version, no_progress_streak: g.no_progress_streak ?? 0, max_no_progress_turns: g.max_no_progress_turns ?? 0, wait_spec: parseStoredWaitSpec(g.wait_spec_json) },
          board_head_seq: headSeqOf(db, goalId), roster, all_waiting: live.length > 0 && live.every((m) => m.state === "waiting"),
          tasks: { counts_by_status: counts, ready_ids: readyIds, claimed, waiting_human: waitingHuman, waiting_external: waitingExternal, failed_ids: failedIds },
          budget: budgetRow ? { limit_units: budgetRow.limit_units, spent_units: budgetRow.spent_units, reserved_units: budgetRow.reserved_units, remaining_units: Math.max(0, budgetRow.limit_units - budgetRow.spent_units - budgetRow.reserved_units) } : null,
          unread_messages: unread,
        };
      });
    },
  };
}
