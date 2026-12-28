import { LoopdError } from "./errors.ts";
import type {
  BoardCommitNotice, BoardMessageRecord, BoardVisibility, BoardVisibilityFilter,
  BoardWatchParams, BoardWatchResult, LedgerEventRecord, StorageBackend, WatchHub, WatchParams, WatchResult,
} from "./types.ts";

export const DEFAULT_MAX_WATCHERS = 512;
export interface LedgerWatchHubOptions { maxWaiters?: number; }

interface BaseWaiter<T> {
  lastCheckedSeq: number; readonly resolve: (r: T) => void; readonly reject: (e: unknown) => void;
  timer: ReturnType<typeof setTimeout> | null; settled: boolean;
}
interface ActiveWaiter extends BaseWaiter<WatchResult> { readonly readFn: () => LedgerEventRecord[]; }
interface ActiveBoardWaiter extends BaseWaiter<BoardWatchResult> {
  readonly goalId: string; readonly agentId: string; readonly channels: ReadonlySet<string>;
  readonly mentionsOnly: boolean; readonly visibilityFilter: BoardVisibilityFilter;
  readonly readFn: () => BoardMessageRecord[];
  readonly onWake?: () => void; readonly getHeadSeq?: () => number;
}

export function matchesBoardTarget(
  target: { goalId: string; agentId: string; channels: ReadonlySet<string>; mentionsOnly: boolean; visibilityFilter?: BoardVisibilityFilter },
  msg: { goal_id: string; channel: string; mentions: readonly string[]; visibility?: BoardVisibility },
): boolean {
  if (msg.goal_id !== target.goalId) return false;
  if (target.visibilityFilter === "human" && msg.visibility !== undefined && msg.visibility !== "public") return false;
  for (const m of msg.mentions) {
    if (m === target.agentId || m === "all" || (m.startsWith("#") && (target.channels.has("*") || target.channels.has(m.slice(1))))) return true;
  }
  return !target.mentionsOnly && (target.channels.has("*") || target.channels.has(msg.channel));
}

export function bindWatchHubToStorage(storage: StorageBackend, hub: WatchHub): () => void {
  if (typeof storage.subscribeCommit !== "function") return () => {};
  const hasL = () => (hub.ledgerWaiterCount ?? hub.activeCount) > 0;
  const hasB = () => (hub.boardWaiterCount ?? hub.activeCount) > 0;
  return storage.subscribeCommit(
    (maxSeq, notices) => {
      if (hasL()) hub.notifyCommit(maxSeq);
      if (notices && notices.length > 0 && hasB()) {
        const bn = notices.filter((n): n is BoardCommitNotice => typeof n === "object" && n !== null && (n as { type?: unknown }).type === "board.posted");
        if (bn.length > 0) hub.notifyBoardCommit(bn);
      }
    },
    () => hub.abortAll("Storage engine closed"),
    { shouldNotify: (notices) => hasL() || (notices.length > 0 && hasB()), needsLedgerSeq: hasL },
  );
}

/** Event-driven, zero-buffering long-poll coordinator for turn.watch + board.watch (bounded max 512). */
export class LedgerWatchHub implements WatchHub {
  readonly maxWaiters: number;
  readonly #waiters = new Set<ActiveWaiter>();
  readonly #boardWaiters = new Set<ActiveBoardWaiter>();
  #aborted = false;
  #abortReason = "Daemon is shutting down";

  constructor(options: LedgerWatchHubOptions = {}) {
    const cap = options.maxWaiters ?? DEFAULT_MAX_WATCHERS;
    if (!Number.isSafeInteger(cap) || cap <= 0) throw new LoopdError("INVALID_ARGUMENT", "maxWaiters must be a positive integer", { field: "maxWaiters", value: cap });
    this.maxWaiters = cap;
  }

  get activeCount(): number { return this.#waiters.size + this.#boardWaiters.size; }
  get ledgerWaiterCount(): number { return this.#waiters.size; }
  get boardWaiterCount(): number { return this.#boardWaiters.size; }
  get isAborted(): boolean { return this.#aborted; }

  #guardCapacity(): LoopdError | null {
    if (this.#aborted) return new LoopdError("UNAVAILABLE", this.#abortReason);
    if (this.activeCount >= this.maxWaiters) return new LoopdError("UNAVAILABLE", `Maximum concurrent watchers (${this.maxWaiters}) reached`, { max_waiters: this.maxWaiters, active_waiters: this.activeCount });
    return null;
  }

  watch(params: WatchParams, readFn: () => LedgerEventRecord[]): Promise<WatchResult> {
    const err = this.#guardCapacity();
    if (err) return Promise.reject(err);
    return new Promise<WatchResult>((resolve, reject) => {
      const w: ActiveWaiter = { lastCheckedSeq: params.after_seq, readFn, resolve, reject, timer: null, settled: false };
      this.#waiters.add(w);
      let initial: LedgerEventRecord[];
      try { initial = readFn(); } catch (e) { this.#reject(this.#waiters, w, e); return; }
      if (initial.length > 0) return this.#resolve(this.#waiters, w, { events: initial, next_seq: initial[initial.length - 1]!.seq, timed_out: false });
      if (params.timeout_ms <= 0) return this.#resolve(this.#waiters, w, { events: [], next_seq: null, timed_out: true });
      if (this.#aborted) return this.#reject(this.#waiters, w, new LoopdError("UNAVAILABLE", this.#abortReason));
      w.timer = setTimeout(() => this.#resolve(this.#waiters, w, { events: [], next_seq: null, timed_out: true }), params.timeout_ms);
    });
  }

  watchBoard(
    params: BoardWatchParams, readFn: () => BoardMessageRecord[],
    onPark?: () => void, onWake?: () => void, getHeadSeq?: () => number,
  ): Promise<BoardWatchResult> {
    const err = this.#guardCapacity();
    if (err) return Promise.reject(err);
    return new Promise<BoardWatchResult>((resolve, reject) => {
      const w: ActiveBoardWaiter = {
        goalId: params.goal_id, agentId: params.agent_id, channels: new Set(params.channels),
        mentionsOnly: params.mentions_only, visibilityFilter: params.visibility_filter ?? "all",
        lastCheckedSeq: params.after_seq, readFn, onWake, getHeadSeq, resolve, reject, timer: null, settled: false,
      };
      this.#boardWaiters.add(w);
      let initial: BoardMessageRecord[];
      try { onPark?.(); initial = readFn(); } catch (e) { this.#reject(this.#boardWaiters, w, e); return; }
      if (initial.length > 0) return this.#completeBoard(w, initial, false, initial[initial.length - 1]!.seq);
      if (params.timeout_ms <= 0) return this.#completeBoard(w, [], true, params.after_seq);
      if (this.#aborted) return this.#reject(this.#boardWaiters, w, new LoopdError("UNAVAILABLE", this.#abortReason));
      w.timer = setTimeout(() => this.#completeBoard(w, [], true, w.lastCheckedSeq), params.timeout_ms);
    });
  }

  notifyCommit(maxSeq: number): void {
    if (this.#waiters.size === 0 || this.#aborted) return;
    const seqUnknown = !Number.isFinite(maxSeq) || maxSeq < 0;
    for (const w of [...this.#waiters]) {
      if (w.settled) continue;
      if (!seqUnknown && maxSeq <= w.lastCheckedSeq) continue;
      if (!seqUnknown) w.lastCheckedSeq = maxSeq;
      try {
        const events = w.readFn();
        if (events.length > 0) this.#resolve(this.#waiters, w, { events, next_seq: events[events.length - 1]!.seq, timed_out: false });
      } catch (e) { this.#reject(this.#waiters, w, e); }
    }
  }

  notifyBoardCommit(events: readonly BoardCommitNotice[]): void {
    if (this.#boardWaiters.size === 0 || events.length === 0 || this.#aborted) return;
    for (const w of [...this.#boardWaiters]) {
      if (w.settled) continue;
      let matchedMaxSeq = 0;
      for (const ev of events) if (ev.seq > w.lastCheckedSeq && matchesBoardTarget(w, ev) && ev.seq > matchedMaxSeq) matchedMaxSeq = ev.seq;
      if (matchedMaxSeq === 0) continue;
      w.lastCheckedSeq = matchedMaxSeq;
      try {
        const messages = w.readFn();
        if (messages.length > 0) this.#completeBoard(w, messages, false, Math.max(messages[messages.length - 1]!.seq, matchedMaxSeq));
      } catch (e) { this.#reject(this.#boardWaiters, w, e); }
    }
  }

  abortAll(reason = "Daemon is shutting down"): void {
    this.#aborted = true;
    this.#abortReason = reason;
    for (const w of [...this.#waiters]) this.#reject(this.#waiters, w, new LoopdError("UNAVAILABLE", reason));
    for (const w of [...this.#boardWaiters]) this.#reject(this.#boardWaiters, w, new LoopdError("UNAVAILABLE", reason));
  }

  #claim<W extends { settled: boolean; timer: ReturnType<typeof setTimeout> | null }>(set: Set<W>, w: W): boolean {
    if (w.settled) return false;
    w.settled = true;
    set.delete(w);
    if (w.timer !== null) { clearTimeout(w.timer); w.timer = null; }
    return true;
  }
  #resolve<T, W extends BaseWaiter<T>>(set: Set<W>, w: W, result: T): void { if (this.#claim(set, w)) w.resolve(result); }
  #completeBoard(w: ActiveBoardWaiter, messages: BoardMessageRecord[], timedOut: boolean, fallbackHeadSeq: number): void {
    if (w.settled) return;
    let headSeq = fallbackHeadSeq;
    if (w.getHeadSeq) {
      try {
        const readHead = w.getHeadSeq();
        headSeq = timedOut ? readHead : Math.max(readHead, fallbackHeadSeq);
      } catch (e) {
        const wrapped = e instanceof LoopdError
          ? e
          : new LoopdError("UNAVAILABLE", e instanceof Error ? e.message : String(e));
        this.#reject(this.#boardWaiters, w, wrapped);
        return;
      }
    }
    this.#resolveBoard(w, { messages, head_seq: headSeq, timed_out: timedOut });
  }
  #resolveBoard(w: ActiveBoardWaiter, result: BoardWatchResult): void {
    if (!this.#claim(this.#boardWaiters, w)) return;
    try { w.onWake?.(); } catch { /* isolate onWake errors */ }
    w.resolve(result);
  }
  #reject<W extends { settled: boolean; timer: ReturnType<typeof setTimeout> | null; readonly reject: (e: unknown) => void }>(set: Set<W>, w: W, err: unknown): void {
    if (this.#claim(set, w)) w.reject(err);
  }
}
