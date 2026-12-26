import { LoopdError } from "./errors.ts";
import type { LedgerEventRecord, WatchHub, WatchParams, WatchResult } from "./types.ts";

export const DEFAULT_MAX_WATCHERS = 512;

export interface LedgerWatchHubOptions {
  maxWaiters?: number;
}

interface ActiveWaiter {
  readonly afterSeq: number;
  lastCheckedSeq: number;
  readonly readFn: () => LedgerEventRecord[];
  readonly resolve: (result: WatchResult) => void;
  readonly reject: (err: unknown) => void;
  timer: ReturnType<typeof setTimeout> | null;
  settled: boolean;
}

/** Event-driven, zero-buffering long-poll coordinator for turn.watch (bounded max 512). */
export class LedgerWatchHub implements WatchHub {
  readonly maxWaiters: number;
  readonly #waiters = new Set<ActiveWaiter>();
  #aborted = false;
  #abortReason = "Daemon is shutting down";

  constructor(options: LedgerWatchHubOptions = {}) {
    const cap = options.maxWaiters ?? DEFAULT_MAX_WATCHERS;
    if (!Number.isSafeInteger(cap) || cap <= 0) {
      throw new LoopdError("INVALID_ARGUMENT", "maxWaiters must be a positive integer", { field: "maxWaiters", value: cap });
    }
    this.maxWaiters = cap;
  }

  get activeCount(): number { return this.#waiters.size; }
  get isAborted(): boolean { return this.#aborted; }

  watch(params: WatchParams, readFn: () => LedgerEventRecord[]): Promise<WatchResult> {
    if (this.#aborted) return Promise.reject(new LoopdError("UNAVAILABLE", this.#abortReason));
    if (this.#waiters.size >= this.maxWaiters) {
      return Promise.reject(new LoopdError("UNAVAILABLE", `Maximum concurrent watchers (${this.maxWaiters}) reached`, {
        max_waiters: this.maxWaiters, active_waiters: this.#waiters.size,
      }));
    }

    return new Promise<WatchResult>((resolve, reject) => {
      const waiter: ActiveWaiter = {
        afterSeq: params.after_seq, lastCheckedSeq: params.after_seq,
        readFn, resolve, reject, timer: null, settled: false,
      };
      // Register BEFORE initial read so zero post-COMMIT wakeups are missed.
      this.#waiters.add(waiter);

      let initialEvents: LedgerEventRecord[];
      try {
        initialEvents = readFn();
      } catch (err) {
        this.#settleReject(waiter, err);
        return;
      }
      if (initialEvents.length > 0) {
        this.#settleResolve(waiter, { events: initialEvents, next_seq: initialEvents[initialEvents.length - 1]!.seq, timed_out: false });
        return;
      }
      if (params.timeout_ms <= 0) {
        this.#settleResolve(waiter, { events: [], next_seq: null, timed_out: true });
        return;
      }
      if (this.#aborted) {
        this.#settleReject(waiter, new LoopdError("UNAVAILABLE", this.#abortReason));
        return;
      }
      waiter.timer = setTimeout(() => {
        this.#settleResolve(waiter, { events: [], next_seq: null, timed_out: true });
      }, params.timeout_ms);
    });
  }

  notifyCommit(maxSeq: number): void {
    if (this.#waiters.size === 0 || this.#aborted) return;
    for (const waiter of [...this.#waiters]) {
      if (waiter.settled || maxSeq <= waiter.lastCheckedSeq) continue;
      waiter.lastCheckedSeq = maxSeq;
      try {
        const events = waiter.readFn();
        if (events.length > 0) {
          this.#settleResolve(waiter, { events, next_seq: events[events.length - 1]!.seq, timed_out: false });
        }
      } catch (err) {
        this.#settleReject(waiter, err);
      }
    }
  }

  abortAll(reason = "Daemon is shutting down"): void {
    this.#aborted = true;
    this.#abortReason = reason;
    for (const waiter of [...this.#waiters]) {
      this.#settleReject(waiter, new LoopdError("UNAVAILABLE", reason));
    }
  }

  #claim(waiter: ActiveWaiter): boolean {
    if (waiter.settled) return false;
    waiter.settled = true;
    this.#waiters.delete(waiter);
    if (waiter.timer !== null) { clearTimeout(waiter.timer); waiter.timer = null; }
    return true;
  }

  #settleResolve(waiter: ActiveWaiter, result: WatchResult): void {
    if (this.#claim(waiter)) waiter.resolve(result);
  }

  #settleReject(waiter: ActiveWaiter, err: unknown): void {
    if (this.#claim(waiter)) waiter.reject(err);
  }
}
