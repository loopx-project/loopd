import type { DstRng } from "./rng.ts";

export type ClockFn = () => number;

export interface ClockJump {
  readonly fromMs: number;
  readonly toMs: number;
  readonly deltaMs: number;
  readonly reason?: string;
}

const MAX_RECENT_JUMPS = 32;

export class VirtualClock {
  private currentMs: number;
  private readonly initialMs: number;
  private jumpCount = 0;
  private readonly recentJumps: ClockJump[] = [];

  /** Injectable clock callback compatible with `createPrimitivesRouter(storage, clock.now)`. */
  readonly now: ClockFn;

  constructor(initialMs = 1_700_000_000_000) {
    if (!Number.isSafeInteger(initialMs) || initialMs < 0) {
      throw new Error(`VirtualClock requires non-negative safe integer initialMs, got ${initialMs}`);
    }
    this.initialMs = initialMs;
    this.currentMs = initialMs;
    this.now = (): number => this.currentMs;
  }

  get ms(): number {
    return this.currentMs;
  }

  get jumps(): number {
    return this.jumpCount;
  }

  advance(deltaMs: number, reason?: string): number {
    if (!Number.isSafeInteger(deltaMs) || deltaMs < 0) {
      throw new Error(`VirtualClock.advance requires non-negative safe integer deltaMs, got ${deltaMs}`);
    }
    return this.set(this.currentMs + deltaMs, reason, false);
  }

  set(targetMs: number, reason?: string, allowBackward = false): number {
    if (!Number.isSafeInteger(targetMs) || targetMs < 0) {
      throw new Error(`VirtualClock.set requires non-negative safe integer targetMs, got ${targetMs}`);
    }
    if (!allowBackward && targetMs < this.currentMs) {
      throw new Error(`VirtualClock cannot move backward (${this.currentMs} -> ${targetMs})`);
    }
    const fromMs = this.currentMs;
    const deltaMs = targetMs - fromMs;
    this.currentMs = targetMs;
    if (deltaMs !== 0) {
      this.jumpCount += 1;
      const entry: ClockJump = reason !== undefined ? { fromMs, toMs: targetMs, deltaMs, reason } : { fromMs, toMs: targetMs, deltaMs };
      this.recentJumps.push(entry);
      if (this.recentJumps.length > MAX_RECENT_JUMPS) this.recentJumps.shift();
    }
    return this.currentMs;
  }

  jitter(rng: DstRng, minMs: number, maxMs: number, reason?: string): number {
    return this.advance(rng.int(minMs, maxMs), reason);
  }

  snapshot(): { currentMs: number; elapsedMs: number; jumpCount: number; recentJumps: readonly ClockJump[] } {
    return {
      currentMs: this.currentMs,
      elapsedMs: this.currentMs - this.initialMs,
      jumpCount: this.jumpCount,
      recentJumps: [...this.recentJumps],
    };
  }
}
