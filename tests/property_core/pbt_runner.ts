import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";

export interface Rng {
  nextU32(): number;
  float(): number;
  int(min: number, max: number): number;
  bool(pTrue?: number): boolean;
  pick<T>(items: readonly T[]): T;
  shuffle<T>(items: readonly T[]): T[];
}

export interface Gen<T> {
  sample(rng: Rng): T;
  shrink?: (value: T) => Iterable<T>;
}

export interface ForAllOptions {
  trials?: number;
  seed?: number;
  maxShrinkSteps?: number;
  isSequence?: boolean;
}

export function resolveSeed(explicit?: number): number {
  if (explicit !== undefined) return explicit >>> 0;
  const raw = process.env.PBT_SEED?.trim();
  return raw && /^-?\d+$/.test(raw) ? Number.parseInt(raw, 10) >>> 0 : randomBytes(4).readUInt32BE(0);
}

export function resolveTrials(base: number): number {
  const raw = process.env.PBT_TRIALS?.trim();
  return raw && /^\d+$/.test(raw) && Number.parseInt(raw, 10) > 0 ? Number.parseInt(raw, 10) : base;
}

/** Mulberry32 deterministic PRNG seeded from a 32-bit unsigned integer. */
export function createRng(seed: number): Rng {
  let state = seed >>> 0;
  const nextU32 = (): number => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return (t ^ (t >>> 14)) >>> 0;
  };
  const float = (): number => nextU32() / 0x100000000;
  const int = (min: number, max: number): number => (max <= min ? min : min + Math.floor(float() * (max - min + 1)));
  const bool = (pTrue = 0.5): boolean => float() < pTrue;
  const pick = <T>(items: readonly T[]): T => items[int(0, items.length - 1)]!;
  const shuffle = <T>(items: readonly T[]): T[] => {
    const out = [...items];
    for (let i = out.length - 1; i > 0; i--) { const j = int(0, i); [out[i], out[j]] = [out[j]!, out[i]!]; }
    return out;
  };
  return { nextU32, float, int, bool, pick, shuffle };
}

export const gen = {
  array<T>(elem: Gen<T>, minLen: number, maxLen: number): Gen<T[]> {
    return {
      sample: (rng) => Array.from({ length: rng.int(minLen, maxLen) }, () => elem.sample(rng)),
      *shrink(arr) {
        if (arr.length > minLen) {
          yield arr.slice(0, minLen);
          const mid = Math.max(minLen, Math.floor(arr.length / 2));
          if (mid < arr.length) { yield arr.slice(0, mid); yield arr.slice(arr.length - mid); }
          for (let i = 0; i < arr.length; i++) yield [...arr.slice(0, i), ...arr.slice(i + 1)];
        }
        if (elem.shrink) {
          for (let i = 0; i < arr.length; i++) {
            for (const s of elem.shrink(arr[i]!)) yield [...arr.slice(0, i), s, ...arr.slice(i + 1)];
          }
        }
      },
    };
  },
};

const sizeOf = (v: unknown): number =>
  Array.isArray(v) || typeof v === "string" ? v.length : v && typeof v === "object" ? Object.keys(v).length : 1;

/** Zeller's ddmin delta debugging for failing command/event arrays. */
async function ddminAsync<T>(
  seq: readonly T[], fails: (cand: T[]) => Promise<unknown | null>, maxSteps: number,
): Promise<{ best: T[]; error: unknown; steps: number }> {
  let cur = [...seq], lastErr: unknown = null, steps = 0, n = 2;
  while (cur.length >= 2 && steps < maxSteps) {
    const chunkSz = Math.ceil(cur.length / n);
    let reduced = false;
    for (let i = 0; i < cur.length && steps < maxSteps; i += chunkSz) {
      const chunk = cur.slice(i, i + chunkSz);
      if (!chunk.length || chunk.length === cur.length) continue;
      steps++;
      const err = await fails(chunk);
      if (err !== null) { cur = chunk; lastErr = err; n = 2; reduced = true; break; }
    }
    if (reduced) continue;
    for (let i = 0; i < cur.length && steps < maxSteps; i += chunkSz) {
      const comp = [...cur.slice(0, i), ...cur.slice(i + chunkSz)];
      if (!comp.length || comp.length === cur.length) continue;
      steps++;
      const err = await fails(comp);
      if (err !== null) { cur = comp; lastErr = err; n = Math.max(n - 1, 2); reduced = true; break; }
    }
    if (!reduced) { if (n >= cur.length) break; n = Math.min(cur.length, n * 2); }
  }
  return { best: cur, error: lastErr, steps };
}

function failReport(name: string, seed: number, trial: number, trials: number, orig: number, best: unknown, steps: number, err: unknown): never {
  assert.fail(
    `[PBT FAIL] ${name} | PBT_SEED=${seed} trial=${trial}/${trials} shrunk=${orig}->${sizeOf(best)} (${steps} steps)\n` +
    `counterexample=${JSON.stringify(best)}\ncause=${err instanceof Error ? err.message : String(err)}`,
  );
}

export async function forAllAsync<T>(
  name: string, generator: Gen<T>, property: (value: T, trial: number) => void | Promise<void>, options: ForAllOptions = {},
): Promise<{ seed: number; trials: number }> {
  const seed = resolveSeed(options.seed), trials = resolveTrials(options.trials ?? 60);
  const maxSteps = options.maxShrinkSteps ?? 120, rng = createRng(seed);
  const runErr = async (cand: T, trial: number): Promise<unknown | null> => {
    try { await property(cand, trial); return null; } catch (err) { return err; }
  };
  for (let trial = 1; trial <= trials; trial++) {
    const sample = generator.sample(rng), initErr = await runErr(sample, trial);
    if (initErr === null) continue;
    let best: T = sample, bestErr: unknown = initErr, steps = 0;
    const orig = sizeOf(sample);
    if (Array.isArray(best) && (options.isSequence ?? true)) {
      const dd = await ddminAsync(best, (c) => runErr(c as unknown as T, trial), maxSteps);
      best = dd.best as unknown as T; if (dd.error !== null) bestErr = dd.error; steps += dd.steps;
    }
    if (generator.shrink) {
      for (let improved = true; improved && steps < maxSteps; ) {
        improved = false;
        for (const cand of generator.shrink(best)) {
          if (steps >= maxSteps) break;
          steps++;
          const err = await runErr(cand, trial);
          if (err !== null) { best = cand; bestErr = err; improved = true; break; }
        }
      }
    }
    failReport(name, seed, trial, trials, orig, best, steps, bestErr);
  }
  return { seed, trials };
}

export function forAll<T>(
  name: string, generator: Gen<T>, property: (value: T, trial: number) => void, options: ForAllOptions = {},
): { seed: number; trials: number } {
  const seed = resolveSeed(options.seed), trials = resolveTrials(options.trials ?? 80);
  const maxSteps = options.maxShrinkSteps ?? 120, rng = createRng(seed);
  const runErr = (cand: T, trial: number): unknown | null => { try { property(cand, trial); return null; } catch (err) { return err; } };
  for (let trial = 1; trial <= trials; trial++) {
    const sample = generator.sample(rng), initErr = runErr(sample, trial);
    if (initErr === null) continue;
    let best: T = sample, bestErr: unknown = initErr, steps = 0;
    if (generator.shrink) {
      for (let improved = true; improved && steps < maxSteps; ) {
        improved = false;
        for (const cand of generator.shrink(best)) {
          if (steps >= maxSteps) break;
          steps++;
          const err = runErr(cand, trial);
          if (err !== null) { best = cand; bestErr = err; improved = true; break; }
        }
      }
    }
    failReport(name, seed, trial, trials, sizeOf(sample), best, steps, bestErr);
  }
  return { seed, trials };
}
