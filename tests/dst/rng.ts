import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import type { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

export const DEFAULT_DST_SEED = 0x100d5eed;

export interface WeightedChoice<T> { readonly value: T; readonly weight: number; }
export interface DstRng {
  readonly seed: number;
  nextU32(): number;
  float(): number;
  int(min: number, max: number): number;
  bool(pTrue?: number): boolean;
  pick<T>(items: readonly T[]): T;
  weighted<T>(choices: readonly WeightedChoice<T>[]): T;
  shuffle<T>(items: readonly T[]): T[];
  fork(salt: number | string): DstRng;
}
export interface CounterexampleReport {
  readonly suite: string;
  readonly seed: number;
  readonly trace: number;
  readonly totalTraces: number;
  readonly traceSeed: number;
  readonly step?: number;
  readonly history: readonly unknown[];
  readonly detail?: Record<string, unknown>;
  readonly cause: unknown;
}
export interface TraceContext {
  readonly baseSeed: number;
  readonly trace: number;
  readonly totalTraces: number;
  readonly traceSeed: number;
  readonly rng: DstRng;
  readonly history: unknown[];
  record(event: unknown): void;
}
export interface WalStatsLike {
  batchesCommitted: number;
  opsCommitted: number;
  opsFailed: number;
  busyErrors: number;
  walMode: string;
}
export interface WalEngineLike {
  enqueueWrite<T>(fn: (db: DatabaseSync) => T): Promise<T>;
  read<T>(fn: (db: DatabaseSync) => T): T;
  flush(): Promise<void>;
  stats(): WalStatsLike;
  close(): Promise<void>;
}
export type RpcCall = (method: string, params?: Record<string, unknown>) => Promise<Record<string, unknown>>;

export function resolveDstSeed(explicit?: number): number {
  if (explicit !== undefined) return explicit >>> 0;
  const raw = process.env.DST_SEED?.trim();
  if (!raw) return DEFAULT_DST_SEED;
  if (raw.toLowerCase() === "random" || raw.toLowerCase() === "rand") return randomBytes(4).readUInt32BE(0);
  if (/^0x[0-9a-f]+$/i.test(raw)) return Number.parseInt(raw, 16) >>> 0;
  if (/^-?\d+$/.test(raw)) return Number.parseInt(raw, 10) >>> 0;
  throw new Error(`Invalid DST_SEED: ${JSON.stringify(raw)}`);
}

export function resolveDstTraces(defaultCount: number): number {
  const raw = process.env.DST_TRACES?.trim();
  if (!raw) return defaultCount;
  if (/^\d+$/.test(raw) && Number.parseInt(raw, 10) > 0) return Number.parseInt(raw, 10);
  throw new Error(`Invalid DST_TRACES: ${JSON.stringify(raw)}`);
}

export function deriveSeed(baseSeed: number, ...salts: ReadonlyArray<number | string>): number {
  let h = (baseSeed ^ 0x811c9dc5) >>> 0;
  for (const salt of salts) {
    if (typeof salt === "number") h = Math.imul(h ^ (salt >>> 0), 0x01000193) >>> 0;
    else for (let i = 0; i < salt.length; i++) h = Math.imul(h ^ salt.charCodeAt(i), 0x01000193) >>> 0;
    h = (h ^ (h >>> 16)) >>> 0;
    h = Math.imul(h, 0x85ebca6b) >>> 0;
    h = (h ^ (h >>> 13)) >>> 0;
  }
  return h >>> 0;
}

/** Mulberry32 deterministic PRNG seeded from an unsigned 32-bit integer. */
export function createDstRng(seed: number): DstRng {
  const normalized = seed >>> 0;
  let state = normalized;
  const nextU32 = (): number => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return (t ^ (t >>> 14)) >>> 0;
  };
  const float = (): number => nextU32() / 0x100000000;
  const int = (min: number, max: number): number => (max <= min ? min : min + Math.floor(float() * (max - min + 1)));
  const bool = (pTrue = 0.5): boolean => float() < pTrue;
  const pick = <T>(items: readonly T[]): T => {
    if (items.length === 0) throw new Error("DstRng.pick on empty array");
    return items[int(0, items.length - 1)]!;
  };
  const weighted = <T>(choices: readonly WeightedChoice<T>[]): T => {
    let total = 0;
    for (const c of choices) total += c.weight;
    let r = float() * total;
    for (const c of choices) { r -= c.weight; if (r < 0) return c.value; }
    return choices[choices.length - 1]!.value;
  };
  const shuffle = <T>(items: readonly T[]): T[] => {
    const out = [...items];
    for (let i = out.length - 1; i > 0; i--) {
      const j = int(0, i);
      const tmp = out[i]!;
      out[i] = out[j]!;
      out[j] = tmp;
    }
    return out;
  };
  const fork = (salt: number | string): DstRng => createDstRng(deriveSeed(normalized, nextU32(), salt));
  return { seed: normalized, nextU32, float, int, bool, pick, weighted, shuffle, fork };
}

export function formatCounterexample(report: CounterexampleReport): string {
  const maxEvents = 40;
  const tail = report.history.length > maxEvents
    ? [{ omitted_prefix_events: report.history.length - maxEvents }, ...report.history.slice(-maxEvents)]
    : report.history;
  const causeMsg = report.cause instanceof Error ? report.cause.message : String(report.cause);
  const lines = [
    `[DST COUNTEREXAMPLE] suite=${report.suite}`,
    `  repro: DST_SEED=${report.seed} (trace=${report.trace}/${report.totalTraces}, traceSeed=${report.traceSeed}${report.step !== undefined ? `, step=${report.step}` : ""})`,
    `  cause: ${causeMsg}`,
  ];
  if (report.detail && Object.keys(report.detail).length > 0) lines.push(`  detail: ${JSON.stringify(report.detail)}`);
  lines.push(`  trace_history(${report.history.length}): ${JSON.stringify(tail)}`);
  return lines.join("\n");
}

export function failCounterexample(report: CounterexampleReport): never {
  assert.fail(formatCounterexample(report));
}

export async function runDstTraces(
  suite: string,
  defaultTraces: number,
  fn: (ctx: TraceContext) => void | Promise<void>,
  opts?: { seed?: number; traces?: number },
): Promise<{ seed: number; traces: number }> {
  const baseSeed = resolveDstSeed(opts?.seed);
  const totalTraces = opts?.traces ?? resolveDstTraces(defaultTraces);
  for (let trace = 1; trace <= totalTraces; trace++) {
    const traceSeed = deriveSeed(baseSeed, suite, trace);
    const history: unknown[] = [];
    const ctx: TraceContext = {
      baseSeed, trace, totalTraces, traceSeed, rng: createDstRng(traceSeed), history,
      record(event: unknown): void { history.push(event); },
    };
    try { await fn(ctx); } catch (cause) {
      failCounterexample({ suite, seed: baseSeed, trace, totalTraces, traceSeed, step: history.length, history, cause });
    }
  }
  return { seed: baseSeed, traces: totalTraces };
}

export function errorCode(err: unknown): string {
  return err && typeof err === "object" && "code" in err && typeof (err as { code: unknown }).code === "string"
    ? (err as { code: string }).code
    : "UNKNOWN";
}

export function unwrapObj(res: Record<string, unknown>, key: string): Record<string, unknown> {
  return res[key] && typeof res[key] === "object" ? (res[key] as Record<string, unknown>) : res;
}

export function resolveLoopdModuleUrl(distRel: string, srcRel: string): string {
  const distUrl = new URL(distRel, import.meta.url);
  if (existsSync(fileURLToPath(distUrl))) return distUrl.href;
  const srcUrl = new URL(srcRel, import.meta.url);
  if (existsSync(fileURLToPath(srcUrl))) return srcUrl.href;
  throw new Error(`Missing compiled loopd module: ${fileURLToPath(distUrl)}`);
}

export async function openRealLoopdEngine(
  dbPath: string,
  clock: () => number,
  walOpts: Record<string, unknown> = { flushDelayMs: 1, maxBatchSize: 64 },
): Promise<{ engine: WalEngineLike; call: RpcCall; storageUrl: string; primitivesUrl: string }> {
  const storageUrl = resolveLoopdModuleUrl("../../loopd/dist/storage/index.js", "../../loopd/src/storage/index.ts");
  const primitivesUrl = resolveLoopdModuleUrl("../../loopd/dist/primitives/index.js", "../../loopd/src/primitives/index.ts");
  const storageMod = (await import(storageUrl)) as Record<string, unknown>;
  const primitivesMod = (await import(primitivesUrl)) as Record<string, unknown>;
  const WalEngineCtor = storageMod.WalEngine as new (p: string, o?: Record<string, unknown>) => WalEngineLike;
  const createRouter = primitivesMod.createPrimitivesRouter as (s: WalEngineLike, c: () => number) => unknown;
  const engine = new WalEngineCtor(dbPath, walOpts);
  const router = createRouter(engine, clock);
  const call: RpcCall = async (method, params = {}) => {
    if (typeof router === "function") return ((await (router as RpcCall)(method, params)) ?? {}) as Record<string, unknown>;
    const obj = router as Record<string, unknown>;
    const fn = (obj.dispatch ?? obj.handle ?? obj.call) as RpcCall | undefined;
    if (typeof fn !== "function") throw new Error("createPrimitivesRouter returned unsupported dispatcher");
    return ((await fn.call(router, method, params)) ?? {}) as Record<string, unknown>;
  };
  return { engine, call, storageUrl, primitivesUrl };
}
