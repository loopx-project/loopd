import assert from "node:assert/strict";
import { execFile, execFileSync, spawn, type ChildProcess } from "node:child_process";
import { appendFileSync, existsSync, mkdtempSync, rmSync, unlinkSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import {
  createDstRng, deriveSeed, errorCode, failCounterexample, openRealLoopdEngine,
  resolveDstSeed, resolveDstTraces, resolveLoopdModuleUrl, unwrapObj, type DstRng,
} from "./rng.ts";
import { VirtualClock } from "./virtual_clock.ts";

const execFileAsync = promisify(execFile);
const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
const shortTmpDir = (p: string): string => mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", p));
const sizeOf = (v: unknown): number => (Array.isArray(v) || typeof v === "string" ? v.length : v && typeof v === "object" ? Object.keys(v).length : 1);
const rejectCode = (fn: () => Promise<unknown>, code: string): Promise<void> => assert.rejects(fn, (e: unknown) => errorCode(e) === code);

interface ShrinkingGen<T> { sample(rng: DstRng): T; shrink?: (v: T) => Iterable<T>; }
interface DaemonHandle { child: ChildProcess; pid: number; exitPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }>; }
interface CliRun { code: number; stdout: string; stderr: string; json: Record<string, unknown> | null; errJson: Record<string, unknown> | null; }
type JVal = string | number | boolean | null | JVal[] | { [k: string]: JVal };
type JObj = { [k: string]: JVal };

/** Zeller's ddmin delta debugging to minimize failing DST command/event sequences. */
async function ddminAsync<T>(seq: readonly T[], fails: (c: T[]) => Promise<unknown | null>, maxSteps: number) {
  let cur = [...seq], lastErr: unknown = null, steps = 0, n = 2;
  while (cur.length >= 2 && steps < maxSteps) {
    const chunkSz = Math.ceil(cur.length / n);
    let reduced = false;
    for (let mode = 0; mode < 2 && !reduced; mode++) {
      for (let i = 0; i < cur.length && steps < maxSteps; i += chunkSz) {
        const cand = mode === 0 ? cur.slice(i, i + chunkSz) : [...cur.slice(0, i), ...cur.slice(i + chunkSz)];
        if (!cand.length || cand.length === cur.length) continue;
        steps++;
        const err = await fails(cand);
        if (err !== null) { cur = cand; lastErr = err; n = mode === 0 ? 2 : Math.max(n - 1, 2); reduced = true; break; }
      }
    }
    if (!reduced) { if (n >= cur.length) break; n = Math.min(cur.length, n * 2); }
  }
  return { best: cur, error: lastErr, steps };
}

async function forAllShrinking<T>(
  suite: string, defaultTrials: number, gen: ShrinkingGen<T>,
  prop: (value: T, trial: number, rng: DstRng) => void | Promise<void>, opts?: { isSequence?: boolean; maxShrinkSteps?: number },
): Promise<{ seed: number; trials: number }> {
  const baseSeed = resolveDstSeed(), totalTrials = resolveDstTraces(defaultTrials), maxSteps = opts?.maxShrinkSteps ?? 80;
  for (let trial = 1; trial <= totalTrials; trial++) {
    const traceSeed = deriveSeed(baseSeed, suite, trial), sample = gen.sample(createDstRng(traceSeed));
    const runErr = async (cand: T): Promise<unknown | null> => { try { await prop(cand, trial, createDstRng(deriveSeed(traceSeed, "prop"))); return null; } catch (e) { return e; } };
    const initErr = await runErr(sample);
    if (initErr === null) continue;
    let best: T = sample, bestErr: unknown = initErr, steps = 0;
    if (Array.isArray(best) && (opts?.isSequence ?? true)) {
      const dd = await ddminAsync(best, (c) => runErr(c as unknown as T), maxSteps);
      best = dd.best as unknown as T; if (dd.error !== null) bestErr = dd.error; steps += dd.steps;
    }
    for (let improved = Boolean(gen.shrink); improved && gen.shrink && steps < maxSteps; ) {
      improved = false;
      for (const cand of gen.shrink(best)) {
        if (steps++ >= maxSteps) break;
        const err = await runErr(cand);
        if (err !== null) { best = cand; bestErr = err; improved = true; break; }
      }
    }
    failCounterexample({ suite, seed: baseSeed, trace: trial, totalTraces: totalTrials, traceSeed, history: Array.isArray(best) ? best : [best], detail: { shrunk: `${sizeOf(sample)}->${sizeOf(best)}`, shrinkSteps: steps }, cause: bestErr });
  }
  return { seed: baseSeed, trials: totalTrials };
}

function rawUdsExchange(socketPath: string, chunks: readonly Buffer[], mode: "wait" | "eof" | "rst", expectLines: number): Promise<string[]> {
  return new Promise((resolve, reject) => {
    const sock = net.createConnection(socketPath), lines: string[] = [];
    let buf = "", done = false;
    const finish = (err?: Error): void => { if (!done) { done = true; clearTimeout(timer); sock.destroy(); err ? reject(err) : resolve(lines); } };
    const timer = setTimeout(() => finish(new Error(`UDS timeout (${lines.length}/${expectLines})`)), 3000);
    sock.on("error", (e) => finish(expectLines === 0 ? undefined : e)).on("close", () => finish()).on("data", (d: Buffer) => {
      buf += d.toString("utf8");
      for (let nl = buf.indexOf("\n"); nl !== -1; nl = buf.indexOf("\n")) {
        const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1);
        if (line) lines.push(line);
        if (expectLines > 0 && lines.length >= expectLines) finish();
      }
    });
    sock.once("connect", async () => {
      try { for (const c of chunks) { sock.write(c); if (chunks.length > 1) await sleep(1); } if (mode === "eof") sock.end(); else if (mode === "rst") { await sleep(8); sock.destroy(); } }
      catch (e) { finish(e instanceof Error ? e : new Error(String(e))); }
    });
  });
}

async function rpcOne(sock: string, method: string, params: Record<string, unknown> = {}): Promise<Record<string, unknown>> {
  const lines = await rawUdsExchange(sock, [Buffer.from(`${JSON.stringify({ id: "r1", method, params })}\n`, "utf8")], "wait", 1);
  assert.equal(lines.length, 1, `expected 1 RPC response for ${method}`);
  return JSON.parse(lines[0]!) as Record<string, unknown>;
}

async function spawnDaemon(socketPath: string, dbPath: string): Promise<DaemonHandle> {
  const entry = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
  assert.ok(existsSync(entry), `compiled loopd daemon missing at ${entry}`);
  const child = spawn(process.execPath, [entry, "--socket", socketPath, "--db", dbPath, "--flush-ms", "1", "--max-batch", "32", "--no-pid-file"], { stdio: ["ignore", "pipe", "pipe"] });
  let stderr = "";
  child.stderr?.setEncoding("utf8"); child.stderr?.on("data", (c: string) => { stderr += c; });
  const exitPromise = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((res) => child.once("exit", (code, signal) => res({ code, signal })));
  for (const deadline = Date.now() + 8000; Date.now() < deadline; ) {
    if (child.exitCode !== null || child.signalCode !== null) throw new Error(`daemon exited early: ${stderr}`);
    try { const h = await rpcOne(socketPath, "system.health"); if (h.ok === true && Number((h.result as Record<string, unknown>).pid) === child.pid) return { child, pid: child.pid!, exitPromise }; }
    catch { await sleep(20); }
  }
  throw new Error(`daemon health timeout on ${socketPath}: ${stderr}`);
}

const killDaemon = async (d: DaemonHandle): Promise<void> => { if (d.child.exitCode === null && d.child.signalCode === null) { try { process.kill(d.pid, "SIGKILL"); } catch {} await d.exitPromise; } };
function resolveLoopctlBinary(tmpDir: string): string {
  const prebuilt = path.join(REPO_ROOT, "bin", "loopctl");
  if (existsSync(prebuilt)) return prebuilt;
  const built = path.join(tmpDir, "loopctl");
  execFileSync("go", ["build", "-trimpath", "-o", built, "."], { cwd: path.join(REPO_ROOT, "cmd", "loopctl"), stdio: "pipe" });
  return built;
}
async function runLoopctl(bin: string, args: string[]): Promise<CliRun> {
  const parse = (s: string): Record<string, unknown> | null => { try { return JSON.parse(s) as Record<string, unknown>; } catch { return null; } };
  try { const { stdout, stderr } = await execFileAsync(bin, args, { timeout: 8000, maxBuffer: 4 * 1024 * 1024 }); return { code: 0, stdout, stderr, json: parse(stdout), errJson: null }; }
  catch (err) { const e = err as { code?: number | string; stdout?: string; stderr?: string }; return { code: typeof e.code === "number" ? e.code : 2, stdout: e.stdout ?? "", stderr: e.stderr ?? "", json: parse(e.stdout ?? ""), errJson: parse(e.stderr ?? "") }; }
}

// 1. INV-3: Torn WAL Tails, Partial/Corrupt NDJSON Wire Framing & Ledger Integrity
type FrameStep =
  | { kind: "commit_split_utf8"; units: number; splitCount: number } | { kind: "torn_partial_eof"; cutRatio: number }
  | { kind: "torn_rst_no_nl" } | { kind: "bad_utf8_resync" } | { kind: "oversized_resync" } | { kind: "replay_last" };

test("DST INV-3: torn WAL tails, partial/corrupt NDJSON wire framing, monotonic ledger & zero phantom receipts", async () => {
  const tmpDir = shortTmpDir("ldst-inv3-"), clock = new VirtualClock(1_700_400_000_000);
  const serverMod = (await import(resolveLoopdModuleUrl("../../loopd/dist/server/index.js", "../../loopd/src/server/index.ts"))) as {
    UdsServer: new (opts: Record<string, unknown>) => { start(): Promise<void>; close(): Promise<void> };
    NdjsonLineParser: new (maxBytes?: number) => { push(buf: Buffer): Array<{ kind: string; line?: string }> };
  };

  // (a) Commit-by-newline framing oracle: unterminated JSON never certifies until '\n'; oversized resyncs cleanly.
  const parser = new serverMod.NdjsonLineParser(256), fullLine = JSON.stringify({ id: "p1", method: "system.health", params: { u: "🚀中café" } });
  const utf8Buf = Buffer.from(fullLine, "utf8");
  assert.deepEqual(parser.push(utf8Buf.subarray(0, 15)), []);
  assert.deepEqual(parser.push(utf8Buf.subarray(15)), []);
  assert.equal(parser.push(Buffer.from("\n", "utf8"))[0]?.line, fullLine);
  assert.deepEqual(parser.push(Buffer.from(`${"x".repeat(300)}\n${fullLine}\n`, "utf8")).map((x) => x.kind), ["oversized", "line"]);

  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "wire.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 32 });
  const wireSock = path.join(tmpDir, "w.sock");
  const server = new serverMod.UdsServer({ socketPath: wireSock, dbPath: path.join(tmpDir, "wire.sqlite"), dispatch: call, maxLineBytes: 2048 });
  await server.start();

  try {
    // (b) Randomized NDJSON wire-framing chaos (ddmin-shrunk) + paginated turn.ledger scan parity.
    const stepGen: ShrinkingGen<FrameStep[]> = {
      sample: (rng) => Array.from({ length: rng.int(4, 9) }, () => {
        const kind = rng.weighted<FrameStep["kind"]>([
          { value: "commit_split_utf8", weight: 32 }, { value: "torn_partial_eof", weight: 18 }, { value: "torn_rst_no_nl", weight: 14 },
          { value: "bad_utf8_resync", weight: 14 }, { value: "oversized_resync", weight: 12 }, { value: "replay_last", weight: 10 },
        ]);
        if (kind === "commit_split_utf8") return { kind, units: rng.int(1, 5), splitCount: rng.int(2, 6) };
        return kind === "torn_partial_eof" ? { kind, cutRatio: 0.15 + rng.float() * 0.7 } : ({ kind } as FrameStep);
      }),
    };
    let runNo = 0;
    await forAllShrinking("inv3_ndjson_wire_framing_and_ledger", 20, stepGen, async (steps, _t, rng) => {
      const goalId = `goal-wire-${++runNo}`;
      await call("goal.create", { id: goalId, title: `Wire ${runNo}` });
      await call("budget.configure", { goal_id: goalId, limit_units: 100_000 });
      const committed: Array<{ units: number; params: Record<string, unknown> }> = [], phantoms: string[] = [];

      for (let i = 0; i < steps.length; i++) {
        clock.advance(1);
        const s = steps[i]!;
        if (s.kind === "commit_split_utf8") {
          const params = { goal_id: goalId, todo_id: `t_${i}`, effect_id: `eff-w-${runNo}-${i}`, units: s.units, meta: { tag: "🚀中café", i } };
          const raw = Buffer.from(`${JSON.stringify({ id: `c-${i}`, method: "budget.spend", params })}\n`, "utf8"), parts: Buffer[] = [];
          for (let k = 0, pos = 0; k < s.splitCount; k++) {
            const next = k === s.splitCount - 1 ? raw.length : Math.min(raw.length, pos + Math.max(1, Math.floor((raw.length - pos) / (s.splitCount - k))));
            parts.push(raw.subarray(pos, next)); pos = next;
          }
          assert.equal((JSON.parse((await rawUdsExchange(wireSock, parts, "wait", 1))[0]!) as { ok: boolean }).ok, true);
          committed.push({ units: s.units, params });
        } else if (s.kind === "torn_partial_eof") {
          const eff = `eff-teof-${runNo}-${i}`; phantoms.push(eff);
          const raw = Buffer.from(JSON.stringify({ id: `te-${i}`, method: "budget.spend", params: { goal_id: goalId, effect_id: eff, units: 9 } }), "utf8");
          assert.equal((JSON.parse((await rawUdsExchange(wireSock, [raw.subarray(0, Math.max(3, Math.floor(raw.length * s.cutRatio)))], "eof", 1))[0]!) as { error: { code: string } }).error.code, "INVALID_ARGUMENT");
        } else if (s.kind === "torn_rst_no_nl") {
          const eff = `eff-trst-${runNo}-${i}`; phantoms.push(eff);
          await rawUdsExchange(wireSock, [Buffer.from(JSON.stringify({ id: `tr-${i}`, method: "budget.spend", params: { goal_id: goalId, effect_id: eff, units: 7 } }).slice(0, -4), "utf8")], "rst", 0);
        } else if (s.kind === "bad_utf8_resync" || s.kind === "oversized_resync") {
          const params = { goal_id: goalId, replan_id: `rp_${i}`, effect_id: `eff-rs-${runNo}-${i}`, units: 1 };
          const bad = s.kind === "bad_utf8_resync"
            ? Buffer.concat([Buffer.from('{"id":"bad","x":"', "utf8"), Buffer.from([0xff, 0xfe, 0x0a])])
            : Buffer.from(`${JSON.stringify({ id: "big", method: "system.health", pad: "x".repeat(2500) })}\n`, "utf8");
          const lines = await rawUdsExchange(wireSock, [bad, Buffer.from(`${JSON.stringify({ id: `ok-${i}`, method: "budget.spend", params })}\n`, "utf8")], "wait", 2);
          assert.equal((JSON.parse(lines[0]!) as { error: { code: string } }).error.code, "INVALID_ARGUMENT");
          assert.equal((JSON.parse(lines[1]!) as { ok: boolean }).ok, true);
          committed.push({ units: 1, params });
        } else if (s.kind === "replay_last" && committed.length > 0) {
          const resp = await rpcOne(wireSock, "budget.spend", committed[committed.length - 1]!.params);
          assert.equal(resp.ok, true); assert.equal((resp.result as Record<string, unknown>).replayed, true);
        }
      }
      for (const pe of phantoms) assert.equal((engine.read((db) => db.prepare("SELECT COUNT(*) AS n FROM idempotency_receipts WHERE effect_id = ?").get(pe)) as { n: number }).n, 0);
      assert.equal(Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units), committed.reduce((a, b) => a + b.units, 0));
      const full = (await call("turn.ledger", { goal_id: goalId, limit: 1000 })) as { events: Array<{ seq: number; digest: string }> };
      full.events.forEach((ev, k) => { assert.match(ev.digest, /^[0-9a-f]{64}$/); if (k > 0) assert.ok(ev.seq > full.events[k - 1]!.seq); });
      const pageSize = rng.int(1, 4), paged: number[] = [];
      for (let afterSeq = 0; ;) {
        const page = (await call("turn.ledger", { goal_id: goalId, after_seq: afterSeq, limit: pageSize })) as { events: Array<{ seq: number }>; next_seq: number | null };
        for (const ev of page.events) paged.push(ev.seq);
        if (page.events.length < pageSize || page.next_seq === null) break;
        afterSeq = page.next_seq;
      }
      assert.deepEqual(paged, full.events.map((e) => e.seq));
    });

    // (c) Real SIGKILL + Truncated/Corrupted SQLite -wal tail recovery & zero phantom receipts.
    const rng = createDstRng(deriveSeed(resolveDstSeed(), "inv3_corrupt_wal"));
    for (const mode of ["torn_partial_frame", "corrupt_checksum_frame", "bad_utf8_tail", "cold_no_shm_torn_wal"] as const) {
      const dbPath = path.join(tmpDir, `wal-${mode}.sqlite`), sockPath = path.join(tmpDir, `wal-${mode}.sock`);
      const d1 = await spawnDaemon(sockPath, dbPath), goalId = `goal-${mode}`, acked: string[] = [];
      try {
        assert.equal((await rpcOne(sockPath, "goal.create", { id: goalId, title: mode })).ok, true);
        assert.equal((await rpcOne(sockPath, "budget.configure", { goal_id: goalId, limit_units: 1000 })).ok, true);
        for (let k = 0; k < 5; k++) { const eff = `eff-${mode}-${k}`; assert.equal((await rpcOne(sockPath, "budget.spend", { goal_id: goalId, todo_id: `td-${k}`, effect_id: eff, units: 3 })).ok, true); acked.push(eff); }
        process.kill(d1.pid, "SIGKILL"); assert.equal((await d1.exitPromise).signal, "SIGKILL");
      } finally { await killDaemon(d1); }
      const walPath = `${dbPath}-wal`; assert.ok(existsSync(walPath), `${mode}: live -wal missing after SIGKILL`);
      if (mode === "torn_partial_frame" || mode === "cold_no_shm_torn_wal") {
        appendFileSync(walPath, Buffer.alloc(rng.int(17, 1400), 0xaa));
        if (mode === "cold_no_shm_torn_wal" && existsSync(`${dbPath}-shm`)) unlinkSync(`${dbPath}-shm`);
      } else if (mode === "corrupt_checksum_frame") { const f = Buffer.alloc(24 + 4096, 0x5c); f.writeUInt32BE(999_999, 0); appendFileSync(walPath, f); }
      else appendFileSync(walPath, Buffer.from([0xff, 0xfe, 0x00, 0xde, 0xad, 0xbe, 0xef]));

      const d2 = await spawnDaemon(sockPath, dbPath);
      try {
        const ro = new DatabaseSync(dbPath, { readOnly: true });
        try { assert.equal((ro.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok"); assert.equal((ro.prepare("SELECT COUNT(*) AS n FROM idempotency_receipts").get() as { n: number }).n, acked.length); } finally { ro.close(); }
        assert.equal(Number((((await rpcOne(sockPath, "budget.status", { goal_id: goalId })).result as Record<string, unknown>).budget as Record<string, unknown>).spent_units), 15);
        for (let k = 0; k < acked.length; k++) assert.equal(((await rpcOne(sockPath, "budget.spend", { goal_id: goalId, todo_id: `td-${k}`, effect_id: acked[k], units: 3 })).result as Record<string, unknown>).replayed, true);
        const pre = ((await rpcOne(sockPath, "turn.ledger", { goal_id: goalId })).result as { events: Array<{ seq: number }> }).events;
        assert.ok(Number((((await rpcOne(sockPath, "turn.record_event", { goal_id: goalId, kind: "post_recovery", payload: { mode } })).result as Record<string, unknown>).event as Record<string, unknown>).seq) > pre[pre.length - 1]!.seq);
        await rpcOne(sockPath, "system.shutdown"); await Promise.race([d2.exitPromise, sleep(2000)]);
      } finally { await killDaemon(d2); }
    }
  } finally { await server.close(); await engine.close(); rmSync(tmpDir, { recursive: true, force: true }); }
});

// 2. INV-4 / INV-5 / INV-6: Deep Unicode Canonicalization, Twin Parity & Edge Cases
const EDGE_KEYS = [
  "-", "_", "a-b", "a_b", "ch", "d", "Ch", "CH", "aa", "z", "B", "b", "I", "i",
  " ", "  lead", "trail  ", "a\tb", "todo-id", "todo_id", "replan-id", "replan_id", "café", "cafe", "ß", "ss", "中", "🚀", "α", "Ω", "",
] as const;

function sampleEdgePayload(rng: DstRng, depth: number): JObj {
  const out: JObj = {};
  for (let i = 0, n = rng.int(2, depth === 0 ? 5 : 4); i < n; i++) {
    const base = rng.pick(EDGE_KEYS), key = rng.bool(0.7) ? base : `${base}${rng.pick(["-", "_", "ch", " ", "Ch"])}`;
    if (depth > 0 && rng.bool(0.35)) out[key] = sampleEdgePayload(rng, depth - 1);
    else if (depth > 0 && rng.bool(0.2)) out[key] = Array.from({ length: rng.int(1, 3) }, () => (rng.bool() ? sampleEdgePayload(rng, depth - 1) : rng.pick([-0, 0, rng.int(-99, 99), rng.pick(EDGE_KEYS)])));
    else out[key] = rng.pick<JVal>([-0, 0, rng.int(-999, 999), rng.bool(), null, rng.pick(EDGE_KEYS)]);
  }
  return out;
}

const deepPermute = (val: JVal, rng: DstRng): JVal =>
  Array.isArray(val) ? val.map((x) => deepPermute(x, rng)) : val !== null && typeof val === "object"
    ? Object.fromEntries(rng.shuffle(Object.keys(val)).map((k) => [k, deepPermute(val[k]!, rng)])) : val;

const EDGE_PAYLOAD_GEN: ShrinkingGen<JObj> = {
  sample: (rng) => sampleEdgePayload(rng, rng.int(1, 3)),
  *shrink(obj) {
    const ks = Object.keys(obj);
    if (ks.length > 2) for (let i = 0; i < ks.length; i++) yield Object.fromEntries(ks.filter((_, j) => j !== i).map((k) => [k, obj[k]!]));
  },
};

function spawnLocaleWorker(locale: string, storageUrl: string) {
  const script = `import {createInterface} from 'node:readline';const s=await import(${JSON.stringify(storageUrl)});` +
    `for await (const l of createInterface({input:process.stdin})) if(l) process.stdout.write(s.sha256Hex(s.canonicalJson(JSON.parse(l)))+'\\n');`;
  const args = storageUrl.endsWith(".ts") ? ["--no-warnings", "--experimental-strip-types", "--input-type=module", "-e", script] : ["--no-warnings", "--input-type=module", "-e", script];
  const proc = spawn(process.execPath, args, { env: { ...process.env, LC_ALL: locale, LANG: locale } });
  const pending: Array<(v: string) => void> = [];
  createInterface({ input: proc.stdout }).on("line", (line) => pending.shift()?.(line));
  return {
    digest: (payload: unknown) => new Promise<string>((res, rej) => {
      if (proc.exitCode !== null) { rej(new Error(`locale worker exited (${proc.exitCode})`)); return; }
      pending.push(res); proc.stdin.write(`${JSON.stringify(payload)}\n`);
    }),
    close: () => { proc.stdin.end(); proc.kill(); },
  };
}

test("DST INV-4 / INV-5 / INV-6: deep Unicode canonicalization, twin parity, symmetric effect_ref & strict normalization", async () => {
  const tmpDir = shortTmpDir("ldst-inv456-"), clock = new VirtualClock(1_700_500_000_000);
  const { engine, call, storageUrl, primitivesUrl } = await openRealLoopdEngine(path.join(tmpDir, "canon.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 32 });
  type CanonMod = { canonicalJson: (v: unknown) => string; sha256Hex: (s: string) => string; codePointCompare: (a: string, b: string) => number };
  const sMod = (await import(storageUrl)) as CanonMod, pMod = (await import(primitivesUrl)) as CanonMod;
  const locales = ["en_US.UTF-8", "cs_CZ.UTF-8", "da_DK.UTF-8", "C"].map((loc) => spawnLocaleWorker(loc, storageUrl));

  try {
    await forAllShrinking("inv46_canonical_twin_parity_order", 80, EDGE_PAYLOAD_GEN, (payload, _t, rng) => {
      const cS = sMod.canonicalJson(payload), cP = pMod.canonicalJson(payload);
      assert.equal(cS, cP); assert.equal(cS, sMod.canonicalJson(deepPermute(payload, rng)));
      assert.equal(sMod.canonicalJson(JSON.parse(cS)), cS); assert.equal(sMod.sha256Hex(cS), pMod.sha256Hex(cP));
      assert.equal(sMod.canonicalJson({ z: -0 }), sMod.canonicalJson({ z: 0 }));
      const ks = Object.keys(payload);
      for (const a of ks) {
        assert.equal(sMod.codePointCompare(a, a), 0);
        for (const b of ks) {
          const cmp = sMod.codePointCompare(a, b);
          assert.equal(cmp, pMod.codePointCompare(a, b));
          assert.equal(Math.sign(cmp) + Math.sign(sMod.codePointCompare(b, a)), 0);
          for (const c of ks) if (cmp <= 0 && sMod.codePointCompare(b, c) <= 0) assert.ok(sMod.codePointCompare(a, c) <= 0);
        }
      }
      assert.ok(sMod.codePointCompare("-", "_") < 0 && sMod.codePointCompare("ch", "d") < 0 && sMod.codePointCompare("aa", "z") < 0);
    }, { isSequence: false });

    await forAllShrinking("inv456_cross_primitive_and_da_dk_locale", 24, EDGE_PAYLOAD_GEN, async (payload, trial, rng) => {
      const perm = deepPermute(payload, rng) as JObj, digests = await Promise.all(locales.map((w, i) => w.digest(i % 2 === 0 ? payload : perm)));
      for (const d of digests) assert.equal(d, digests[0], "4-locale digest drift");
      const gA = `g-edge-${trial}-a`, gB = `g-edge-${trial}-b`;
      await call("goal.create", { id: gA, title: "A", status: "active", spec: payload }); await call("goal.create", { id: gB, title: "B", status: "active", spec: perm });
      const specs = engine.read((db) => db.prepare("SELECT spec_json FROM goals WHERE id IN (?, ?)").all(gA, gB) as Array<{ spec_json: string }>);
      assert.equal(specs[0]!.spec_json, specs[1]!.spec_json);
      const deps = [`dep-ch-${trial}`, `dep_d_${trial}`, `dep-a-${trial}`, `dep_b_${trial}`];
      for (const did of deps) await call("task.add", { id: did, goal_id: gA, title: did, payload });
      const tA = unwrapObj(await call("task.add", { id: `t-${trial}-a`, goal_id: gA, title: "tA", payload, depends_on: [...deps, deps[0]!] }), "task");
      const tB = unwrapObj(await call("task.add", { id: `t-${trial}-b`, goal_id: gA, title: "tB", payload: perm, depends_on: rng.shuffle([...deps, deps[1]!]) }), "task");
      assert.deepEqual(tA.depends_on, [...deps].sort(sMod.codePointCompare)); assert.deepEqual(tA.depends_on, tB.depends_on);
      const tJsons = engine.read((db) => db.prepare("SELECT payload_json FROM tasks WHERE id IN (?, ?)").all(`t-${trial}-a`, `t-${trial}-b`) as Array<{ payload_json: string }>);
      assert.equal(tJsons[0]!.payload_json, tJsons[1]!.payload_json);
      await call("turn.begin", { id: `turn-${trial}`, goal_id: gA, agent_id: "ag-1" });
      assert.equal(unwrapObj(await call("turn.record_event", { goal_id: gA, turn_id: `turn-${trial}`, kind: "k", payload }), "event").digest, unwrapObj(await call("turn.record_event", { goal_id: gA, turn_id: `turn-${trial}`, kind: "k", payload: perm }), "event").digest);
      await call("budget.configure", { goal_id: gA, limit_units: 10_000 });
      assert.equal(unwrapObj(await call("budget.spend", { goal_id: gA, turn_id: `turn-${trial}`, todo_id: `td_${trial}`, replan_id: `rp_${trial}`, effect_id: `eb-${trial}`, units: 2, meta: payload }), "entry").effect_ref, `eb-${trial}`);
      assert.equal(unwrapObj(await call("budget.spend", { goal_id: gA, replan_id: `rp2_${trial}`, effect_id: `ee-${trial}`, effect_ref: `ee-${trial}`, units: 2, meta: perm }), "entry").effect_ref, `ee-${trial}`);
      await rejectCode(() => call("budget.spend", { goal_id: gA, todo_id: `td_${trial}`, effect_id: `ex-${trial}`, effect_ref: "mismatch", units: 2 }), "INVALID_ARGUMENT");
      assert.equal(Number(unwrapObj(await call("budget.status", { goal_id: gA }), "budget").spent_units), 4);
    }, { isSequence: false });

    await call("goal.create", { id: "g-enum", title: "Enum test", status: "active" });
    await call("turn.begin", { id: "turn-enum", goal_id: "g-enum", agent_id: "ag-1" });
    for (const bad of ["", "   ", " ACTIVE ", "Active", "COMPLETED", "done", "PENDING"]) {
      await rejectCode(() => call("goal.create", { id: `gb-${bad}`, title: "x", status: bad }), "INVALID_ARGUMENT");
      await rejectCode(() => call("goal.transition", { id: "g-enum", to_status: bad }), "INVALID_ARGUMENT");
      await rejectCode(() => call("task.list", { goal_id: "g-enum", status: bad }), "INVALID_ARGUMENT");
      await rejectCode(() => call("turn.settle", { turn_id: "turn-enum", effect_id: `e-${bad}`, status: bad }), "INVALID_ARGUMENT");
    }
  } finally { for (const w of locales) w.close(); await engine.close(); rmSync(tmpDir, { recursive: true, force: true }); }
});

// 3. Stateful CAS Races, Task Supersede/Rewire DAG & Turn Recovery Monotonicity
type SmCmd =
  | { kind: "goal_tr"; to: "active" | "paused" | "verifying" | "completed" } | { kind: "goal_race" } | { kind: "add" }
  | { kind: "claim"; idx: number; leased: boolean } | { kind: "finish"; idx: number; fail: boolean }
  | { kind: "supersede"; idx: number } | { kind: "stale_cas"; idx: number } | { kind: "takeover"; idx: number } | { kind: "turn"; settle: boolean };

test("DST stateful CAS races, task supersede/rewire DAG & turn.recover clock monotonicity", async () => {
  const tmpDir = shortTmpDir("ldst-stateful-"), clock = new VirtualClock(1_700_600_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "stateful.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  const cmdGen: ShrinkingGen<SmCmd[]> = {
    sample: (rng) => Array.from({ length: rng.int(6, 14) }, () => {
      const k = rng.weighted<SmCmd["kind"]>([
        { value: "goal_tr", weight: 12 }, { value: "goal_race", weight: 10 }, { value: "add", weight: 16 }, { value: "claim", weight: 14 },
        { value: "finish", weight: 12 }, { value: "supersede", weight: 12 }, { value: "stale_cas", weight: 8 }, { value: "takeover", weight: 8 }, { value: "turn", weight: 8 },
      ]);
      if (k === "goal_tr") return { kind: k, to: rng.pick(["active", "paused", "verifying", "completed"] as const) };
      if (k === "claim") return { kind: k, idx: rng.int(0, 7), leased: rng.bool(0.5) };
      if (k === "finish") return { kind: k, idx: rng.int(0, 7), fail: rng.bool(0.35) };
      if (k === "turn") return { kind: k, settle: rng.bool(0.45) };
      return k === "supersede" || k === "stale_cas" || k === "takeover" ? { kind: k, idx: rng.int(0, 7) } : ({ kind: k } as SmCmd);
    }),
  };

  let traceSeq = 0;
  try {
    const res = await forAllShrinking("stateful_cas_supersede_recover", 60, cmdGen, async (cmds, _t, rng) => {
      const tid = ++traceSeq, goalId = `g-sm-${tid}`, g = unwrapObj(await call("goal.create", { id: goalId, title: `SM ${tid}` }), "goal");
      await call("verify.register_gate", { id: `gate-${tid}`, goal_id: goalId, name: "req", required: true });
      let goalStatus = String(g.status), goalVer = Number(g.version), seq = 0;
      const tasks = new Map<string, { status: string; owner: string | null; ver: number; deps: Set<string>; token: number | null }>();
      const order: string[] = [], turns = new Map<string, { startedAt: number; settled: boolean }>();
      const isReady = (id: string): boolean => { const st = tasks.get(id)!; return goalStatus === "active" && st.status === "pending" && [...st.deps].every((d) => tasks.get(d)?.status === "completed"); };

      for (const cmd of cmds) {
        clock.advance(rng.int(5, 25));
        if (cmd.kind === "goal_tr") {
          const legal: Record<string, readonly string[]> = { draft: ["active"], active: ["paused", "verifying"], paused: ["active"], verifying: ["completed", "active"] };
          if (!(legal[goalStatus] ?? []).includes(cmd.to)) await rejectCode(() => call("goal.transition", { id: goalId, to_status: cmd.to, expected_version: goalVer }), "CONFLICT");
          else if (cmd.to === "completed") await rejectCode(() => call("goal.transition", { id: goalId, to_status: "completed", expected_version: goalVer }), "GATE_FAILED");
          else { const out = unwrapObj(await call("goal.transition", { id: goalId, to_status: cmd.to, expected_version: goalVer }), "goal"); goalStatus = String(out.status); goalVer = Number(out.version); }
        } else if (cmd.kind === "goal_race" && goalStatus === "active") {
          const settled = await Promise.allSettled(["paused", "verifying", "paused"].map((to) => call("goal.transition", { id: goalId, to_status: to, expected_version: goalVer })));
          const wins = settled.filter((s): s is PromiseFulfilledResult<Record<string, unknown>> => s.status === "fulfilled");
          assert.equal(wins.length, 1);
          for (const s of settled) if (s.status === "rejected") assert.equal(errorCode(s.reason), "CONFLICT");
          const wg = unwrapObj(wins[0]!.value, "goal"); goalStatus = String(wg.status); goalVer = Number(wg.version);
        } else if (cmd.kind === "add" || order.length === 0) {
          const id = `t-${tid}-${++seq}`, deps = order.filter((d) => tasks.get(d)!.status !== "superseded" && rng.bool(0.35));
          const created = unwrapObj(await call("task.add", { id, goal_id: goalId, title: id, depends_on: deps }), "task");
          tasks.set(id, { status: "pending", owner: null, ver: Number(created.version), deps: new Set(deps), token: null }); order.push(id);
        } else if (cmd.kind === "claim") {
          const id = order[cmd.idx % order.length]!, st = tasks.get(id)!;
          if (!isReady(id)) await rejectCode(() => call("task.claim", { id, owner: "ag-a" }), "CONFLICT");
          else {
            const tok = cmd.leased ? Number(unwrapObj(await call("lease.acquire", { resource_key: `task:${id}`, owner: "ag-a", ttl_ms: 40 }), "lease").fencing_token) : undefined;
            const out = unwrapObj(await call("task.claim", { id, owner: "ag-a", ...(tok !== undefined ? { fencing_token: tok } : {}), expected_version: st.ver }), "task");
            st.status = "claimed"; st.owner = "ag-a"; st.ver = Number(out.version); st.token = tok ?? null;
          }
        } else if (cmd.kind === "finish") {
          const id = order[cmd.idx % order.length]!, st = tasks.get(id)!;
          if (st.status === "claimed" && st.token === null) {
            const out = unwrapObj(await call(cmd.fail ? "task.fail" : "task.complete", { id, owner: st.owner!, expected_version: st.ver, ...(cmd.fail ? { reason: "err" } : {}) }), "task");
            st.status = String(out.status); st.ver = Number(out.version);
          }
        } else if (cmd.kind === "supersede") {
          const id = order[cmd.idx % order.length]!, st = tasks.get(id)!;
          await assert.rejects(() => call("task.supersede", { id, new_task_id: id, title: "self" }), (e: unknown) => ["CYCLE_DETECTED", "CONFLICT", "LEASE_EXPIRED"].includes(errorCode(e)));
          const child = order.find((x) => tasks.get(x)!.deps.has(id) && tasks.get(x)!.status !== "superseded");
          if (child && (st.status === "pending" || st.status === "failed") && st.token === null) await rejectCode(() => call("task.supersede", { id, new_task_id: child }), "CYCLE_DETECTED");
          if ((st.status === "pending" || st.status === "failed") && st.token === null) {
            const replId = `t-${tid}-rep-${++seq}`, out = await call("task.supersede", { id, new_task_id: replId, title: `Repl ${replId}`, expected_version: st.ver });
            const sup = unwrapObj(out, "superseded"), rep = unwrapObj(out, "replacement");
            assert.equal(sup.status, "superseded"); assert.equal(sup.superseded_by, replId);
            st.status = "superseded"; st.ver = Number(sup.version);
            tasks.set(replId, { status: "pending", owner: null, ver: Number(rep.version), deps: new Set(st.deps), token: null }); order.push(replId);
            for (const other of tasks.values()) if (other.deps.delete(id)) other.deps.add(replId);
          }
        } else if (cmd.kind === "stale_cas") {
          const id = order[cmd.idx % order.length]!;
          await rejectCode(() => call("task.claim", { id, owner: "ag-stale", expected_version: tasks.get(id)!.ver + 99 }), "CONFLICT");
        } else if (cmd.kind === "takeover" && goalStatus === "active") {
          const leased = order.filter((id) => tasks.get(id)!.status === "claimed" && tasks.get(id)!.token !== null);
          if (leased.length > 0) {
            const id = leased[cmd.idx % leased.length]!, st = tasks.get(id)!, oldTok = st.token!;
            clock.advance(60);
            const newTok = Number(unwrapObj(await call("lease.acquire", { resource_key: `task:${id}`, owner: "ag-b", ttl_ms: 12000 }), "lease").fencing_token);
            assert.ok(newTok > oldTok);
            await rejectCode(() => call("task.complete", { id, owner: "ag-a", fencing_token: oldTok }), "LEASE_EXPIRED");
            clock.advance(6000);
            await call("task.claim", { id, owner: "ag-b", fencing_token: newTok });
            const done = unwrapObj(await call("task.complete", { id, owner: "ag-b", fencing_token: newTok }), "task");
            st.status = "completed"; st.owner = "ag-b"; st.ver = Number(done.version); st.token = newTok;
          }
        } else if (cmd.kind === "turn") {
          const active = [...turns.entries()].filter(([, v]) => !v.settled).map(([k]) => k);
          if (cmd.settle && active.length > 0) {
            await call("turn.settle", { turn_id: active[0]!, effect_id: `es-${active[0]!}`, status: "completed", result: { ok: true } });
            turns.get(active[0]!)!.settled = true;
          } else if (goalStatus === "active") {
            const tId = `turn-${tid}-${++seq}`;
            turns.set(tId, { startedAt: Number(unwrapObj(await call("turn.begin", { id: tId, goal_id: goalId, agent_id: "ag-a" }), "turn").started_at_ms), settled: false });
          } else {
            await rejectCode(() => call("turn.begin", { id: `turn-blk-${tid}-${++seq}`, goal_id: goalId, agent_id: "ag-a" }), "CONFLICT");
          }
        }
      }
      assert.deepEqual(((await call("task.list", { goal_id: goalId, ready_only: true })) as { tasks: Array<{ id: string }> }).tasks.map((t) => t.id).sort(), order.filter(isReady).sort());
      if (turns.size > 0) {
        const times = [...turns.values()].map((x) => x.startedAt).sort((a, b) => a - b);
        const r1 = new Set(((await call("turn.recover", { goal_id: goalId, stale_before_ms: times[0]! })) as { unsettled_turns: Array<{ id: string }> }).unsettled_turns.map((x) => x.id));
        const r2 = new Set(((await call("turn.recover", { goal_id: goalId, stale_before_ms: times[times.length - 1]! + 10 })) as { unsettled_turns: Array<{ id: string }> }).unsettled_turns.map((x) => x.id));
        for (const id of r1) assert.ok(r2.has(id));
        for (const [id, info] of turns) assert.equal(r2.has(id), !info.settled);
      }
    });
    assert.equal(engine.stats().busyErrors, 0); assert.equal(res.trials, 60);
  } finally { await engine.close(); rmSync(tmpDir, { recursive: true, force: true }); }
});

// 4. Stateful Black-Box CLI Contracts via Real Compiled Go bin/loopctl over UDS
type CliStep = "add_task" | "lease_cycle" | "claim_complete" | "turn_cycle" | "spend_todo_replan" | "negative_contracts";

test("DST stateful black-box CLI contracts via real compiled Go loopctl over UDS", async () => {
  const tmpDir = shortTmpDir("ldst-cli-"), loopctlBin = resolveLoopctlBinary(tmpDir);
  try {
    const smokes = await Promise.all([
      ["--version"], ["--help"], ["goal", "--help"], ["task", "--help"], ["lease", "--help"], ["turn", "--help"], ["budget", "--help"], ["verify", "--help"],
      ["unknown-cmd"], ["goal", "create", "--title", "x", "--spec", "{bad-json"], ["--socket", path.join(tmpDir, "missing.sock"), "health"],
    ].map((args) => runLoopctl(loopctlBin, args)));
    assert.equal(smokes[0]!.code, 0); assert.match(smokes[0]!.stdout, /^loopctl /);
    for (let i = 1; i <= 7; i++) assert.equal(smokes[i]!.code, 0);
    for (let i = 8; i <= 10; i++) assert.equal(smokes[i]!.code, 2, `expected exit 2 for smoke[${i}]`);

    const traceGen: ShrinkingGen<CliStep[]> = {
      sample: (rng) => Array.from({ length: rng.int(5, 8) }, () => rng.weighted<CliStep>([
        { value: "add_task", weight: 22 }, { value: "lease_cycle", weight: 16 }, { value: "claim_complete", weight: 18 },
        { value: "turn_cycle", weight: 16 }, { value: "spend_todo_replan", weight: 16 }, { value: "negative_contracts", weight: 12 },
      ])),
    };

    let wfNo = 0;
    await forAllShrinking("cli_blackbox_go_loopctl_contracts", 4, traceGen, async (steps, _t, rng) => {
      const id = ++wfNo, sock = path.join(tmpDir, `c${id}.sock`), dbPath = path.join(tmpDir, `c${id}.sqlite`);
      const ctl = (args: string[]) => runLoopctl(loopctlBin, ["--socket", sock, ...args]);
      const ok = async (args: string[]) => { const r = await ctl(args); assert.equal(r.code, 0, `${args.join(" ")}: ${r.stderr}`); return r.json!; };
      const err = async (args: string[], code: string) => { const r = await ctl(args); assert.equal(r.code, 1); assert.equal(r.errJson?.code, code); };
      let daemon = await spawnDaemon(sock, dbPath);
      const goalId = `goal-cli-${id}`, limitUnits = 200, tasks = new Map<string, { status: string; deps: string[] }>();
      let spentModel = 0, taskSeq = 0, turnSeq = 0, effSeq = 0;

      try {
        const h = await ok(["health"]);
        assert.equal(h.status, "ok"); assert.equal(Number(h.pid), daemon.pid);
        assert.equal((await ok(["--envelope", "health"])).ok, true);
        await ok(["goal", "create", "--id", goalId, "--title", `CLI Goal ${id}`, "--spec", JSON.stringify({ "a-b": 1, a_b: 2, ch: "🚀" })]);
        await ok(["goal", "transition", goalId, "active", "--expected-version", "1"]);
        await ok(["budget", "configure", "--goal", goalId, "--limit", String(limitUnits)]);
        await ok(["verify", "gate", "--id", `gate-${id}`, "--goal", goalId, "--name", "ci", "--required=true"]);

        for (const step of steps) {
          if (step === "add_task" || tasks.size === 0) {
            const tid = `ct-${id}-${++taskSeq}`, deps = [...tasks.keys()].filter(() => rng.bool(0.4));
            await ok(["task", "add", "--goal", goalId, "--id", tid, "--title", `Task ${tid}`, "--payload", JSON.stringify({ k: tid, tag: "café" }), ...(deps.length ? ["--depends-on", deps.join(",")] : [])]);
            tasks.set(tid, { status: "pending", deps });
          } else if (step === "lease_cycle") {
            const key = `res-${id}-${++effSeq}`, tok = String(((await ok(["lease", "acquire", key, "--owner", "ag-1", "--ttl-ms", "60000"])).lease as Record<string, unknown>).fencing_token);
            await err(["lease", "renew", key, "--owner", "ag-2", "--fencing-token", tok, "--ttl-ms", "60000"], "CONFLICT");
            await ok(["lease", "renew", key, "--owner", "ag-1", "--fencing-token", tok, "--ttl-ms", "60000"]);
            await ok(["lease", "release", key, "--owner", "ag-1", "--fencing-token", tok]);
            await err(["lease", "release", key, "--owner", "ag-1", "--fencing-token", tok], "LEASE_EXPIRED");
          } else if (step === "claim_complete") {
            const ready = [...tasks.entries()].filter(([, v]) => v.status === "pending" && v.deps.every((d) => tasks.get(d)?.status === "completed"));
            if (ready.length > 0) {
              const [tid, st] = ready[0]!, tok = String(((await ok(["lease", "acquire", `task:${tid}`, "--owner", "ag-1", "--ttl-ms", "60000"])).lease as Record<string, unknown>).fencing_token);
              await ok(["task", "claim", tid, "--owner", "ag-1", "--fencing-token", tok]);
              await err(["task", "complete", tid, "--owner", "ag-1", "--fencing-token", String(Number(tok) + 7)], "LEASE_EXPIRED");
              await ok(["task", "complete", tid, "--owner", "ag-1", "--fencing-token", tok, "--result", '{"ok":true}']);
              st.status = "completed";
            }
          } else if (step === "turn_cycle") {
            const turnId = `cturn-${id}-${++turnSeq}`, effId = `ceff-s-${id}-${turnSeq}`;
            await ok(["turn", "begin", "--id", turnId, "--goal", goalId, "--agent", "ag-1"]);
            await ok(["turn", "event", "--goal", goalId, "--turn", turnId, "--kind", "step", "--payload", '{"ch":1,"d":2}']);
            assert.equal((await ok(["turn", "settle", "--turn", turnId, "--effect-id", effId, "--status", "completed", "--result", '{"a-b":1,"a_b":2}'])).replayed, false);
            assert.equal((await ok(["turn", "settle", "--turn", turnId, "--effect-id", effId, "--status", "completed", "--result", '{"a_b":2,"a-b":1}'])).replayed, true);
            await err(["turn", "settle", "--turn", turnId, "--effect-id", effId, "--status", "completed", "--result", '{"tampered":true}'], "CONFLICT");
          } else if (step === "spend_todo_replan") {
            const eTodo = `ceff-todo-${id}-${++effSeq}`, eRep = `ceff-rep-${id}-${++effSeq}`, u = rng.int(1, 5);
            if (spentModel + 2 * u <= limitUnits) {
              assert.equal(((await ok(["budget", "spend", "--goal", goalId, "--effect-id", eTodo, "--units", String(u), "--todo", `td_${effSeq}`])).entry as Record<string, unknown>).effect_ref, eTodo);
              assert.equal(((await ok(["budget", "spend", "--goal", goalId, "--effect-id", eRep, "--units", String(u), "--replan", `rp_${effSeq}`])).entry as Record<string, unknown>).effect_ref, eRep);
              assert.equal((await ok(["budget", "spend", "--goal", goalId, "--effect-id", eTodo, "--units", String(u), "--todo", `td_${effSeq}`])).replayed, true);
              spentModel += 2 * u;
              if (rng.bool(0.4)) { await ok(["budget", "void", eTodo, "--reason", "refund"]); spentModel -= u; await err(["budget", "void", eTodo], "CONFLICT"); }
            }
          } else if (step === "negative_contracts") {
            await err(["goal", "get", "no-such-goal"], "NOT_FOUND");
            await err(["budget", "spend", "--goal", goalId, "--effect-id", `over-${id}-${++effSeq}`, "--units", String(limitUnits + 50)], "BUDGET_EXCEEDED");
            await err(["rpc", "task.add", JSON.stringify({ id: `self-${id}`, goal_id: goalId, title: "self", depends_on: [`self-${id}`] })], "CYCLE_DETECTED");
          }
        }

        await err(["verify", "eval", goalId, "--strict=true"], "GATE_FAILED");
        await ok(["goal", "transition", goalId, "verifying", "--expected-version", "2"]);
        await err(["goal", "transition", goalId, "completed", "--expected-version", "3"], "GATE_FAILED");
        await ok(["verify", "record", "--gate", `gate-${id}`, "--goal", goalId, "--passed=true", "--evidence", '{"ci":"green"}']);
        await ok(["verify", "eval", goalId, "--strict=true"]);
        await ok(["goal", "transition", goalId, "completed", "--expected-version", "3"]);

        const preEvents = (await ok(["turn", "ledger", "--goal", goalId])).events as Array<{ seq: number }>;
        for (let k = 1; k < preEvents.length; k++) assert.ok(preEvents[k]!.seq > preEvents[k - 1]!.seq);
        assert.equal((await ok(["shutdown"])).status, "shutting_down"); assert.equal((await daemon.exitPromise).code, 0);
        daemon = await spawnDaemon(sock, dbPath);
        assert.equal(((await ok(["goal", "get", goalId])).goal as Record<string, unknown>).status, "completed");
        const tAfter = (await ok(["task", "list", "--goal", goalId])).tasks as Array<{ id: string; status: string }>;
        assert.equal(tAfter.length, tasks.size);
        for (const t of tAfter) assert.equal(t.status, tasks.get(t.id)?.status);
        assert.equal(Number(((await ok(["budget", "status", goalId])).budget as Record<string, unknown>).spent_units), spentModel);
        assert.equal(((await ok(["turn", "ledger", "--goal", goalId])).events as Array<unknown>).length, preEvents.length);
        await ok(["shutdown"]); assert.equal((await daemon.exitPromise).code, 0);
      } finally { await killDaemon(daemon); }
    });
  } finally { rmSync(tmpDir, { recursive: true, force: true }); }
});
