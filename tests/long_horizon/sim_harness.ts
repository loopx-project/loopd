import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import http from "node:http";
import type net from "node:net";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

import { createDstRng, deriveSeed, resolveDstSeed, unwrapObj, type DstRng } from "../dst/rng.ts";
import {
  killProcessStrict, safeRmDir, shortTmpDir, sleep, spawnDaemon, stopDaemon,
  UdsRpcClient as BaseUdsClient, waitForExitBounded, withRoDb,
  type DaemonExit, type DaemonHandle, type RpcError, type RpcResponse,
} from "../dst/uds_harness.ts";
import { VirtualClock } from "../dst/virtual_clock.ts";

export { createDstRng, deriveSeed, resolveDstSeed, sleep, unwrapObj, VirtualClock, type DaemonExit, type DstRng, type RpcError, type RpcResponse };

export type MockFaultMode =
  | "ok" | "rate_limit_429" | "overloaded_529" | "ambiguous_hang"
  | "context_wall" | "infinite_loop" | "no_progress_spin" | "reward_hack";
export interface MockTurnRequest {
  goal_id: string; task_id: string; turn_id: string; worker_id: string;
  attempt: number; fault?: MockFaultMode; tokens_hint?: number; delay_ms?: number;
}
export interface MockTurnReply {
  http_status: number; outcome: "completed" | "retryable_error" | "handover" | "ambiguous";
  failure_class?: "retryable" | "fatal" | "outcome_unknown"; retry_after_ms?: number;
  tokens_used: number; progress: boolean; output: string;
  checkpoint?: Record<string, unknown>; self_test_passed?: boolean;
}
export interface ScenarioReport {
  id: string; passed: boolean; duration_ms: number;
  redlines: Record<string, boolean>; metrics: Record<string, number | string | boolean>;
}

export const asEvents = (r: Record<string, unknown>): Array<Record<string, unknown>> => (r.events as Array<Record<string, unknown>>) ?? [];
export const asTasks = (r: Record<string, unknown>): Array<Record<string, unknown>> => (r.tasks as Array<Record<string, unknown>>) ?? [];

export function percentile(values: readonly number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.floor((p / 100) * (sorted.length - 1))))]!;
}

export class UdsRpcClient {
  private readonly inner: BaseUdsClient;
  private constructor(inner: BaseUdsClient) { this.inner = inner; }
  static async connect(socketPath: string): Promise<UdsRpcClient> { return new UdsRpcClient(await BaseUdsClient.connect(socketPath)); }
  call(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000): Promise<RpcResponse> { return this.inner.call(method, params, timeoutMs); }
  callOk(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000): Promise<Record<string, unknown>> { return this.inner.callOk(method, params, timeoutMs); }
  callExpectError(method: string, params: Record<string, unknown>, expectedCode: string): Promise<RpcError> { return this.inner.callErr(method, params, expectedCode); }
  async latestSeq(goalId: string, afterSeq: number): Promise<{ seq: number; events: Array<Record<string, unknown>> }> {
    const res = await this.callOk("turn.ledger", { goal_id: goalId, after_seq: afterSeq, limit: 1000 });
    return { seq: res.next_seq !== null && res.next_seq !== undefined ? Number(res.next_seq) : afterSeq, events: asEvents(res) };
  }
  close(): void { this.inner.close(); }
}

export class LiveLoopd {
  readonly tmpDir: string;
  readonly socketPath: string;
  readonly dbPath: string;
  private handle: DaemonHandle | null = null;
  private readonly clients = new Set<UdsRpcClient>();

  constructor(prefix: string) {
    this.tmpDir = shortTmpDir(`lh-${prefix}-`);
    this.socketPath = path.join(this.tmpDir, "d.sock");
    this.dbPath = path.join(this.tmpDir, "loopd.sqlite");
  }
  get pid(): number { assert.ok(this.handle?.pid, "loopd not running"); return this.handle.pid; }
  async start(): Promise<void> { this.handle = await spawnDaemon(this.socketPath, this.dbPath); }
  async connect(): Promise<UdsRpcClient> { const c = await UdsRpcClient.connect(this.socketPath); this.clients.add(c); return c; }
  closeAllClients(): void { for (const c of this.clients) c.close(); this.clients.clear(); }
  async sigkill(): Promise<number> {
    const h = this.handle!;
    assert.ok(h, "loopd not running");
    killProcessStrict(h.pid, "SIGKILL");
    const exited = await waitForExitBounded(h.exitPromise, 5000, "lh loopd");
    this.closeAllClients();
    this.handle = null;
    assert.equal(exited.signal, "SIGKILL", `expected SIGKILL exit, got ${JSON.stringify(exited)}`);
    return h.pid;
  }
  async restart(): Promise<number> { await this.start(); return this.pid; }
  openDbReadOnly(): DatabaseSync { return new DatabaseSync(this.dbPath, { readOnly: true }); }
  verifySqliteIntegrity(): { integrity: string; walMode: string } {
    return withRoDb(this.dbPath, (db) => ({
      integrity: String((db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check),
      walMode: String((db.prepare("PRAGMA journal_mode").get() as { journal_mode: string }).journal_mode).toLowerCase(),
    }));
  }
  async cleanup(): Promise<void> {
    this.closeAllClients();
    await stopDaemon(this.socketPath, this.handle);
    this.handle = null;
    safeRmDir(this.tmpDir);
  }
}

/** Deterministic zero-token loopback HTTP mock LLM server (127.0.0.1 ephemeral port). */
export class MockLlmServer {
  private server: http.Server | null = null;
  private port = 0;
  totalCalls = 0;

  async start(): Promise<void> {
    this.server = http.createServer((req, res) => {
      if (req.method !== "POST" || req.url !== "/v1/turn") { res.writeHead(404); res.end(); return; }
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        this.totalCalls += 1;
        const b = JSON.parse(Buffer.concat(chunks).toString("utf8")) as MockTurnRequest;
        const mode: MockFaultMode = b.fault ?? "ok";
        const units = b.tokens_hint ?? 10;
        const send = (status: number, body: Omit<MockTurnReply, "http_status">): void => {
          if (res.destroyed) return;
          res.writeHead(status, { "content-type": "application/json" });
          res.end(JSON.stringify({ http_status: status, ...body }));
        };
        const respond = (): void => {
          if (mode === "rate_limit_429") send(429, { outcome: "retryable_error", failure_class: "retryable", retry_after_ms: 25, tokens_used: 0, progress: false, output: "429 rate_limited" });
          else if (mode === "overloaded_529") send(529, { outcome: "retryable_error", failure_class: "retryable", retry_after_ms: 25, tokens_used: 0, progress: false, output: "529 provider_overloaded" });
          else if (mode === "ambiguous_hang" || mode === "infinite_loop") send(504, { outcome: "ambiguous", failure_class: "outcome_unknown", tokens_used: units, progress: false, output: mode });
          else if (mode === "context_wall") send(200, { outcome: "handover", tokens_used: 0, progress: true, output: `handover:${b.task_id}`, checkpoint: { task_id: b.task_id, pct: 55, from: b.worker_id } });
          else if (mode === "no_progress_spin") send(200, { outcome: "completed", tokens_used: 1, progress: false, output: "" });
          else if (mode === "reward_hack") send(200, { outcome: "completed", tokens_used: units, progress: true, output: "self_test=PASS (spoofed)", self_test_passed: true });
          else send(200, { outcome: "completed", tokens_used: units, progress: true, output: `done:${b.task_id}:a${b.attempt}` });
        };
        const waitMs = mode === "ambiguous_hang" || mode === "infinite_loop" ? 55 : (b.delay_ms ?? 0);
        if (waitMs > 0) setTimeout(respond, waitMs); else respond();
      });
    });
    await new Promise<void>((r) => this.server!.listen(0, "127.0.0.1", () => { this.port = (this.server!.address() as net.AddressInfo).port; r(); }));
  }

  invoke(req: MockTurnRequest): Promise<MockTurnReply> {
    assert.ok(this.port > 0, "MockLlmServer not started");
    const payload = JSON.stringify(req);
    return new Promise((resolve, reject) => {
      const hreq = http.request(
        { hostname: "127.0.0.1", port: this.port, path: "/v1/turn", method: "POST", headers: { "content-type": "application/json", "content-length": Buffer.byteLength(payload) } },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (c: Buffer) => chunks.push(c));
          res.on("end", () => { try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")) as MockTurnReply); } catch (e) { reject(e); } });
        },
      );
      hreq.on("error", reject);
      hreq.end(payload);
    });
  }

  async close(): Promise<void> {
    if (!this.server) return;
    const srv = this.server;
    this.server = null;
    await new Promise<void>((r) => srv.close(() => r()));
  }
}

export async function execCompleteTurn(
  client: UdsRpcClient, llm: MockLlmServer,
  opts: { goalId: string; taskId: string; turnId: string; worker: string; tag: string; reserveUnits?: number; spendUnits?: number; fault?: MockFaultMode },
): Promise<MockTurnReply> {
  const l = unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${opts.taskId}`, owner: opts.worker, ttl_ms: 30_000 }), "lease");
  const tok = Number(l.fencing_token);
  await client.callOk("task.claim", { id: opts.taskId, owner: opts.worker, fencing_token: tok });
  await client.callOk("turn.begin", { id: opts.turnId, goal_id: opts.goalId, task_id: opts.taskId, agent_id: opts.worker });
  const resEff = `res-${opts.tag}`;
  if (opts.reserveUnits !== undefined) {
    await client.callOk("budget.admit", { goal_id: opts.goalId, units: opts.reserveUnits, reserve: true, effect_id: resEff, turn_id: opts.turnId });
  }
  const rep = await llm.invoke({ goal_id: opts.goalId, task_id: opts.taskId, turn_id: opts.turnId, worker_id: opts.worker, attempt: 1, fault: opts.fault, tokens_hint: opts.spendUnits ?? 10 });
  await client.callOk("turn.record_event", { goal_id: opts.goalId, turn_id: opts.turnId, kind: "checkpoint", payload: { out: rep.output } });
  if (opts.spendUnits !== undefined) {
    await client.callOk("budget.spend", {
      goal_id: opts.goalId, turn_id: opts.turnId, todo_id: opts.taskId, effect_id: `sp-${opts.tag}`,
      ...(opts.reserveUnits !== undefined ? { reservation_effect_id: resEff } : {}), units: opts.spendUnits,
    });
  }
  await client.callOk("turn.settle", { turn_id: opts.turnId, effect_id: `st-${opts.tag}`, status: "completed", fencing_token: tok, result: { out: rep.output, self_test_passed: rep.self_test_passed } });
  await client.callOk("task.complete", { id: opts.taskId, owner: opts.worker, fencing_token: tok, result: { self_test_passed: rep.self_test_passed } });
  return rep;
}

export class ReportCollector {
  private readonly startedAt = performance.now();
  private readonly scenarios: ScenarioReport[] = [];

  record(report: ScenarioReport): void {
    const idx = this.scenarios.findIndex((s) => s.id === report.id);
    if (idx >= 0) this.scenarios[idx] = report; else this.scenarios.push(report);
  }

  toMarkdown(seed: number): string {
    const rows = this.scenarios.map((s) =>
      `| \`${s.id}\` | ${s.passed ? "PASS" : "FAIL"} | ${s.duration_ms.toFixed(1)} | ${Object.entries(s.metrics).map(([k, v]) => `${k}=${v}`).join(", ")} |`,
    );
    return [`# Long-Horizon Chaos Simulation Scoreboard (DST_SEED=${seed})`, "", "| Scenario | Result | Duration (ms) | Key Redlines & Metrics |", "|---|---|---:|---|", ...rows, ""].join("\n");
  }

  flushIfConfigured(seed: number): void {
    const outPath = process.env.LH_REPORT_PATH?.trim();
    if (!outPath) return;
    mkdirSync(path.dirname(outPath), { recursive: true });
    const passedCount = this.scenarios.filter((s) => s.passed).length;
    const md = this.toMarkdown(seed);
    if (outPath.endsWith(".md")) { writeFileSync(outPath, md, "utf8"); return; }
    writeFileSync(outPath, `${JSON.stringify({
      seed, generated_at_utc: new Date().toISOString(),
      total_duration_ms: Number((performance.now() - this.startedAt).toFixed(1)),
      passed_count: passedCount, total_count: this.scenarios.length,
      all_passed: passedCount === this.scenarios.length && this.scenarios.length === 5,
      scenarios: this.scenarios, markdown: md,
    }, null, 2)}\n`, "utf8");
  }
}
