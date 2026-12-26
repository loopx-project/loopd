import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  LatencyHistogram,
  MAX_LINE_BYTES,
  NdjsonLineParser,
  PROTOCOL_VERSION,
  ProtocolError,
  UdsClient,
  UdsServer,
  callUdsRpc,
  encodeMessage,
  normalizeRpcError,
  parseRpcRequest,
  parseRpcResponse,
  runCliFallback,
  type RpcResponse,
} from "../src/server/index.ts";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const CLI_FALLBACK_TS = path.resolve(__dirname, "../src/server/cli_fallback.ts");
const UDS_SERVER_TS = path.resolve(__dirname, "../src/server/uds_server.ts");

function makeTempDir(prefix = "ld-"): string {
  // Keep Unix domain socket paths well under Linux's 108-byte sun_path limit.
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function cleanupTempDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // Best-effort temp cleanup.
  }
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function readResponses(socket: net.Socket, expectedCount: number, timeoutMs = 5000): Promise<RpcResponse[]> {
  return await new Promise<RpcResponse[]>((resolve, reject) => {
    const parser = new NdjsonLineParser();
    const responses: RpcResponse[] = [];
    let settled = false;

    const finish = (fn: () => void): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("end", onEnd);
      fn();
    };

    const timer = setTimeout(() => {
      finish(() =>
        reject(new Error(`Timed out waiting for ${expectedCount} responses (got ${responses.length})`)),
      );
    }, timeoutMs);
    timer.unref();

    const handleItems = (items: ReturnType<NdjsonLineParser["push"]>): void => {
      for (const item of items) {
        if (item.kind !== "line") {
          finish(() => reject(new Error("Unexpected oversized response")));
          return;
        }
        responses.push(parseRpcResponse(item.line));
        if (responses.length >= expectedCount) {
          finish(() => resolve(responses));
          return;
        }
      }
    };

    const onData = (chunk: Buffer): void => handleItems(parser.push(chunk));
    const onEnd = (): void => {
      handleItems(parser.flush());
      if (!settled) {
        finish(() =>
          reject(new Error(`EOF after ${responses.length}/${expectedCount} responses`)),
        );
      }
    };
    const onError = (err: Error): void => finish(() => reject(err));

    socket.on("data", onData);
    socket.on("end", onEnd);
    socket.on("error", onError);
  });
}

test("protocol: NdjsonLineParser handles split UTF-8, CRLF, empty lines, and 4 MiB line limits", () => {
  const parser = new NdjsonLineParser(64);
  const emojiPayload = JSON.stringify({ id: "u1", method: "echo", params: { text: "🚀你好" } });
  const rawBuf = Buffer.from(`\n${emojiPayload}\r\n\n`, "utf8");

  // Feed 1 byte at a time to split multi-byte UTF-8 sequences across chunks.
  const collected: string[] = [];
  for (let i = 0; i < rawBuf.length; i += 1) {
    for (const item of parser.push(rawBuf.subarray(i, i + 1))) {
      assert.equal(item.kind, "line");
      collected.push(item.line);
    }
  }
  assert.deepEqual(collected, [emojiPayload]);

  // Exact limit line (64 bytes + CRLF) is accepted.
  const exact64 = "a".repeat(64);
  const exactItems = parser.push(Buffer.from(`${exact64}\r\n`, "utf8"));
  assert.deepEqual(exactItems, [{ kind: "line", line: exact64 }]);

  // Oversized line (65 bytes) across multiple chunks emits ONE oversized item and resyncs on '\n'.
  const bigChunk1 = Buffer.from("x".repeat(40), "utf8");
  const bigChunk2 = Buffer.from("y".repeat(30), "utf8");
  const bigChunk3 = Buffer.from('z\n{"id":"ok","method":"system.health"}\n', "utf8");
  assert.deepEqual(parser.push(bigChunk1), []);
  const over = parser.push(bigChunk2);
  assert.equal(over.length, 1);
  assert.equal(over[0]!.kind, "oversized");
  const after = parser.push(bigChunk3);
  assert.deepEqual(after, [{ kind: "line", line: '{"id":"ok","method":"system.health"}' }]);

  // Default limit is 4 MiB.
  assert.equal(MAX_LINE_BYTES, 4 * 1024 * 1024);
});

test("protocol: parseRpcRequest & normalizeRpcError handle valid, malformed, and typed errors", () => {
  const good = parseRpcRequest('{"id":"req-1","method":"task.add","params":{"title":"A"}}');
  assert.equal(good.ok, true);
  if (good.ok) {
    assert.deepEqual(good.request, { id: "req-1", method: "task.add", params: { title: "A" } });
  }

  const defaultParams = parseRpcRequest('{"id":7,"method":"system.health"}');
  assert.equal(defaultParams.ok, true);
  if (defaultParams.ok) {
    assert.deepEqual(defaultParams.request, { id: 7, method: "system.health", params: {} });
  }

  const badJson = parseRpcRequest("{not json");
  assert.equal(badJson.ok, false);
  if (!badJson.ok) {
    assert.equal(badJson.response.id, null);
    assert.equal(badJson.response.error.code, "INVALID_ARGUMENT");
  }

  const badMethod = parseRpcRequest('{"id":"x","method":""}');
  assert.equal(badMethod.ok, false);
  if (!badMethod.ok) {
    assert.equal(badMethod.response.id, "x");
    assert.equal(badMethod.response.error.code, "INVALID_ARGUMENT");
  }

  const badParams = parseRpcRequest('{"id":"y","method":"task.add","params":[1,2,3]}');
  assert.equal(badParams.ok, false);
  if (!badParams.ok) {
    assert.equal(badParams.response.id, "y");
    assert.equal(badParams.response.error.code, "INVALID_ARGUMENT");
  }

  // Duck-typed LoopdError passes through cleanly; generic Node errors map to INTERNAL_ERROR.
  const loopdErr = Object.assign(new Error("cycle found"), {
    name: "LoopdError",
    code: "CYCLE_DETECTED",
    details: { task_id: "t1" },
  });
  assert.deepEqual(normalizeRpcError(loopdErr), {
    code: "CYCLE_DETECTED",
    message: "cycle found",
    details: { task_id: "t1" },
  });

  const nodeErr = Object.assign(new Error("disk busy"), { code: "ERR_SQLITE_ERROR" });
  assert.deepEqual(normalizeRpcError(nodeErr), {
    code: "INTERNAL_ERROR",
    message: "disk busy",
    details: { cause_code: "ERR_SQLITE_ERROR" },
  });

  const hist = new LatencyHistogram(100);
  for (let i = 1; i <= 100; i += 1) {
    hist.record(i);
  }
  const snap = hist.snapshot();
  assert.equal(snap.count, 100);
  assert.equal(snap.min, 1);
  assert.equal(snap.max, 100);
  assert.equal(snap.p50, 50);
  assert.equal(snap.p95, 95);
  assert.equal(snap.p99, 99);
});

test("uds_server: binds socket with 0o600 permissions, PID file, and serves system.health", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "s.sock");
  const pidPath = path.join(dir, "s.pid");
  const dbPath = path.join(dir, "d.sqlite");

  const server = new UdsServer({
    socketPath,
    dbPath,
    pidPath,
    dispatch: () => ({ ok: true }),
  });

  try {
    await server.start();

    const stat = fs.statSync(socketPath);
    assert.equal(stat.isSocket(), true);
    assert.equal(stat.mode & 0o777, 0o600, "socket permissions must be strictly 0o600");

    assert.equal(fs.readFileSync(pidPath, "utf8").trim(), String(process.pid));

    const resp = await callUdsRpc({ socketPath, method: "system.health", id: "h1" });
    assert.equal(resp.id, "h1");
    assert.equal(resp.ok, true);
    if (resp.ok) {
      const res = resp.result as Record<string, unknown>;
      assert.equal(res["status"], "ok");
      assert.equal(res["pid"], process.pid);
      assert.equal(typeof res["uptime_ms"], "number");
      assert.equal(res["socket"], socketPath);
      assert.equal(res["db"], dbPath);
      assert.equal(res["protocol_version"], PROTOCOL_VERSION);
    }
  } finally {
    await server.close();
    assert.equal(fs.existsSync(socketPath), false, "socket file must be unlinked on close");
    assert.equal(fs.existsSync(pidPath), false, "pid file must be unlinked on close");
    cleanupTempDir(dir);
  }
});

test("uds_server: rejects live socket with EADDRINUSE, rejects non-socket file, and recovers stale socket", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "s.sock");
  const regularFile = path.join(dir, "not-a-socket.txt");
  fs.writeFileSync(regularFile, "keep-me");

  // 1. Refuse to overwrite a non-socket regular file.
  const badPathServer = new UdsServer({
    socketPath: regularFile,
    dispatch: () => ({}),
  });
  await assert.rejects(
    () => badPathServer.start(),
    (err: NodeJS.ErrnoException) => err.code === "EINVAL",
  );
  assert.equal(fs.readFileSync(regularFile, "utf8"), "keep-me");

  // 2. Live daemon socket MUST fail fast with EADDRINUSE and never be stolen.
  const server1 = new UdsServer({
    socketPath,
    dispatch: (method) => ({ owner: "server1", method }),
  });
  const server2 = new UdsServer({
    socketPath,
    dispatch: (method) => ({ owner: "server2", method }),
  });

  try {
    await server1.start();

    await assert.rejects(
      () => server2.start(),
      (err: NodeJS.ErrnoException) => err.code === "EADDRINUSE",
    );

    // Confirm server1 is completely intact and still answers RPCs.
    const resp = await callUdsRpc({ socketPath, method: "echo.ping" });
    assert.equal(resp.ok, true);
    if (resp.ok) {
      assert.deepEqual(resp.result, { owner: "server1", method: "echo.ping" });
    }
  } finally {
    await server1.close();
  }

  // 3. Create a genuine stale Unix socket by SIGKILLing a child process holding a bound UDS.
  const staleSock = path.join(dir, "stale.sock");
  const child = spawn(
    process.execPath,
    [
      "-e",
      `const net = require("node:net");
       const s = net.createServer();
       s.listen(${JSON.stringify(staleSock)}, () => { process.stdout.write("READY\\n"); });`,
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  await new Promise<void>((resolve, reject) => {
    let out = "";
    child.stdout.on("data", (d: Buffer) => {
      out += d.toString("utf8");
      if (out.includes("READY")) resolve();
    });
    child.once("error", reject);
    child.once("exit", (code) => {
      if (!out.includes("READY")) reject(new Error(`helper exited early with ${code}`));
    });
  });

  child.kill("SIGKILL");
  await new Promise<void>((resolve) => child.once("exit", () => resolve()));

  // Confirm stale socket file still exists on disk after SIGKILL.
  assert.equal(fs.lstatSync(staleSock).isSocket(), true);

  // Starting UdsServer on staleSock must detect ECONNREFUSED, unlink it, bind cleanly with 0o600.
  const recovered = new UdsServer({
    socketPath: staleSock,
    dispatch: () => ({ recovered: true }),
  });
  try {
    await recovered.start();
    assert.equal(fs.statSync(staleSock).mode & 0o777, 0o600);
    const resp = await callUdsRpc({ socketPath: staleSock, method: "check" });
    assert.equal(resp.ok, true);
    if (resp.ok) {
      assert.deepEqual(resp.result, { recovered: true });
    }
  } finally {
    await recovered.close();
    cleanupTempDir(dir);
  }
});

test("uds_server: supports pipelined concurrent requests on single socket AND malformed/oversized resilience", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "pipe.sock");

  let active = 0;
  let peakConcurrent = 0;

  const server = new UdsServer({
    socketPath,
    maxLineBytes: 4096,
    dispatch: async (method, params) => {
      if (method === "work.delayed") {
        active += 1;
        peakConcurrent = Math.max(peakConcurrent, active);
        const delayMs = Number(params["delayMs"] ?? 0);
        try {
          await sleep(delayMs);
          return { seq: params["seq"], delayMs };
        } finally {
          active -= 1;
        }
      }
      if (method === "work.conflict") {
        throw new ProtocolError("CONFLICT", "version mismatch", { expected: 1, actual: 2 });
      }
      if (method === "work.crash") {
        throw new Error("boom");
      }
      throw new ProtocolError("METHOD_NOT_FOUND", `Unknown method: ${method}`);
    },
  });

  try {
    await server.start();

    // 1. Single-socket pipelining with reversed delays to prove true concurrent in-flight execution.
    const client = await UdsClient.connect(socketPath);
    try {
      const count = 24;
      const promises: Array<Promise<RpcResponse>> = [];
      for (let i = 0; i < count; i += 1) {
        const delayMs = (count - i) * 2;
        promises.push(client.call("work.delayed", { seq: i, delayMs }));
      }
      const results = await Promise.all(promises);
      assert.equal(results.length, count);
      for (let i = 0; i < count; i += 1) {
        const resp = results[i]!;
        assert.equal(resp.ok, true);
        if (resp.ok) {
          assert.equal((resp.result as Record<string, unknown>)["seq"], i);
        }
      }
      assert.ok(
        peakConcurrent >= 4,
        `expected pipelined concurrency >= 4, observed ${peakConcurrent}`,
      );
    } finally {
      client.close();
    }

    // 2. Malformed JSON, oversized line (> maxLineBytes), typed error, unexpected error,
    //    and trailing valid request all on the SAME raw socket without crashing connection.
    const rawSocket = await new Promise<net.Socket>((resolve, reject) => {
      const s = net.createConnection({ path: socketPath });
      s.once("connect", () => resolve(s));
      s.once("error", reject);
    });

    try {
      const oversizedLine = `{"id":"big","method":"x","params":{"p":"${"A".repeat(5000)}"}}\n`;
      const wire =
        "{bad json\n" +
        oversizedLine +
        encodeMessage({ id: "e1", method: "work.conflict", params: {} }) +
        encodeMessage({ id: "e2", method: "work.crash", params: {} }) +
        encodeMessage({ id: "e3", method: "no.such.method", params: {} }) +
        encodeMessage({ id: "ok-after", method: "system.health", params: {} });

      const respPromise = readResponses(rawSocket, 6);
      rawSocket.write(wire);
      const responses = await respPromise;

      const byId = new Map<string, RpcResponse>();
      const nullErrors: RpcResponse[] = [];
      for (const r of responses) {
        if (r.id === null) {
          nullErrors.push(r);
        } else {
          byId.set(String(r.id), r);
        }
      }

      assert.equal(nullErrors.length, 2, "both malformed JSON and oversized line return id:null errors");
      for (const ne of nullErrors) {
        assert.equal(ne.ok, false);
        if (!ne.ok) {
          assert.equal(ne.error.code, "INVALID_ARGUMENT");
        }
      }

      const conflict = byId.get("e1");
      assert.ok(conflict && !conflict.ok);
      assert.equal(conflict.error.code, "CONFLICT");
      assert.deepEqual(conflict.error.details, { expected: 1, actual: 2 });

      const crash = byId.get("e2");
      assert.ok(crash && !crash.ok);
      assert.equal(crash.error.code, "INTERNAL_ERROR");

      const notFound = byId.get("e3");
      assert.ok(notFound && !notFound.ok);
      assert.equal(notFound.error.code, "METHOD_NOT_FOUND");

      const healthy = byId.get("ok-after");
      assert.ok(healthy && healthy.ok);
      assert.equal((healthy.result as Record<string, unknown>)["status"], "ok");
    } finally {
      rawSocket.destroy();
    }
  } finally {
    await server.close();
    cleanupTempDir(dir);
  }
});

test("uds_server: handles 32 simultaneous UDS client sockets and reports accurate system.stats histogram + storage stats", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "conc.sock");

  let opsCommitted = 0;
  const server = new UdsServer({
    socketPath,
    dbPath: path.join(dir, "db.sqlite"),
    dispatch: async (_method, params) => {
      opsCommitted += 1;
      if (Number(params["op"]) % 5 === 0) {
        await sleep(1);
      }
      return { agent: params["agent"], op: params["op"], committed: opsCommitted };
    },
    getStorageStats: () => ({
      batchesCommitted: 12,
      opsCommitted,
      opsFailed: 0,
      avgBatchSize: 53.3,
      maxBatchSize: 64,
      queueDepth: 0,
      busyErrors: 0,
      walMode: "wal",
      synchronous: 1,
      readPoolSize: 4,
      totalReads: 99,
    }),
  });

  try {
    await server.start();

    const numClients = 32;
    const opsPerClient = 20;
    const clientTasks = Array.from({ length: numClients }, async (_, agentIdx) => {
      const client = await UdsClient.connect(socketPath);
      try {
        const calls = Array.from({ length: opsPerClient }, (_, opIdx) =>
          client.call("task.add", { agent: agentIdx, op: opIdx }),
        );
        const resps = await Promise.all(calls);
        for (let i = 0; i < resps.length; i += 1) {
          const r = resps[i]!;
          assert.equal(r.ok, true);
          if (r.ok) {
            const payload = r.result as Record<string, unknown>;
            assert.equal(payload["agent"], agentIdx);
            assert.equal(payload["op"], i);
          }
        }
      } finally {
        client.close();
      }
    });

    await Promise.all(clientTasks);

    const statsResp = await callUdsRpc({ socketPath, method: "system.stats", id: "st1" });
    assert.equal(statsResp.ok, true);
    if (statsResp.ok) {
      const st = statsResp.result as Record<string, unknown>;
      assert.equal(st["total_requests"], numClients * opsPerClient + 1);
      assert.equal(st["total_errors"], 0);
      assert.equal(typeof st["in_flight"], "number");
      assert.ok((st["in_flight"] as number) >= 1);

      const lat = st["latency_ms"] as Record<string, number>;
      assert.equal(lat["count"], numClients * opsPerClient);
      assert.ok(lat["min"]! <= lat["p50"]!);
      assert.ok(lat["p50"]! <= lat["p95"]!);
      assert.ok(lat["p95"]! <= lat["p99"]!);
      assert.ok(lat["p99"]! <= lat["max"]!);

      // Storage stats both nested under `storage` AND merged at top level.
      const storage = st["storage"] as Record<string, unknown>;
      assert.equal(storage["opsCommitted"], numClients * opsPerClient);
      assert.equal(storage["busyErrors"], 0);
      assert.equal(storage["walMode"], "wal");
      assert.equal(st["opsCommitted"], numClients * opsPerClient);
      assert.equal(st["busyErrors"], 0);
    }
  } finally {
    await server.close();
    cleanupTempDir(dir);
  }
});

test("uds_server: system.shutdown drains in-flight writes, flushes, replies cleanly, and removes socket + PID file", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "shut.sock");
  const pidPath = path.join(dir, "shut.pid");

  const events: string[] = [];
  let releaseWrite!: () => void;
  const writeStarted = new Promise<void>((resolve) => {
    releaseWrite = resolve;
  });
  let finishWrite!: () => void;
  const allowWriteComplete = new Promise<void>((resolve) => {
    finishWrite = resolve;
  });

  const server = new UdsServer({
    socketPath,
    pidPath,
    dispatch: async (method) => {
      if (method === "slow.write") {
        events.push("write_start");
        releaseWrite();
        await allowWriteComplete;
        events.push("write_end");
        return { written: true };
      }
      return {};
    },
    onFlush: async () => {
      events.push("flush");
    },
    onShutdown: async () => {
      events.push("shutdown");
    },
  });

  await server.start();

  try {
    const slowWritePromise = callUdsRpc({ socketPath, method: "slow.write", id: "w1" });
    await writeStarted;

    // Trigger system.shutdown while slow.write is still in-flight.
    const shutdownPromise = callUdsRpc({ socketPath, method: "system.shutdown", id: "sd1" });

    // Let slow.write finish after a short pause so shutdown must actually drain it.
    await sleep(30);
    finishWrite();

    const [writeResp, shutResp] = await Promise.all([slowWritePromise, shutdownPromise]);
    assert.equal(writeResp.ok, true);
    if (writeResp.ok) {
      assert.deepEqual(writeResp.result, { written: true });
    }
    assert.equal(shutResp.ok, true);
    if (shutResp.ok) {
      assert.equal((shutResp.result as Record<string, unknown>)["status"], "shutting_down");
    }

    await server.waitUntilClosed();

    assert.deepEqual(events, ["write_start", "write_end", "flush", "shutdown"]);
    assert.equal(fs.existsSync(socketPath), false);
    assert.equal(fs.existsSync(pidPath), false);
  } finally {
    await server.close();
    cleanupTempDir(dir);
  }
});

test("uds_server: SIGTERM gracefully flushes WAL hook and unlinks socket & PID file", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "sig.sock");
  const pidPath = path.join(dir, "sig.pid");
  const markerPath = path.join(dir, "flushed.txt");

  const runnerScript = `
    import fs from "node:fs";
    import { UdsServer } from ${JSON.stringify(UDS_SERVER_TS)};
    const events = [];
    const server = new UdsServer({
      socketPath: ${JSON.stringify(socketPath)},
      pidPath: ${JSON.stringify(pidPath)},
      dispatch: () => ({ alive: true }),
      onFlush: () => { events.push("flush"); },
      onShutdown: () => {
        events.push("shutdown");
        fs.writeFileSync(${JSON.stringify(markerPath)}, events.join(","));
      },
    });
    await server.start();
    const uninstall = server.installSignalHandlers();
    process.stdout.write("LISTENING\\n");
    await server.waitUntilClosed();
    uninstall();
  `;

  const child = spawn(
    process.execPath,
    ["--experimental-strip-types", "--input-type=module", "-e", runnerScript],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  try {
    let stderr = "";
    child.stderr.on("data", (d: Buffer) => {
      stderr += d.toString("utf8");
    });

    await new Promise<void>((resolve, reject) => {
      let out = "";
      child.stdout.on("data", (d: Buffer) => {
        out += d.toString("utf8");
        if (out.includes("LISTENING")) resolve();
      });
      child.once("error", reject);
      child.once("exit", (code) => {
        if (!out.includes("LISTENING")) {
          reject(new Error(`child exited early (${code}): ${stderr}`));
        }
      });
    });

    // Confirm daemon is healthy and PID file matches child PID.
    const health = await callUdsRpc({ socketPath, method: "system.health" });
    assert.equal(health.ok, true);
    assert.equal(fs.readFileSync(pidPath, "utf8").trim(), String(child.pid));

    // Send graceful SIGTERM.
    child.kill("SIGTERM");
    const exitCode = await new Promise<number | null>((resolve) => {
      child.once("exit", (code) => resolve(code));
    });

    assert.equal(exitCode, 0, `expected exit code 0 on SIGTERM (stderr: ${stderr})`);
    assert.equal(fs.readFileSync(markerPath, "utf8"), "flush,shutdown");
    assert.equal(fs.existsSync(socketPath), false, "socket must be unlinked on SIGTERM");
    assert.equal(fs.existsSync(pidPath), false, "PID file must be unlinked on SIGTERM");
  } finally {
    if (child.exitCode === null) {
      child.kill("SIGKILL");
    }
    cleanupTempDir(dir);
  }
});

test("cli_fallback: executes live RPCs, RPC errors (exit 1), and connection/usage errors (exit 2)", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "cli.sock");

  const server = new UdsServer({
    socketPath,
    dispatch: (method, params) => {
      if (method === "math.add") {
        return { sum: Number(params["a"]) + Number(params["b"]) };
      }
      throw new ProtocolError("NOT_FOUND", `No handler for ${method}`);
    },
  });

  try {
    await server.start();

    // 1. In-process runCliFallback checks.
    let out = "";
    let err = "";
    const codeOk = await runCliFallback(
      ["--socket", socketPath, "math.add", '{"a":19,"b":23}'],
      { stdout: (s) => (out += s), stderr: (s) => (err += s) },
    );
    assert.equal(codeOk, 0);
    assert.equal(err, "");
    assert.deepEqual(JSON.parse(out), { sum: 42 });

    // RPC error -> exit 1
    out = "";
    err = "";
    const codeRpcErr = await runCliFallback(
      ["--socket", socketPath, "missing.method"],
      { stdout: (s) => (out += s), stderr: (s) => (err += s) },
    );
    assert.equal(codeRpcErr, 1);
    assert.equal(out, "");
    assert.equal(JSON.parse(err).code, "NOT_FOUND");

    // Invalid JSON params -> exit 2
    out = "";
    err = "";
    const codeUsage = await runCliFallback(
      ["--socket", socketPath, "math.add", "{bad"],
      { stdout: (s) => (out += s), stderr: (s) => (err += s) },
    );
    assert.equal(codeUsage, 2);

    // Dead socket -> exit 2
    out = "";
    err = "";
    const codeDead = await runCliFallback(
      ["--socket", path.join(dir, "absent.sock"), "system.health"],
      { stdout: (s) => (out += s), stderr: (s) => (err += s) },
    );
    assert.equal(codeDead, 2);

    // 2. Spawned subprocess invocation of cli_fallback.ts using LOOPD_SOCKET env var.
    const proc = spawn(
      process.execPath,
      ["--experimental-strip-types", CLI_FALLBACK_TS, "system.health"],
      {
        env: { ...process.env, LOOPD_SOCKET: socketPath },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let pOut = "";
    let pErr = "";
    proc.stdout.on("data", (d: Buffer) => (pOut += d.toString("utf8")));
    proc.stderr.on("data", (d: Buffer) => (pErr += d.toString("utf8")));
    const pCode = await new Promise<number | null>((resolve) => proc.once("exit", resolve));
    assert.equal(pCode, 0, `expected exit 0, stderr=${pErr}`);
    const healthJson = JSON.parse(pOut);
    assert.equal(healthJson.status, "ok");
    assert.equal(healthJson.protocol_version, PROTOCOL_VERSION);
  } finally {
    await server.close();
    cleanupTempDir(dir);
  }
});

test("uds_server: enforces default 4 MiB line limit live and handles concurrent double system.shutdown without deadlock", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "lim.sock");
  const pidPath = path.join(dir, "lim.pid");

  let flushCount = 0;
  let shutdownCount = 0;
  const server = new UdsServer({
    socketPath,
    pidPath,
    dispatch: (_method, params) => ({
      len: typeof params["blob"] === "string" ? params["blob"].length : 0,
    }),
    onFlush: async () => {
      flushCount += 1;
      await sleep(15);
    },
    onShutdown: () => {
      shutdownCount += 1;
    },
  });

  await server.start();
  try {
    const raw = await new Promise<net.Socket>((resolve, reject) => {
      const s = net.createConnection({ path: socketPath });
      s.once("connect", () => resolve(s));
      s.once("error", reject);
    });

    try {
      // 1. Line exceeding default 4 MiB limit is rejected cleanly with INVALID_ARGUMENT, id:null.
      const prefix = '{"id":"over","method":"blob.put","params":{"blob":"';
      const suffix = '"}}\n';
      const overBlob = "z".repeat(MAX_LINE_BYTES - prefix.length - suffix.length + 10);
      const overLine = `${prefix}${overBlob}${suffix}`;
      assert.ok(Buffer.byteLength(overLine, "utf8") - 1 > MAX_LINE_BYTES);

      // 2. Immediately follow with a valid request on the SAME socket.
      const validLine = encodeMessage({ id: "after-4m", method: "blob.put", params: { blob: "ok" } });

      const respsPromise = readResponses(raw, 2, 10000);
      raw.write(overLine);
      raw.write(validLine);
      const [r1, r2] = await respsPromise;

      assert.equal(r1!.id, null);
      assert.equal(r1!.ok, false);
      if (!r1!.ok) {
        assert.equal(r1!.error.code, "INVALID_ARGUMENT");
      }
      assert.equal(r2!.id, "after-4m");
      assert.equal(r2!.ok, true);
      if (r2!.ok) {
        assert.deepEqual(r2!.result, { len: 2 });
      }
    } finally {
      raw.destroy();
    }

    // 3. Concurrent double system.shutdown from two connected sockets completes without deadlock and flushes once.
    const c1 = await UdsClient.connect(socketPath);
    const c2 = await UdsClient.connect(socketPath);
    try {
      const [sd1, sd2] = await Promise.all([
        c1.call("system.shutdown"),
        c2.call("system.shutdown"),
      ]);
      assert.equal(sd1.ok, true);
      assert.equal(sd2.ok, true);
    } finally {
      c1.close();
      c2.close();
    }
    await server.waitUntilClosed();
    assert.equal(flushCount, 1);
    assert.equal(shutdownCount, 1);
    assert.equal(fs.existsSync(socketPath), false);
    assert.equal(fs.existsSync(pidPath), false);
  } finally {
    await server.close();
    cleanupTempDir(dir);
  }
});
