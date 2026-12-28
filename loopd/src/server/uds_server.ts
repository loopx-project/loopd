import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { performance } from "node:perf_hooks";

import { SCHEMA_VERSION } from "../storage/schema.ts";
import {
  MAX_LINE_BYTES,
  NdjsonLineParser,
  PROTOCOL_VERSION,
  encodeMessage,
  makeErrorResponse,
  makeSuccessResponse,
  normalizeRpcError,
  parseRpcRequest,
  type RpcRequest,
  type RpcResponse,
} from "./protocol.ts";

export type RpcDispatcher = (
  method: string,
  params: Record<string, unknown>,
  authToken?: string,
) => Promise<unknown> | unknown;

export type SystemRpcAuthorizer = (
  method: "system.stats" | "system.shutdown",
  authToken?: string,
) => void;

export interface LatencySnapshot {
  count: number;
  min: number;
  max: number;
  mean: number;
  p50: number;
  p95: number;
  p99: number;
}

export interface UdsServerOptions {
  socketPath: string;
  dbPath?: string;
  pidPath?: string;
  schemaVersion?: number;
  sweepIntervalMs?: number;
  authMode?: "trusted_local" | "enforce";
  synchronous?: string;
  dispatch: RpcDispatcher;
  authorizeSystemRpc?: SystemRpcAuthorizer;
  getStorageStats?: () => Record<string, unknown>;
  onShuttingDown?: () => void;
  onFlush?: () => Promise<void> | void;
  onShutdown?: () => Promise<void> | void;
  maxLineBytes?: number;
  maxInFlightPerConnection?: number;
  shutdownDrainTimeoutMs?: number;
  probeTimeoutMs?: number;
  histogramCapacity?: number;
}

function roundMs(value: number): number {
  return Math.round(value * 1000) / 1000;
}

export class LatencyHistogram {
  private readonly samples: Float64Array;
  private writeIndex = 0;
  private filled = 0;

  constructor(capacity: number = 8192) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new RangeError("histogram capacity must be a positive integer");
    }
    this.samples = new Float64Array(capacity);
  }

  record(durationMs: number): void {
    const safe = Number.isFinite(durationMs) && durationMs >= 0 ? durationMs : 0;
    this.samples[this.writeIndex] = safe;
    this.writeIndex = (this.writeIndex + 1) % this.samples.length;
    if (this.filled < this.samples.length) {
      this.filled += 1;
    }
  }

  snapshot(): LatencySnapshot {
    if (this.filled === 0) {
      return {
        count: 0,
        min: 0,
        max: 0,
        mean: 0,
        p50: 0,
        p95: 0,
        p99: 0,
      };
    }

    const sorted = new Float64Array(this.filled);
    let sum = 0;
    for (let i = 0; i < this.filled; i += 1) {
      const v = this.samples[i]!;
      sorted[i] = v;
      sum += v;
    }
    sorted.sort();

    const percentile = (q: number): number => {
      const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(q * sorted.length) - 1));
      return sorted[idx]!;
    };

    return {
      count: this.filled,
      min: roundMs(sorted[0]!),
      max: roundMs(sorted[sorted.length - 1]!),
      mean: roundMs(sum / this.filled),
      p50: roundMs(percentile(0.5)),
      p95: roundMs(percentile(0.95)),
      p99: roundMs(percentile(0.99)),
    };
  }
}

export type SocketProbeState = "absent" | "live" | "stale";

function makeErrnoError(code: string, message: string): NodeJS.ErrnoException {
  const err = new Error(message) as NodeJS.ErrnoException;
  err.code = code;
  return err;
}

/**
 * Safely probes an existing Unix domain socket path without ever unlinking a live daemon.
 * - "absent": socketPath does not exist.
 * - "live": an active listener accepted the probe connection.
 * - "stale": socketPath exists as a socket, and connect failed with ECONNREFUSED/ENOENT.
 * Throws if socketPath is not a socket or cannot be safely probed.
 */
export async function probeSocketState(
  socketPath: string,
  timeoutMs: number = 500,
): Promise<SocketProbeState> {
  let stat: fs.Stats;
  try {
    stat = fs.lstatSync(socketPath);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    if (code === "ENOENT") {
      return "absent";
    }
    throw err;
  }

  if (!stat.isSocket()) {
    throw makeErrnoError(
      "EINVAL",
      `Refusing to bind over non-socket path: ${socketPath}`,
    );
  }

  return await new Promise<SocketProbeState>((resolve, reject) => {
    let settled = false;
    const probe = net.createConnection({ path: socketPath });

    const finish = (fn: () => void): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      probe.removeAllListeners();
      probe.destroy();
      fn();
    };

    const timer = setTimeout(() => {
      finish(() =>
        reject(
          makeErrnoError(
            "EADDRINUSE",
            `Timed out probing existing socket ${socketPath}; refusing to steal socket`,
          ),
        ),
      );
    }, timeoutMs);
    timer.unref();

    probe.once("connect", () => {
      finish(() => resolve("live"));
    });

    probe.once("error", (err: NodeJS.ErrnoException) => {
      if (err.code === "ECONNREFUSED" || err.code === "ENOENT") {
        finish(() => resolve("stale"));
        return;
      }
      finish(() => reject(err));
    });
  });
}

function writeFileAtomically(filePath: string, content: string, mode: number): void {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, content, { mode });
  try {
    fs.renameSync(tmpPath, filePath);
  } catch (err) {
    try {
      fs.unlinkSync(tmpPath);
    } catch {
      // Best-effort cleanup of temp file.
    }
    throw err;
  }
}

export class UdsServer {
  readonly socketPath: string;
  readonly dbPath: string;
  readonly pidPath: string | undefined;

  private readonly dispatch: RpcDispatcher;
  private readonly authorizeSystemRpc: SystemRpcAuthorizer | undefined;
  private readonly getStorageStats: (() => Record<string, unknown>) | undefined;
  private readonly onShuttingDown: (() => void) | undefined;
  private readonly onFlush: (() => Promise<void> | void) | undefined;
  private readonly onShutdown: (() => Promise<void> | void) | undefined;
  private readonly schemaVersion: number;
  private readonly sweepIntervalMs: number;
  private readonly authMode: "trusted_local" | "enforce";
  private readonly synchronous: string;
  private readonly maxLineBytes: number;
  private readonly maxInFlightPerConnection: number;
  private readonly shutdownDrainTimeoutMs: number;
  private readonly probeTimeoutMs: number;

  private readonly histogram: LatencyHistogram;
  private readonly connections = new Set<net.Socket>();
  private readonly connectionFlushes = new Map<net.Socket, () => Promise<void>>();
  private readonly drainWaiters = new Set<() => void>();

  private server: net.Server | null = null;
  private startedPerfMs = 0;
  private ownsSocket = false;
  private ownsPidFile = false;
  private shuttingDown = false;
  private shuttingDownNotified = false;
  private closed = false;
  private serverClosePromise: Promise<void> | null = null;
  private flushPromise: Promise<void> | null = null;
  private teardownPromise: Promise<void> | null = null;
  private closePromise: Promise<void> | null = null;
  private closedResolve: (() => void) | null = null;
  private readonly closedPromise: Promise<void>;

  private totalRequests = 0;
  private totalErrors = 0;
  private inFlight = 0;
  private regularInFlight = 0;
  private pendingShutdownResponses = 0;

  constructor(options: UdsServerOptions) {
    this.socketPath = path.resolve(options.socketPath);
    this.dbPath = options.dbPath ?? "";
    this.pidPath = options.pidPath ? path.resolve(options.pidPath) : undefined;
    this.dispatch = options.dispatch;
    this.authorizeSystemRpc = options.authorizeSystemRpc;
    this.getStorageStats = options.getStorageStats;
    this.onShuttingDown = options.onShuttingDown;
    this.onFlush = options.onFlush;
    this.onShutdown = options.onShutdown;
    this.schemaVersion = options.schemaVersion ?? SCHEMA_VERSION;
    this.sweepIntervalMs = options.sweepIntervalMs ?? 0;
    this.authMode = options.authMode ?? "trusted_local";
    this.synchronous = options.synchronous ?? "NORMAL";
    this.maxLineBytes = options.maxLineBytes ?? MAX_LINE_BYTES;
    this.maxInFlightPerConnection = options.maxInFlightPerConnection ?? 1024;
    this.shutdownDrainTimeoutMs = options.shutdownDrainTimeoutMs ?? 5000;
    this.probeTimeoutMs = options.probeTimeoutMs ?? 500;
    this.histogram = new LatencyHistogram(options.histogramCapacity ?? 8192);
    this.closedPromise = new Promise<void>((resolve) => {
      this.closedResolve = resolve;
    });
  }

  async start(): Promise<void> {
    if (this.server !== null) {
      throw new Error("UdsServer is already started");
    }

    fs.mkdirSync(path.dirname(this.socketPath), { recursive: true, mode: 0o700 });

    const state = await probeSocketState(this.socketPath, this.probeTimeoutMs);
    if (state === "live") {
      throw makeErrnoError(
        "EADDRINUSE",
        `Live loopd daemon is already listening on ${this.socketPath}`,
      );
    }
    if (state === "stale") {
      try {
        fs.unlinkSync(this.socketPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
          throw err;
        }
      }
    }

    const server = net.createServer({ allowHalfOpen: true }, (socket) => {
      this.handleConnection(socket);
    });

    await new Promise<void>((resolve, reject) => {
      const onError = (err: NodeJS.ErrnoException): void => {
        server.off("listening", onListening);
        reject(err);
      };
      const onListening = (): void => {
        server.off("error", onError);
        resolve();
      };
      server.once("error", onError);
      server.once("listening", onListening);
      server.listen(this.socketPath);
    });

    this.server = server;
    this.ownsSocket = true;
    this.startedPerfMs = performance.now();

    server.on("error", () => {
      // Keep runtime errors contained after startup bind succeeds.
    });

    try {
      fs.chmodSync(this.socketPath, 0o600);
      if (this.pidPath) {
        writeFileAtomically(this.pidPath, `${process.pid}\n`, 0o600);
        this.ownsPidFile = true;
      }
    } catch (err) {
      await this.close();
      throw err;
    }
  }

  installSignalHandlers(onExit?: (code: number) => void): () => void {
    let triggered = false;
    const handler = (): void => {
      if (triggered) return;
      triggered = true;
      void this.close().then(
        () => {
          onExit?.(0);
        },
        () => {
          onExit?.(1);
        },
      );
    };

    process.on("SIGTERM", handler);
    process.on("SIGINT", handler);
    return () => {
      process.off("SIGTERM", handler);
      process.off("SIGINT", handler);
    };
  }

  waitUntilClosed(): Promise<void> {
    return this.closedPromise;
  }

  uptimeMs(): number {
    if (this.startedPerfMs === 0) return 0;
    return Math.max(0, Math.round(performance.now() - this.startedPerfMs));
  }

  health(): Record<string, unknown> {
    return {
      status: "ok",
      pid: process.pid,
      uptime_ms: this.uptimeMs(),
      socket: this.socketPath,
      db: this.dbPath,
      protocol_version: PROTOCOL_VERSION,
      schema_version: this.schemaVersion,
      sweep_interval_ms: this.sweepIntervalMs,
      auth_mode: this.authMode,
      synchronous: this.synchronous,
    };
  }

  stats(): Record<string, unknown> {
    const storageStats = this.getStorageStats ? this.getStorageStats() : {};
    return {
      ...storageStats,
      pid: process.pid,
      uptime_ms: this.uptimeMs(),
      protocol_version: PROTOCOL_VERSION,
      socket: this.socketPath,
      db: this.dbPath,
      total_requests: this.totalRequests,
      total_errors: this.totalErrors,
      in_flight: this.inFlight,
      active_connections: this.connections.size,
      latency_ms: this.histogram.snapshot(),
      storage: storageStats,
    };
  }

  close(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise;
    }
    this.shuttingDown = true;
    this.notifyShuttingDown();
    this.closePromise = (async () => {
      const serverClosed = this.ensureServerClosing();
      await this.waitForRegularInFlightZero(this.shutdownDrainTimeoutMs);
      await this.ensureFlushed();
      await this.ensureTeardown(serverClosed);
    })();
    return this.closePromise;
  }

  private notifyShuttingDown(): void {
    if (this.shuttingDownNotified) return;
    this.shuttingDownNotified = true;
    try {
      this.onShuttingDown?.();
    } catch {
      // Best-effort abort of parked watchers/long-polls before draining.
    }
  }

  private ensureServerClosing(): Promise<void> {
    if (this.serverClosePromise) {
      return this.serverClosePromise;
    }
    const srv = this.server;
    this.serverClosePromise =
      srv !== null
        ? new Promise<void>((resolve) => {
            try {
              srv.close(() => resolve());
            } catch {
              resolve();
            }
          })
        : Promise.resolve();
    return this.serverClosePromise;
  }

  private ensureFlushed(): Promise<void> {
    if (this.flushPromise) {
      return this.flushPromise;
    }
    this.flushPromise = (async () => {
      try {
        await this.onFlush?.();
      } catch {
        // Proceed with shutdown even if flush reported an error.
      }
    })();
    return this.flushPromise;
  }

  private async awaitBounded(work: Promise<unknown>, timeoutMs: number): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      await Promise.race([
        work,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, timeoutMs);
          timer.unref();
        }),
      ]);
    } finally {
      if (timer !== null) clearTimeout(timer);
    }
  }

  private ensureTeardown(serverClosed: Promise<void>): Promise<void> {
    if (this.teardownPromise) {
      return this.teardownPromise;
    }
    this.teardownPromise = (async () => {
      if (this.connectionFlushes.size > 0) {
        await this.awaitBounded(Promise.all([...this.connectionFlushes.values()].map((fn) => fn())), this.shutdownDrainTimeoutMs);
      }

      for (const socket of this.connections) {
        try {
          socket.end();
        } catch {
          // Ignore individual socket teardown errors.
        }
      }

      if (this.connections.size > 0) {
        await new Promise<void>((resolve) => {
          let settled = false;
          const finish = (): void => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            resolve();
          };
          const checkEmpty = (): void => {
            if (this.connections.size === 0) {
              finish();
            }
          };
          for (const socket of this.connections) {
            socket.once("close", checkEmpty);
          }
          const timer = setTimeout(finish, 100);
          timer.unref();
          checkEmpty();
        });
      }

      for (const socket of this.connections) {
        try {
          socket.destroy();
        } catch {
          // Ignore individual socket teardown errors.
        }
      }
      this.connections.clear();

      await serverClosed;
      this.server = null;

      try {
        await this.onShutdown?.();
      } finally {
        this.cleanupFiles();
        this.closed = true;
        this.closedResolve?.();
      }
    })();
    return this.teardownPromise;
  }

  private cleanupFiles(): void {
    if (this.ownsSocket) {
      this.ownsSocket = false;
      try {
        fs.unlinkSync(this.socketPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
          // Best-effort socket cleanup.
        }
      }
    }

    if (this.ownsPidFile && this.pidPath) {
      this.ownsPidFile = false;
      try {
        const raw = fs.readFileSync(this.pidPath, "utf8").trim();
        if (raw === String(process.pid)) {
          fs.unlinkSync(this.pidPath);
        }
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
          // Best-effort PID file cleanup.
        }
      }
    }
  }

  private handleConnection(socket: net.Socket): void {
    if (this.shuttingDown) {
      socket.destroy();
      return;
    }

    this.connections.add(socket);
    const parser = new NdjsonLineParser(this.maxLineBytes);
    let connInFlight = 0;
    let paused = false;
    let clientEnded = false;
    let waitingDrain = false;
    const pendingWrites: Array<{ frame: string; done?: () => void }> = [];
    const flushWaiters = new Set<() => void>();

    const resumeThreshold = Math.max(1, Math.floor(this.maxInFlightPerConnection / 2));

    const pauseIntake = (): void => {
      if (!paused && !socket.destroyed) {
        paused = true;
        socket.pause();
      }
    };

    const notifyFlushed = (): void => {
      if (!waitingDrain && pendingWrites.length === 0) {
        for (const w of flushWaiters) w();
        flushWaiters.clear();
      }
    };

    const maybeResumeIntake = (): void => {
      if (paused && !waitingDrain && pendingWrites.length === 0 && connInFlight <= resumeThreshold && !socket.destroyed) {
        paused = false;
        socket.resume();
      }
    };

    const maybeFinishHalfOpen = (): void => {
      if (clientEnded && connInFlight === 0 && !waitingDrain && pendingWrites.length === 0 && !socket.destroyed && socket.writable && !socket.writableEnded) {
        socket.end();
      }
    };

    const writeTracked = (response: RpcResponse, onFlushed?: () => void): void => {
      if (socket.destroyed || !socket.writable || socket.writableEnded) {
        onFlushed?.();
        return;
      }
      const frame = encodeMessage(response);
      if (waitingDrain || pendingWrites.length > 0) {
        pendingWrites.push(onFlushed ? { frame, done: onFlushed } : { frame });
        pauseIntake();
        return;
      }
      try {
        const ok = onFlushed ? socket.write(frame, () => onFlushed()) : socket.write(frame);
        if (!ok) {
          waitingDrain = true;
          pauseIntake();
        }
      } catch {
        onFlushed?.();
      }
    };

    const writeAndFlush = (response: RpcResponse): Promise<void> =>
      new Promise<void>((resolve) => writeTracked(response, resolve));

    this.connectionFlushes.set(socket, () =>
      (!waitingDrain && pendingWrites.length === 0) || socket.destroyed || !socket.writable || socket.writableEnded
        ? Promise.resolve()
        : new Promise<void>((resolve) => { flushWaiters.add(resolve); }),
    );

    socket.on("drain", () => {
      waitingDrain = false;
      while (pendingWrites.length > 0 && !socket.destroyed && socket.writable && !socket.writableEnded) {
        const next = pendingWrites.shift()!;
        try {
          const ok = next.done ? socket.write(next.frame, () => next.done!()) : socket.write(next.frame);
          if (!ok) {
            waitingDrain = true;
            break;
          }
        } catch {
          next.done?.();
          for (const rem of pendingWrites.splice(0)) rem.done?.();
          break;
        }
      }
      notifyFlushed();
      maybeResumeIntake();
      maybeFinishHalfOpen();
    });

    const onRequestDone = (): void => {
      connInFlight = Math.max(0, connInFlight - 1);
      maybeResumeIntake();
      maybeFinishHalfOpen();
    };

    const processItems = (items: ReturnType<NdjsonLineParser["push"]>): void => {
      for (const item of items) {
        if (item.kind === "oversized") {
          this.totalErrors += 1;
          writeTracked(
            makeErrorResponse(
              null,
              "INVALID_ARGUMENT",
              `Request line exceeds maximum size of ${this.maxLineBytes} bytes`,
              { max_bytes: this.maxLineBytes, received_bytes: item.bytes },
            ),
          );
          continue;
        }

        const parsed = parseRpcRequest(item.line);
        if (!parsed.ok) {
          this.totalErrors += 1;
          writeTracked(parsed.response);
          continue;
        }

        connInFlight += 1;
        if (connInFlight >= this.maxInFlightPerConnection) pauseIntake();

        void this.executeRequest(socket, parsed.request, writeTracked, writeAndFlush).finally(onRequestDone);
      }
    };

    socket.on("data", (chunk: Buffer) => {
      processItems(parser.push(chunk));
    });

    socket.on("end", () => {
      clientEnded = true;
      // Sec 5.8: Never execute an unterminated trailing fragment; discard buffered incomplete bytes.
      parser.flush();
      maybeFinishHalfOpen();
    });

    socket.on("error", () => {
      // Client disconnects (EPIPE / ECONNRESET) must never crash the daemon.
    });

    socket.on("close", () => {
      for (const rem of pendingWrites.splice(0)) rem.done?.();
      for (const w of flushWaiters) w();
      flushWaiters.clear();
      this.connectionFlushes.delete(socket);
      this.connections.delete(socket);
    });
  }

  private async executeRequest(
    socket: net.Socket,
    req: RpcRequest,
    writeFn: (resp: RpcResponse) => void = (resp) => this.writeResponse(socket, resp),
    writeFlushFn?: (resp: RpcResponse) => Promise<void>,
  ): Promise<void> {
    const startMs = performance.now();
    const isShutdown = req.method === "system.shutdown";
    this.totalRequests += 1;
    this.inFlight += 1;
    if (!isShutdown) {
      this.regularInFlight += 1;
    }

    try {
      if (isShutdown) {
        this.authorizeSystemRpc?.("system.shutdown", req.auth_token);
        await this.handleShutdownRpc(socket, req, startMs, writeFlushFn);
        return;
      }

      if (this.shuttingDown) {
        this.totalErrors += 1;
        this.histogram.record(performance.now() - startMs);
        writeFn(makeErrorResponse(req.id, "UNAVAILABLE", "Daemon is shutting down"));
        return;
      }

      let result: unknown;
      if (req.method === "system.health") {
        result = this.health();
      } else if (req.method === "system.stats") {
        this.authorizeSystemRpc?.("system.stats", req.auth_token);
        result = this.stats();
      } else {
        result = await this.dispatch(req.method, req.params, req.auth_token);
      }

      this.histogram.record(performance.now() - startMs);
      writeFn(makeSuccessResponse(req.id, result));
    } catch (err) {
      this.totalErrors += 1;
      const normalized = normalizeRpcError(err);
      this.histogram.record(performance.now() - startMs);
      writeFn(makeErrorResponse(req.id, normalized.code, normalized.message, normalized.details));
    } finally {
      if (!isShutdown) {
        this.regularInFlight = Math.max(0, this.regularInFlight - 1);
      }
      this.inFlight = Math.max(0, this.inFlight - 1);
      this.notifyDrainWaiters();
    }
  }

  private async handleShutdownRpc(
    socket: net.Socket,
    req: RpcRequest,
    startMs: number,
    writeFlushFn?: (resp: RpcResponse) => Promise<void>,
  ): Promise<void> {
    this.shuttingDown = true;
    this.notifyShuttingDown();
    this.pendingShutdownResponses += 1;
    const serverClosed = this.ensureServerClosing();

    try {
      // Wait for all non-shutdown in-flight RPCs to complete before flushing writes.
      await this.waitForRegularInFlightZero(this.shutdownDrainTimeoutMs);
      await this.ensureFlushed();

      this.histogram.record(performance.now() - startMs);

      const resp = makeSuccessResponse(req.id, { status: "shutting_down", pid: process.pid });
      if (writeFlushFn) await this.awaitBounded(writeFlushFn(resp), this.shutdownDrainTimeoutMs);
      else this.writeResponse(socket, resp);
    } finally {
      this.pendingShutdownResponses = Math.max(0, this.pendingShutdownResponses - 1);
      if (this.pendingShutdownResponses === 0) {
        const teardown = this.ensureTeardown(serverClosed);
        if (!this.closePromise) {
          this.closePromise = teardown;
        }
      }
    }
  }

  private writeResponse(socket: net.Socket, response: RpcResponse): void {
    if (socket.destroyed || !socket.writable) {
      return;
    }
    try {
      socket.write(encodeMessage(response));
    } catch {
      // Ignore write errors on closing sockets.
    }
  }

  private waitForRegularInFlightZero(timeoutMs: number): Promise<void> {
    if (this.regularInFlight <= 0) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      let done = false;
      const check = (): void => {
        if (done) return;
        if (this.regularInFlight <= 0) {
          done = true;
          clearTimeout(timer);
          this.drainWaiters.delete(check);
          resolve();
        }
      };
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        this.drainWaiters.delete(check);
        resolve();
      }, timeoutMs);
      timer.unref();
      this.drainWaiters.add(check);
    });
  }

  private notifyDrainWaiters(): void {
    for (const waiter of this.drainWaiters) {
      waiter();
    }
  }

  isClosed(): boolean {
    return this.closed;
  }
}
