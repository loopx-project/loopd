import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  MAX_LINE_BYTES,
  NdjsonLineParser,
  ProtocolError,
  encodeMessage,
  isPlainObject,
  parseRpcResponse,
  type RpcId,
  type RpcResponse,
} from "./protocol.ts";

export interface UdsRpcCallOptions {
  socketPath?: string;
  method: string;
  params?: Record<string, unknown>;
  authToken?: string;
  id?: RpcId;
  timeoutMs?: number;
  maxLineBytes?: number;
}

export function defaultSocketPath(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env["LOOPD_SOCKET"];
  if (fromEnv && fromEnv.trim().length > 0) {
    return path.resolve(fromEnv.trim());
  }
  return path.join(os.homedir(), ".loopd", "loopd.sock");
}

export async function callUdsRpc(options: UdsRpcCallOptions): Promise<RpcResponse> {
  const socketPath = path.resolve(options.socketPath ?? defaultSocketPath());
  const timeoutMs = options.timeoutMs ?? 5000;
  const maxLineBytes = options.maxLineBytes ?? MAX_LINE_BYTES;
  const id: RpcId = options.id ?? `cli-${process.pid}-${Date.now()}`;
  const params = options.params ?? {};

  return await new Promise<RpcResponse>((resolve, reject) => {
    let settled = false;
    const parser = new NdjsonLineParser(maxLineBytes);
    const socket = net.createConnection({ path: socketPath });

    const finish = (fn: () => void): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.removeAllListeners();
      socket.destroy();
      fn();
    };

    const timer = setTimeout(() => {
      finish(() =>
        reject(
          new ProtocolError(
            "TIMEOUT",
            `RPC '${options.method}' timed out after ${timeoutMs}ms on ${socketPath}`,
          ),
        ),
      );
    }, timeoutMs);
    timer.unref();

    const handleItems = (items: ReturnType<NdjsonLineParser["push"]>): void => {
      for (const item of items) {
        if (item.kind === "oversized") {
          finish(() =>
            reject(
              new ProtocolError(
                "INTERNAL_ERROR",
                `Daemon response exceeded max line size (${maxLineBytes} bytes)`,
              ),
            ),
          );
          return;
        }
        try {
          const resp = parseRpcResponse(item.line);
          finish(() => resolve(resp));
          return;
        } catch (err) {
          finish(() => reject(err));
          return;
        }
      }
    };

    socket.once("connect", () => {
      const envMsg = options.authToken !== undefined
        ? { id, method: options.method, auth_token: options.authToken, params }
        : { id, method: options.method, params };
      socket.write(encodeMessage(envMsg));
    });

    socket.on("data", (chunk: Buffer) => {
      handleItems(parser.push(chunk));
    });

    socket.on("end", () => {
      handleItems(parser.flush());
      if (!settled) {
        finish(() =>
          reject(
            new ProtocolError(
              "UNAVAILABLE",
              `Socket closed before receiving response for '${options.method}'`,
            ),
          ),
        );
      }
    });

    socket.once("error", (err: NodeJS.ErrnoException) => {
      finish(() => reject(err));
    });
  });
}

interface PendingCall {
  resolve: (resp: RpcResponse) => void;
  reject: (err: unknown) => void;
  timer: NodeJS.Timeout;
}

/**
 * Persistent pipelined UDS client supporting concurrent in-flight requests on one socket.
 */
export class UdsClient {
  readonly socketPath: string;
  private readonly socket: net.Socket;
  private readonly parser: NdjsonLineParser;
  private readonly pending = new Map<string, PendingCall>();
  private readonly defaultAuthToken: string | undefined;
  private nextSeq = 1;
  private closed = false;

  private constructor(socketPath: string, socket: net.Socket, maxLineBytes: number, authToken?: string) {
    this.socketPath = socketPath;
    this.socket = socket;
    this.parser = new NdjsonLineParser(maxLineBytes);
    this.defaultAuthToken = authToken;

    const handleItems = (items: ReturnType<NdjsonLineParser["push"]>): void => {
      for (const item of items) {
        if (item.kind === "oversized") {
          this.failAll(
            new ProtocolError("INTERNAL_ERROR", "Daemon response exceeded maximum line size"),
          );
          this.close();
          return;
        }
        let resp: RpcResponse;
        try {
          resp = parseRpcResponse(item.line);
        } catch (err) {
          this.failAll(err);
          this.close();
          return;
        }
        const key = String(resp.id);
        const entry = this.pending.get(key);
        if (entry) {
          this.pending.delete(key);
          clearTimeout(entry.timer);
          entry.resolve(resp);
        }
      }
    };

    socket.on("data", (chunk: Buffer) => handleItems(this.parser.push(chunk)));
    socket.on("end", () => handleItems(this.parser.flush()));
    socket.on("error", (err) => {
      this.failAll(err);
    });
    socket.on("close", () => {
      this.closed = true;
      this.failAll(new ProtocolError("UNAVAILABLE", "UDS connection closed"));
    });
  }

  static async connect(
    socketPath: string = defaultSocketPath(),
    timeoutMs: number = 5000,
    maxLineBytes: number = MAX_LINE_BYTES,
    authToken?: string,
  ): Promise<UdsClient> {
    const resolved = path.resolve(socketPath);
    const socket = await new Promise<net.Socket>((resolve, reject) => {
      let settled = false;
      const conn = net.createConnection({ path: resolved });
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        conn.destroy();
        reject(new ProtocolError("TIMEOUT", `Timed out connecting to ${resolved}`));
      }, timeoutMs);
      timer.unref();

      conn.once("connect", () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(conn);
      });
      conn.once("error", (err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        conn.destroy();
        reject(err);
      });
    });

    return new UdsClient(resolved, socket, maxLineBytes, authToken);
  }

  call(
    method: string,
    params: Record<string, unknown> = {},
    timeoutMs: number = 5000,
    authToken?: string,
  ): Promise<RpcResponse> {
    if (this.closed || this.socket.destroyed) {
      return Promise.reject(new ProtocolError("UNAVAILABLE", "UDS client is closed"));
    }

    const id = `r${this.nextSeq}`;
    this.nextSeq += 1;
    const effectiveToken = authToken !== undefined ? authToken : this.defaultAuthToken;

    return new Promise<RpcResponse>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new ProtocolError("TIMEOUT", `RPC '${method}' timed out after ${timeoutMs}ms`));
      }, timeoutMs);
      timer.unref();

      this.pending.set(id, { resolve, reject, timer });
      try {
        const msg = effectiveToken !== undefined
          ? { id, method, auth_token: effectiveToken, params }
          : { id, method, params };
        this.socket.write(encodeMessage(msg));
      } catch (err) {
        this.pending.delete(id);
        clearTimeout(timer);
        reject(err);
      }
    });
  }

  close(): void {
    this.closed = true;
    this.failAll(new ProtocolError("UNAVAILABLE", "UDS client closed"));
    if (!this.socket.destroyed) {
      this.socket.end();
      this.socket.destroy();
    }
  }

  private failAll(err: unknown): void {
    for (const [key, entry] of this.pending.entries()) {
      this.pending.delete(key);
      clearTimeout(entry.timer);
      entry.reject(err);
    }
  }
}

function usageText(): string {
  return [
    "Usage: cli_fallback [--socket <path>] [--timeout <ms>] [--raw] <method> [json-params]",
    "",
    "Environment:",
    "  LOOPD_SOCKET   Default Unix domain socket path (fallback: $HOME/.loopd/loopd.sock)",
  ].join("\n");
}

export async function runCliFallback(
  argv: string[] = process.argv.slice(2),
  io: {
    stdout?: (s: string) => void;
    stderr?: (s: string) => void;
    env?: NodeJS.ProcessEnv;
  } = {},
): Promise<number> {
  const stdout = io.stdout ?? ((s: string) => process.stdout.write(s));
  const stderr = io.stderr ?? ((s: string) => process.stderr.write(s));
  const env = io.env ?? process.env;

  let socketPath = defaultSocketPath(env);
  let timeoutMs = 5000;
  let rawOutput = false;
  let authToken: string | undefined = env["LOOPD_AUTH_TOKEN"] || undefined;
  const positional: string[] = [];

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]!;
    if (arg === "-h" || arg === "--help") {
      stdout(`${usageText()}\n`);
      return 0;
    }
    if (arg === "--raw") {
      rawOutput = true;
      continue;
    }
    if (arg === "--auth-token") {
      const next = argv[i + 1];
      if (!next) {
        stderr("error: --auth-token requires a value\n");
        return 2;
      }
      authToken = next;
      i += 1;
      continue;
    }
    if (arg.startsWith("--auth-token=")) {
      const val = arg.slice("--auth-token=".length);
      if (!val) {
        stderr("error: --auth-token requires a value\n");
        return 2;
      }
      authToken = val;
      continue;
    }
    if (arg === "--socket") {
      const next = argv[i + 1];
      if (!next) {
        stderr("error: --socket requires a value\n");
        return 2;
      }
      socketPath = path.resolve(next);
      i += 1;
      continue;
    }
    if (arg.startsWith("--socket=")) {
      const val = arg.slice("--socket=".length);
      if (!val) {
        stderr("error: --socket requires a value\n");
        return 2;
      }
      socketPath = path.resolve(val);
      continue;
    }
    if (arg === "--timeout") {
      const next = argv[i + 1];
      const parsed = Number(next);
      if (!next || !Number.isFinite(parsed) || parsed <= 0) {
        stderr("error: --timeout must be a positive number of milliseconds\n");
        return 2;
      }
      timeoutMs = parsed;
      i += 1;
      continue;
    }
    if (arg.startsWith("--timeout=")) {
      const parsed = Number(arg.slice("--timeout=".length));
      if (!Number.isFinite(parsed) || parsed <= 0) {
        stderr("error: --timeout must be a positive number of milliseconds\n");
        return 2;
      }
      timeoutMs = parsed;
      continue;
    }
    if (arg.startsWith("-")) {
      stderr(`error: unknown flag '${arg}'\n`);
      return 2;
    }
    positional.push(arg);
  }

  if (positional.length < 1 || positional.length > 2) {
    stderr(`${usageText()}\n`);
    return 2;
  }

  const method = positional[0]!;
  let params: Record<string, unknown> = {};
  if (positional.length === 2) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(positional[1]!);
    } catch (err) {
      stderr(
        `error: invalid JSON params: ${err instanceof Error ? err.message : String(err)}\n`,
      );
      return 2;
    }
    if (!isPlainObject(parsed)) {
      stderr("error: JSON params must be an object\n");
      return 2;
    }
    params = parsed;
  }

  try {
    const response = await callUdsRpc({
      socketPath,
      method,
      params,
      ...(authToken !== undefined ? { authToken } : {}),
      timeoutMs,
    });
    if (rawOutput) {
      stdout(`${JSON.stringify(response)}\n`);
      return response.ok ? 0 : 1;
    }
    if (response.ok) {
      stdout(`${JSON.stringify(response.result)}\n`);
      return 0;
    }
    stderr(`${JSON.stringify(response.error)}\n`);
    return 1;
  } catch (err) {
    stderr(
      `${JSON.stringify({
        code: err instanceof ProtocolError ? err.code : "UNAVAILABLE",
        message: err instanceof Error ? err.message : String(err),
      })}\n`,
    );
    return 2;
  }
}

function isMainModule(): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try {
    const current = fileURLToPath(import.meta.url);
    return fs.realpathSync(entry) === fs.realpathSync(current);
  } catch {
    return path.resolve(entry) === path.resolve(fileURLToPath(import.meta.url));
  }
}

if (isMainModule()) {
  void runCliFallback().then((code) => {
    process.exitCode = code;
  });
}
