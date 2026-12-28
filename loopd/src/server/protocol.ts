export const PROTOCOL_VERSION = "v1" as const;

export const MAX_LINE_BYTES = 4 * 1024 * 1024; // 4 MiB

export const PROTOCOL_ERROR_CODES: ReadonlySet<string> = new Set([
  "INVALID_ARGUMENT",
  "NOT_FOUND",
  "CONFLICT",
  "LEASE_EXPIRED",
  "CYCLE_DETECTED",
  "BUDGET_EXCEEDED",
  "GATE_FAILED",
  "METHOD_NOT_FOUND",
  "PRECONDITION_FAILED",
  "UNAUTHENTICATED",
  "PERMISSION_DENIED",
  "UNAUTHORIZED",
  "UNAVAILABLE",
  "TIMEOUT",
  "INTERNAL_ERROR",
]);

export type RpcId = string | number | null;

export interface RpcRequest {
  id: RpcId;
  method: string;
  params: Record<string, unknown>;
  auth_token?: string;
}

export interface RpcErrorObject {
  code: string;
  message: string;
  details: Record<string, unknown>;
}

export interface RpcSuccessResponse {
  id: RpcId;
  ok: true;
  result: unknown;
}

export interface RpcErrorResponse {
  id: RpcId;
  ok: false;
  error: RpcErrorObject;
}

export type RpcResponse = RpcSuccessResponse | RpcErrorResponse;

export type ParsedRequestLine =
  | { ok: true; request: RpcRequest }
  | { ok: false; response: RpcErrorResponse };

export type FrameItem =
  | { kind: "line"; line: string }
  | { kind: "oversized"; bytes: number };

export class ProtocolError extends Error {
  readonly code: string;
  readonly details: Record<string, unknown>;

  constructor(code: string, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = "ProtocolError";
    this.code = code;
    this.details = details;
  }
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

export function makeSuccessResponse(id: RpcId, result: unknown): RpcSuccessResponse {
  return { id, ok: true, result };
}

export function makeErrorResponse(
  id: RpcId,
  code: string,
  message: string,
  details: Record<string, unknown> = {},
): RpcErrorResponse {
  return {
    id,
    ok: false,
    error: {
      code,
      message,
      details,
    },
  };
}

export function normalizeRpcError(err: unknown): RpcErrorObject {
  if (err instanceof ProtocolError) {
    return {
      code: err.code,
      message: err.message,
      details: err.details,
    };
  }

  if (typeof err === "object" && err !== null) {
    const rec = err as Record<string, unknown>;
    const rawCode = typeof rec["code"] === "string" ? rec["code"] : undefined;
    const rawName = typeof rec["name"] === "string" ? rec["name"] : undefined;
    const rawMessage =
      err instanceof Error
        ? err.message
        : typeof rec["message"] === "string"
          ? rec["message"]
          : "Unexpected RPC error";
    const rawDetails = isPlainObject(rec["details"]) ? rec["details"] : {};

    if (
      rawCode &&
      (PROTOCOL_ERROR_CODES.has(rawCode) ||
        rawName === "LoopdError" ||
        rawName === "ProtocolError")
    ) {
      return {
        code: rawCode,
        message: rawMessage,
        details: rawDetails,
      };
    }

    if (rawCode) {
      return {
        code: "INTERNAL_ERROR",
        message: rawMessage,
        details: { ...rawDetails, cause_code: rawCode },
      };
    }

    return {
      code: "INTERNAL_ERROR",
      message: rawMessage,
      details: rawDetails,
    };
  }

  return {
    code: "INTERNAL_ERROR",
    message: typeof err === "string" ? err : "Unexpected RPC error",
    details: {},
  };
}

export function encodeMessage(msg: RpcRequest | RpcResponse): string {
  return `${JSON.stringify(msg)}\n`;
}

export function parseRpcRequest(rawLine: string): ParsedRequestLine {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawLine);
  } catch (err) {
    return {
      ok: false,
      response: makeErrorResponse(
        null,
        "INVALID_ARGUMENT",
        `Malformed JSON request: ${err instanceof Error ? err.message : String(err)}`,
      ),
    };
  }

  if (!isPlainObject(parsed)) {
    return {
      ok: false,
      response: makeErrorResponse(
        null,
        "INVALID_ARGUMENT",
        "Request payload must be a JSON object",
      ),
    };
  }

  const rawId = parsed["id"];
  let id: RpcId = null;
  if (rawId === undefined || rawId === null) {
    id = null;
  } else if (typeof rawId === "string" || (typeof rawId === "number" && Number.isFinite(rawId))) {
    id = rawId;
  } else {
    return {
      ok: false,
      response: makeErrorResponse(
        null,
        "INVALID_ARGUMENT",
        "Request 'id' must be a string, finite number, or null",
      ),
    };
  }

  const rawMethod = parsed["method"];
  if (typeof rawMethod !== "string" || rawMethod.trim().length === 0) {
    return {
      ok: false,
      response: makeErrorResponse(
        id,
        "INVALID_ARGUMENT",
        "Request 'method' must be a non-empty string",
      ),
    };
  }

  const rawParams = parsed["params"];
  let params: Record<string, unknown>;
  if (rawParams === undefined || rawParams === null) {
    params = {};
  } else if (isPlainObject(rawParams)) {
    params = rawParams;
  } else {
    return {
      ok: false,
      response: makeErrorResponse(
        id,
        "INVALID_ARGUMENT",
        "Request 'params' must be a JSON object",
      ),
    };
  }

  if (Object.prototype.hasOwnProperty.call(params, "auth_token")) {
    return {
      ok: false,
      response: makeErrorResponse(
        id,
        "INVALID_ARGUMENT",
        "auth_token must be supplied at top-level request envelope, not inside params",
      ),
    };
  }
  if (Object.prototype.hasOwnProperty.call(params, "request_digest")) {
    return {
      ok: false,
      response: makeErrorResponse(
        id,
        "INVALID_ARGUMENT",
        "request_digest is server-derived and cannot be supplied in params",
      ),
    };
  }

  const rawAuthToken = parsed["auth_token"];
  let authToken: string | undefined;
  if (rawAuthToken !== undefined) {
    if (typeof rawAuthToken !== "string") {
      return {
        ok: false,
        response: makeErrorResponse(
          id,
          "INVALID_ARGUMENT",
          "Request 'auth_token' must be a string",
        ),
      };
    }
    authToken = rawAuthToken;
  }

  const request: RpcRequest = authToken !== undefined
    ? { id, method: rawMethod, params, auth_token: authToken }
    : { id, method: rawMethod, params };

  return { ok: true, request };
}

export function parseRpcResponse(rawLine: string): RpcResponse {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawLine);
  } catch (err) {
    throw new ProtocolError(
      "INTERNAL_ERROR",
      `Malformed JSON response from daemon: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  if (!isPlainObject(parsed) || typeof parsed["ok"] !== "boolean") {
    throw new ProtocolError("INTERNAL_ERROR", "Malformed RPC response envelope");
  }

  const rawId = parsed["id"];
  const id: RpcId =
    typeof rawId === "string" || (typeof rawId === "number" && Number.isFinite(rawId))
      ? rawId
      : null;

  if (parsed["ok"] === true) {
    return {
      id,
      ok: true,
      result: parsed["result"],
    };
  }

  const rawErr = parsed["error"];
  if (!isPlainObject(rawErr) || typeof rawErr["code"] !== "string") {
    throw new ProtocolError("INTERNAL_ERROR", "Malformed RPC error envelope");
  }

  return {
    id,
    ok: false,
    error: {
      code: rawErr["code"],
      message: typeof rawErr["message"] === "string" ? rawErr["message"] : "RPC error",
      details: isPlainObject(rawErr["details"]) ? rawErr["details"] : {},
    },
  };
}

const NEWLINE_BYTE = 0x0a;
const CR_BYTE = 0x0d;

/**
 * Incremental byte-accurate NDJSON line parser.
 * - Preserves split multi-byte UTF-8 sequences across chunk boundaries.
 * - Enforces maxLineBytes without retaining oversized frames in memory.
 * - Emits an `oversized` marker once per oversized line and resyncs on '\n'.
 */
export class NdjsonLineParser {
  readonly maxLineBytes: number;
  private chunks: Buffer[] = [];
  private bufferedBytes = 0;
  private discarding = false;
  private discardedBytes = 0;

  constructor(maxLineBytes: number = MAX_LINE_BYTES) {
    if (!Number.isInteger(maxLineBytes) || maxLineBytes <= 0) {
      throw new RangeError("maxLineBytes must be a positive integer");
    }
    this.maxLineBytes = maxLineBytes;
  }

  push(chunk: Buffer): FrameItem[] {
    if (chunk.length === 0) {
      return [];
    }

    const items: FrameItem[] = [];
    let offset = 0;

    while (offset < chunk.length) {
      const nlIndex = chunk.indexOf(NEWLINE_BYTE, offset);

      if (this.discarding) {
        if (nlIndex === -1) {
          this.discardedBytes += chunk.length - offset;
          return items;
        }
        // End of oversized line found; resume normal parsing after '\n'.
        this.discarding = false;
        this.discardedBytes = 0;
        offset = nlIndex + 1;
        continue;
      }

      if (nlIndex === -1) {
        const tailLen = chunk.length - offset;
        const nextTotal = this.bufferedBytes + tailLen;
        if (nextTotal > this.maxLineBytes) {
          this.chunks = [];
          this.bufferedBytes = 0;
          this.discarding = true;
          this.discardedBytes = nextTotal;
          items.push({ kind: "oversized", bytes: nextTotal });
          return items;
        }
        this.chunks.push(offset === 0 ? chunk : chunk.subarray(offset));
        this.bufferedBytes = nextTotal;
        return items;
      }

      const segLen = nlIndex - offset;
      const lineBytes = this.bufferedBytes + segLen;
      const seg = chunk.subarray(offset, nlIndex);

      if (lineBytes > this.maxLineBytes) {
        // Check if stripping a single trailing '\r' brings exact-limit CRLF lines under limit.
        const hasTrailingCr =
          segLen > 0
            ? seg[segLen - 1] === CR_BYTE
            : this.chunks.length > 0 &&
              this.chunks[this.chunks.length - 1]![
                this.chunks[this.chunks.length - 1]!.length - 1
              ] === CR_BYTE;
        const effectiveBytes = hasTrailingCr ? lineBytes - 1 : lineBytes;
        if (effectiveBytes > this.maxLineBytes) {
          this.chunks = [];
          this.bufferedBytes = 0;
          items.push({ kind: "oversized", bytes: effectiveBytes });
          offset = nlIndex + 1;
          continue;
        }
      }

      const full = this.takeBufferedWith(seg);
      this.emitBufferLine(full, items);
      offset = nlIndex + 1;
    }

    return items;
  }

  flush(): FrameItem[] {
    if (this.discarding) {
      this.discarding = false;
      this.discardedBytes = 0;
      return [];
    }
    if (this.bufferedBytes === 0) {
      return [];
    }
    const items: FrameItem[] = [];
    const full =
      this.chunks.length === 1
        ? this.chunks[0]!
        : Buffer.concat(this.chunks, this.bufferedBytes);
    this.chunks = [];
    this.bufferedBytes = 0;
    this.emitBufferLine(full, items);
    return items;
  }

  private takeBufferedWith(tail: Buffer): Buffer {
    if (this.chunks.length === 0) {
      return tail;
    }
    if (tail.length > 0) {
      this.chunks.push(tail);
    }
    const total = this.bufferedBytes + tail.length;
    const combined =
      this.chunks.length === 1 ? this.chunks[0]! : Buffer.concat(this.chunks, total);
    this.chunks = [];
    this.bufferedBytes = 0;
    return combined;
  }

  private emitBufferLine(buf: Buffer, items: FrameItem[]): void {
    const trimmed =
      buf.length > 0 && buf[buf.length - 1] === CR_BYTE
        ? buf.subarray(0, buf.length - 1)
        : buf;
    if (trimmed.length === 0) {
      return;
    }
    const line = trimmed.toString("utf8");
    if (line.trim().length === 0) {
      return;
    }
    items.push({ kind: "line", line });
  }
}
