export type LoopdErrorCode =
  | "INVALID_ARGUMENT" | "NOT_FOUND" | "CONFLICT" | "LEASE_EXPIRED"
  | "CYCLE_DETECTED" | "BUDGET_EXCEEDED" | "GATE_FAILED"
  | "METHOD_NOT_FOUND" | "UNAVAILABLE" | "INTERNAL_ERROR";

export interface SerializedLoopdError {
  code: LoopdErrorCode;
  message: string;
  details?: Record<string, unknown>;
}

export class LoopdError extends Error {
  readonly code: LoopdErrorCode;
  readonly details?: Record<string, unknown>;

  constructor(code: LoopdErrorCode, message: string, details?: Record<string, unknown>) {
    super(message);
    this.name = "LoopdError";
    this.code = code;
    if (details !== undefined) this.details = details;
  }

  toJSON(): SerializedLoopdError {
    return this.details !== undefined
      ? { code: this.code, message: this.message, details: this.details }
      : { code: this.code, message: this.message };
  }
}

export function isLoopdError(err: unknown): err is LoopdError {
  return err instanceof LoopdError;
}

export function toLoopdError(err: unknown): LoopdError {
  if (err instanceof LoopdError) return err;
  const message = err instanceof Error ? err.message : String(err);
  if (message.includes("UNIQUE constraint failed")) return new LoopdError("CONFLICT", message);
  if (message.includes("FOREIGN KEY constraint failed")) return new LoopdError("NOT_FOUND", message);
  return new LoopdError("INTERNAL_ERROR", message);
}

export function requireNonEmptyString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a non-empty string`, { field });
  }
  return value;
}

export function optionalString(value: unknown, field: string): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a non-empty string or null`, { field });
  }
  return value;
}

export function requireObject(value: unknown, field: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a plain JSON object`, { field });
  }
  return value as Record<string, unknown>;
}

export function optionalObject(value: unknown, field: string): Record<string, unknown> {
  return value === undefined || value === null ? {} : requireObject(value, field);
}

export function requireSafeInt(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a safe integer`, { field });
  }
  return value;
}

export function requireNonNegativeInt(value: unknown, field: string): number {
  const n = requireSafeInt(value, field);
  if (n < 0) throw new LoopdError("INVALID_ARGUMENT", `${field} must be a non-negative integer`, { field, value: n });
  return n;
}

export function requirePositiveInt(value: unknown, field: string): number {
  const n = requireSafeInt(value, field);
  if (n <= 0) throw new LoopdError("INVALID_ARGUMENT", `${field} must be a positive integer`, { field, value: n });
  return n;
}

export function optionalPositiveInt(value: unknown, field: string): number | undefined {
  return value === undefined || value === null ? undefined : requirePositiveInt(value, field);
}

export function optionalNonNegativeInt(value: unknown, field: string): number | undefined {
  return value === undefined || value === null ? undefined : requireNonNegativeInt(value, field);
}

export function requireBoolean(value: unknown, field: string): boolean {
  if (typeof value !== "boolean") throw new LoopdError("INVALID_ARGUMENT", `${field} must be a boolean`, { field });
  return value;
}

export function optionalBoolean(value: unknown, field: string, fallback: boolean): boolean {
  return value === undefined || value === null ? fallback : requireBoolean(value, field);
}

export function optionalStringArray(value: unknown, field: string): string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new LoopdError("INVALID_ARGUMENT", `${field} must be an array of non-empty strings`, { field });
  const seen = new Set<string>();
  const out: string[] = [];
  for (let i = 0; i < value.length; i++) {
    const item = requireNonEmptyString(value[i], `${field}[${i}]`);
    if (!seen.has(item)) { seen.add(item); out.push(item); }
  }
  return out;
}

export function requireEnum<T extends string>(
  value: unknown,
  field: string,
  allowed: readonly T[],
): T {
  const str = requireNonEmptyString(value, field);
  if (!allowed.includes(str as T)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be one of: ${allowed.join(", ")}`, {
      field,
      value: str,
    });
  }
  return str as T;
}

export function optionalEnum<T extends string>(
  value: unknown,
  field: string,
  allowed: readonly T[],
): T | undefined {
  return value === undefined || value === null ? undefined : requireEnum(value, field, allowed);
}
