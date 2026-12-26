import { createHash } from "node:crypto";

/**
 * Strict UTF-16 code unit lexicographical comparison.
 * Locale-invariant across every host LC_ALL / collation setting.
 */
export function codePointCompare(a: string, b: string): number {
  if (a < b) return -1;
  if (a > b) return 1;
  return 0;
}

function serializeCanonical(value: unknown, seen: Set<object>): string {
  if (value === null || value === undefined) {
    return "null";
  }

  switch (typeof value) {
    case "boolean":
      return value ? "true" : "false";
    case "number":
      return Number.isFinite(value) ? JSON.stringify(value) : "null";
    case "string":
      return JSON.stringify(value);
    case "bigint":
      throw new TypeError("Cannot canonicalize BigInt value");
    case "function":
    case "symbol":
    default:
      return "null";
    case "object": {
      const obj = value as Record<string, unknown>;
      if (typeof obj.toJSON === "function") {
        return serializeCanonical(
          (obj as { toJSON: () => unknown }).toJSON(),
          seen,
        );
      }

      if (seen.has(obj)) {
        throw new TypeError("Converting circular structure to canonical JSON");
      }

      seen.add(obj);
      try {
        if (Array.isArray(obj)) {
          const items: string[] = new Array(obj.length);
          for (let i = 0; i < obj.length; i++) {
            const element = obj[i];
            if (
              element === undefined ||
              typeof element === "function" ||
              typeof element === "symbol"
            ) {
              items[i] = "null";
            } else {
              items[i] = serializeCanonical(element, seen);
            }
          }
          return `[${items.join(",")}]`;
        }

        const keys = Object.keys(obj).sort(codePointCompare);
        const parts: string[] = [];
        for (let i = 0; i < keys.length; i++) {
          const key = keys[i]!;
          const child = obj[key];
          if (
            child === undefined ||
            typeof child === "function" ||
            typeof child === "symbol"
          ) {
            continue;
          }
          parts.push(`${JSON.stringify(key)}:${serializeCanonical(child, seen)}`);
        }
        return `{${parts.join(",")}}`;
      } finally {
        seen.delete(obj);
      }
    }
  }
}

/**
 * Deterministic, compact, locale-invariant JSON serialization.
 * Object keys are recursively ordered by UTF-16 code unit order via codePointCompare.
 */
export function canonicalJson(value: unknown): string {
  return serializeCanonical(value, new Set<object>());
}

/**
 * Returns the lowercase hexadecimal SHA-256 digest of a UTF-8 string.
 */
export function sha256Hex(input: string): string {
  return createHash("sha256").update(input, "utf8").digest("hex");
}

/**
 * Convenience helper returning the SHA-256 hex digest of canonicalJson(value).
 */
export function canonicalDigest(value: unknown): string {
  return sha256Hex(canonicalJson(value));
}
