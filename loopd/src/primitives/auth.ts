import { randomBytes } from "node:crypto";

import {
  LoopdError, normalizeStringList, optionalNonNegativeInt, optionalPositiveInt,
  requireNonEmptyString,
} from "./errors.ts";
import {
  canonicalJson, prepareCached, sha256Hex,
  type AuthLeaseResult, type AuthLeaseStatus, type AuthRevokeResult, type AuthStatusResult,
  type Clock, type StorageBackend,
} from "./types.ts";

export const DEFAULT_AUTH_LEASE_TTL_MS = 300_000;
export const MAX_AUTH_MIN_VALIDITY_MS = 300_000;
export const MAX_AUTH_LEASE_TTL_MS = 3_600_000;

interface AuthLeaseRow {
  principal: string;
  generation: number;
  status: string;
  scopes_json: string;
  lease_token_sha256: string | null;
  expires_at_ms: number | null;
  updated_at_ms: number;
}

const SQL_GET_LEASE =
  "SELECT principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms FROM auth_leases WHERE principal = ?";
const SQL_UPSERT_LEASE =
  "INSERT INTO auth_leases (principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(principal) DO UPDATE SET generation = excluded.generation, status = excluded.status, scopes_json = excluded.scopes_json, lease_token_sha256 = excluded.lease_token_sha256, expires_at_ms = excluded.expires_at_ms, updated_at_ms = excluded.updated_at_ms";

function parseScopesJson(raw: string | null | undefined): string[] {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter((v): v is string => typeof v === "string") : [];
  } catch {
    return [];
  }
}

function resolveStatus(row: AuthLeaseRow, now: number): AuthLeaseStatus {
  if (row.status === "revoked") return "revoked";
  if (row.expires_at_ms !== null && row.expires_at_ms <= now) return "expired";
  return "active";
}

export function createAuthHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "auth.status": (params: Record<string, unknown>): AuthStatusResult => {
      const principal = requireNonEmptyString(params.principal, "principal").trim();
      return storage.read((db) => {
        const row = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        if (!row) {
          return { principal, status: "none", generation: 0, expires_at_ms: null, scopes: [] };
        }
        const status = resolveStatus(row, clock());
        return {
          principal: row.principal,
          status,
          generation: row.generation,
          expires_at_ms: status === "revoked" ? null : row.expires_at_ms,
          scopes: parseScopesJson(row.scopes_json),
        };
      });
    },

    "auth.lease": async (params: Record<string, unknown>): Promise<AuthLeaseResult> => {
      const principal = requireNonEmptyString(params.principal, "principal").trim();
      const scopes = normalizeStringList(params.scopes, "scopes");
      const minValidityMs = optionalNonNegativeInt(params.min_validity_ms, "min_validity_ms");
      if (minValidityMs !== undefined && minValidityMs > MAX_AUTH_MIN_VALIDITY_MS) {
        throw new LoopdError(
          "INVALID_ARGUMENT",
          `min_validity_ms (${minValidityMs}) exceeds maximum allowed ${MAX_AUTH_MIN_VALIDITY_MS}`,
          { field: "min_validity_ms", value: minValidityMs, max: MAX_AUTH_MIN_VALIDITY_MS },
        );
      }
      const ttlMs = optionalPositiveInt(params.ttl_ms, "ttl_ms") ?? DEFAULT_AUTH_LEASE_TTL_MS;
      if (ttlMs > MAX_AUTH_LEASE_TTL_MS) {
        throw new LoopdError(
          "INVALID_ARGUMENT",
          `ttl_ms (${ttlMs}) exceeds maximum allowed ${MAX_AUTH_LEASE_TTL_MS}`,
          { field: "ttl_ms", value: ttlMs, max: MAX_AUTH_LEASE_TTL_MS },
        );
      }
      if (minValidityMs !== undefined && ttlMs < minValidityMs) {
        throw new LoopdError(
          "INVALID_ARGUMENT",
          `ttl_ms (${ttlMs}) must be >= min_validity_ms (${minValidityMs})`,
          { field: "ttl_ms", ttl_ms: ttlMs, min_validity_ms: minValidityMs },
        );
      }

      const leaseToken = `loopd_lease_${randomBytes(24).toString("hex")}`;
      const tokenHash = sha256Hex(leaseToken);
      const scopesJson = canonicalJson(scopes);

      const minted = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        const generation = existing ? existing.generation + 1 : 1;
        const expiresAtMs = now + ttlMs;
        prepareCached(db, SQL_UPSERT_LEASE).run(
          principal, generation, "active", scopesJson, tokenHash, expiresAtMs, now,
        );
        return { generation, expiresAtMs };
      });

      return {
        principal,
        lease_token: leaseToken,
        generation: minted.generation,
        expires_at_ms: minted.expiresAtMs,
        scopes,
      };
    },

    "auth.revoke": async (params: Record<string, unknown>): Promise<AuthRevokeResult> => {
      const principal = requireNonEmptyString(params.principal, "principal").trim();
      const expectedGen = optionalNonNegativeInt(params.generation, "generation");

      const generation = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        const currentGen = existing ? existing.generation : 0;
        if (expectedGen !== undefined && expectedGen !== currentGen) {
          throw new LoopdError(
            "CONFLICT",
            `Auth lease generation mismatch for ${principal}: expected ${expectedGen}, actual ${currentGen}`,
            { principal, expected_generation: expectedGen, current_generation: currentGen },
          );
        }
        const nextGen = currentGen + 1;
        const scopesJson = existing ? existing.scopes_json : "[]";
        prepareCached(db, SQL_UPSERT_LEASE).run(
          principal, nextGen, "revoked", scopesJson, null, null, now,
        );
        return nextGen;
      });

      return { principal, revoked: true, generation };
    },
  };
}
