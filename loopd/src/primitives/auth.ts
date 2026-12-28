import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import { LoopdError, normalizeStringList, optionalNonNegativeInt, optionalPositiveInt, requireNonEmptyString } from "./errors.ts";
import {
  TRUSTED_LOCAL_CTX, canonicalJson, codePointCompare, prepareCached, sha256Hex,
  type AuthLeaseResult, type AuthLeaseStatus, type AuthRevokeResult, type AuthStatusResult,
  type Clock, type RpcExecContext, type StorageBackend, type VerifiedIdentity,
} from "./types.ts";

export const DEFAULT_AUTH_LEASE_TTL_MS = 300_000;
export const MAX_AUTH_MIN_VALIDITY_MS = 300_000;
export const MAX_AUTH_LEASE_TTL_MS = 3_600_000;
export const ENFORCED_DEFAULT_AUTH_LEASE_TTL_MS = 3_600_000;
export const ENFORCED_MAX_AUTH_LEASE_TTL_MS = 86_400_000;
export const BOOTSTRAP_PRINCIPAL = "@bootstrap";

const ADMIN_TOKEN_RE = /^[0-9a-f]{64}$/;
const PRINCIPAL_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const ORDINARY_SCOPES = new Set(["worker", "reviewer", "integrator"]);

export type RequiredScope = "public" | "authenticated" | "admin" | "integrator" | "worker" | "reviewer";

interface AuthLeaseRow {
  principal: string; generation: number; status: string; scopes_json: string;
  lease_token_sha256: string | null; expires_at_ms: number | null; updated_at_ms: number; issued_enforced?: number;
}

const SQL_GET_LEASE = "SELECT principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms, issued_enforced FROM auth_leases WHERE principal = ?";
const SQL_GET_BY_HASH = "SELECT principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms, issued_enforced FROM auth_leases WHERE lease_token_sha256 = ?";
const SQL_UPSERT_LEASE = "INSERT INTO auth_leases (principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms, issued_enforced) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(principal) DO UPDATE SET generation = excluded.generation, status = excluded.status, scopes_json = excluded.scopes_json, lease_token_sha256 = excluded.lease_token_sha256, expires_at_ms = excluded.expires_at_ms, updated_at_ms = excluded.updated_at_ms, issued_enforced = excluded.issued_enforced";

export const isValidAdminToken = (token: string): boolean => ADMIN_TOKEN_RE.test(token) && !/^0+$/.test(token);
const parseScopesJson = (raw: string | null | undefined): string[] => {
  if (!raw) return [];
  try { const p: unknown = JSON.parse(raw); return Array.isArray(p) ? p.filter((v): v is string => typeof v === "string") : []; } catch { return []; }
};
const resolveStatus = (row: AuthLeaseRow, now: number): AuthLeaseStatus =>
  row.status === "revoked" ? "revoked" : row.expires_at_ms !== null && row.expires_at_ms <= now ? "expired" : "active";
const invalidCredError = (): LoopdError => new LoopdError("UNAUTHENTICATED", "INVALID_CREDENTIAL", { reason: "INVALID_CREDENTIAL" });

/** Authenticates a raw top-level bearer token against bootstrap digest or enforced auth_leases rows. */
export function authenticateTokenInDb(db: DatabaseSync, authToken: string | undefined, now: number, adminDigestBuf: Buffer | null): VerifiedIdentity {
  if (typeof authToken !== "string" || authToken.length === 0) throw invalidCredError();
  const digestBuf = createHash("sha256").update(authToken, "utf8").digest();
  if (adminDigestBuf !== null && digestBuf.length === adminDigestBuf.length && timingSafeEqual(digestBuf, adminDigestBuf)) {
    return { principal: BOOTSTRAP_PRINCIPAL, scopes: new Set(["admin", "integrator", "worker", "reviewer"]), isAdmin: true };
  }
  const rows = prepareCached(db, SQL_GET_BY_HASH).all(digestBuf.toString("hex")) as unknown as AuthLeaseRow[];
  if (rows.length !== 1) throw invalidCredError();
  const row = rows[0]!;
  if ((row.issued_enforced ?? 0) !== 1 || row.status !== "active" || row.expires_at_ms === null || row.expires_at_ms <= now) throw invalidCredError();
  const scopes = parseScopesJson(row.scopes_json);
  if (scopes.length === 0 || scopes.some((s) => !ORDINARY_SCOPES.has(s))) throw invalidCredError();
  return { principal: row.principal, scopes: new Set(scopes), isAdmin: false, generation: row.generation };
}

const ADMIN_METHODS = new Set(["auth.status", "auth.lease", "auth.revoke", "system.shutdown", "lease.sweep_expired", "budget.void", "verify.decide_human"]);
const INTEGRATOR_METHODS = new Set(["goal.create", "goal.transition", "task.add", "task.supersede", "verify.register_gate"]);
const WORKER_METHODS = new Set([
  "lease.acquire", "lease.renew", "lease.release", "task.claim", "task.complete", "task.wait", "task.fail", "task.requeue",
  "turn.begin", "turn.record_event", "turn.settle", "budget.admit", "budget.spend", "budget.release", "board.register", "board.post",
]);
const READ_METHODS = new Set([
  "system.stats", "goal.get", "goal.list", "task.get", "task.list", "turn.recover", "turn.ledger", "turn.watch",
  "budget.status", "verify.list_results", "verify.evaluate", "board.read", "board.watch", "board.snapshot",
]);

export function requiredScopeForMethod(method: string, params: Record<string, unknown>): RequiredScope {
  if (method === "system.health") return "public";
  if (ADMIN_METHODS.has(method) || (method === "task.requeue" && params.reset_attempts === true)) return "admin";
  if (INTEGRATOR_METHODS.has(method)) return "integrator";
  if (WORKER_METHODS.has(method)) return "worker";
  if (method === "verify.record_result") return "reviewer";
  if (READ_METHODS.has(method)) return "authenticated";
  return "admin";
}

export function assertScopeAuthorized(identity: VerifiedIdentity, scope: RequiredScope, method: string): void {
  if (scope === "public" || scope === "authenticated" || identity.isAdmin || identity.scopes.has(scope)) return;
  throw new LoopdError("PERMISSION_DENIED", "SCOPE_REQUIRED", { reason: "SCOPE_REQUIRED", method, required_scope: scope });
}

/** Binds acting identity field in enforce mode (injecting if omitted, rejecting mismatch). */
export function resolveBoundPrincipal(ctx: RpcExecContext, supplied: string | null, field: string, requiredInTrustedLocal = false): string | null {
  if (ctx.authMode === "enforce") {
    const principal = ctx.identity?.principal;
    if (!principal) throw invalidCredError();
    if (supplied !== null && supplied !== principal) throw new LoopdError("PERMISSION_DENIED", "PRINCIPAL_MISMATCH", { reason: "PRINCIPAL_MISMATCH", field });
    return principal;
  }
  if (requiredInTrustedLocal && (supplied === null || supplied.trim().length === 0)) throw new LoopdError("INVALID_ARGUMENT", `${field} must be a non-empty string`, { field });
  return supplied;
}

/** Asserts persisted owner matches the authenticated principal in enforce mode. */
export function assertPersistedOwnership(ctx: RpcExecContext, persistedOwner: string | null, resource: string): void {
  if (ctx.authMode !== "enforce") return;
  const principal = ctx.identity?.principal;
  if (!principal) throw invalidCredError();
  if (persistedOwner === null || persistedOwner !== principal) throw new LoopdError("PERMISSION_DENIED", "PRINCIPAL_MISMATCH", { reason: "PRINCIPAL_MISMATCH", resource });
}

export function createAuthHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "auth.status": (params: Record<string, unknown>): AuthStatusResult => {
      const principal = requireNonEmptyString(params.principal, "principal").trim();
      return storage.read((db) => {
        const row = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        if (!row) return { principal, status: "none", generation: 0, expires_at_ms: null, scopes: [] };
        const status = resolveStatus(row, clock());
        return { principal: row.principal, status, generation: row.generation, expires_at_ms: status === "revoked" ? null : row.expires_at_ms, scopes: parseScopesJson(row.scopes_json) };
      });
    },

    "auth.lease": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<AuthLeaseResult> => {
      const enforced = ctx.authMode === "enforce";
      if (enforced && params.effect_id !== undefined) throw new LoopdError("INVALID_ARGUMENT", "auth.lease does not accept effect_id under enforce mode", { field: "effect_id" });
      const rawPrincipal = requireNonEmptyString(params.principal, "principal");
      const principal = enforced ? rawPrincipal : rawPrincipal.trim();
      if (enforced && !PRINCIPAL_RE.test(principal)) throw new LoopdError("INVALID_ARGUMENT", `Invalid principal '${principal}'`, { field: "principal" });

      let scopes: string[];
      if (enforced) {
        if (!Array.isArray(params.scopes) || params.scopes.length === 0) throw new LoopdError("INVALID_ARGUMENT", "scopes must be a non-empty array of ordinary scopes", { field: "scopes" });
        const seen = new Set<string>();
        scopes = [];
        for (let i = 0; i < params.scopes.length; i++) {
          const item = params.scopes[i];
          if (typeof item !== "string" || !ORDINARY_SCOPES.has(item)) throw new LoopdError("INVALID_ARGUMENT", `Invalid scope at scopes[${i}]`, { field: "scopes", index: i });
          if (seen.has(item)) throw new LoopdError("INVALID_ARGUMENT", `Duplicate scope '${item}'`, { field: "scopes" });
          seen.add(item); scopes.push(item);
        }
        scopes.sort(codePointCompare);
      } else scopes = normalizeStringList(params.scopes, "scopes");

      const minValidityMs = optionalNonNegativeInt(params.min_validity_ms, "min_validity_ms");
      if (minValidityMs !== undefined && minValidityMs > MAX_AUTH_MIN_VALIDITY_MS) {
        throw new LoopdError("INVALID_ARGUMENT", `min_validity_ms (${minValidityMs}) exceeds maximum allowed ${MAX_AUTH_MIN_VALIDITY_MS}`, { field: "min_validity_ms", value: minValidityMs, max: MAX_AUTH_MIN_VALIDITY_MS });
      }
      const maxTtl = enforced ? ENFORCED_MAX_AUTH_LEASE_TTL_MS : MAX_AUTH_LEASE_TTL_MS;
      const ttlMs = optionalPositiveInt(params.ttl_ms, "ttl_ms") ?? (enforced ? ENFORCED_DEFAULT_AUTH_LEASE_TTL_MS : DEFAULT_AUTH_LEASE_TTL_MS);
      if (ttlMs > maxTtl) throw new LoopdError("INVALID_ARGUMENT", `ttl_ms (${ttlMs}) exceeds maximum allowed ${maxTtl}`, { field: "ttl_ms", value: ttlMs, max: maxTtl });
      if (minValidityMs !== undefined && ttlMs < minValidityMs) throw new LoopdError("INVALID_ARGUMENT", `ttl_ms (${ttlMs}) must be >= min_validity_ms (${minValidityMs})`, { field: "ttl_ms", ttl_ms: ttlMs, min_validity_ms: minValidityMs });

      const leaseToken = `loopd_lease_${randomBytes(24).toString("hex")}`;
      const tokenHash = sha256Hex(leaseToken), scopesJson = canonicalJson(scopes);
      const minted = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const existing = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        const generation = existing ? existing.generation + 1 : 1, expiresAtMs = now + ttlMs;
        prepareCached(db, SQL_UPSERT_LEASE).run(principal, generation, "active", scopesJson, tokenHash, expiresAtMs, now, enforced ? 1 : 0);
        return { generation, expiresAtMs };
      });
      return { principal, lease_token: leaseToken, generation: minted.generation, expires_at_ms: minted.expiresAtMs, scopes };
    },

    "auth.revoke": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<AuthRevokeResult> => {
      const principal = requireNonEmptyString(params.principal, "principal").trim();
      const expectedGen = optionalNonNegativeInt(params.generation, "generation");
      const generation = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const existing = prepareCached(db, SQL_GET_LEASE).get(principal) as AuthLeaseRow | undefined;
        if (!existing) throw new LoopdError("NOT_FOUND", `Auth principal not found: ${principal}`, { principal });
        if (expectedGen !== undefined && expectedGen !== existing.generation) {
          throw new LoopdError("CONFLICT", `Auth lease generation mismatch for ${principal}: expected ${expectedGen}, actual ${existing.generation}`, { principal, expected_generation: expectedGen, current_generation: existing.generation });
        }
        if (existing.status === "revoked") return existing.generation;
        const nextGen = existing.generation + 1;
        prepareCached(db, SQL_UPSERT_LEASE).run(principal, nextGen, "revoked", existing.scopes_json, null, null, clock(), existing.issued_enforced ?? 0);
        return nextGen;
      });
      return { principal, revoked: true, generation };
    },
  };
}
