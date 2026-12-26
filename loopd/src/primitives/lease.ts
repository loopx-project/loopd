import { LoopdError, optionalNonNegativeInt, requireNonEmptyString, requirePositiveInt } from "./errors.ts";
import type { Clock, LeaseRecord, StorageBackend } from "./types.ts";

interface LeaseRow {
  resource_key: string; owner: string | null; fencing_token: number;
  expires_at_ms: number; updated_at_ms: number;
}

export function createLeaseHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "lease.acquire": async (params: Record<string, unknown>): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");

      const lease = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = db
          .prepare("SELECT resource_key, owner, fencing_token, expires_at_ms, updated_at_ms FROM leases WHERE resource_key = ?")
          .get(resourceKey) as LeaseRow | undefined;

        if (existing && existing.owner !== null && existing.expires_at_ms > now) {
          throw new LoopdError("CONFLICT", `Lease for ${resourceKey} is already held by ${existing.owner}`, {
            resource_key: resourceKey, current_owner: existing.owner,
            fencing_token: existing.fencing_token, expires_at_ms: existing.expires_at_ms,
          });
        }

        const nextToken = (existing ? existing.fencing_token : 0) + 1;
        const expiresAt = now + ttlMs;
        db.prepare(
          `INSERT INTO leases (resource_key, owner, fencing_token, expires_at_ms, updated_at_ms)
           VALUES (?, ?, ?, ?, ?)
           ON CONFLICT(resource_key) DO UPDATE SET
             owner = excluded.owner, fencing_token = excluded.fencing_token,
             expires_at_ms = excluded.expires_at_ms, updated_at_ms = excluded.updated_at_ms`,
        ).run(resourceKey, owner, nextToken, expiresAt, now);

        return { resource_key: resourceKey, owner, fencing_token: nextToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.renew": async (params: Record<string, unknown>): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");

      const lease = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = db
          .prepare("SELECT resource_key, owner, fencing_token, expires_at_ms, updated_at_ms FROM leases WHERE resource_key = ?")
          .get(resourceKey) as LeaseRow | undefined;

        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null || existing.expires_at_ms <= now) {
          throw new LoopdError("LEASE_EXPIRED", `Lease for ${resourceKey} has expired or been released`, {
            resource_key: resourceKey, expires_at_ms: existing.expires_at_ms, now_ms: now,
          });
        }
        if (existing.owner !== owner || existing.fencing_token !== fencingToken) {
          throw new LoopdError("CONFLICT", `Lease renew rejected: owner or fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken,
            actual_fencing_token: existing.fencing_token,
          });
        }

        // In-place renewal preserves single row & fencing_token (zero lease leak: INV-9).
        const expiresAt = now + ttlMs;
        db.prepare("UPDATE leases SET expires_at_ms = ?, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(expiresAt, now, resourceKey, owner, fencingToken);

        return { resource_key: resourceKey, owner, fencing_token: fencingToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.release": async (params: Record<string, unknown>): Promise<{ released: true; resource_key: string; fencing_token: number }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");

      return storage.enqueueWrite((db) => {
        const now = clock();
        const existing = db
          .prepare("SELECT resource_key, owner, fencing_token, expires_at_ms, updated_at_ms FROM leases WHERE resource_key = ?")
          .get(resourceKey) as LeaseRow | undefined;

        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null) {
          throw new LoopdError("LEASE_EXPIRED", `Lease for ${resourceKey} already released or expired`, { resource_key: resourceKey });
        }
        if (existing.owner !== owner || existing.fencing_token !== fencingToken) {
          throw new LoopdError("CONFLICT", `Lease release rejected: owner or fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken,
            actual_fencing_token: existing.fencing_token,
          });
        }

        db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(now, resourceKey, owner, fencingToken);
        return { released: true, resource_key: resourceKey, fencing_token: fencingToken };
      });
    },

    "lease.sweep_expired": async (params: Record<string, unknown>): Promise<{ swept: number; resource_keys: string[] }> => {
      const explicitNow = optionalNonNegativeInt(params.now_ms, "now_ms");
      return storage.enqueueWrite((db) => {
        const cutoff = explicitNow ?? clock();
        const expired = db
          .prepare("SELECT resource_key FROM leases WHERE owner IS NOT NULL AND expires_at_ms <= ? ORDER BY resource_key ASC")
          .all(cutoff) as unknown as Array<{ resource_key: string }>;
        const resourceKeys = expired.map((r) => r.resource_key);
        if (resourceKeys.length > 0) {
          db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE owner IS NOT NULL AND expires_at_ms <= ?")
            .run(cutoff, cutoff);
        }
        return { swept: resourceKeys.length, resource_keys: resourceKeys };
      });
    },
  };
}
