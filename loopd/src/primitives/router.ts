import {
  assertScopeAuthorized, authenticateTokenInDb, createAuthHandlers, requiredScopeForMethod,
} from "./auth.ts";
import { createBoardHandlers } from "./board.ts";
import { createBudgetHandlers } from "./budget.ts";
import { LoopdError, toLoopdError } from "./errors.ts";
import { createGoalHandlers } from "./goal.ts";
import { createLeaseHandlers } from "./lease.ts";
import { createTaskHandlers } from "./task.ts";
import { createTurnHandlers } from "./turn.ts";
import {
  TRUSTED_LOCAL_CTX,
  type AuthMode, type Clock, type RpcExecContext, type StorageBackend, type WatchHub,
} from "./types.ts";
import { createVerifyHandlers } from "./verify.ts";
import { LedgerWatchHub, bindWatchHubToStorage } from "./watch.ts";

export type RpcHandler = (
  params: Record<string, unknown>,
  ctx: RpcExecContext,
) => Promise<unknown> | unknown;

export interface RpcRouter {
  readonly methods: readonly string[];
  readonly authMode: AuthMode;
  has(method: string): boolean;
  dispatch(method: string, params?: unknown, authToken?: string): Promise<unknown>;
  authorizeSystemRpc(method: "system.stats" | "system.shutdown", authToken?: string): void;
  runInternalSweep(): Promise<unknown>;
  dispose?: () => void;
}

export interface PrimitivesRouterOptions {
  watchHub?: WatchHub;
  authMode?: AuthMode;
  adminTokenSha256?: string;
}

export const PRIMITIVE_METHODS = [
  "goal.create", "goal.get", "goal.list", "goal.transition",
  "task.add", "task.get", "task.list", "task.claim", "task.complete", "task.fail", "task.supersede", "task.wait", "task.requeue",
  "lease.acquire", "lease.renew", "lease.release", "lease.sweep_expired",
  "turn.begin", "turn.record_event", "turn.settle", "turn.recover", "turn.ledger", "turn.watch",
  "budget.configure", "budget.admit", "budget.spend", "budget.void", "budget.release", "budget.status",
  "verify.register_gate", "verify.record_result", "verify.decide_human", "verify.list_results", "verify.evaluate",
  "board.register", "board.post", "board.read", "board.watch", "board.snapshot",
  "auth.status", "auth.lease", "auth.revoke",
] as const;

export type PrimitiveMethodName = (typeof PRIMITIVE_METHODS)[number];

export function createPrimitivesRouter(
  storage: StorageBackend,
  clock: Clock = Date.now,
  options?: PrimitivesRouterOptions,
): RpcRouter {
  const authMode: AuthMode = options?.authMode ?? "trusted_local";
  const adminDigestBuf = options?.adminTokenSha256 ? Buffer.from(options.adminTokenSha256, "hex") : null;
  if (authMode === "enforce" && (!adminDigestBuf || adminDigestBuf.length !== 32)) {
    throw new LoopdError("INVALID_ARGUMENT", "enforce auth_mode requires a valid 64-hex SHA-256 admin token digest");
  }

  let watchHub = options?.watchHub;
  let ownedHub: LedgerWatchHub | null = null;
  let unsubscribeOwnedHub: (() => void) | null = null;
  if (!watchHub) {
    ownedHub = new LedgerWatchHub();
    unsubscribeOwnedHub = bindWatchHubToStorage(storage, ownedHub);
    watchHub = ownedHub;
  }

  const handlers = new Map<string, RpcHandler>(
    Object.entries({
      ...createGoalHandlers(storage, clock),
      ...createTaskHandlers(storage, clock),
      ...createLeaseHandlers(storage, clock),
      ...createTurnHandlers(storage, clock, watchHub),
      ...createBudgetHandlers(storage, clock),
      ...createVerifyHandlers(storage, clock),
      ...createBoardHandlers(storage, clock, watchHub),
      ...createAuthHandlers(storage, clock),
    }),
  );
  const methodList: readonly string[] = Object.freeze([...PRIMITIVE_METHODS]);

  const authorizeSystemRpc = (method: "system.stats" | "system.shutdown", authToken?: string): void => {
    if (authMode !== "enforce") return;
    const scope = requiredScopeForMethod(method, {});
    const identity = storage.read((db) => authenticateTokenInDb(db, authToken, clock(), adminDigestBuf));
    assertScopeAuthorized(identity, scope, method);
  };

  return {
    methods: methodList,
    authMode,
    has(method: string): boolean {
      return handlers.has(method);
    },
    authorizeSystemRpc,
    async runInternalSweep(): Promise<unknown> {
      const fn = handlers.get("lease.sweep_expired")!;
      return await fn({}, TRUSTED_LOCAL_CTX);
    },
    async dispatch(method: string, params?: unknown, authToken?: string): Promise<unknown> {
      if (typeof method !== "string" || method.length === 0) {
        throw new LoopdError("INVALID_ARGUMENT", "RPC method must be a non-empty string");
      }
      const handler = handlers.get(method);
      if (!handler) throw new LoopdError("METHOD_NOT_FOUND", `Unknown RPC method: ${method}`, { method });

      let normalized: Record<string, unknown>;
      if (params === undefined || params === null) normalized = {};
      else if (typeof params === "object" && !Array.isArray(params)) normalized = params as Record<string, unknown>;
      else throw new LoopdError("INVALID_ARGUMENT", "RPC params must be a JSON object", { method });

      if (Object.prototype.hasOwnProperty.call(normalized, "auth_token")) {
        throw new LoopdError("INVALID_ARGUMENT", "auth_token must be passed at top-level envelope, not in params", { field: "auth_token" });
      }
      if (Object.prototype.hasOwnProperty.call(normalized, "request_digest")) {
        throw new LoopdError("INVALID_ARGUMENT", "request_digest is server-derived and cannot be supplied in params", { field: "request_digest" });
      }

      let ctx: RpcExecContext = TRUSTED_LOCAL_CTX;
      if (authMode === "enforce") {
        const scope = requiredScopeForMethod(method, normalized);
        const identity = storage.read((db) => authenticateTokenInDb(db, authToken, clock(), adminDigestBuf));
        assertScopeAuthorized(identity, scope, method);
        ctx = {
          authMode: "enforce",
          identity,
          verifyInTx: (db) => {
            const fresh = authenticateTokenInDb(db, authToken, clock(), adminDigestBuf);
            assertScopeAuthorized(fresh, scope, method);
            return fresh;
          },
        };
      }

      try {
        return await handler(normalized, ctx);
      } catch (err) {
        throw toLoopdError(err);
      }
    },
    dispose(): void {
      if (unsubscribeOwnedHub) {
        const unsub = unsubscribeOwnedHub;
        unsubscribeOwnedHub = null;
        unsub();
      }
      if (ownedHub) {
        const hub = ownedHub;
        ownedHub = null;
        hub.abortAll("Router disposed");
      }
    },
  };
}
