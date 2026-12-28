import { createAuthHandlers } from "./auth.ts";
import { createBoardHandlers } from "./board.ts";
import { createBudgetHandlers } from "./budget.ts";
import { LoopdError, toLoopdError } from "./errors.ts";
import { createGoalHandlers } from "./goal.ts";
import { createLeaseHandlers } from "./lease.ts";
import { createTaskHandlers } from "./task.ts";
import { createTurnHandlers } from "./turn.ts";
import type { Clock, StorageBackend, WatchHub } from "./types.ts";
import { createVerifyHandlers } from "./verify.ts";
import { LedgerWatchHub, bindWatchHubToStorage } from "./watch.ts";

export type RpcHandler = (params: Record<string, unknown>) => Promise<unknown> | unknown;

export interface RpcRouter {
  readonly methods: readonly string[];
  has(method: string): boolean;
  dispatch(method: string, params?: unknown): Promise<unknown>;
  dispose?: () => void;
}

export interface PrimitivesRouterOptions {
  watchHub?: WatchHub;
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

  return {
    methods: methodList,
    has(method: string): boolean {
      return handlers.has(method);
    },
    async dispatch(method: string, params?: unknown): Promise<unknown> {
      if (typeof method !== "string" || method.length === 0) {
        throw new LoopdError("INVALID_ARGUMENT", "RPC method must be a non-empty string");
      }
      const handler = handlers.get(method);
      if (!handler) throw new LoopdError("METHOD_NOT_FOUND", `Unknown RPC method: ${method}`, { method });

      let normalized: Record<string, unknown>;
      if (params === undefined || params === null) normalized = {};
      else if (typeof params === "object" && !Array.isArray(params)) normalized = params as Record<string, unknown>;
      else throw new LoopdError("INVALID_ARGUMENT", "RPC params must be a JSON object", { method });

      try {
        return await handler(normalized);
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
