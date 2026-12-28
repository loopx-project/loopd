import { LoopdError, requireObject } from "./errors.ts";
import { parseJsonObject, type ProgressProbe, type RunawaySignal, type RunawaySignalKind } from "./types.ts";

export interface RunawayState {
  last_action?: string;
  action_streak: number;
  recent_actions: string[];
  last_result?: string;
  result_streak: number;
  last_error?: string;
  error_streak: number;
  polling_streak: number;
  last_poll_cursor?: number;
  last_cursor?: number;
  unchanged_streak: number;
  triggered: boolean;
  active_stall?: boolean;
  triggered_kind?: RunawaySignalKind;
  triggered_streak?: number;
}

const EXACT_REPEAT_THRESHOLD = 3;
const POLLING_REPEAT_THRESHOLD = 4;
const UNCHANGED_PROGRESS_THRESHOLD = 4;

function optProbeString(value: unknown, field: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "string") {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a string`, { field });
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function optProbeBoolean(value: unknown, field: string): boolean | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "boolean") {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a boolean`, { field });
  }
  return value;
}

function optProbeCursor(value: unknown, field: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be a finite number`, { field });
  }
  return value;
}

export function parseProgressProbe(raw: unknown): ProgressProbe | null {
  if (raw === undefined || raw === null) return null;
  const obj = requireObject(raw, "progress_probe");
  const probe: ProgressProbe = {};
  const actionKey = optProbeString(obj.action_key, "progress_probe.action_key");
  const resultKey = optProbeString(obj.result_key, "progress_probe.result_key");
  const errorFamily = optProbeString(obj.error_family, "progress_probe.error_family");
  const polling = optProbeBoolean(obj.polling, "progress_probe.polling");
  const cursor = optProbeCursor(obj.cursor, "progress_probe.cursor");
  const stateChanged = optProbeBoolean(obj.state_changed, "progress_probe.state_changed");
  const artifactChanged = optProbeBoolean(obj.artifact_changed, "progress_probe.artifact_changed");
  if (actionKey !== undefined) probe.action_key = actionKey;
  if (resultKey !== undefined) probe.result_key = resultKey;
  if (errorFamily !== undefined) probe.error_family = errorFamily;
  if (polling !== undefined) probe.polling = polling;
  if (cursor !== undefined) probe.cursor = cursor;
  if (stateChanged !== undefined) probe.state_changed = stateChanged;
  if (artifactChanged !== undefined) probe.artifact_changed = artifactChanged;
  return probe;
}

export function createRunawayState(): RunawayState {
  return {
    action_streak: 0,
    recent_actions: [],
    result_streak: 0,
    error_streak: 0,
    polling_streak: 0,
    unchanged_streak: 0,
    triggered: false,
    active_stall: false,
  };
}

export function parseRunawayState(raw: string | null | undefined): RunawayState {
  const base = createRunawayState();
  if (!raw) return base;
  try {
    const obj = parseJsonObject(raw);
    if (typeof obj.last_action === "string") base.last_action = obj.last_action;
    if (typeof obj.action_streak === "number") base.action_streak = obj.action_streak;
    if (Array.isArray(obj.recent_actions)) {
      base.recent_actions = obj.recent_actions.filter((v): v is string => typeof v === "string").slice(-4);
    }
    if (typeof obj.last_result === "string") base.last_result = obj.last_result;
    if (typeof obj.result_streak === "number") base.result_streak = obj.result_streak;
    if (typeof obj.last_error === "string") base.last_error = obj.last_error;
    if (typeof obj.error_streak === "number") base.error_streak = obj.error_streak;
    if (typeof obj.polling_streak === "number") base.polling_streak = obj.polling_streak;
    if (typeof obj.last_poll_cursor === "number") base.last_poll_cursor = obj.last_poll_cursor;
    if (typeof obj.last_cursor === "number") base.last_cursor = obj.last_cursor;
    if (typeof obj.unchanged_streak === "number") base.unchanged_streak = obj.unchanged_streak;
    if (obj.triggered === true) base.triggered = true;
    if (typeof obj.active_stall === "boolean") base.active_stall = obj.active_stall;
    else base.active_stall = base.triggered;
    if (typeof obj.triggered_kind === "string") base.triggered_kind = obj.triggered_kind as RunawaySignalKind;
    if (typeof obj.triggered_streak === "number") base.triggered_streak = obj.triggered_streak;
    return base;
  } catch {
    return base;
  }
}

export function isRunawayTriggered(raw: string | null | undefined): boolean {
  if (!raw) return false;
  const st = parseRunawayState(raw);
  return st.active_stall ?? st.triggered;
}

/**
 * Advances the deterministic 6-signal RunawayGuard state machine in-place and returns the
 * signal evaluation for this probe.
 */
export function advanceRunawayState(state: RunawayState, probe: ProgressProbe): RunawaySignal {
  const cursorAdvanced =
    probe.cursor !== undefined &&
    state.last_cursor !== undefined &&
    probe.cursor > state.last_cursor;
  if (probe.cursor !== undefined && (state.last_cursor === undefined || probe.cursor > state.last_cursor)) {
    state.last_cursor = probe.cursor;
  }
  const hasProgressSignal = probe.state_changed === true || probe.artifact_changed === true || cursorAdvanced;

  // Explicit state/artifact change or advancing cursor proves forward progress: reset active repeat streaks & clear active_stall.
  if (hasProgressSignal) {
    state.action_streak = probe.action_key !== undefined ? 1 : 0;
    state.last_action = probe.action_key;
    state.recent_actions = probe.action_key !== undefined ? [probe.action_key] : [];
    state.result_streak = probe.result_key !== undefined ? 1 : 0;
    state.last_result = probe.result_key;
    state.unchanged_streak = 0;
    state.active_stall = false;
    if (probe.error_family === undefined) {
      state.last_error = undefined;
      state.error_streak = 0;
    } else {
      state.last_error = probe.error_family;
      state.error_streak = 1;
    }
    if (probe.polling === true) {
      state.polling_streak = 1;
      if (probe.cursor !== undefined) state.last_poll_cursor = probe.cursor;
    } else {
      state.polling_streak = 0;
      state.last_poll_cursor = undefined;
    }
  } else {
    // 1 & 4: exact_action_repeat (>=3) and abab_action_cycle (A-B-A-B)
    if (probe.action_key !== undefined) {
      if (probe.action_key === state.last_action) {
        state.action_streak += 1;
      } else {
        state.last_action = probe.action_key;
        state.action_streak = 1;
      }
      state.recent_actions.push(probe.action_key);
      if (state.recent_actions.length > 4) state.recent_actions.shift();
    }

    // 2: exact_result_repeat (>=3)
    if (probe.result_key !== undefined) {
      if (probe.result_key === state.last_result) {
        state.result_streak += 1;
      } else {
        state.last_result = probe.result_key;
        state.result_streak = 1;
      }
    }

    // 3: same_error_family (>=3)
    if (probe.error_family !== undefined) {
      if (probe.error_family === state.last_error) {
        state.error_streak += 1;
      } else {
        state.last_error = probe.error_family;
        state.error_streak = 1;
      }
    } else if (probe.action_key !== undefined || probe.result_key !== undefined) {
      state.last_error = undefined;
      state.error_streak = 0;
    }

    // 5: polling_repeat (>=4 without cursor advance)
    if (probe.polling === true) {
      if (probe.cursor === undefined) {
        state.polling_streak += 1;
      } else if (state.last_poll_cursor === undefined || probe.cursor > state.last_poll_cursor) {
        state.last_poll_cursor = probe.cursor;
        state.polling_streak = 1;
      } else {
        state.polling_streak += 1;
      }
    } else if (probe.polling === false) {
      state.polling_streak = 0;
      state.last_poll_cursor = undefined;
    }

    // 6: unchanged_progress_repeat (>=4 with state_changed===false && artifact_changed===false)
    if (probe.state_changed === false && probe.artifact_changed === false) {
      state.unchanged_streak += 1;
    }
  }

  const recordTrigger = (kind: RunawaySignalKind, streak: number): RunawaySignal => {
    state.triggered = true;
    state.active_stall = true;
    state.triggered_kind = kind;
    state.triggered_streak = streak;
    return { triggered: true, kind, streak };
  };

  if (state.action_streak >= EXACT_REPEAT_THRESHOLD) {
    return recordTrigger("exact_action_repeat", state.action_streak);
  }
  if (state.result_streak >= EXACT_REPEAT_THRESHOLD) {
    return recordTrigger("exact_result_repeat", state.result_streak);
  }
  if (state.error_streak >= EXACT_REPEAT_THRESHOLD) {
    return recordTrigger("same_error_family", state.error_streak);
  }
  if (state.recent_actions.length === 4) {
    const [a0, a1, a2, a3] = state.recent_actions;
    if (a0 === a2 && a1 === a3 && a0 !== a1) {
      return recordTrigger("abab_action_cycle", 4);
    }
  }
  if (state.polling_streak >= POLLING_REPEAT_THRESHOLD) {
    return recordTrigger("polling_repeat", state.polling_streak);
  }
  if (state.unchanged_streak >= UNCHANGED_PROGRESS_THRESHOLD) {
    return recordTrigger("unchanged_progress_repeat", state.unchanged_streak);
  }
  // No signal triggered on this probe: explicit progress clears active stall while retaining historical triggered alert.
  if (hasProgressSignal) {
    state.active_stall = false;
  }
  return { triggered: false };
}
