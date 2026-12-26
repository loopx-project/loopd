import {
  interpretQuotaShouldRunPacket,
  interpretTurnResultPacket,
  settlementBindGate,
  settlementIdentity,
  executionRequestSubject,
  settlementIdentityPayload,
  SETTLEMENT_FAILURE_KINDS,
  SETTLEMENT_STEP_KINDS,
  type JsonObject,
  type SettlementFailure,
  type SettlementFailureKind,
  type SettlementIdentityInput,
  type SettlementReceipt,
  type SettlementResult,
  type SettlementStepKind,
} from "./effect_program.ts";

import { EffectRuntimeRequestError } from "./effect_runtime_errors.ts";
import type { SqliteRuntimeIdentity } from "./coordination/sqlite_runtime.ts";
import {
  optionalNonEmptyString as optionalString,
  requireJsonObject as requiredObject,
  requireNonEmptyString as requiredString,
  requireStringLiteral,
} from "./runtime_decode.ts";


import type {TurnJournalInspectionRequest} from "./turn_driver/turn_journal.ts";

export type EffectRuntimeHandler = (params: JsonObject) => unknown | Promise<unknown>;

// Resolve only the selected module/handler, never cache its params or decision.
// Node owns module caching; the existing runtime fingerprint owns invalidation.
function lazyHandler<Module>(
  load: () => Promise<Module>,
  select: (module: Module) => EffectRuntimeHandler,
): EffectRuntimeHandler {
  let resolved: EffectRuntimeHandler | undefined;
  let loading: Promise<EffectRuntimeHandler> | undefined;
  return async (params) => {
    if (resolved !== undefined) return resolved(params);
    loading ??= load().then(select).then((fn) => {
      resolved = fn;
      loading = undefined;
      return fn;
    });
    return (await loading)(params);
  };
}

export interface EffectRuntimeHandlerContext {
  fingerprint: string;
  /** Physical publication path observed by the managed server, not its caller. */
  readonly infoPath?: string;
  readonly localRuntimeIdentity?: SqliteRuntimeIdentity;
  requestShutdown: () => void;
}

function asObject(value: unknown): JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as JsonObject)
    : {};
}

function settlementStepKind(value: unknown, label: string): SettlementStepKind {
  return requireStringLiteral(
    value,
    SETTLEMENT_STEP_KINDS,
    label,
    `${label} has an unsupported settlement step kind`,
  );
}

function settlementFailureKind(
  value: unknown,
  label: string,
): SettlementFailureKind {
  return requireStringLiteral(
    value,
    SETTLEMENT_FAILURE_KINDS,
    label,
    `${label} has an unsupported settlement failure kind`,
  );
}

function settlementIdentityInput(
  value: unknown,
  label = "identity",
): SettlementIdentityInput {
  const input = requiredObject(value, label);
  return {
    goal_id: requiredString(input.goal_id, `${label}.goal_id`),
    agent_id: requiredString(input.agent_id, `${label}.agent_id`),
    todo_id: optionalString(input.todo_id, `${label}.todo_id`),
    turn_instance_id: requiredString(
      input.turn_instance_id,
      `${label}.turn_instance_id`,
    ),
    replan_obligation_id: optionalString(
      input.replan_obligation_id,
      `${label}.replan_obligation_id`,
    ),
    ...(input.request_subject === undefined ? {} : {request_subject: executionRequestSubject(input.request_subject)}),
    ...(input.work_lane_obligation_id === undefined
      ? {}
      : {
          work_lane_obligation_id: optionalString(
            input.work_lane_obligation_id,
            `${label}.work_lane_obligation_id`,
          ),
        }),
  };
}

function settlementReceiptInput(
  value: unknown,
  label: string,
): SettlementReceipt {
  const receipt = requiredObject(value, label);
  return {
    step_kind: settlementStepKind(receipt.step_kind, `${label}.step_kind`),
    status: requiredString(receipt.status, `${label}.status`),
    effect_id: requiredString(receipt.effect_id, `${label}.effect_id`),
    ...(optionalString(receipt.source_ref, `${label}.source_ref`)
      ? { source_ref: optionalString(receipt.source_ref, `${label}.source_ref`)! }
      : {}),
  };
}

function settlementFailureInput(value: unknown, label: string): SettlementFailure {
  const failure = requiredObject(value, label);
  const details = failure.details === undefined
    ? undefined
    : requiredObject(failure.details, `${label}.details`);
  return {
    kind: settlementFailureKind(failure.kind, `${label}.kind`),
    step_kind: settlementStepKind(failure.step_kind, `${label}.step_kind`),
    reason: requiredString(failure.reason, `${label}.reason`),
    ...(details ? { details } : {}),
  };
}

function settlementResultInput(value: unknown, label: string): SettlementResult {
  const result = requiredObject(value, label);
  if (!Array.isArray(result.receipts)) {
    throw new EffectRuntimeRequestError(`${label}.receipts must be an array`);
  }
  const receipts = result.receipts.map((receipt, index) =>
    settlementReceiptInput(receipt, `${label}.receipts[${index}]`)
  );
  if (result.failure === null) {
    return { value: result.value, receipts, failure: null };
  }
  if (result.value !== null) {
    throw new EffectRuntimeRequestError(`${label} cannot carry both a value and a failure`);
  }
  return {
    value: null,
    receipts,
    failure: settlementFailureInput(result.failure, `${label}.failure`),
  };
}

function turnJournalInspectionRequest(
  value: unknown,
): TurnJournalInspectionRequest {
  const request = requiredObject(value, "turn_journal.inspect params");
  if (
    request.schema_version !==
      "loopx_turn_journal_interpretation_request_v0"
  ) {
    throw new EffectRuntimeRequestError("Turn-journal interpretation request schema mismatch");
  }
  let sessionRecoveryCheck: TurnJournalInspectionRequest["session_recovery_check"] = null;
  if (request.session_recovery_check !== null && request.session_recovery_check !== undefined) {
    const check = requiredObject(
      request.session_recovery_check,
      "turn_journal.inspect session_recovery_check",
    );
    const kind = requiredString(check.kind, "turn_journal.inspect session_recovery_check.kind");
    const outcome = requiredString(
      check.outcome,
      "turn_journal.inspect session_recovery_check.outcome",
    );
    if (kind !== "host_session_binding" || !["passed", "failed"].includes(outcome)) {
      throw new EffectRuntimeRequestError(
        "Turn-journal session recovery check is unsupported",
      );
    }
    sessionRecoveryCheck = {
      kind,
      outcome: outcome as "passed" | "failed",
      ...(typeof check.reason === "string" ? { reason: check.reason } : {}),
    };
  }
  return {
    schema_version: request.schema_version,
    journal: requiredObject(request.journal, "turn_journal.inspect journal"),
    goal_id: requiredString(request.goal_id, "turn_journal.inspect goal_id"),
    agent_id: requiredString(request.agent_id, "turn_journal.inspect agent_id"),
    turn_key: requiredString(request.turn_key, "turn_journal.inspect turn_key"),
    retry_failed: request.retry_failed === true,
    session_recovery_check: sessionRecoveryCheck,
    source_number_tokens: request.source_number_tokens,
  };
}

export function createEffectRuntimeHandlers(
  context: EffectRuntimeHandlerContext,
): ReadonlyMap<string, EffectRuntimeHandler> {
  return new Map<string, EffectRuntimeHandler>([
    [
      "runtime.ping",
      () => ({ ready: true, pid: process.pid, fingerprint: context.fingerprint,
        ...(context.infoPath === undefined ? {} : {info_path: context.infoPath}),
        ...(context.localRuntimeIdentity === undefined
          ? {} : {runtime_identity: context.localRuntimeIdentity}) }),
    ],
    [
      "runtime.shutdown",
      () => {
        context.requestShutdown();
        return { stopped: true };
      },
    ],
    [
      "turn_journal.inspect",
      lazyHandler(() => import("./turn_driver/turn_journal.ts"), ({interpretTurnJournal}) => (params) => interpretTurnJournal(turnJournalInspectionRequest(params))),
    ],
    ["host_failure.retry", lazyHandler(() => import("./turn_driver/host_failure.ts"), ({hostFailureRetryRequest}) => hostFailureRetryRequest)],
    ["host_failure.observe", lazyHandler(() => import("./turn_driver/host_failure.ts"), ({hostFailureObservationRequest}) => hostFailureObservationRequest)],
    ["turn.controller", lazyHandler(() => import("./turn_driver/loop_controller.ts"), ({controllerRequest}) => controllerRequest)],
    ["turn.codex_role_context", lazyHandler(() => import("./turn_driver/turn_journal.ts"),
      ({resolveCodexRoleConfiguration}) => (params) => {
        const request = requiredObject(params, "turn.codex_role_context params");
        return resolveCodexRoleConfiguration(request.predecessor, request.requested, request.operator_input);
      })],
    ["turn_journal.write", lazyHandler(() => import("./turn_driver/turn_journal_effects.ts"), ({commitTurnJournal}) => commitTurnJournal)],
    ["turn_journal.confirm", lazyHandler(() => import("./turn_driver/turn_journal_effects.ts"), ({confirmTurnJournal}) => confirmTurnJournal)],
    ["turn_journal.controller_input", lazyHandler(() => import("./turn_driver/controller_input.ts"), ({queueControllerInput}) => queueControllerInput)],
    ["turn_journal.controller_input.advance", lazyHandler(() => import("./turn_driver/controller_input.ts"), ({advanceControllerInput}) => advanceControllerInput)],
    ["turn_journal.controller_input.project", lazyHandler(() => import("./turn_driver/controller_input.ts"), ({projectControllerInput}) => projectControllerInput)],
    ["turn_journal.find_settlement", lazyHandler(() => import("./turn_driver/turn_journal_query.ts"), ({findTurnJournalBySettlement}) => findTurnJournalBySettlement)],
    ["turn_journal.find_instance", lazyHandler(() => import("./turn_driver/turn_journal_query.ts"), ({findTurnJournalByInstance}) => findTurnJournalByInstance)],
    ["turn_journal.find_instances", lazyHandler(() => import("./turn_driver/turn_journal_query.ts"), ({findTurnJournalsByInstance}) => findTurnJournalsByInstance)],
    ["turn_journal.observed_capabilities", lazyHandler(() => import("./turn_driver/turn_journal_query.ts"), ({readTurnJournalCapabilities}) => readTurnJournalCapabilities)],
    ["todo.read", lazyHandler(() => import("./todos/read_transport.ts"), ({readTodoRuntime}) => readTodoRuntime)],
    ["todo.authority_head.verify", lazyHandler(() => import("./todos/read_transaction.ts"), ({verifyCanonicalTodoAuthorityWitness}) => verifyCanonicalTodoAuthorityWitness)],
    ["todo.succession.project", lazyHandler(() => import("./todos/succession.ts"), ({projectTodoSuccession}) => projectTodoSuccession)],
    ["todo.work_counts.project", lazyHandler(() => import("./todos/summary_lanes.ts"), ({projectLegacyTodoWorkCounts}) => projectLegacyTodoWorkCounts)],
    ["projection.envelope.seal", lazyHandler(() => import("./projection_envelope.ts"), ({sealProjectionEnvelope}) => sealProjectionEnvelope)],
    ["todo.global_readiness.project", lazyHandler(() => import("./todos/decision_scope.ts"), ({projectGlobalTodoReadiness}) => projectGlobalTodoReadiness)],
    ["todo.decision_scope.evaluate", lazyHandler(() => import("./todos/decision_scope.ts"), ({evaluateDecisionScope}) => evaluateDecisionScope)],
    ["agent.capability_gate.evaluate", lazyHandler(() => import("./agents/capability_gate.ts"), ({evaluateCapabilityGate}) => evaluateCapabilityGate)],
    ["agent.supervisor.policy", lazyHandler(() => import("./agents/supervisor_policy.ts"), ({evaluateSupervisorPolicy}) => evaluateSupervisorPolicy)],
    ["runtime.trajectory_hygiene.project", lazyHandler(() => import("./runtime/trajectory_hygiene_policy.ts"), ({evaluateTrajectoryHygienePolicy}) => evaluateTrajectoryHygienePolicy)],
    ["todo.archive.capture_dependencies", lazyHandler(() => Promise.all([import("./todos/archive_capture.ts"), import("./coordination/source_transfer.ts")]), ([{captureArchivedTodoDependencies}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("todo.archive.capture_dependencies", captureArchivedTodoDependencies))],
    ["agent.management_projection.build", lazyHandler(() => import("./agents/management_projection_policy.ts"), ({projectAgentManagement}) => projectAgentManagement)],
    ["agent.management_projection.goals", lazyHandler(() => import("./agents/management_projection_policy.ts"), ({projectAgentGoals}) => projectAgentGoals)],
    ["agent.management_projection.registered_ids", lazyHandler(() => import("./agents/management_projection_policy.ts"), ({projectRegisteredAgentIds}) => projectRegisteredAgentIds)],
    ["coordination.source.project", lazyHandler(() => Promise.all([import("./coordination/source_projection.ts"), import("./coordination/source_transfer.ts")]), ([{projectCoordinationSource}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.source.project", projectCoordinationSource))],
    ["coordination.source.inspect", lazyHandler(() => Promise.all([import("./coordination/cold_source_inspection.ts"), import("./coordination/source_transfer.ts")]), ([{inspectColdCoordinationSource}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.source.inspect", inspectColdCoordinationSource))],
    ["todo.creation_scope.plan", lazyHandler(() => import("./todos/creation_scope.ts"), ({planTodoCreationScope}) => planTodoCreationScope)],
    ["todo.authoring_scope.plan", lazyHandler(() => import("./todos/authoring_scope.ts"), ({planTodoAuthoringScope}) => planTodoAuthoringScope)],
    ["todo.contract_diagnostics.evaluate", lazyHandler(() => import("./todos/authoring_scope.ts"), ({evaluateTodoContractDiagnostics}) => evaluateTodoContractDiagnostics)],
    ["todo.terminal.decide", lazyHandler(() => import("./coordination/todo_lifecycle_decision.ts"), ({evaluateCoordinationTodoTerminalDecision}) => evaluateCoordinationTodoTerminalDecision)],
    ["todo.mutation.decide", lazyHandler(() => import("./coordination/todo_lifecycle_decision.ts"), ({evaluateCoordinationTodoMutationDecision}) => evaluateCoordinationTodoMutationDecision)],
    ["todo.ownership_gate.decide", lazyHandler(() => import("./coordination/todo_lifecycle_decision.ts"), ({evaluateTodoOwnershipGate}) => evaluateTodoOwnershipGate)],
    ["todo.archive.select", lazyHandler(() => import("./coordination/todo_archive_selection.ts"), ({evaluateCoordinationTodoArchiveSelection}) => evaluateCoordinationTodoArchiveSelection)],
    ["todo.successor.derive", lazyHandler(() => import("./coordination/todo_successor_derivation.ts"), ({evaluateCoordinationTodoSuccessorDerivation}) => evaluateCoordinationTodoSuccessorDerivation)],
    ["todo.resume_condition.evaluate", lazyHandler(() => import("./todos/resume_condition.ts"), ({evaluateTodoResumeConditionsFromSource}) => evaluateTodoResumeConditionsFromSource)],
    ["goal.fallback_disposition.project", lazyHandler(() => import("./goals/goal_frontier/fallback_disposition.ts"), ({projectFallbackDisposition}) => projectFallbackDisposition)],
    ["goal.replan_rules.evaluate", lazyHandler(() => import("./goals/goal_frontier/replan_rules_policy.ts"), ({evaluateGoalFrontierReplanRules}) => evaluateGoalFrontierReplanRules)],
    ["todo.resume_planning.project", lazyHandler(() => import("./todos/resume_planning.ts"), ({projectTodoResumePlanning}) => projectTodoResumePlanning)],
    ["todo.quota_planning.project", lazyHandler(
      () => Promise.all([import("./todos/quota_selection.ts"), import("./todos/read_transaction.ts")]),
      ([{projectTodoQuotaPlanning}, {projectCanonicalQuotaBatch}]) =>
        (params) => params?.schema_version === "todo_quota_planning_batch_v0"
          ? projectCanonicalQuotaBatch(params)
          : projectTodoQuotaPlanning(params),
    )],
    ["todo.frontier_revision.project", lazyHandler(() => import("./todos/frontier_revision.ts"), ({projectAdvancementFrontier}) => projectAdvancementFrontier)],
    ["goal.long_todo_chain.evaluate", lazyHandler(() => import("./todos/frontier_revision.ts"), ({evaluateLongTodoChain}) => evaluateLongTodoChain)],
    ["scheduler.state_transition.evaluate", lazyHandler(() => import("./scheduler/state_transition_rules.ts"), ({evaluateSchedulerStateTransition}) => evaluateSchedulerStateTransition)],
    ["scheduler.automation_liveness.evaluate", lazyHandler(() => import("./scheduler/automation_liveness_policy.ts"), ({evaluateAutomationLivenessPolicy}) => evaluateAutomationLivenessPolicy)],
    ["scheduler.hint.project", lazyHandler(() => import("./scheduler/hint.ts"), ({projectSchedulerHint}) => projectSchedulerHint)],
    ["quota.spend_ceiling.manage", lazyHandler(() => import("./quota/spend_ceiling.ts"), ({manageSpendCeiling}) => manageSpendCeiling)],
    ["quota.automation_cadence.manage", lazyHandler(() => import("./quota/automation_cadence.ts"), ({manageAutomationCadence}) => manageAutomationCadence)],
    ["quota.automation_cadence.admit", lazyHandler(() => import("./quota/automation_cadence.ts"), ({admitAutomationStart}) => admitAutomationStart)],
    ["quota.automation_cadence.confirm_start", lazyHandler(() => import("./quota/automation_cadence.ts"), ({confirmAutomationStart}) => confirmAutomationStart)],
    ["scheduler.state.evaluate", lazyHandler(() => import("./scheduler/state_store.ts"), ({evaluateSchedulerStateOperation}) => evaluateSchedulerStateOperation)],
    ["scheduler.state.load", lazyHandler(() => import("./scheduler/state_store.ts"), ({loadSchedulerState}) => loadSchedulerState)],
    ["scheduler.state.write", lazyHandler(() => import("./scheduler/state_store.ts"), ({writeSchedulerState}) => writeSchedulerState)],
    ["turn.delivery_route.evaluate", lazyHandler(() => import("./turn_driver/delivery_continuity.ts"), ({evaluateDeliveryRoute}) => evaluateDeliveryRoute)],
    ["work_item.action_portfolio.project", lazyHandler(() => import("./work_items/action_portfolio.ts"), ({projectQuotaActionPortfolio}) => projectQuotaActionPortfolio)],
    ["work_item.action_selection.qualify", lazyHandler(() => import("./work_items/action_portfolio.ts"), ({qualifyActionSelection}) => qualifyActionSelection)],
    ["work_item.action_selection.admission.project", lazyHandler(() => import("./work_items/action_selection_admission.ts"), ({projectCurrentActionSelectionAdmission}) => projectCurrentActionSelectionAdmission)],
    ["work_item.action_selection.recovery.project", lazyHandler(() => import("./work_items/action_selection_admission.ts"), ({projectActionSelectionRecovery}) => projectActionSelectionRecovery)],
    [
      "work_item.action_selection.reconcile_retained",
      lazyHandler(() => import("./work_items/action_portfolio.ts"), ({reconcileRetainedActionSelection}) => reconcileRetainedActionSelection),
    ],
    ["todo.context.page", lazyHandler(() => import("./todos/context_projection.ts"), ({projectTodoContextPage}) => projectTodoContextPage)],
    ["todo.markdown.render", lazyHandler(() => import("./todos/markdown_policy.ts"), ({evaluateTodoMarkdownRender}) => evaluateTodoMarkdownRender)],
    ["work_item.task_graph.status", lazyHandler(() => import("./work_items/task_graph.ts"), ({projectStatusTaskGraph}) => projectStatusTaskGraph)],
    ["work_item.task_graph.goal_topology", lazyHandler(() => import("./work_items/task_graph.ts"), ({projectGoalTaskMap}) => projectGoalTaskMap)],
    ["work_item.refresh_recommendation.resolve", lazyHandler(() => import("./work_items/refresh_recommendation.ts"), ({resolveRefreshRecommendation}) => resolveRefreshRecommendation)],
    ["work_item.refresh_recommendation.lane", lazyHandler(() => import("./work_items/refresh_recommendation.ts"), ({resolveLaneRecommendation}) => resolveLaneRecommendation)],
    ["work_item.delivery_history.project", lazyHandler(() => import("./work_items/delivery_history.ts"), ({projectDeliveryHistory}) => projectDeliveryHistory)],
    ["work_item.delivery_response.project", lazyHandler(() => import("./work_items/delivery_history.ts"), ({projectDeliveryResponse}) => projectDeliveryResponse)],
    ["work_item.autonomous_replan_ack_history.project", lazyHandler(() => import("./work_items/autonomous_replan_ack_history_policy.ts"), ({evaluateAutonomousReplanAckHistoryPolicy}) => evaluateAutonomousReplanAckHistoryPolicy)],
    ["work_item.goal_route_hint.project", lazyHandler(() => import("./work_items/goal_route_hint_policy.ts"), ({projectGoalRouteHint}) => projectGoalRouteHint)],
    ["goal.vision_checkpoint.evaluate", lazyHandler(() => import("./goals/vision_checkpoint.ts"), ({buildVisionCheckpoint}) => buildVisionCheckpoint)],
    ["goal.checkpoint_read_context.resolve", lazyHandler(() => import("./goals/checkpoint_authority.ts"), ({resolveCheckpointReadContext}) => resolveCheckpointReadContext)],
    ["goal.checkpoint_read_context.commit", lazyHandler(() => import("./goals/checkpoint_commit.ts"), ({commitCheckpoint}) => commitCheckpoint)],
    ["goal.checkpoint_read_context.inspect_replay", lazyHandler(() => import("./goals/checkpoint_commit.ts"), ({inspectCheckpointReplay}) => inspectCheckpointReplay)],
    ["goal.vision_wait.project", lazyHandler(() => import("./goals/vision_wait_coverage.ts"), ({projectGoalVisionWaitState}) => projectGoalVisionWaitState)],
    ["goal.shared_goal_alignment.project", lazyHandler(() => import("./goals/shared_goal_alignment.ts"), ({projectSharedGoalAlignment}) => projectSharedGoalAlignment)],
    ["goal.shared_goal_alignment.read", lazyHandler(() => import("./goals/shared_goal_governance_runtime.ts"), ({readSharedGoalAlignmentRuntime}) => readSharedGoalAlignmentRuntime)],
    ["goal.shared_goal_work_source.read", lazyHandler(() => import("./goals/shared_goal_governance_runtime.ts"), ({readSharedGoalWorkSourceRuntime}) => readSharedGoalWorkSourceRuntime)],
    ["goal.peer_coordination_digest.project", lazyHandler(() => import("./goals/peer_coordination_digest.ts"), ({projectPeerCoordinationDigest}) => projectPeerCoordinationDigest)],
    ["goal.amendment.execute", lazyHandler(() => import("./goals/goal_amendment_authority.ts"), ({goalAmendmentLocal}) => goalAmendmentLocal)],
    ["goal.direction.execute", lazyHandler(() => import("./goals/direction_authority.ts"), ({directionLocal}) => directionLocal)],
    ["goal.amendment_proposal.admit", lazyHandler(() => import("./goals/goal_amendment_proposal.ts"), ({admitGoalAmendmentProposal}) => admitGoalAmendmentProposal)],
    ["goal.amendment_proposal.submit", lazyHandler(() => import("./goals/shared_goal_governance_runtime.ts"), ({submitGoalAmendmentProposalRuntime}) => submitGoalAmendmentProposalRuntime)],
    ["goal.amendment_proposal.journal", lazyHandler(() => import("./goals/shared_goal_governance_runtime.ts"), ({readGoalAmendmentProposalJournalRuntime}) => readGoalAmendmentProposalJournalRuntime)],
    ["goal.source_session.bind.decide", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideProjectSessionBind}) => decideProjectSessionBind)],
    ["goal.source_session.unbind.decide", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideProjectSessionUnbind}) => decideProjectSessionUnbind)],
    ["goal.thread_binding.route.decide", lazyHandler(() => import("./goals/thread_binding_route.ts"), ({decideThreadBindingRoute}) => decideThreadBindingRoute)],
    ["goal.source_session.recreate.decide", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideGoalRecreation}) => decideGoalRecreation)],
    ["goal.source_session.turn_effect.admit", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideSourceTurnEffectAdmission}) => decideSourceTurnEffectAdmission)],
    ["goal.source_session.turn_effect.resolve_absent", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideSourceTurnEffectAbsentResolution}) => decideSourceTurnEffectAbsentResolution)],
    ["goal.source_session.turn_effect.release", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideSourceTurnEffectRelease}) => decideSourceTurnEffectRelease)],
    ["goal.source_session.turn_effect.gate", lazyHandler(() => import("./goals/source_session_lifetime.ts"), ({decideSourceTurnEffectGate}) => decideSourceTurnEffectGate)],
    ["goal.first_party_host_runtime.decide", lazyHandler(() => import("./goals/first_party_host_runtime.ts"), ({decideFirstPartyHostRuntime}) => decideFirstPartyHostRuntime)],
    ["goal.chat_session.lifecycle.decide", lazyHandler(() => import("./goals/chat_session_lifecycle.ts"), ({decideChatSessionLifecycle}) => decideChatSessionLifecycle)],
    ["goal.task.validation_plan", lazyHandler(() => import("./goals/task_validation_plan.ts"), ({canonicalTaskValidationPlan}) => canonicalTaskValidationPlan)],
    ["goals.goal_channel_projection.policy", lazyHandler(() => import("./goals/goal_channel_projection_policy.ts"), ({evaluateGoalChannelProjectionPolicy}) => evaluateGoalChannelProjectionPolicy)],
    ["status.diagnose_projection.project", lazyHandler(() => import("./status/diagnose_projection_policy.ts"), ({evaluateDiagnoseProjectionPolicy}) => evaluateDiagnoseProjectionPolicy)],
    ["goal.acceptance.oracle.plan", lazyHandler(() => import("./goals/acceptance_oracle.ts"), ({planAcceptanceOracle}) => planAcceptanceOracle)],
    ["goal.acceptance.oracle.observe", lazyHandler(() => import("./goals/acceptance_oracle.ts"), ({observeAcceptanceOracles}) => observeAcceptanceOracles)],
    ["goal.acceptance.handoff", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({handoffLocalGoalAcceptanceOutcomes}) => handoffLocalGoalAcceptanceOutcomes)],
    ["goal.acceptance.refine", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({refineLocalGoalAcceptanceOutcome}) => refineLocalGoalAcceptanceOutcome)],
    ["goal.acceptance.objective", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({updateLocalGoalObjective}) => updateLocalGoalObjective)],
    ["goal.acceptance.inspect", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({inspectLocalGoalAcceptance}) => inspectLocalGoalAcceptance)],
    ["goal.acceptance.configure", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({commitLocalGoalAcceptance}) => commitLocalGoalAcceptance)],
    ["goal.acceptance.verify.commit", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({commitLocalGoalAcceptanceVerification}) => commitLocalGoalAcceptanceVerification)],
    ["goal.acceptance.lifecycle.transition", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({commitLocalGoalAcceptanceLifecycleTransition}) => commitLocalGoalAcceptanceLifecycleTransition)],
    ["goal.acceptance.tree", lazyHandler(() => import("./goals/acceptance_authority.ts"), ({mutateLocalGoalAcceptanceTree}) => mutateLocalGoalAcceptanceTree)],
    ["goal.lifecycle_board.project", lazyHandler(() => import("./goals/lifecycle_board_policy.ts"), ({evaluateGoalLifecycleBoardPolicy}) => evaluateGoalLifecycleBoardPolicy)],
    ["goal.orphaned_state.evaluate", lazyHandler(() => import("./goals/orphaned_goal_state_policy.ts"), ({evaluateOrphanedGoalStatePolicy}) => evaluateOrphanedGoalStatePolicy)],
    ["agent.delivery_workspace.evaluate", lazyHandler(() => import("./agents/delivery_workspace.ts"), ({evaluateDeliveryWorkspace}) => evaluateDeliveryWorkspace)],
    [
      "quota.delivery_workspace_causality.evaluate",
      lazyHandler(() => import("./quota/settlement_workspace_causality.ts"), ({evaluateDeliveryWorkspaceCausality}) => evaluateDeliveryWorkspaceCausality),
    ],
    [
      "quota.slot_preview.evaluate",
      lazyHandler(() => import("./quota/slot_preview_policy.ts"), ({evaluateSlotPreviewPolicy}) => evaluateSlotPreviewPolicy),
    ],
    [
      "quota.blocked_transition_notice.evaluate",
      lazyHandler(
        () => import("./quota/blocked_transition_notice_policy.ts"),
        ({evaluateBlockedTransitionNoticePolicy}) => evaluateBlockedTransitionNoticePolicy,
      ),
    ],
    ["quota.spend.commit", lazyHandler(() => import("./quota/spend_commit.ts"), ({evaluateQuotaSpendCommit}) => evaluateQuotaSpendCommit)],
    ["quota.void.commit", lazyHandler(() => import("./quota/void_commit.ts"), ({evaluateQuotaVoidCommit}) => evaluateQuotaVoidCommit)],
    ["quota.settlement.read", lazyHandler(() => import("./quota/settlement_readback.ts"), ({readQuotaSettlement}) => readQuotaSettlement)],
    ["quota.causal_wait_lease.retire", lazyHandler(() => import("./quota/causal_wait_lease_retirement.ts"), ({retireSettledCausalWaitLease}) => retireSettledCausalWaitLease)],
    ["quota.execution_loss_closeout.commit", lazyHandler(() => import("./quota/execution_loss_closeout.ts"), ({commitExecutionLossCloseout}) => commitExecutionLossCloseout)],
    ["quota.side_effect_free_turn_archival.commit", lazyHandler(() => import("./quota/side_effect_free_turn_archival.ts"), ({commitSideEffectFreeTurnArchival}) => commitSideEffectFreeTurnArchival)],
    ["quota.heartbeat_receipt.select", lazyHandler(() => import("./quota/heartbeat_receipt_identity.ts"), ({projectHeartbeatReceiptSelection}) => projectHeartbeatReceiptSelection)],
    ["quota.semantic_replan_guard.validate", lazyHandler(() => import("./quota/semantic_replan_guard.ts"), ({validateSemanticReplanGuard}) => validateSemanticReplanGuard)],
    [
      "quota.prior_host_turn_closeout.preflight",
      lazyHandler(() => import("./quota/unsettled_host_turn_recovery.ts"), ({preflightPriorHostTurnCloseout}) => preflightPriorHostTurnCloseout),
    ],
    [
      "quota.unsettled_host_turn_recovery.read",
      lazyHandler(() => import("./quota/unsettled_host_turn_recovery.ts"), ({readUnsettledHostTurnRecovery}) => readUnsettledHostTurnRecovery),
    ],
    ["turn.measure_ordinary_tokens", lazyHandler(() => import("./measure-adapter.ts"), ({measure}) => measure)],
    ["quota.turn_envelope.evaluate", lazyHandler(() => import("./quota/turn_envelope.ts"), ({evaluateTurnEnvelope}) => evaluateTurnEnvelope)],
    ["quota.heartbeat_guidance.build", lazyHandler(() => import("./quota/heartbeat_guidance_policy.ts"), ({buildHeartbeatRecommendationPolicy}) => buildHeartbeatRecommendationPolicy)],
    ["quota.heartbeat_guidance.action_selection_recovery", lazyHandler(() => import("./quota/heartbeat_guidance_policy.ts"), ({buildActionSelectionRecoveryRecommendationPolicy}) => buildActionSelectionRecoveryRecommendationPolicy)],
    ["quota.run_decision", lazyHandler(() => import("./quota/run_decision.ts"), ({admitQuotaRunDecision}) => admitQuotaRunDecision)],
    ["quota.workspace_guard_stall.evaluate", lazyHandler(() => import("./quota/workspace_guard_stall.ts"), ({evaluateWorkspaceGuardStall}) => evaluateWorkspaceGuardStall)],
    ["quota.scoped_override.project", lazyHandler(() => import("./quota/scoped_override.ts"), ({projectScopedOverride}) => projectScopedOverride)],
    ["task_lease.acquire.native", lazyHandler(() => import("./work_items/task_lease_acquire.ts"), ({executeTaskLeaseAcquire}) => executeTaskLeaseAcquire)],
    ["task_lease.inspect.native", lazyHandler(() => import("./work_items/task_lease_inspection.ts"), ({inspectTaskLease}) => inspectTaskLease)],
    ["task_lease.lifecycle.native", lazyHandler(() => import("./work_items/task_lease_lifecycle.ts"), ({executeTaskLeaseLifecycle}) => executeTaskLeaseLifecycle)],
    ["coordination.runtime_shadow.bootstrap", lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{bootstrapCoordinationRuntimeShadow}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.bootstrap", bootstrapCoordinationRuntimeShadow))],
    ["coordination.runtime_shadow.commit", lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{commitCoordinationRuntimeShadow}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.commit", commitCoordinationRuntimeShadow))],
    ["coordination.runtime_shadow.inspect", lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{inspectCoordinationRuntimeShadow}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.inspect", inspectCoordinationRuntimeShadow))],
    ["coordination.runtime_shadow.qualify", lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{qualifyCoordinationRuntimeShadow}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.qualify", qualifyCoordinationRuntimeShadow))],
    [
      "coordination.runtime_shadow.todo_read_candidate",
      lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{readCoordinationRuntimeShadowTodoCandidate}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.todo_read_candidate", readCoordinationRuntimeShadowTodoCandidate)),
    ],
    ["coordination.runtime_shadow.rollback", lazyHandler(() => Promise.all([import("./coordination/runtime_shadow.ts"), import("./coordination/source_transfer.ts")]), ([{rollbackCoordinationRuntimeShadow}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.runtime_shadow.rollback", rollbackCoordinationRuntimeShadow))],
    ["coordination.local_authority.promote", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({promoteLocalCoordinationAuthority}) => promoteLocalCoordinationAuthority)],
    ["coordination.authority_archive.manage", lazyHandler(() => import("./coordination/local_authority_archive.ts"), ({manageLocalAuthorityArchive}) => manageLocalAuthorityArchive)],
    ["configuration.backup", lazyHandler(() => import("./configuration_backup.ts"), ({configurationBackupOperation}) => configurationBackupOperation)],
    ["runtime.checkpoint_artifacts", lazyHandler(() => import("./runtime/checkpoint_artifacts.ts"), ({checkpointArtifacts}) => checkpointArtifacts)],
    ["runtime.reward_rendering.project", lazyHandler(() => import("./runtime/reward_rendering_policy.ts"), ({evaluateRewardRenderingPolicy}) => evaluateRewardRenderingPolicy)],
    ["runtime.run_context_retention.project", lazyHandler(() => import("./runtime/run_context_retention_policy.ts"), ({evaluateRunContextRetentionPolicy}) => evaluateRunContextRetentionPolicy)],
    ["state.recovery.archive.verify", lazyHandler(() => import("./state_recovery.ts"), ({verifyStateRecoveryArchive}) => verifyStateRecoveryArchive)],
    ["state.recovery.manifest.verify", lazyHandler(() => import("./state_recovery.ts"), ({verifyStateRecoveryManifest}) => verifyStateRecoveryManifest)],
    ["state.recovery.audit.readback", lazyHandler(() => import("./state_recovery.ts"), ({verifySavedStateRecoveryAudit}) => verifySavedStateRecoveryAudit)],
    ["coordination.sqlite_backup.snapshot", lazyHandler(() => import("./coordination/sqlite_backup.ts"), ({snapshotSqliteBackup}) => snapshotSqliteBackup)],
    ["coordination.authority_backup.capture", lazyHandler(() => import("./coordination/authority_backup.ts"), ({captureAuthorityBackup}) => captureAuthorityBackup)],
    ["coordination.local_authority.new_goal_storage", lazyHandler(() => import("./coordination/local_authority_defaults.ts"), ({manageNewGoalStorage}) => manageNewGoalStorage)],
    ["coordination.local_authority.promotion_review", lazyHandler(() => Promise.all([import("./coordination/local_authority_runtime.ts"), import("./coordination/source_transfer.ts")]), ([{reviewLocalCoordinationAuthorityPromotion}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.local_authority.promotion_review", reviewLocalCoordinationAuthorityPromotion))],
    ["coordination.local_authority.promotion_reviewed", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({executeReviewedCoordinationPromotion}) => executeReviewedCoordinationPromotion)],
    ["coordination.local_authority.todo_continuation", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({continueLocalTodo}) => continueLocalTodo)],
    ["coordination.local_authority.todo_claim", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({claimLocalCoordinationTodo}) => claimLocalCoordinationTodo)],
    ["coordination.local_authority.todo_create", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({createLocalCoordinationTodo}) => createLocalCoordinationTodo)],
    ["work_items.team_plan.preview", lazyHandler(() => import("./work_items/team_plan.ts"), ({previewTeamPlan}) => previewTeamPlan)],
    ["work_items.team_plan.plan", lazyHandler(() => import("./work_items/team_plan.ts"), ({planTeamTransaction}) => planTeamTransaction)],
    ["work_items.team_plan.identity", lazyHandler(() => import("./work_items/team_plan.ts"), ({teamTransactionIdentity}) => value => teamTransactionIdentity(requiredObject(value, "team plan request")))],
    ["work_items.team_plan.commit", lazyHandler(() => import("./work_items/team_plan_authority.ts"), ({commitLocalTeamPlan}) => commitLocalTeamPlan)],
    ["coordination.local_authority.todo_update", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({updateLocalCoordinationTodo}) => updateLocalCoordinationTodo)],
    ["coordination.local_authority.monitor_poll", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({pollLocalCoordinationMonitor}) => pollLocalCoordinationMonitor)],
    ["coordination.local_authority.handoff_mode_set", lazyHandler(() => import("./coordination/handoff_mode_runtime.ts"), ({setLocalHandoffMode}) => setLocalHandoffMode)],
    ["coordination.local_authority.handoff_mode_migrate", lazyHandler(() => import("./coordination/handoff_mode_runtime.ts"), ({migrateLocalHandoffMode}) => migrateLocalHandoffMode)],
    ["coordination.local_authority.todo_terminal", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({terminalLifecycleLocalCoordinationTodo}) => terminalLifecycleLocalCoordinationTodo)],
    ["coordination.local_authority.todo_archive", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({archiveLocalCoordinationTodos}) => archiveLocalCoordinationTodos)],
    ["coordination.local_authority.todo_archive_ack", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({acknowledgeLocalCoordinationTodoArchive}) => acknowledgeLocalCoordinationTodoArchive)],
    ["coordination.local_authority.todo_read", lazyHandler(() => import("./coordination/local_authority_read.ts"), ({readLocalCoordinationTodo}) => readLocalCoordinationTodo)],
    ["coordination.local_authority.todo_commit_current", lazyHandler(() => import("./coordination/local_authority_read.ts"), ({readLocalCoordinationTodoCommitCurrent}) => readLocalCoordinationTodoCommitCurrent)],
    ["agent.directory.policy", lazyHandler(() => import("./agents/directory_policy.ts"), ({evaluateAgentDirectoryPolicy}) => evaluateAgentDirectoryPolicy)],
    ["agents.scope.evaluate", lazyHandler(() => import("./agents/agent_scope_policy.ts"), ({evaluateAgentScopePolicy}) => evaluateAgentScopePolicy)],
    ["agents.profile.patch_preferences", lazyHandler(() => import("./agents/routing_preferences.ts"), ({projectAgentPreferencePatch}) => projectAgentPreferencePatch)],
    ["coordination.local_authority.operation_receipt", lazyHandler(() => import("./coordination/local_authority_read.ts"), ({readLocalCoordinationOperationReceipt}) => readLocalCoordinationOperationReceipt)],
    ["coordination.local_authority.todo_source", lazyHandler(() => import("./coordination/local_authority_read.ts"), ({readLocalCoordinationTodoSource}) => readLocalCoordinationTodoSource)],
    ["coordination.local_authority.ownership_observation", lazyHandler(() => import("./coordination/local_authority_runtime.ts"), ({observeLocalCoordinationOwnership}) => observeLocalCoordinationOwnership)],
    ["coordination.local_authority.todo_snapshot_page", lazyHandler(() => import("./coordination/canonical_snapshot_page.ts"), ({readCanonicalSnapshotPage}) => readCanonicalSnapshotPage)],
    ["coordination.local_authority.todo_snapshot", lazyHandler(() => import("./coordination/canonical_snapshot_page.ts"), ({readCanonicalSnapshot}) => readCanonicalSnapshot)],
    ["coordination.local_authority.todo_list", lazyHandler(() => import("./coordination/local_authority_read.ts"), ({listLocalCoordinationTodos}) => listLocalCoordinationTodos)],
    [
      "coordination.local_authority.legacy_write_check",
      lazyHandler(() => import("./coordination/legacy_writer_fence.ts"), ({checkLegacyCoordinationWriteAllowed}) => checkLegacyCoordinationWriteAllowed),
    ],
    ["task_lease.write_scopes.overlap", lazyHandler(() => import("./work_items/task_lease_acquire_decision.ts"), ({evaluateTaskLeaseWriteScopesOverlap}) => evaluateTaskLeaseWriteScopesOverlap)],
    ["quota.task_orchestration.admit", lazyHandler(() => import("./quota/adaptive_children.ts"), ({admitAdaptiveChildren}) => admitAdaptiveChildren)],
    ["quota.write_scope_coverage", lazyHandler(() => import("./work_items/task_lease_acquire_decision.ts"), ({evaluateWriteScopeCoverage}) => evaluateWriteScopeCoverage)],
    ["quota.monitor_poll.commit", lazyHandler(() => import("./quota/monitor_poll_commit.ts"), ({evaluateQuotaMonitorPollCommit}) => evaluateQuotaMonitorPollCommit)],
    ["quota.selected_todo.project", lazyHandler(() => import("./quota/selected_todo_projection_policy.ts"), ({evaluateSelectedTodoProjectionPolicy}) => evaluateSelectedTodoProjectionPolicy)],
    ["quota.stall_repair.evaluate", lazyHandler(() => import("./quota/stall_repair_policy.ts"), ({evaluateQuotaStallRepairPolicy}) => evaluateQuotaStallRepairPolicy)],
    ["presentation.global_risks.project", lazyHandler(() => import("./presentation/global_risk_read.ts"), ({projectGlobalRisks}) => projectGlobalRisks)],
    ["presentation.global_summary.project", lazyHandler(() => import("./presentation/global_manager_read.ts"), ({projectGlobalSummary}) => projectGlobalSummary)],
    ["presentation.global_gates.project", lazyHandler(() => import("./presentation/global_manager_read.ts"), ({projectGlobalGates}) => projectGlobalGates)],
    ["operation.managed_binding.current", lazyHandler(() => import("./work_items/operation_agent_handoff.ts"), ({managedOperationBindingCurrent}) => managedOperationBindingCurrent)],
    ["operation.managed_transport.project", lazyHandler(() => import("./work_items/operation_agent_handoff.ts"), ({projectManagedOperationTransport}) => projectManagedOperationTransport)],
    ["operation.agent_handoff.plan", lazyHandler(() => import("./work_items/operation_agent_handoff.ts"), ({planAgentOperationHandoff}) => planAgentOperationHandoff)],
    ["operation.agent_handoff.inbox", lazyHandler(() => import("./work_items/operation_agent_handoff.ts"), ({projectAgentOperationInbox}) => projectAgentOperationInbox)],
    ["scheduler.monitor_batch.replay", lazyHandler(() => import("./scheduler/monitor_batch.ts"), ({replayLegacyMonitorBatch}) => replayLegacyMonitorBatch)],
    ["scheduler.monitor_target.select", lazyHandler(() => import("./scheduler/monitor_successor.ts"), ({selectMonitorTodoRequest}) => selectMonitorTodoRequest)],
    ["coordination.runtime_shadow.outbox_read", lazyHandler(() => import("./coordination/local_authority_shadow.ts"), ({readLocalAuthorityShadow}) => readLocalAuthorityShadow)],
    ["coordination.cold_source.import", lazyHandler(() => Promise.all([import("./coordination/cold_source_import.ts"), import("./coordination/source_transfer.ts")]), ([{executeColdSourceImport}, {withCoordinationSourceTransfer}]) => withCoordinationSourceTransfer("coordination.cold_source.import", executeColdSourceImport))],
    [
      "effect.interpret_quota",
      (params) => interpretQuotaShouldRunPacket(
        asObject(params.packet),
        asObject(params.identity),
      ),
    ],
    [
      "effect.interpret_turn_result",
      (params) => interpretTurnResultPacket(
        asObject(params.packet),
        asObject(params.identity),
      ),
    ],
    [
      "capability_hook.agent_context.describe",
      lazyHandler(() => import("./subagent_context.ts"), ({describeSubagentContext}) => () => describeSubagentContext()),
    ],
    [
      "capability_hook.agent_context.project",
      lazyHandler(() => import("./goal_agent_context.ts"), ({evaluateGoalAgentContext}) => (params) => evaluateGoalAgentContext(params)),
    ],
    [
      "capability.improvement.inspect",
      lazyHandler(() => import("./capabilities/goal_capability_organization.ts"), ({inspectImprovementPolicy}) => (params) => inspectImprovementPolicy(params.policy)),
    ],
    [
      "capability.improvement.configuration",
      lazyHandler(() => import("./capabilities/goal_capability_organization.ts"), ({planImprovementConfiguration}) => (params) => planImprovementConfiguration(params)),
    ],
    [
      "capability_hook.interaction_projection.validate_registration",
      lazyHandler(() => import("./capability_hooks.ts"), ({validateInteractionProjectionHookRegistration}) => (params) => validateInteractionProjectionHookRegistration(
        params.registration,
      )),
    ],
    [
      "capability_hook.interaction_projection.validate",
      lazyHandler(() => import("./capability_hooks.ts"), ({validateInteractionProjectionHookInvocation}) => (params) => validateInteractionProjectionHookInvocation({
        registration: params.registration,
        result: params.result,
      })),
    ],
    [
      "capability_hook.turn_start.validate_registration",
      lazyHandler(() => import("./capability_hooks.ts"), ({validateTurnStartHookRegistration}) => (params) => validateTurnStartHookRegistration(params.registration)),
    ],
    ["capability_hook.turn_context.validate_registration", lazyHandler(() => import("./turn_driver/capability_context.ts"),
      ({validateTurnContextRegistration}) => (params) => validateTurnContextRegistration(params.registration))],
    ["capability_hook.turn_context.validate", lazyHandler(() => import("./turn_driver/capability_context.ts"),
      ({validateTurnContextContribution}) => validateTurnContextContribution)],
    ["capability_hook.turn_context.project", lazyHandler(() => import("./turn_driver/capability_context.ts"),
      ({projectTurnContext}) => projectTurnContext)],
    [
      "capability_hook.turn_start.validate",
      lazyHandler(() => import("./capability_hooks.ts"), ({validateTurnStartHookInvocation}) => (params) => validateTurnStartHookInvocation({
        registration: params.registration,
        result: params.result,
      })),
    ],
    [
      "capability_hook.post_writeback.transaction",
      lazyHandler(() => import("./post_writeback_hook_transaction.ts"), ({evaluatePostWritebackHookTransaction}) => evaluatePostWritebackHookTransaction),
    ],
    ["collaboration.delegation.binding", lazyHandler(() => import("./collaboration/delegation.ts"), ({selectDelegationBinding}) => selectDelegationBinding)],
    ["collaboration.delegation.source_replay", lazyHandler(() => import("./collaboration/delegation.ts"), ({verifyDelegationSourceReplay}) => verifyDelegationSourceReplay)],
    ["collaboration.delegation.request_decision", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationRequestDecision}) => delegationRequestDecision)],
    ["collaboration.delegation.request_subject", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationRequestSubject}) => params => delegationRequestSubject(requiredObject(params.entry, "request entry"), requiredObject(params.binding, "binding"), params.expected))],
    ["collaboration.delegation.turn_context", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationTurnWorkContext}) => delegationTurnWorkContext)],
    ["turn.selection.rejection", lazyHandler(() => import("./turn_driver/selection_rejection.ts"), ({projectTurnSelectionRejection}) => projectTurnSelectionRejection)],
    ["collaboration.delegation.preflight", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationPreflight}) => delegationPreflight)],
    ["collaboration.delegation.validation_plan", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationValidationPlan}) => delegationValidationPlan)],
    ["collaboration.delegation.validation_failure", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationValidationFailure}) => delegationValidationFailure)],
    ["collaboration.delegation.checked_artifacts", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationCheckedArtifacts}) => delegationCheckedArtifacts)],
    ["collaboration.delegation.inventory_query", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationInventoryQuery}) => delegationInventoryQuery)],
    ["collaboration.delegation.inventory_page", lazyHandler(() => import("./collaboration/delegation.ts"), ({delegationInventoryPage}) => delegationInventoryPage)],
    ["collaboration.conversation.scope", lazyHandler(() => import("./collaboration/conversation_scope.ts"), ({resolveConversationScope}) => resolveConversationScope)],
    ["status.agent_lane_projection.compact", lazyHandler(() => import("./status/agent_lane_projection_policy.ts"), ({compactAgentLaneStatusPayload}) => compactAgentLaneStatusPayload)],
    ["status.agent_lane_projection.members", lazyHandler(() => import("./status/agent_lane_projection_policy.ts"), ({projectAgentLaneMembers}) => projectAgentLaneMembers)],
    ["collaboration.project.return_route", lazyHandler(() => import("./collaboration/semantic_request.ts"), ({verifyOriginalConversationReturnRoute}) => verifyOriginalConversationReturnRoute)],
    ["collaboration.project.session_identity", lazyHandler(() => import("./collaboration/conversation_scope.ts"), ({projectConversationIdentity}) => projectConversationIdentity)],
    ["collaboration.source.context_authority", lazyHandler(() => import("./collaboration/source_grants.ts"), ({resolveSourceContextAuthority}) => resolveSourceContextAuthority)],
    ["collaboration.source.ingress", lazyHandler(() => import("./collaboration/source_grants.ts"), ({validateSourceIngress}) => validateSourceIngress)],
    ["collaboration.source.execution_bindings", lazyHandler(() => import("./collaboration/source_grants.ts"), ({sourceExecutionBindings}) => sourceExecutionBindings)],
    ["collaboration.delegation.observe", lazyHandler(() => import("./collaboration/delegation.ts"), ({transitionDelegationObservation}) => transitionDelegationObservation)],
    ["collaboration.delegation.observe_wake", lazyHandler(() => import("./collaboration/delegation.ts"), ({decideDelegationWakeObservation}) => decideDelegationWakeObservation)],
    ["collaboration.delegation.recover_validated_settlement", lazyHandler(() => import("./collaboration/delegation.ts"), ({recoverValidatedDelegationSettlement}) => recoverValidatedDelegationSettlement)],
    ["collaboration.delegation.stop", lazyHandler(() => import("./collaboration/delegation.ts"), ({decideDelegationStop}) => decideDelegationStop)],
    ["collaboration.delegation.revalidated", lazyHandler(() => import("./collaboration/delegation.ts"), ({recoverRevalidatedDelegation}) => recoverRevalidatedDelegation)],
    ["progress_review.evidence_scope", lazyHandler(() => import("./work_items/progress_review_evidence.ts"), ({progressReviewEvidenceScope}) => progressReviewEvidenceScope)],
    ["progress_review.context.qualify", lazyHandler(() => import("./work_items/progress_review_evidence.ts"), ({qualifyProgressReviewContext}) => qualifyProgressReviewContext)],
    ["progress_review.criterion_basis", lazyHandler(() => import("./work_items/progress_review_evidence.ts"), ({progressReviewCriterionBasis}) => progressReviewCriterionBasis)],
    ["collaboration.delegation.adoption", lazyHandler(() => import("./collaboration/delegation.ts"), ({recordDelegationAdoption}) => recordDelegationAdoption)],
    [
      "collaboration.request.normalize",
      lazyHandler(() => import("./collaboration/semantic_request.ts"), ({normalizeCollaborationRequest}) => (params) => normalizeCollaborationRequest(params.request)),
    ],
    ["collaboration.handoff.normalize", lazyHandler(() => import("./collaboration/semantic_request.ts"), ({normalizeCollaborationHandoff}) => (params) => normalizeCollaborationHandoff(params.handoff))],
    ["collaboration.source_context.normalize", lazyHandler(() => import("./collaboration/semantic_request.ts"), ({normalizeCollaborationSourceContext}) => normalizeCollaborationSourceContext)],
    ["collaboration.delegation.dag_guard", lazyHandler(() => import("./collaboration/semantic_request.ts"), ({evaluateDelegationDagGuard}) => evaluateDelegationDagGuard)],
    ["collaboration.request.plan_publication", lazyHandler(() => import("./collaboration/request_control.ts"), ({planControlledRequestPublication}) => planControlledRequestPublication)],
    ["collaboration.request.control", lazyHandler(() => import("./collaboration/request_control.ts"), ({planRequestControl}) => planRequestControl)],
    ["collaboration.request.assess", lazyHandler(() => import("./collaboration/request_control.ts"), ({recordControlledRequestAssessment}) => recordControlledRequestAssessment)],
    ["collaboration.request.amendment_readback", lazyHandler(() => import("./collaboration/request_control.ts"), ({requestAmendmentReadback}) => requestAmendmentReadback)],
    ["goal.amendment.request_receipt", lazyHandler(() => import("./goals/goal_amendment_authority.ts"), ({projectRequestAmendmentReceipt}) => projectRequestAmendmentReceipt)],
    ["goal.vision_packet.compact", lazyHandler(() => import("./goals/goal_vision_packet_policy.ts"), ({evaluateGoalVisionPacketCompact}) => evaluateGoalVisionPacketCompact)],
    ["collaboration.inbox.read", lazyHandler(() => import("./collaboration/inbox_read.ts"), ({readCollaborationInbox}) => readCollaborationInbox)],
    ["multi_subagent.native_result_inbox", lazyHandler(() => import("./capabilities/native_child_result_inbox.ts"), ({nativeChildResultInbox}) => nativeChildResultInbox)],
    ["collaboration.result.plan_publication", lazyHandler(() => import("./collaboration/result_publication.ts"), ({planCollaborationResult}) => planCollaborationResult)],
    ["collaboration.peer_host_route.select", lazyHandler(() => import("./collaboration/peer_route_selection.ts"), ({selectObservedPeerHostRoute}) => selectObservedPeerHostRoute)],
    ["collaboration.peer_host_route.managed_sessions", lazyHandler(() => import("./collaboration/peer_route_selection.ts"), ({evaluateManagedRuntimePeerSessions}) => evaluateManagedRuntimePeerSessions)],
    ["collaboration.session_fabric.project_ssh_host_catalog", lazyHandler(() => import("./collaboration/session_quota_fabric.ts"), ({projectSshHostCatalogRequest}) => projectSshHostCatalogRequest)],
    ["collaboration.session_fabric.evaluate_governed_session_handover", lazyHandler(() => import("./collaboration/session_quota_fabric.ts"), ({evaluateGovernedSessionHandover}) => evaluateGovernedSessionHandover)],
    ["runtime.background.project", lazyHandler(() => import("./runtime/background_services.ts"), ({projectBackgroundServices}) => projectBackgroundServices)],
    ["runtime.execution_identity.codex", lazyHandler(() => import("./runtime/execution_identity.ts"), ({readCodexExecutionIdentity}) => readCodexExecutionIdentity)],
    ["runtime.run_compaction.project", lazyHandler(() => import("./runtime/run_compaction_policy.ts"), ({evaluateRunCompactionPolicy}) => evaluateRunCompactionPolicy)],
    ["runtime.codex_heartbeat_interrupt.observe", lazyHandler(() => import("./runtime/codex_turn_interrupt.ts"), ({readCodexHeartbeatInterruptObservation}) => readCodexHeartbeatInterruptObservation)],
    [
      "collaboration.goal_instance.decide",
      lazyHandler(() => import("./collaboration/goal_instance_lifecycle.ts"), ({decideCollaborationLifecycle}) => (params) => decideCollaborationLifecycle(params)),
    ],
    ["collaboration.goal_instance.inspect_original_requests", lazyHandler(() => import("./collaboration/goal_instance_lifecycle.ts"), ({inspectOriginalRequestBatch}) => inspectOriginalRequestBatch)],
    ["manager.return_delivery.enroll", lazyHandler(() => import("./collaboration/return_recovery.ts"), ({enrollReturnWitness}) => enrollReturnWitness)],
    [
      "settlement.identity",
      (params) => settlementIdentity(settlementIdentityInput(params)),
    ],
    [
      "settlement.identity_full",
      (params) => {
        const identity = settlementIdentity(
          settlementIdentityInput(params),
        );
        return { identity, payload: settlementIdentityPayload(identity) };
      },
    ],
    [
      "settlement.open_todo_semantic_checkpoint",
      lazyHandler(() => import("./goals/vision_checkpoint.ts"), ({qualifiesOpenTodoSemanticCheckpoint}) => (params) =>
        qualifiesOpenTodoSemanticCheckpoint(params.writeback, settlementIdentity(settlementIdentityInput(params.identity)))),
    ],
    [
      "settlement.bind_gate",
      (params) => settlementBindGate(settlementResultInput(params.result, "result")),
    ],
    ["settlement.turn_scoped_cli_plan", lazyHandler(() => import("./quota/settlement_plan.ts"),
      ({turnScopedCliSettlementPlanPayload}) => turnScopedCliSettlementPlanPayload)],
    ["work_item.external_progress_review.evaluate", lazyHandler(() => import("./work_items/external_progress_review_policy.ts"),
      ({evaluateExternalProgressReview}) => evaluateExternalProgressReview)],

    ["turn.settlement.reduce", lazyHandler(() => import("./turn_driver/settlement.ts"), ({reduceTurnSettlementTransaction}) => reduceTurnSettlementTransaction)],
    ["turn.host_todo_completion.evaluate", lazyHandler(() => import("./turn_driver/host_todo_completion.ts"), ({evaluateHostTodoCompletion}) => evaluateHostTodoCompletion)],
    ["work_item.interaction_execution.project", lazyHandler(() => import("./work_items/interaction_contract.ts"), ({projectInteractionExecution}) => projectInteractionExecution)],
    ["work_item.interaction_cli_channel.project", lazyHandler(() => import("./work_items/interaction_cli_channel_policy.ts"), ({projectInteractionCliChannel}) => projectInteractionCliChannel)],
    ["work_item.execution_preparation.project", lazyHandler(() => import("./work_items/execution_preparation.ts"), ({projectExecutionPreparation}) => projectExecutionPreparation)],
    ["work_item.interaction_reads.project", lazyHandler(() => import("./quota/turn_envelope.ts"), ({projectInteractionReadsAndGuidance}) => projectInteractionReadsAndGuidance)],
    ["work_item.blocked_wait_observation.project", lazyHandler(() => import("./work_items/interaction_contract.ts"), ({projectBlockedSuccessorWaitObservation}) => projectBlockedSuccessorWaitObservation)],
    ["work_item.context.plan", lazyHandler(() => import("./work_items/interaction_contract.ts"), ({planInteractionWorkContext}) => planInteractionWorkContext)],
    ["work_item.context.project", lazyHandler(() => import("./work_items/interaction_contract.ts"), ({readAndProjectInteractionWorkContext}) => readAndProjectInteractionWorkContext)],
    ["work_item.replan_settlement.project", lazyHandler(() => import("./work_items/replan_settlement.ts"), ({projectReplanSettlementContract}) => projectReplanSettlementContract)],
    ["work_item.replan_semantics.project", lazyHandler(() => import("./work_items/replan_semantics.ts"), ({projectReplanWriteback}) => projectReplanWriteback)],
    ["work_item.replan_context.project", lazyHandler(() => import("./work_items/replan_context.ts"), ({readAndProjectReplanContext}) => readAndProjectReplanContext)],
    ["work_item.replan_context.project_snapshot", lazyHandler(() => import("./work_items/replan_context.ts"), ({projectReplanContextSnapshot}) => projectReplanContextSnapshot)],
    ["work_item.yardstick.capture", lazyHandler(() => import("./work_items/yardstick_decision.ts"), ({normalizeWorkYardstickCapture}) => normalizeWorkYardstickCapture)],
    ["work_item.yardstick.presentation", lazyHandler(() => import("./work_items/yardstick_source.ts"), ({projectWorkYardstickPresentations}) => projectWorkYardstickPresentations)],
    ["work_item.yardstick.sources", lazyHandler(() => import("./work_items/yardstick_source.ts"), ({projectWorkYardstickSourceRequests}) => projectWorkYardstickSourceRequests)],
    ["work_item.yardstick.continuation", lazyHandler(() => import("./work_items/yardstick_source.ts"), ({validateWorkYardstickContinuation}) => validateWorkYardstickContinuation)],
    ["work_item.lifecycle.evaluate", lazyHandler(() => import("./work_items/lifecycle_policy.ts"), ({evaluateWorkItemLifecyclePolicy}) => evaluateWorkItemLifecyclePolicy)],
    ["explore.configuration.goal", lazyHandler(() => import("./capabilities/explore_configuration.ts"), ({resolveExploreGoalConfiguration}) => resolveExploreGoalConfiguration)],
    ["turn_driver.execution_config.resolve", lazyHandler(() => import("./turn_driver/turn_execution_config.ts"), ({resolveTurnExecutionConfig}) => resolveTurnExecutionConfig)],
    ["turn_driver.research_mode.project_context", lazyHandler(() => import("./turn_driver/turn_execution_config.ts"), ({projectResearchModeContextSlot}) => projectResearchModeContextSlot)],
  ["work_item.replan_history.project", lazyHandler(() => import("./work_items/replan_history_settlement.ts"), ({projectSettledReplanHistory}) => projectSettledReplanHistory)],
  ["work_item.replan_history.project_snapshot", lazyHandler(() => import("./work_items/replan_history_snapshot.ts"), ({projectReplanHistorySnapshot}) => projectReplanHistorySnapshot)],

    [
      "work_item.replan_settlement.reentry",
      lazyHandler(() => import("./work_items/replan_settlement.ts"), ({projectTodoLifecycleSettlementReentry}) => projectTodoLifecycleSettlementReentry),
    ],
    [
      "work_item.autonomous_replan_policy.evaluate",
      lazyHandler(() => import("./work_items/autonomous_replan_policy_rules.ts"), ({evaluateAutonomousReplanPolicy}) => evaluateAutonomousReplanPolicy),
    ],
    [
      "work_item.progress_observation.evaluate",
      lazyHandler(() => import("./work_items/progress_observation_policy.ts"), ({evaluateProgressObservationPolicy}) => evaluateProgressObservationPolicy),
    ],
    [
      "handoff.fragments.evaluate",
      lazyHandler(() => import("./handoff/handoff_fragments_policy.ts"), ({evaluateHandoffFragments}) => evaluateHandoffFragments),
    ],
    [
      "heartbeat.task_body.evaluate",
      lazyHandler(() => import("./heartbeat/task_body_policy.ts"), ({evaluateHeartbeatTaskBody}) => evaluateHeartbeatTaskBody),
    ],
  ]);
}

export async function dispatchEffectRuntimeMethod(
  handlers: ReadonlyMap<string, EffectRuntimeHandler>,
  method: string,
  params: JsonObject,
): Promise<unknown> {
  const handler = handlers.get(method);
  if (!handler) {
    throw new EffectRuntimeRequestError(
      "unsupported Effect runtime method",
      "unsupported_method",
    );
  }
  return await handler(params);
}
