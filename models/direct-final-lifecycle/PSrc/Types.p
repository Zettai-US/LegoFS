enum tExtentState {
  Extent_FREE = 0,
  Extent_RESERVED = 1,
  Extent_PREPARED = 2,
  Extent_WRITING = 3,
  Extent_COMMITTED = 4,
  Extent_PUBLISHED = 5,
  Extent_RETIRED = 6,
  Extent_QUARANTINED = 7
}

enum tAction {
  Action_RESERVE,
  Action_PREPARE,
  Action_STORE,
  Action_PERSIST,
  Action_COMMIT,
  Action_PUBLISH,
  Action_READ,
  Action_STATUS,
  Action_ABORT,
  Action_CLIENT_DEATH,
  Action_SERVER_CRASH,
  Action_SERVER_RESTART,
  Action_TRUNCATE,
  Action_UNLINK,
  Action_RENAME,
  Action_FENCE,
  Action_RECLAIM,
  Action_STALE_STORE
}

enum tOpStatus {
  Op_UNKNOWN,
  Op_PENDING,
  Op_SUCCESS,
  Op_CONFLICT,
  Op_EIO,
  Op_STALE,
  Op_NOT_FOUND,
  Op_RETRY
}

enum tWorkflow {
  Workflow_HAPPY,
  Workflow_CONCURRENT,
  Workflow_CRASH_RECOVERY,
  Workflow_CRASH_UNCERTAIN,
  Workflow_FAILURE_RECLAIM,
  Workflow_ABORT_DEATH,
  Workflow_DESTRUCTIVE,
  Workflow_MUTANT
}

type tExtent = (
  lifecycle_state: tExtentState,
  generation: int,
  owner: int,
  lease_epoch: int,
  file_id: int,
  range_id: int,
  op_id: int,
  committed: bool,
  persisted: bool,
  published: bool,
  live_lease: bool,
  fenced: bool
);

type tLayout = (
  valid: bool,
  file_id: int,
  range_id: int,
  extent_id: int,
  generation: int,
  layout_epoch: int
);

type tOperation = (
  known: bool,
  owner: int,
  file_id: int,
  range_id: int,
  extent_id: int,
  generation: int,
  lease_epoch: int,
  status: tOpStatus,
  layout_epoch: int
);

type tCommand = (
  reply_to: machine,
  actor: int,
  action: tAction,
  op_id: int,
  file_id: int,
  range_id: int,
  extent_id: int,
  generation: int,
  lease_epoch: int,
  expected_layout_epoch: int,
  inject_failure: bool,
  drop_reply: bool
);

type tResponse = (
  action: tAction,
  op_id: int,
  status: tOpStatus,
  extent_id: int,
  generation: int,
  lease_epoch: int,
  layout_epoch: int,
  error: string
);

type tTransition = (
  trace_seq: int,
  actor: int,
  event_name: string,
  op_id: int,
  file_id: int,
  range_id: int,
  layout_epoch: int,
  extent_id: int,
  generation: int,
  lease_epoch: int,
  state_from: tExtentState,
  state_to: tExtentState,
  committed: bool,
  persisted: bool,
  published: bool,
  fault_point: string,
  result: tOpStatus,
  error: string
);

type tAudit = (
  trace_seq: int,
  event_name: string,
  extents: map[int, tExtent],
  layouts: map[int, tLayout],
  operations: map[int, tOperation],
  layout_epoch: int,
  namespace_epoch: int,
  server_epoch: int,
  file_exists: bool,
  online: bool
);

type tReadObservation = (
  found: bool,
  file_id: int,
  range_id: int,
  extent_id: int,
  generation: int,
  lifecycle_state: tExtentState,
  layout_extent_id: int,
  layout_generation: int
);

type tStaleStoreObservation = (
  accepted: bool,
  extent_id: int,
  requested_generation: int,
  actual_generation: int,
  requested_lease_epoch: int,
  actual_lease_epoch: int
);

type tRenameObservation = (
  file_id_before: int,
  file_id_after: int,
  layout_epoch_before: int,
  layout_epoch_after: int
);

type tOperationObservation = (
  op_id: int,
  operation: tOperation
);

event eCommand: tCommand;
event eResponse: tResponse;
event eAudit: tAudit;
event eTransition: tTransition;
event eReadObservation: tReadObservation;
event eStaleStoreObservation: tStaleStoreObservation;
event eRenameObservation: tRenameObservation;
event eOperationObservation: tOperationObservation;

fun ExtentStateToString(extentState: tExtentState): string {
  if (extentState == Extent_FREE) return "Free";
  if (extentState == Extent_RESERVED) return "Reserved";
  if (extentState == Extent_PREPARED) return "Prepared";
  if (extentState == Extent_WRITING) return "Writing";
  if (extentState == Extent_COMMITTED) return "Committed";
  if (extentState == Extent_PUBLISHED) return "Published";
  if (extentState == Extent_RETIRED) return "Retired";
  if (extentState == Extent_QUARANTINED) return "Quarantined";
  return "Unknown";
}

fun OpStatusToString(status: tOpStatus): string {
  if (status == Op_PENDING) return "pending";
  if (status == Op_SUCCESS) return "success";
  if (status == Op_CONFLICT) return "conflict";
  if (status == Op_EIO) return "eio";
  if (status == Op_STALE) return "stale";
  if (status == Op_NOT_FOUND) return "not_found";
  if (status == Op_RETRY) return "retry";
  return "unknown";
}

fun IsWritableCandidate(extentState: tExtentState): bool {
  return extentState == Extent_RESERVED || extentState == Extent_PREPARED ||
    extentState == Extent_WRITING || extentState == Extent_COMMITTED;
}

fun IsTerminalStatus(status: tOpStatus): bool {
  return status == Op_SUCCESS || status == Op_CONFLICT ||
    status == Op_EIO || status == Op_STALE || status == Op_NOT_FOUND;
}

fun EmptyExtent(generation: int, leaseEpoch: int): tExtent {
  return (
    lifecycle_state = Extent_FREE,
    generation = generation,
    owner = 0,
    lease_epoch = leaseEpoch,
    file_id = 0,
    range_id = 0,
    op_id = 0,
    committed = false,
    persisted = false,
    published = false,
    live_lease = false,
    fenced = true
  );
}

fun MakeCommand(
  replyTo: machine,
  actor: int,
  action: tAction,
  opId: int,
  fileId: int,
  rangeId: int,
  extentId: int,
  generation: int,
  leaseEpoch: int,
  expectedLayoutEpoch: int,
  injectFailure: bool,
  dropReply: bool
): tCommand {
  return (
    reply_to = replyTo,
    actor = actor,
    action = action,
    op_id = opId,
    file_id = fileId,
    range_id = rangeId,
    extent_id = extentId,
    generation = generation,
    lease_epoch = leaseEpoch,
    expected_layout_epoch = expectedLayoutEpoch,
    inject_failure = injectFailure,
    drop_reply = dropReply
  );
}
