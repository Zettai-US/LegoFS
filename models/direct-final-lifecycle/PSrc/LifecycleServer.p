machine LifecycleServer {
  var mutantPublishBeforePersist: bool;
  var extents: map[int, tExtent];
  var layouts: map[int, tLayout];
  var operations: map[int, tOperation];
  var layoutEpoch: int;
  var namespaceEpoch: int;
  var serverEpoch: int;
  var fileExists: bool;
  var online: bool;
  var traceSeq: int;

  fun EmitTransition(
    actor: int,
    eventName: string,
    opId: int,
    extentId: int,
    oldExtent: tExtent,
    currentExtent: tExtent,
    faultPoint: string,
    result: tOpStatus,
    error: string
  ) {
    var transition: tTransition;
    var fileId: int;
    var rangeId: int;
    var persistState: string;
    var line: string;

    traceSeq = traceSeq + 1;
    fileId = currentExtent.file_id;
    rangeId = currentExtent.range_id;
    if (fileId == 0) {
      fileId = oldExtent.file_id;
      rangeId = oldExtent.range_id;
    }
    if (currentExtent.persisted) persistState = "persisted";
    else persistState = "not_persisted";

    transition = (
      trace_seq = traceSeq,
      actor = actor,
      event_name = eventName,
      op_id = opId,
      file_id = fileId,
      range_id = rangeId,
      layout_epoch = layoutEpoch,
      extent_id = extentId,
      generation = currentExtent.generation,
      lease_epoch = currentExtent.lease_epoch,
      state_from = oldExtent.lifecycle_state,
      state_to = currentExtent.lifecycle_state,
      committed = currentExtent.committed,
      persisted = currentExtent.persisted,
      published = currentExtent.published,
      fault_point = faultPoint,
      result = result,
      error = error
    );

    line = "TRACE_JSON {{";
    line = line + "\"schema_version\":\"legofs.lifecycle.v1\",";
    line = line + "\"run_id\":\"p-model\",";
    line = line + format("\"seq\":{0},\"monotonic_ns\":{0},", traceSeq);
    line = line + format("\"actor\":\"client-{0}\",", actor);
    line = line + "\"host\":\"model\",\"pid\":0,";
    line = line + format("\"op_id\":{0},\"file_id\":{1},", opId, fileId);
    line = line + format("\"logical_range\":\"{0}:4096\",", rangeId * 4096);
    line = line + format("\"layout_epoch\":{0},\"extent_id\":{1},", layoutEpoch, extentId);
    line = line + format("\"extent_generation\":{0},\"owner\":{1},", currentExtent.generation, currentExtent.owner);
    line = line + format("\"lease_id\":\"extent-{0}\",\"lease_epoch\":{1},", extentId, currentExtent.lease_epoch);
    line = line + format("\"state_from\":\"{0}\",\"state_to\":\"{1}\",", ExtentStateToString(oldExtent.lifecycle_state), ExtentStateToString(currentExtent.lifecycle_state));
    line = line + "\"wal_lsn\":0,\"snapshot_lsn\":0,";
    line = line + format("\"fault_point\":\"{0}\",", faultPoint);
    line = line + format("\"result\":\"{0}\",\"error\":\"{1}\",", OpStatusToString(result), error);
    line = line + "\"checksum\":\"abstract\",";
    line = line + format("\"persist_state\":\"{0}\",", persistState);
    line = line + format("\"event\":\"{0}\"", eventName);
    line = line + "}}";
    print line;
    announce eTransition, transition;
  }

  fun EmitAnchor(actor: int, eventName: string, faultPoint: string, result: tOpStatus, error: string) {
    var anchor: tExtent;
    anchor = EmptyExtent(0, serverEpoch);
    EmitTransition(actor, eventName, 0, 0, anchor, anchor, faultPoint, result, error);
  }

  fun Audit(eventName: string) {
    announce eAudit, (
      trace_seq = traceSeq,
      event_name = eventName,
      extents = extents,
      layouts = layouts,
      operations = operations,
      layout_epoch = layoutEpoch,
      namespace_epoch = namespaceEpoch,
      server_epoch = serverEpoch,
      file_exists = fileExists,
      online = online
    );
  }

  fun ObserveOperation(opId: int) {
    if (opId in operations) {
      announce eOperationObservation, (op_id = opId, operation = operations[opId]);
    }
  }

  fun Reply(command: tCommand, status: tOpStatus, extentId: int, error: string) {
    var generation: int;
    var leaseEpoch: int;
    generation = 0;
    leaseEpoch = 0;
    if (extentId in extents) {
      generation = extents[extentId].generation;
      leaseEpoch = extents[extentId].lease_epoch;
    }
    if (!command.drop_reply) {
      send command.reply_to, eResponse, (
        action = command.action,
        op_id = command.op_id,
        status = status,
        extent_id = extentId,
        generation = generation,
        lease_epoch = leaseEpoch,
        layout_epoch = layoutEpoch,
        error = error
      );
    }
  }

  fun FindFreeExtent(): int {
    var extentId: int;
    extentId = 1;
    while (extentId <= 3) {
      if (extents[extentId].lifecycle_state == Extent_FREE) return extentId;
      extentId = extentId + 1;
    }
    return 0;
  }

  fun FindOperationExtent(opId: int): int {
    if (opId in operations) return operations[opId].extent_id;
    return 0;
  }

  fun HasRangeConflict(fileId: int, rangeId: int): bool {
    var extentId: int;
    extentId = 1;
    while (extentId <= 3) {
      if (IsWritableCandidate(extents[extentId].lifecycle_state) &&
          extents[extentId].file_id == fileId &&
          extents[extentId].range_id == rangeId) {
        return true;
      }
      extentId = extentId + 1;
    }
    return false;
  }

  fun CandidateMatches(command: tCommand): bool {
    if (!(command.extent_id in extents)) return false;
    return extents[command.extent_id].op_id == command.op_id &&
      extents[command.extent_id].owner == command.actor &&
      extents[command.extent_id].file_id == command.file_id &&
      extents[command.extent_id].range_id == command.range_id &&
      extents[command.extent_id].generation == command.generation &&
      extents[command.extent_id].lease_epoch == command.lease_epoch;
  }

  fun QuarantineExtent(
    extentId: int,
    actor: int,
    eventName: string,
    faultPoint: string,
    status: tOpStatus,
    error: string
  ) {
    var oldExtent: tExtent;
    var opId: int;
    if (!(extentId in extents)) return;
    if (!IsWritableCandidate(extents[extentId].lifecycle_state)) return;
    oldExtent = extents[extentId];
    opId = oldExtent.op_id;
    extents[extentId].lifecycle_state = Extent_QUARANTINED;
    extents[extentId].published = false;
    extents[extentId].live_lease = false;
    extents[extentId].fenced = false;
    if (opId in operations && IsTerminalStatus(status)) {
      operations[opId].status = status;
    }
    EmitTransition(actor, eventName, opId, extentId, oldExtent, extents[extentId], faultPoint, status, error);
    ObserveOperation(opId);
  }

  fun HandleReserve(command: tCommand) {
    var extentId: int;
    var oldExtent: tExtent;
    var status: tOpStatus;

    if (command.op_id in operations) {
      extentId = FindOperationExtent(command.op_id);
      status = operations[command.op_id].status;
      if (extentId in extents) {
        EmitTransition(command.actor, "retry_status", command.op_id, extentId,
          extents[extentId], extents[extentId], "lost_response", status, "");
      } else {
        EmitAnchor(command.actor, "retry_status", "lost_response", status, "");
      }
      ObserveOperation(command.op_id);
      Reply(command, status, extentId, "");
      return;
    }
    if (!fileExists) {
      operations += (command.op_id, (
        known = true, owner = command.actor, file_id = command.file_id,
        range_id = command.range_id, extent_id = 0, generation = 0,
        lease_epoch = 0, status = Op_NOT_FOUND, layout_epoch = layoutEpoch));
      ObserveOperation(command.op_id);
      Reply(command, Op_NOT_FOUND, 0, "file_not_found");
      return;
    }
    if (command.expected_layout_epoch != layoutEpoch) {
      operations += (command.op_id, (
        known = true, owner = command.actor, file_id = command.file_id,
        range_id = command.range_id, extent_id = 0, generation = 0,
        lease_epoch = 0, status = Op_STALE, layout_epoch = layoutEpoch));
      ObserveOperation(command.op_id);
      Reply(command, Op_STALE, 0, "layout_epoch_mismatch");
      return;
    }
    if (HasRangeConflict(command.file_id, command.range_id)) {
      operations += (command.op_id, (
        known = true, owner = command.actor, file_id = command.file_id,
        range_id = command.range_id, extent_id = 0, generation = 0,
        lease_epoch = 0, status = Op_CONFLICT, layout_epoch = layoutEpoch));
      ObserveOperation(command.op_id);
      Reply(command, Op_CONFLICT, 0, "range_conflict");
      return;
    }
    extentId = FindFreeExtent();
    if (extentId == 0) {
      operations += (command.op_id, (
        known = true, owner = command.actor, file_id = command.file_id,
        range_id = command.range_id, extent_id = 0, generation = 0,
        lease_epoch = 0, status = Op_CONFLICT, layout_epoch = layoutEpoch));
      ObserveOperation(command.op_id);
      Reply(command, Op_CONFLICT, 0, "no_free_extent");
      return;
    }

    oldExtent = extents[extentId];
    extents[extentId].lifecycle_state = Extent_RESERVED;
    extents[extentId].generation = extents[extentId].generation + 1;
    extents[extentId].owner = command.actor;
    extents[extentId].lease_epoch = serverEpoch;
    extents[extentId].file_id = command.file_id;
    extents[extentId].range_id = command.range_id;
    extents[extentId].op_id = command.op_id;
    extents[extentId].committed = false;
    extents[extentId].persisted = false;
    extents[extentId].published = false;
    extents[extentId].live_lease = true;
    extents[extentId].fenced = false;
    operations += (command.op_id, (
      known = true,
      owner = command.actor,
      file_id = command.file_id,
      range_id = command.range_id,
      extent_id = extentId,
      generation = extents[extentId].generation,
      lease_epoch = extents[extentId].lease_epoch,
      status = Op_PENDING,
      layout_epoch = layoutEpoch
    ));
    EmitTransition(command.actor, "reserve", command.op_id, extentId, oldExtent,
      extents[extentId], "", Op_PENDING, "");
    ObserveOperation(command.op_id);
    Reply(command, Op_PENDING, extentId, "");
  }

  fun HandlePrepare(command: tCommand) {
    var oldExtent: tExtent;
    if (!CandidateMatches(command)) {
      Reply(command, Op_STALE, command.extent_id, "candidate_identity_mismatch");
      return;
    }
    if (extents[command.extent_id].lifecycle_state == Extent_RESERVED) {
      oldExtent = extents[command.extent_id];
      extents[command.extent_id].lifecycle_state = Extent_PREPARED;
      EmitTransition(command.actor, "prepare", command.op_id, command.extent_id,
        oldExtent, extents[command.extent_id], "", Op_PENDING, "");
    } else if (extents[command.extent_id].lifecycle_state == Extent_PREPARED ||
               extents[command.extent_id].lifecycle_state == Extent_WRITING ||
               extents[command.extent_id].lifecycle_state == Extent_COMMITTED ||
               extents[command.extent_id].lifecycle_state == Extent_PUBLISHED) {
      EmitTransition(command.actor, "duplicate_prepare", command.op_id, command.extent_id,
        extents[command.extent_id], extents[command.extent_id], "duplicate_request", Op_PENDING, "");
    } else {
      Reply(command, Op_STALE, command.extent_id, "illegal_prepare_state");
      return;
    }
    Reply(command, Op_PENDING, command.extent_id, "");
  }

  fun HandleStore(command: tCommand) {
    var oldExtent: tExtent;
    if (!CandidateMatches(command) || !extents[command.extent_id].live_lease) {
      Reply(command, Op_STALE, command.extent_id, "stale_or_fenced_lease");
      return;
    }
    if (extents[command.extent_id].lifecycle_state == Extent_PREPARED) {
      oldExtent = extents[command.extent_id];
      extents[command.extent_id].lifecycle_state = Extent_WRITING;
      EmitTransition(command.actor, "store", command.op_id, command.extent_id,
        oldExtent, extents[command.extent_id], "", Op_PENDING, "");
    } else if (extents[command.extent_id].lifecycle_state == Extent_WRITING) {
      EmitTransition(command.actor, "duplicate_store", command.op_id, command.extent_id,
        extents[command.extent_id], extents[command.extent_id], "duplicate_request", Op_PENDING, "");
    } else {
      Reply(command, Op_STALE, command.extent_id, "illegal_store_state");
      return;
    }
    Reply(command, Op_PENDING, command.extent_id, "");
  }

  fun HandlePersist(command: tCommand) {
    var oldExtent: tExtent;
    if (!CandidateMatches(command) || !extents[command.extent_id].live_lease) {
      Reply(command, Op_STALE, command.extent_id, "stale_or_fenced_lease");
      return;
    }
    if (extents[command.extent_id].lifecycle_state != Extent_WRITING &&
        extents[command.extent_id].lifecycle_state != Extent_COMMITTED) {
      Reply(command, Op_STALE, command.extent_id, "illegal_persist_state");
      return;
    }
    if (command.inject_failure) {
      QuarantineExtent(command.extent_id, command.actor, "persist_failure",
        "persist_eio", Op_EIO, "persist_eio");
      Reply(command, Op_EIO, command.extent_id, "persist_eio");
      return;
    }
    oldExtent = extents[command.extent_id];
    extents[command.extent_id].persisted = true;
    EmitTransition(command.actor, "persist", command.op_id, command.extent_id,
      oldExtent, extents[command.extent_id], "", Op_PENDING, "");
    Reply(command, Op_PENDING, command.extent_id, "");
  }

  fun HandleCommit(command: tCommand) {
    var oldExtent: tExtent;
    if (!CandidateMatches(command) || !extents[command.extent_id].live_lease) {
      Reply(command, Op_STALE, command.extent_id, "stale_or_fenced_lease");
      return;
    }
    if (extents[command.extent_id].lifecycle_state == Extent_WRITING) {
      oldExtent = extents[command.extent_id];
      extents[command.extent_id].lifecycle_state = Extent_COMMITTED;
      extents[command.extent_id].committed = true;
      EmitTransition(command.actor, "commit", command.op_id, command.extent_id,
        oldExtent, extents[command.extent_id], "", Op_PENDING, "");
    } else if (extents[command.extent_id].lifecycle_state == Extent_COMMITTED ||
               extents[command.extent_id].lifecycle_state == Extent_PUBLISHED) {
      EmitTransition(command.actor, "duplicate_commit", command.op_id, command.extent_id,
        extents[command.extent_id], extents[command.extent_id], "duplicate_request", Op_PENDING, "");
    } else {
      Reply(command, Op_STALE, command.extent_id, "illegal_commit_state");
      return;
    }
    Reply(command, Op_PENDING, command.extent_id, "");
  }

  fun RetirePublishedLayout(rangeId: int, actor: int) {
    var oldId: int;
    var oldExtent: tExtent;
    if (!layouts[rangeId].valid) return;
    oldId = layouts[rangeId].extent_id;
    oldExtent = extents[oldId];
    extents[oldId].lifecycle_state = Extent_RETIRED;
    extents[oldId].published = false;
    extents[oldId].live_lease = false;
    extents[oldId].owner = 0;
    extents[oldId].fenced = false;
    EmitTransition(actor, "retire", oldExtent.op_id, oldId, oldExtent, extents[oldId], "", Op_SUCCESS, "");
  }

  fun HandlePublish(command: tCommand) {
    var oldExtent: tExtent;
    var publishFaultPoint: string;
    if (command.op_id in operations &&
        operations[command.op_id].status == Op_SUCCESS &&
        operations[command.op_id].owner == command.actor &&
        operations[command.op_id].extent_id == command.extent_id &&
        operations[command.op_id].generation == command.generation) {
      EmitTransition(command.actor, "duplicate_publish", command.op_id, command.extent_id,
        extents[command.extent_id], extents[command.extent_id], "lost_response", Op_SUCCESS, "");
      ObserveOperation(command.op_id);
      Reply(command, Op_SUCCESS, command.extent_id, "");
      return;
    }
    if (!CandidateMatches(command)) {
      Reply(command, Op_STALE, command.extent_id, "candidate_identity_mismatch");
      return;
    }
    if (extents[command.extent_id].lifecycle_state != Extent_COMMITTED) {
      Reply(command, Op_STALE, command.extent_id, "illegal_publish_state");
      return;
    }
    if (!extents[command.extent_id].persisted && !mutantPublishBeforePersist) {
      QuarantineExtent(command.extent_id, command.actor, "publish_rejected",
        "publish_without_persist", Op_EIO, "not_persisted");
      Reply(command, Op_EIO, command.extent_id, "not_persisted");
      return;
    }

    oldExtent = extents[command.extent_id];
    RetirePublishedLayout(command.range_id, command.actor);
    layoutEpoch = layoutEpoch + 1;
    extents[command.extent_id].lifecycle_state = Extent_PUBLISHED;
    extents[command.extent_id].published = true;
    extents[command.extent_id].live_lease = false;
    extents[command.extent_id].owner = 0;
    extents[command.extent_id].fenced = true;
    layouts[command.range_id] = (
      valid = true,
      file_id = command.file_id,
      range_id = command.range_id,
      extent_id = command.extent_id,
      generation = extents[command.extent_id].generation,
      layout_epoch = layoutEpoch
    );
    operations[command.op_id].status = Op_SUCCESS;
    operations[command.op_id].layout_epoch = layoutEpoch;
    if (mutantPublishBeforePersist) publishFaultPoint = "mutant_publish_before_persist";
    EmitTransition(command.actor, "publish", command.op_id, command.extent_id,
      oldExtent, extents[command.extent_id],
      publishFaultPoint,
      Op_SUCCESS, "");
    ObserveOperation(command.op_id);
    Reply(command, Op_SUCCESS, command.extent_id, "");
  }

  fun HandleRead(command: tCommand) {
    var layout: tLayout;
    var extent: tExtent;
    if (!fileExists || !layouts[command.range_id].valid) {
      announce eReadObservation, (
        found = false, file_id = command.file_id, range_id = command.range_id,
        extent_id = 0, generation = 0, lifecycle_state = Extent_FREE,
        layout_extent_id = 0, layout_generation = 0);
      EmitAnchor(command.actor, "read_not_found", "", Op_NOT_FOUND, "not_found");
      Reply(command, Op_NOT_FOUND, 0, "not_found");
      return;
    }
    layout = layouts[command.range_id];
    extent = extents[layout.extent_id];
    announce eReadObservation, (
      found = true,
      file_id = command.file_id,
      range_id = command.range_id,
      extent_id = layout.extent_id,
      generation = extent.generation,
      lifecycle_state = extent.lifecycle_state,
      layout_extent_id = layout.extent_id,
      layout_generation = layout.generation
    );
    EmitTransition(command.actor, "read", command.op_id, layout.extent_id,
      extent, extent, "", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, layout.extent_id, "");
  }

  fun HandleStatus(command: tCommand) {
    var extentId: int;
    if (!(command.op_id in operations)) {
      EmitAnchor(command.actor, "status", "", Op_UNKNOWN, "unknown_op");
      Reply(command, Op_UNKNOWN, 0, "unknown_op");
      return;
    }
    extentId = operations[command.op_id].extent_id;
    if (extentId in extents) {
      EmitTransition(command.actor, "status", command.op_id, extentId,
        extents[extentId], extents[extentId], "lost_response", operations[command.op_id].status, "");
    }
    ObserveOperation(command.op_id);
    Reply(command, operations[command.op_id].status, extentId, "");
  }

  fun HandleClientDeath(command: tCommand) {
    var extentId: int;
    extentId = 1;
    while (extentId <= 3) {
      if (IsWritableCandidate(extents[extentId].lifecycle_state) && extents[extentId].owner == command.actor) {
        QuarantineExtent(extentId, command.actor, "client_death", "client_death", Op_EIO, "owner_died");
      }
      extentId = extentId + 1;
    }
    Reply(command, Op_SUCCESS, 0, "");
  }

  fun HandleServerCrash(command: tCommand) {
    var extentId: int;
    online = false;
    serverEpoch = serverEpoch + 1;
    extentId = 1;
    while (extentId <= 3) {
      if (IsWritableCandidate(extents[extentId].lifecycle_state)) {
        if (extents[extentId].lifecycle_state == Extent_COMMITTED && extents[extentId].persisted) {
          extents[extentId].live_lease = false;
          EmitTransition(command.actor, "server_crash_preserve_committed", extents[extentId].op_id,
            extentId, extents[extentId], extents[extentId], "server_crash", Op_RETRY, "");
        } else {
          QuarantineExtent(extentId, command.actor, "server_crash_quarantine",
            "server_crash", Op_EIO, "uncertain_after_crash");
        }
      }
      extentId = extentId + 1;
    }
    EmitAnchor(command.actor, "server_crash", "server_crash", Op_RETRY, "offline");
    Reply(command, Op_RETRY, 0, "offline");
  }

  fun HandleServerRestart(command: tCommand) {
    online = true;
    EmitAnchor(command.actor, "server_restart", "server_restart", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, 0, "");
  }

  fun HandleTruncate(command: tCommand) {
    var extentId: int;
    RetirePublishedLayout(command.range_id, command.actor);
    layoutEpoch = layoutEpoch + 1;
    layouts[command.range_id] = (
      valid = false, file_id = command.file_id, range_id = command.range_id,
      extent_id = 0, generation = 0, layout_epoch = layoutEpoch);
    extentId = 1;
    while (extentId <= 3) {
      if (IsWritableCandidate(extents[extentId].lifecycle_state) &&
          extents[extentId].file_id == command.file_id &&
          extents[extentId].range_id == command.range_id) {
        QuarantineExtent(extentId, command.actor, "truncate_quarantine",
          "truncate", Op_STALE, "layout_destroyed");
      }
      extentId = extentId + 1;
    }
    EmitAnchor(command.actor, "truncate", "truncate", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, 0, "");
  }

  fun HandleUnlink(command: tCommand) {
    var rangeId: int;
    var extentId: int;
    rangeId = 0;
    while (rangeId <= 1) {
      RetirePublishedLayout(rangeId, command.actor);
      layouts[rangeId] = (
        valid = false, file_id = command.file_id, range_id = rangeId,
        extent_id = 0, generation = 0, layout_epoch = layoutEpoch + 1);
      rangeId = rangeId + 1;
    }
    layoutEpoch = layoutEpoch + 1;
    fileExists = false;
    extentId = 1;
    while (extentId <= 3) {
      if (IsWritableCandidate(extents[extentId].lifecycle_state) &&
          extents[extentId].file_id == command.file_id) {
        QuarantineExtent(extentId, command.actor, "unlink_quarantine",
          "unlink", Op_STALE, "file_unlinked");
      }
      extentId = extentId + 1;
    }
    EmitAnchor(command.actor, "unlink", "unlink", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, 0, "");
  }

  fun HandleRename(command: tCommand) {
    var beforeNamespace: int;
    beforeNamespace = namespaceEpoch;
    namespaceEpoch = namespaceEpoch + 1;
    announce eRenameObservation, (
      file_id_before = command.file_id,
      file_id_after = command.file_id,
      layout_epoch_before = layoutEpoch,
      layout_epoch_after = layoutEpoch
    );
    assert namespaceEpoch > beforeNamespace;
    EmitAnchor(command.actor, "rename", "rename", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, 0, "");
  }

  fun HandleFence(command: tCommand) {
    var oldExtent: tExtent;
    if (!(command.extent_id in extents)) {
      Reply(command, Op_NOT_FOUND, 0, "extent_not_found");
      return;
    }
    if (extents[command.extent_id].lifecycle_state == Extent_RETIRED) {
      oldExtent = extents[command.extent_id];
      extents[command.extent_id].lifecycle_state = Extent_QUARANTINED;
      extents[command.extent_id].fenced = true;
      extents[command.extent_id].owner = 0;
      extents[command.extent_id].live_lease = false;
      EmitTransition(command.actor, "fence", extents[command.extent_id].op_id,
        command.extent_id, oldExtent, extents[command.extent_id], "revoke_fence", Op_SUCCESS, "");
    } else if (extents[command.extent_id].lifecycle_state == Extent_QUARANTINED) {
      oldExtent = extents[command.extent_id];
      extents[command.extent_id].fenced = true;
      extents[command.extent_id].owner = 0;
      extents[command.extent_id].live_lease = false;
      EmitTransition(command.actor, "fence", extents[command.extent_id].op_id,
        command.extent_id, oldExtent, extents[command.extent_id], "revoke_fence", Op_SUCCESS, "");
    } else {
      Reply(command, Op_STALE, command.extent_id, "extent_not_retired_or_quarantined");
      return;
    }
    Reply(command, Op_SUCCESS, command.extent_id, "");
  }

  fun HandleReclaim(command: tCommand) {
    var oldExtent: tExtent;
    var generation: int;
    var leaseEpoch: int;
    if (!(command.extent_id in extents) ||
        extents[command.extent_id].lifecycle_state != Extent_QUARANTINED ||
        !extents[command.extent_id].fenced ||
        extents[command.extent_id].live_lease ||
        extents[command.extent_id].owner != 0) {
      Reply(command, Op_STALE, command.extent_id, "reclaim_requires_fenced_quarantine");
      return;
    }
    oldExtent = extents[command.extent_id];
    generation = oldExtent.generation;
    leaseEpoch = oldExtent.lease_epoch;
    extents[command.extent_id] = EmptyExtent(generation, leaseEpoch);
    EmitTransition(command.actor, "reclaim", oldExtent.op_id, command.extent_id,
      oldExtent, extents[command.extent_id], "reclaim", Op_SUCCESS, "");
    Reply(command, Op_SUCCESS, command.extent_id, "");
  }

  fun HandleStaleStore(command: tCommand) {
    var accepted: bool;
    var actualGeneration: int;
    var actualLeaseEpoch: int;
    actualGeneration = 0;
    actualLeaseEpoch = 0;
    if (command.extent_id in extents) {
      actualGeneration = extents[command.extent_id].generation;
      actualLeaseEpoch = extents[command.extent_id].lease_epoch;
    }
    accepted = CandidateMatches(command) && extents[command.extent_id].live_lease;
    announce eStaleStoreObservation, (
      accepted = accepted,
      extent_id = command.extent_id,
      requested_generation = command.generation,
      actual_generation = actualGeneration,
      requested_lease_epoch = command.lease_epoch,
      actual_lease_epoch = actualLeaseEpoch
    );
    if (accepted) {
      EmitTransition(command.actor, "stale_store_accepted", command.op_id,
        command.extent_id, extents[command.extent_id], extents[command.extent_id],
        "stale_store", Op_SUCCESS, "");
      Reply(command, Op_SUCCESS, command.extent_id, "");
    } else {
      EmitAnchor(command.actor, "stale_store_rejected", "stale_store", Op_STALE, "stale_generation_or_lease");
      Reply(command, Op_STALE, command.extent_id, "stale_generation_or_lease");
    }
  }

  fun HandleAbort(command: tCommand) {
    if (command.extent_id in extents && CandidateMatches(command)) {
      QuarantineExtent(command.extent_id, command.actor, "abort", "abort", Op_EIO, "aborted");
      Reply(command, Op_EIO, command.extent_id, "aborted");
    } else {
      Reply(command, Op_STALE, command.extent_id, "candidate_identity_mismatch");
    }
  }

  fun HandleCommand(command: tCommand) {
    if (!online && command.action != Action_SERVER_RESTART && command.action != Action_STATUS) {
      EmitAnchor(command.actor, "offline_retry", "server_offline", Op_RETRY, "offline");
      Reply(command, Op_RETRY, 0, "offline");
      Audit("offline_retry");
      return;
    }

    if (command.action == Action_RESERVE) HandleReserve(command);
    else if (command.action == Action_PREPARE) HandlePrepare(command);
    else if (command.action == Action_STORE) HandleStore(command);
    else if (command.action == Action_PERSIST) HandlePersist(command);
    else if (command.action == Action_COMMIT) HandleCommit(command);
    else if (command.action == Action_PUBLISH) HandlePublish(command);
    else if (command.action == Action_READ) HandleRead(command);
    else if (command.action == Action_STATUS) HandleStatus(command);
    else if (command.action == Action_ABORT) HandleAbort(command);
    else if (command.action == Action_CLIENT_DEATH) HandleClientDeath(command);
    else if (command.action == Action_SERVER_CRASH) HandleServerCrash(command);
    else if (command.action == Action_SERVER_RESTART) HandleServerRestart(command);
    else if (command.action == Action_TRUNCATE) HandleTruncate(command);
    else if (command.action == Action_UNLINK) HandleUnlink(command);
    else if (command.action == Action_RENAME) HandleRename(command);
    else if (command.action == Action_FENCE) HandleFence(command);
    else if (command.action == Action_RECLAIM) HandleReclaim(command);
    else if (command.action == Action_STALE_STORE) HandleStaleStore(command);
    Audit("command_complete");
  }

  start state Init {
    entry (args: (mutant_publish_before_persist: bool)) {
      mutantPublishBeforePersist = args.mutant_publish_before_persist;
      layoutEpoch = 1;
      namespaceEpoch = 1;
      serverEpoch = 1;
      fileExists = true;
      online = true;

      extents += (1, (
        lifecycle_state = Extent_PUBLISHED,
        generation = 1,
        owner = 0,
        lease_epoch = 1,
        file_id = 1,
        range_id = 0,
        op_id = 0,
        committed = true,
        persisted = true,
        published = true,
        live_lease = false,
        fenced = true
      ));
      extents += (2, EmptyExtent(0, 0));
      extents += (3, EmptyExtent(0, 0));
      layouts += (0, (
        valid = true, file_id = 1, range_id = 0, extent_id = 1,
        generation = 1, layout_epoch = 1));
      layouts += (1, (
        valid = false, file_id = 1, range_id = 1, extent_id = 0,
        generation = 0, layout_epoch = 1));
      Audit("init");
      goto Serving;
    }
  }

  state Serving {
    on eCommand do HandleCommand;
  }
}

module LifecycleSystem = { LifecycleServer, WorkflowClient };
