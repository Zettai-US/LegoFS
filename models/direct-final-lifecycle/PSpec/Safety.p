spec LifecycleSafety observes eAudit, eTransition, eReadObservation,
  eStaleStoreObservation, eRenameObservation, eOperationObservation {
  var initialized: bool;
  var lastAudit: tAudit;
  var seenOperations: map[int, tOperation];

  fun LegalTransition(fromState: tExtentState, toState: tExtentState): bool {
    if (fromState == toState) return true;
    if (fromState == Extent_FREE && toState == Extent_RESERVED) return true;
    if (fromState == Extent_RESERVED && toState == Extent_PREPARED) return true;
    if (fromState == Extent_PREPARED && toState == Extent_WRITING) return true;
    if (fromState == Extent_WRITING && toState == Extent_COMMITTED) return true;
    if (fromState == Extent_COMMITTED && toState == Extent_PUBLISHED) return true;
    if (fromState == Extent_PUBLISHED && toState == Extent_RETIRED) return true;
    if (fromState == Extent_RETIRED && toState == Extent_QUARANTINED) return true;
    if (fromState == Extent_QUARANTINED && toState == Extent_FREE) return true;
    if (IsWritableCandidate(fromState) && toState == Extent_QUARANTINED) return true;
    return false;
  }

  fun CheckExtent(extentId: int, extent: tExtent) {
    if (extent.lifecycle_state == Extent_PUBLISHED) {
      assert extent.committed,
        format("published extent {0} is not committed", extentId);
      assert extent.persisted,
        format("published extent {0} is not persisted", extentId);
      assert extent.published,
        format("published extent {0} lacks published bit", extentId);
      assert !extent.live_lease,
        format("published extent {0} still has writable lease", extentId);
    }
    if (extent.lifecycle_state == Extent_FREE) {
      assert extent.owner == 0,
        format("free extent {0} retains owner {1}", extentId, extent.owner);
      assert !extent.live_lease,
        format("free extent {0} retains live lease", extentId);
      assert extent.file_id == 0 && extent.op_id == 0,
        format("free extent {0} retains file/op binding", extentId);
      assert !extent.committed && !extent.persisted && !extent.published,
        format("free extent {0} retains committed/persisted/published bits", extentId);
      assert extent.fenced,
        format("free extent {0} was reclaimed without fence", extentId);
    }
    if (IsWritableCandidate(extent.lifecycle_state)) {
      assert extent.owner != 0,
        format("candidate extent {0} lacks an operation owner", extentId);
      if (extent.lifecycle_state != Extent_COMMITTED) {
        assert extent.live_lease,
          format("writable candidate extent {0} lacks a live lease", extentId);
      }
      assert !extent.published,
        format("candidate extent {0} is visible before publish", extentId);
    }
    if (extent.lifecycle_state == Extent_QUARANTINED || extent.lifecycle_state == Extent_RETIRED) {
      assert !extent.live_lease,
        format("retired/quarantined extent {0} retains live lease", extentId);
      assert !extent.published,
        format("retired/quarantined extent {0} remains published", extentId);
    }
  }

  fun CheckAudit(audit: tAudit) {
    var extentId: int;
    var otherId: int;
    var rangeId: int;
    var layout: tLayout;
    var extent: tExtent;

    extentId = 1;
    while (extentId <= 3) {
      CheckExtent(extentId, audit.extents[extentId]);
      otherId = extentId + 1;
      while (otherId <= 3) {
        if (IsWritableCandidate(audit.extents[extentId].lifecycle_state) &&
            IsWritableCandidate(audit.extents[otherId].lifecycle_state) &&
            audit.extents[extentId].file_id == audit.extents[otherId].file_id &&
            audit.extents[extentId].range_id == audit.extents[otherId].range_id) {
          assert false,
            format("conflicting writable candidates {0} and {1}", extentId, otherId);
        }
        otherId = otherId + 1;
      }
      extentId = extentId + 1;
    }

    rangeId = 0;
    while (rangeId <= 1) {
      layout = audit.layouts[rangeId];
      if (layout.valid) {
        assert layout.extent_id in audit.extents,
          format("layout range {0} references missing extent", rangeId);
        extent = audit.extents[layout.extent_id];
        assert extent.lifecycle_state == Extent_PUBLISHED && extent.published,
          format("layout range {0} references non-published extent {1}", rangeId, layout.extent_id);
        assert extent.generation == layout.generation,
          format("layout range {0} generation mismatch", rangeId);
        assert extent.file_id == layout.file_id && extent.range_id == layout.range_id,
          format("layout range {0} identity mismatch", rangeId);
        assert layout.layout_epoch <= audit.layout_epoch,
          format("layout range {0} is from future epoch", rangeId);
      }
      if (!audit.file_exists) {
        assert !layout.valid,
          format("unlinked file retains live layout for range {0}", rangeId);
      }
      rangeId = rangeId + 1;
    }

    if (initialized) {
      assert audit.layout_epoch >= lastAudit.layout_epoch,
        "layout epoch decreased";
      assert audit.namespace_epoch >= lastAudit.namespace_epoch,
        "namespace epoch decreased";
      assert audit.server_epoch >= lastAudit.server_epoch,
        "server epoch decreased";
      extentId = 1;
      while (extentId <= 3) {
        assert audit.extents[extentId].generation >= lastAudit.extents[extentId].generation,
          format("extent {0} generation decreased", extentId);
        assert audit.extents[extentId].lease_epoch >= lastAudit.extents[extentId].lease_epoch,
          format("extent {0} lease epoch decreased", extentId);
        extentId = extentId + 1;
      }
    }
    lastAudit = audit;
    initialized = true;
  }

  fun CheckTransition(transition: tTransition) {
    assert LegalTransition(transition.state_from, transition.state_to),
      format("illegal extent transition {0}->{1} at {2}",
        ExtentStateToString(transition.state_from),
        ExtentStateToString(transition.state_to), transition.event_name);
    if (transition.state_to == Extent_PUBLISHED) {
      assert transition.committed,
        "publish transition lacks committed data";
      assert transition.persisted,
        "publish transition occurred before persist";
      assert transition.published,
        "publish transition lacks published bit";
    }
  }

  fun CheckRead(observation: tReadObservation) {
    if (observation.found) {
      assert observation.lifecycle_state == Extent_PUBLISHED,
        "reader observed a candidate or retired extent";
      assert observation.extent_id == observation.layout_extent_id,
        "reader bypassed published layout";
      assert observation.generation == observation.layout_generation,
        "reader observed stale extent generation";
    }
  }

  fun CheckStaleStore(observation: tStaleStoreObservation) {
    assert !observation.accepted,
      format("stale store accepted for extent {0}: requested gen/lease {1}/{2}, actual {3}/{4}",
        observation.extent_id,
        observation.requested_generation,
        observation.requested_lease_epoch,
        observation.actual_generation,
        observation.actual_lease_epoch);
  }

  fun CheckRename(observation: tRenameObservation) {
    assert observation.file_id_before == observation.file_id_after,
      "rename changed stable file identity";
    assert observation.layout_epoch_before == observation.layout_epoch_after,
      "rename changed data layout without a layout operation";
  }

  fun CheckOperation(observation: tOperationObservation) {
    var previous: tOperation;
    if (observation.op_id in seenOperations) {
      previous = seenOperations[observation.op_id];
      assert previous.owner == observation.operation.owner,
        "op replay changed owner";
      assert previous.file_id == observation.operation.file_id &&
             previous.range_id == observation.operation.range_id,
        "op replay changed file/range identity";
      assert previous.extent_id == observation.operation.extent_id &&
             previous.generation == observation.operation.generation &&
             previous.lease_epoch == observation.operation.lease_epoch,
        "op replay changed extent generation or lease";
      if (IsTerminalStatus(previous.status)) {
        assert observation.operation.status == previous.status,
          "terminal op replay changed result";
        assert observation.operation.layout_epoch == previous.layout_epoch,
          "terminal op replay changed layout epoch";
      } else {
        assert observation.operation.status == Op_PENDING ||
               IsTerminalStatus(observation.operation.status),
          "pending operation moved to an invalid status";
      }
    }
    seenOperations[observation.op_id] = observation.operation;
  }

  start state Checking {
    on eAudit do CheckAudit;
    on eTransition do CheckTransition;
    on eReadObservation do CheckRead;
    on eStaleStoreObservation do CheckStaleStore;
    on eRenameObservation do CheckRename;
    on eOperationObservation do CheckOperation;
  }
}
