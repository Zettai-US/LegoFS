machine WorkflowClient {
  var server: LifecycleServer;
  var actor: int;
  var opId: int;
  var rangeId: int;
  var workflow: tWorkflow;

  fun Invoke(
    action: tAction,
    currentOpId: int,
    currentRangeId: int,
    extentId: int,
    generation: int,
    leaseEpoch: int,
    expectedLayoutEpoch: int,
    injectFailure: bool
  ): tResponse {
    var response: tResponse;
    send server, eCommand, MakeCommand(
      this, actor, action, currentOpId, 1, currentRangeId,
      extentId, generation, leaseEpoch, expectedLayoutEpoch,
      injectFailure, false);
    receive {
      case eResponse: (reply: tResponse) {
        response = reply;
      }
    }
    return response;
  }

  fun InvokeWithLostReply(
    action: tAction,
    currentOpId: int,
    currentRangeId: int,
    extentId: int,
    generation: int,
    leaseEpoch: int,
    expectedLayoutEpoch: int
  ): tResponse {
    var response: tResponse;
    send server, eCommand, MakeCommand(
      this, actor, action, currentOpId, 1, currentRangeId,
      extentId, generation, leaseEpoch, expectedLayoutEpoch,
      false, true);
    send server, eCommand, MakeCommand(
      this, actor, action, currentOpId, 1, currentRangeId,
      extentId, generation, leaseEpoch, expectedLayoutEpoch,
      false, false);
    receive {
      case eResponse: (reply: tResponse) {
        response = reply;
      }
    }
    return response;
  }

  fun Reserve(currentOpId: int, currentRangeId: int, expectedLayoutEpoch: int, lostReply: bool): tResponse {
    if (lostReply) {
      return InvokeWithLostReply(Action_RESERVE, currentOpId, currentRangeId,
        0, 0, 0, expectedLayoutEpoch);
    }
    return Invoke(Action_RESERVE, currentOpId, currentRangeId,
      0, 0, 0, expectedLayoutEpoch, false);
  }

  fun Step(action: tAction, currentOpId: int, currentRangeId: int,
    grant: tResponse, injectFailure: bool): tResponse {
    return Invoke(action, currentOpId, currentRangeId,
      grant.extent_id, grant.generation, grant.lease_epoch,
      grant.layout_epoch, injectFailure);
  }

  fun StepWithLostReply(action: tAction, currentOpId: int, currentRangeId: int,
    grant: tResponse): tResponse {
    return InvokeWithLostReply(action, currentOpId, currentRangeId,
      grant.extent_id, grant.generation, grant.lease_epoch,
      grant.layout_epoch);
  }

  fun RunHappy() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, true);
    if (grant.status != Op_PENDING) return;
    response = StepWithLostReply(Action_PREPARE, opId, rangeId, grant);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = StepWithLostReply(Action_STORE, opId, rangeId, grant);
    response = Step(Action_PERSIST, opId, rangeId, grant, false);
    response = Step(Action_COMMIT, opId, rangeId, grant, false);
    response = StepWithLostReply(Action_PUBLISH, opId, rangeId, grant);
    response = Invoke(Action_READ, opId, rangeId, 0, 0, 0, 0, false);
    response = Invoke(Action_STATUS, opId, rangeId, 0, 0, 0, 0, false);
  }

  fun RunConcurrent() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, false);
    if (grant.status != Op_PENDING) return;
    response = Step(Action_PREPARE, opId, rangeId, grant, false);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = Step(Action_PERSIST, opId, rangeId, grant, false);
    response = Step(Action_COMMIT, opId, rangeId, grant, false);
    response = Step(Action_PUBLISH, opId, rangeId, grant, false);
  }

  fun RunCrashRecovery() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, opId, rangeId, grant, false);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = Step(Action_PERSIST, opId, rangeId, grant, false);
    response = Step(Action_COMMIT, opId, rangeId, grant, false);
    response = Invoke(Action_SERVER_CRASH, opId, rangeId, 0, 0, 0, 0, false);
    response = Invoke(Action_STATUS, opId, rangeId, 0, 0, 0, 0, false);
    assert response.status == Op_PENDING;
    response = Invoke(Action_SERVER_RESTART, opId, rangeId, 0, 0, 0, 0, false);
    response = StepWithLostReply(Action_PUBLISH, opId, rangeId, grant);
    assert response.status == Op_SUCCESS;
    response = Invoke(Action_READ, opId, rangeId, 0, 0, 0, 0, false);
  }

  fun RunCrashUncertain() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, opId, rangeId, grant, false);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = Invoke(Action_SERVER_CRASH, opId, rangeId, 0, 0, 0, 0, false);
    response = Invoke(Action_SERVER_RESTART, opId, rangeId, 0, 0, 0, 0, false);
    response = Invoke(Action_FENCE, opId, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);
    response = Invoke(Action_RECLAIM, opId, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);
  }

  fun RunFailureReclaim() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, opId, rangeId, grant, false);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = Step(Action_PERSIST, opId, rangeId, grant, true);
    assert response.status == Op_EIO;
    response = Invoke(Action_STATUS, opId, rangeId, 0, 0, 0, 0, false);
    assert response.status == Op_EIO;
    response = Invoke(Action_FENCE, opId, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);
    response = Invoke(Action_RECLAIM, opId, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);
  }

  fun RunAbortDeath() {
    var grant: tResponse;
    var secondGrant: tResponse;
    var response: tResponse;
    grant = Reserve(1, rangeId, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, 1, rangeId, grant, false);
    response = Step(Action_STORE, 1, rangeId, grant, false);
    response = Step(Action_ABORT, 1, rangeId, grant, false);
    response = Invoke(Action_FENCE, 1, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);
    response = Invoke(Action_RECLAIM, 1, rangeId, grant.extent_id,
      grant.generation, grant.lease_epoch, 0, false);

    secondGrant = Reserve(2, rangeId, 1, false);
    assert secondGrant.status == Op_PENDING;
    response = Step(Action_PREPARE, 2, rangeId, secondGrant, false);
    response = Step(Action_STORE, 2, rangeId, secondGrant, false);
    response = Invoke(Action_CLIENT_DEATH, 2, rangeId, secondGrant.extent_id,
      secondGrant.generation, secondGrant.lease_epoch, 0, false);
    response = Invoke(Action_FENCE, 2, rangeId, secondGrant.extent_id,
      secondGrant.generation, secondGrant.lease_epoch, 0, false);
    response = Invoke(Action_RECLAIM, 2, rangeId, secondGrant.extent_id,
      secondGrant.generation, secondGrant.lease_epoch, 0, false);
  }

  fun RunDestructive() {
    var grant: tResponse;
    var reused: tResponse;
    var response: tResponse;
    var oldExtentId: int;
    var oldGeneration: int;
    var oldLeaseEpoch: int;

    grant = Reserve(1, 1, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, 1, 1, grant, false);
    response = Step(Action_STORE, 1, 1, grant, false);
    response = Step(Action_PERSIST, 1, 1, grant, false);
    response = Step(Action_COMMIT, 1, 1, grant, false);
    response = Step(Action_PUBLISH, 1, 1, grant, false);
    oldExtentId = grant.extent_id;
    oldGeneration = grant.generation;
    oldLeaseEpoch = grant.lease_epoch;

    response = Invoke(Action_RENAME, 0, 0, 0, 0, 0, 0, false);
    response = Invoke(Action_TRUNCATE, 0, 1, 0, 0, 0, 0, false);
    response = Invoke(Action_FENCE, 0, 1, oldExtentId,
      oldGeneration, oldLeaseEpoch, 0, false);
    response = Invoke(Action_RECLAIM, 0, 1, oldExtentId,
      oldGeneration, oldLeaseEpoch, 0, false);

    reused = Reserve(2, 1, response.layout_epoch, false);
    assert reused.status == Op_PENDING;
    assert reused.extent_id == oldExtentId;
    assert reused.generation > oldGeneration;
    response = Step(Action_PREPARE, 2, 1, reused, false);
    response = Step(Action_STORE, 2, 1, reused, false);
    response = Invoke(Action_STALE_STORE, 1, 1, oldExtentId,
      oldGeneration, oldLeaseEpoch, 1, false);
    assert response.status == Op_STALE;
    response = Step(Action_PERSIST, 2, 1, reused, false);
    response = Step(Action_COMMIT, 2, 1, reused, false);
    response = Step(Action_PUBLISH, 2, 1, reused, false);
    response = Invoke(Action_UNLINK, 0, 0, 0, 0, 0, 0, false);
    response = Invoke(Action_READ, 0, 1, 0, 0, 0, 0, false);
    assert response.status == Op_NOT_FOUND;
  }

  fun RunMutant() {
    var grant: tResponse;
    var response: tResponse;
    grant = Reserve(opId, rangeId, 1, false);
    assert grant.status == Op_PENDING;
    response = Step(Action_PREPARE, opId, rangeId, grant, false);
    response = Step(Action_STORE, opId, rangeId, grant, false);
    response = Step(Action_COMMIT, opId, rangeId, grant, false);
    response = Step(Action_PUBLISH, opId, rangeId, grant, false);
  }

  start state Init {
    entry (args: (
      server: LifecycleServer,
      actor: int,
      op_id: int,
      range_id: int,
      workflow: tWorkflow
    )) {
      server = args.server;
      actor = args.actor;
      opId = args.op_id;
      rangeId = args.range_id;
      workflow = args.workflow;

      if (workflow == Workflow_HAPPY) RunHappy();
      else if (workflow == Workflow_CONCURRENT) RunConcurrent();
      else if (workflow == Workflow_CRASH_RECOVERY) RunCrashRecovery();
      else if (workflow == Workflow_CRASH_UNCERTAIN) RunCrashUncertain();
      else if (workflow == Workflow_FAILURE_RECLAIM) RunFailureReclaim();
      else if (workflow == Workflow_ABORT_DEATH) RunAbortDeath();
      else if (workflow == Workflow_DESTRUCTIVE) RunDestructive();
      else if (workflow == Workflow_MUTANT) RunMutant();
      raise halt;
    }
  }
}

machine ConcurrentLostReplyScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 0, workflow = Workflow_HAPPY));
      new WorkflowClient((server = lifecycleServer, actor = 2, op_id = 2,
        range_id = 1, workflow = Workflow_HAPPY));
      raise halt;
    }
  }
}

machine RangeConflictScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 0, workflow = Workflow_CONCURRENT));
      new WorkflowClient((server = lifecycleServer, actor = 2, op_id = 2,
        range_id = 0, workflow = Workflow_CONCURRENT));
      raise halt;
    }
  }
}

machine CrashCommittedScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 0, workflow = Workflow_CRASH_RECOVERY));
      raise halt;
    }
  }
}

machine CrashUncertainScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 1, workflow = Workflow_CRASH_UNCERTAIN));
      raise halt;
    }
  }
}

machine FailureReclaimScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 1, workflow = Workflow_FAILURE_RECLAIM));
      raise halt;
    }
  }
}

machine AbortDeathScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 1, workflow = Workflow_ABORT_DEATH));
      raise halt;
    }
  }
}

machine DestructiveScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = false,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 1, workflow = Workflow_DESTRUCTIVE));
      raise halt;
    }
  }
}

machine PublishBeforePersistMutantScenario {
  start state Init {
    entry {
      var lifecycleServer: LifecycleServer;
      lifecycleServer = new LifecycleServer((mutant_publish_before_persist = true,));
      new WorkflowClient((server = lifecycleServer, actor = 1, op_id = 1,
        range_id = 1, workflow = Workflow_MUTANT));
      raise halt;
    }
  }
}
