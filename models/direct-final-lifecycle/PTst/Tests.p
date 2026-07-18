test tcConcurrentLostReply [main = ConcurrentLostReplyScenario]:
  assert LifecycleSafety in union LifecycleSystem, { ConcurrentLostReplyScenario };

test tcRangeConflict [main = RangeConflictScenario]:
  assert LifecycleSafety in union LifecycleSystem, { RangeConflictScenario };

test tcCrashCommittedRecovery [main = CrashCommittedScenario]:
  assert LifecycleSafety in union LifecycleSystem, { CrashCommittedScenario };

test tcCrashUncertainRecovery [main = CrashUncertainScenario]:
  assert LifecycleSafety in union LifecycleSystem, { CrashUncertainScenario };

test tcPersistFailureReclaim [main = FailureReclaimScenario]:
  assert LifecycleSafety in union LifecycleSystem, { FailureReclaimScenario };

test tcAbortAndClientDeath [main = AbortDeathScenario]:
  assert LifecycleSafety in union LifecycleSystem, { AbortDeathScenario };

test tcDestructiveStaleStore [main = DestructiveScenario]:
  assert LifecycleSafety in union LifecycleSystem, { DestructiveScenario };

test tcPublishBeforePersistMutant [main = PublishBeforePersistMutantScenario]:
  assert LifecycleSafety in union LifecycleSystem, { PublishBeforePersistMutantScenario };
