# Recovery failure matrix

Use the [phase transitions](recovery.md#run-transitions) to locate a
failure. Read each row as a test of what the next worker may do with
the **durable** record, even if the previous worker lost its reply.
The last column names the tests that exercise each decision. Run
`make lint.matrix` to check these names against the tests Go discovers.

## Permission to read backup data

| Interruption or evidence | Required behavior | Regression tests |
| --- | --- | --- |
| Invalid plan, existing ticket, failed dial or explicit refusal | No backup or automatic end. Remove only a newly created ticket. | `TestHookRejectsInvalidPlanBeforeTicket`, `TestHookTicketLifecycle`, `TestBeginRetryAfterDialFailure`, `TestReadOnlyHookTickets` |
| Lost or invalid begin reply, broken stdout or changed ticket path | Send one end with the new secret. Exit 1 even on acknowledgement or warning. Remove only a verified original ticket after acknowledgement. | `TestBeginReconciliation`, `TestBeginOutputFailure`, `make test.integration` |
| Rollback incomplete or automatic end unconfirmed | The daemon can resume rollback on its own. A client calling `end` must present the matching ticket. If `end` fails, including on dial, preserve both errors and the ticket. | `TestEndAfterFailedBeginRollback`, `TestBeginReconciliation`, `TestBeginKeepsTicketAfterInvalidReply` |
| Running target with Docker auto-removal | Reject preview and begin before the first stop. The owner and skipped targets are never stopped. | `TestSnapshot`, `TestAutoRemove`, `make test.integration` |
| Stop failed, unexpected exit code or restarted writer before grant | Roll back. Grant no backup while any target can still be writing. | `TestFailedPreparation`, `TestRestartDuringPreparation` |
| Crash before or after a Docker request | Save intent before dispatch. Resolve it before another request for that target. | `TestRecoverCrash`, `TestRecoveredIntentIsCheckpointed` |
| Owner is live, malformed or unreachable | Keep `backing_up`. Require a valid later start time for a restart or corroborate a 404 with fresh inventory. | `TestOwnerStartTime`, `TestDeadOwnerFlags`, `TestRuntimeConfirmMissing` |
| End interrupted during verification | Keep `verifying`. Reinspect even skipped targets. Preserve each saved finding and merge new ones. | `TestEndInterruptedBeforeResume`, `TestInterruptedVerificationKeepsObservedChange`, `TestRepeatedVerificationMergesWarning` |
| Caller gone after sending a valid end, before verification | Persist `backup_ended`. A fresh worker performs the first check despite a live owner. A wrong ticket keeps `backing_up`. | `TestEndBeforeVerification`, `TestManagedEndDisconnected`, `TestFaultsFromBackupEnded` |
| Caller disconnects after the last inspection | The check is complete. Save `resuming` with any findings before returning, so a retry does not report an interruption. | `TestCompletedVerificationIsNotInterrupted` |
| First warning lost on a failed write, cancellation or crash | On reentry from `verifying`, even a clean reinspection requires a warning. Save it with `resuming` before any start. Replay the same result for the ticket. | `TestVerificationWriteFailure`, `TestInterruptedVerificationCleanRetry`, `TestInterruptedVerificationEmptyWarning` |

## Permission to start and acknowledge

| Interruption or evidence | Required behavior | Regression tests |
| --- | --- | --- |
| Lost stop reply while the process still runs | A delayed stop may still arrive. Keep the intent unresolved and block dependents. | `TestDelayedStop`, `TestReleaseRequiresSettledRequest` |
| Failed or ambiguous start | Apply the [start evidence table](recovery.md#resolving-an-ambiguous-start). An old Docker error cannot settle a new attempt after a crash before saving the reply. | `TestStartOutcomeAfterExit`, `TestStaleStartError`, `TestStartCrashBeforeSavingFailure`, `make test.integration` |
| Missing or unhealthy prerequisite | Block its dependent. Another branch may proceed only after checking its own prerequisites. | `TestPrerequisiteLostDuringResume`, `TestDependencyLostWhileInspectingClient` |
| Independent service exits while another starts | Return the failed target to `pending`. Keep the ticket. Respect a manual stop on retry. | `TestIndependentTargetLostBeforeCompletion` |
| Final inspection returns a different full ID or a changed name | Mark the target pending. Issue no receipt and never act on the replacement. | `TestFinalInspectIdentity`, `TestRenamedContainerNeedsReview` |
| Final inspection fails or gives an incomplete ID | Withhold the receipt. Keep the last known step and diagnosis. Empty `pending` can still mean `resuming`. | `TestFinalInspectIdentity`, `TestTransientErrorBeforeCompletion` |
| Caller cancels or its deadline expires | Save progress and keep the last service error. A retry rechecks ready targets and can temporarily expand `pending`. | `TestCancelledEndRetry`, `TestResumeDeadlines` |
| Docker read times out before readiness deadline | Report a restore failure during startup. Only the target's own timeout justifies a readiness timeout. | `TestReadTimeoutIsNotReadinessTimeout`, `TestResumeDeadlines` |
| Manual settlement races with dispatch or a new attempt | Withhold the reference during dispatch. Fail immediately on contention. Compare run, phase and attempt under lock before releasing any dependent. | `TestActionReference`, `TestSettledOverrideNeverQueues`, `TestStaleRecoveryConfirmation`, `make test.integration` |
| Operator uses `--release` before verification or on a retry | Persist the release before another inspection, even after a second interruption. Still check the target. A release before verification can finish cleanly if nothing changed. Reentering `verifying` always warns. | `TestReleaseBeforeVerification`, `TestReleaseOnVerificationRetry` |
| Verification finds a removed target | Keep the warning through `--release` and recovery. A matching `end` replays it and removes the ticket. | `TestReleaseRemovedTarget`, `TestFaultsDuringRelease`, `make test.integration` |
| Acknowledgement lost or snapshot changed | Replay only the matching receipt. Preserve a warning on retry. Exit 3 requires acknowledged recovery and ticket cleanup. | `TestTicketRecovery`, `TestManagedEndWarning`, `TestManagedEndCleanupFailure` |

## Durable storage

| Interruption or evidence | Required behavior | Regression tests |
| --- | --- | --- |
| Restrictive inherited umask at startup | A managed daemon launched under `0777` creates private state and socket directories with mode `0700`. Socket and both locks have mode `0600`. | `make test.integration` |
| Brief status probe or busy writer | Ordinary operations can retry within 100 ms. Check the deadline before the next attempt. | `TestWriterToleratesStatusProbe`, `TestWriterLockDeadline` |
| Second interruption during recovery | Inject both faults at reachable calls and check the warning outcome independently on completion and replay. | `TestDoubleFaultsDuringEnd`, `TestDoubleFaultsAfterOwnerExitAndBegin`, `TestFaultsAfterOwnerExit`, `TestFaultsDuringEnd` |
| Restrictive umask or concurrent creation in a prepared directory | New lock, journal and receipt must be private and usable by the owner. Never repair a competing writer's inode. | `TestRestrictiveJournalUmask`, `TestConcurrentFirstLock`, `TestIncompleteJournalLock` |
| Previous version has an active run, with or without a warning | Refuse status, recovery and new backups. Direct the operator to the original daemon. Leave the file and containers untouched. | `TestStatusRejectsPreviousJournal`, `TestUpgradeBlocksActiveRun` |
| Only a 0.1.0 receipt remains | Never acknowledge an old ticket. A fresh hook pair succeeds without changing the old receipt. | `TestUpgradeIgnoresPreviousReceipt`, `make test.integration` |
| Invalid journal, duplicate or unknown fields | Reject malformed identities, policies, phases, findings, steps and noncanonical keys. Do not infer a version from ambiguous JSON. | `TestRunValidate`, `TestRunValidateSteps`, `TestDuplicateJournalFields`, `TestJournalFieldNames`, `TestUnknownFieldDiagnosis`, `FuzzJournalRecord` |
| Damaged completion receipt | Require a valid fingerprint and an explicit warning string. Reject ambiguous fields and oversized input. | `TestCleanReceipt`, `TestMalformedReceipt`, `TestDuplicateReceiptFields`, `TestLargeReceipt`, `TestReceiptReadLimit` |
| Findings exceed the message limit | Keep every finding in the journal. Group changes before inspection failures and truncate only the display text. | `TestWarningSummary`, `TestTruncatedWarningRetry`, `TestWarningSeparatorAtLimit` |
| Failed write before rename | Keep the prior file. Stop before dispatch if intent cannot be saved. Remove abandoned temporary files under the lock. | `TestStoreFailedSavePreservesPreviousRecord`, `TestStartCheckpointFailureStopsRecovery`, `TestLockRemovesAbandonedTemporaryFiles` |

## How to check a change

Start with the affected rows, then run the [full checks](../README.md#development).
This example covers identity, cancellation, deadlines and settlement.

```sh
make test ARGS="-count=1 -run 'Test(FinalInspectIdentity|CancelledEndRetry|ResumeDeadlines|ActionReference)'"
```

The [fault tests](../internal/coordinator/fault_test.go) interrupt each
runtime call in `begin`, `end`, recovery after owner exit and manual release.
For paired faults in the first three paths, measure how many calls a
fresh worker makes after each first fault. Inject the second fault at
each of the first six reachable calls in separate runs. Assert the exact
fault count and verify that failed writes blocked publication. Check that
no backup starts while a writer runs and no dependent starts early.
Check for missing or unexpected warnings at completion and on receipt replay.

Run the [integration test](../scripts/test-integration.sh) on an isolated
Docker Engine. Check that clients wait for database health, losing a
ready service blocks completion and repairing it lets the same ticket
finish. Power loss, filesystem durability and availability after the
last inspection need separate operational checks.
