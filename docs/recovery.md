# Recovery and hook behavior

The journal answers two questions. Can a backup still be reading files?
Can an earlier Docker request still change a container? A service can
restart only when both questions have been resolved for that service.
Use the [failure matrix](failure-matrix.md) to trace these decisions
to the relevant tests.

## Run transitions

| Durable phase | Entry condition | Normal next step | Recovery after interruption |
| --- | --- | --- | --- |
| `idle` | No active record | Freeze IDs, names, original states, policy and dependencies under the writer lock | A repeated `end` can read the last matching receipt |
| `preparing` | Frozen plan saved before the first stop | Stop dependents first, check exits, start times and owner, then save `backing_up` before granting the backup | Enter `resuming` for rollback. The backup never received permission |
| `backing_up` | Backup may have received permission | Save `backup_ended` after a matching end, operator confirmation or evidence that the original owner exited | Keep the reservation while the owner could still be reading |
| `backup_ended` | End confirmed, no verification started | Save `verifying` before inspecting targets | Start verification even if the owner is alive. No interruption warning is due yet |
| `verifying` | Consistency inspection may be in progress | Check identity, state and recorded start time for every target, including skipped and released ones. Save `resuming` with any warnings before restarting services | Repeat the check and always warn. Keep the strongest saved finding per target |
| `resuming` | Restore or rollback started | Recheck prerequisites, restore recorded services and verify every required target again. Save the hook receipt before removing the active record | Resolve interrupted actions and recheck readiness without running the snapshot check again |

Only exit 0 from `begin` permits the caller to start reading. An existing
ticket blocks `begin` before any request. If the initial connection fails
or the daemon explicitly refuses the request, the client can remove its
new ticket. If it loses the reply or fails locally after sending the
request, it sends one matching `end` using the secret held in memory.
The daemon can also finish a preparation rollback on its own.

The client holds the ticket lock through printing the ID, checking the
path and any recovery at those steps. It checks file identity again
before unlinking. If closing a descriptor fails after a grant, the
client still sends `end` but leaves the path alone. An unconfirmed
`end` also leaves the ticket in place. A failed `begin` always returns
1, including when its `end` retrieves a warning.

If the client dies before sending `end`, the reservation can remain.
A timeout, disconnect or failed owner inspection supplies no evidence
that the reader has exited.
An owner restart must have a strictly later start time. Check both the
initial timestamp and the restart timestamp against Docker's RFC3339Nano
format. A contradictory state such as `dead` with `Running=true` leaves
the reservation in place. An inspect 404 also needs a fresh successful
list of all containers with the original ID absent.

## Per-container decisions

These decisions assume a direct Docker Engine socket. Quiesce cannot
detect a proxy that returns an error while a start is still queued.

- Write `stopping` or `starting` and increment `attempts` before dispatch.
  Each start records the latest observed start time as `start_baseline`
  and whether Docker's error field was empty as `start_error_was_empty`.
  The journal omits Docker's error text. Directory sync makes the intent
  durable. A crash before dispatch and a lost reply look the same to
  the next worker.
- After a definite refusal a retry is safe. For a timeout, lost reply or
  server error, wait for evidence that the request has settled.
- When Docker answers a start with HTTP 500, save `start_failure_reported`
  on the current `starting` record before inspecting the container. A
  failed inspection leaves the reply available to the next worker. Each
  new start clears that flag before dispatch. If the worker crashes before
  saving the reply, recovery uses the same checks as for a lost reply.
- A stop answered with HTTP 500 stays ambiguous. Its signal can still
  end the process later.
- A stop settles only when the container has exited. A running database
  could still receive a delayed stop.
- A confirmed start moves to `started` before readiness checks so a
  service that exits can be retried.
- Resolve each target only during preparation. Check the original ID and
  recorded name during recovery. Starting a renamed container can create
  two writers on one volume. Docker cannot make inspection and start
  atomic. Keep deployments and manual changes out of the entire run.
- Before writing a receipt, recheck every target except `skipped` and
  `released`. A failed identity or readiness check returns the affected
  target to `pending` and keeps the run in `resuming`. A failed
  inspection, such as a cancelled request or an unavailable Docker
  Engine, also keeps the run in `resuming` but changes neither the step
  nor the reported error. Inspections are sequential. A service can exit
  again after its last check.
- Preserve the last public `error` until the first new service failure
  in a pass or successful completion. A client disconnect or caller
  deadline can interrupt recovery after progress has been saved. Keep
  the last diagnosis and withhold the receipt if cancellation is seen
  before completion. A target's own `ready_timeout` covers the entire
  restore attempt. A shorter Docker read timeout during restore reports
  that the target could not be restored.
- A ready target that an operator later stops stays stopped. Its dependent
  waits. An independent branch may still recover. A `released` prerequisite
  lets dependents proceed, so check the replacement first. Outstanding
  requests need a settled result, confirmed removal or explicit consent.
- Normal manual recovery snapshots the run ID, phase and attempt counter
  before waiting. Check all three under the lock. A queued confirmation
  must never carry over from preparation into a newly granted backup.
  For `--confirm-actions-settled`, compare the operator's run ID and
  `phase:attempts` reference under the writer lock before release or
  settlement. Attempt the lock once, even if a short status probe could
  be the cause of contention. Never queue that confirmation. Withhold
  the reference from `status` during dispatch because the saved attempt
  can still be sent without incrementing its counter.

### Resolving an ambiguous start

The original worker, a restarted daemon and manual `--release` use the
same [Docker checks](../internal/docker/runtime.go) when a start needs
confirmation. This includes a lost reply, HTTP 502, 503 or 504, and a
recorded HTTP 500. Apply the checks in order after a successful inspection.

| Observation | Decision |
| --- | --- |
| Original container running | Start took effect. Check readiness. |
| State other than running, exited or created | Keep the request pending. |
| Container exited or created and Docker reported HTTP 500 for this attempt | The request is settled. Recovery can retry once the container is eligible to start. |
| Either timestamp missing, invalid or zero, or time moved backwards | Keep the request pending. |
| Start time strictly later than the recorded baseline | Start took effect even if the service already exited. A subsequent recovery can retry it. |
| Same instant, error field previously empty and now populated | Docker recorded a new failure. Recovery can retry. |
| Same instant and any other error history | Keep the request pending. |

Compare RFC3339 timestamps at nanosecond precision. Different offsets
and trailing zeros can describe the same start. Refresh both observations
before every attempt. A port conflict from an earlier request can remain
visible while a retry is still queued. Releasing the target then could
let that retry start a writer during the next backup. If the error
persists after a lost reply, use
[manual settlement](../README.md#manual-recovery) with the reference
from `status` only after checking all outstanding Docker requests.

## End acknowledgement

The [coordinator](../internal/coordinator/coordinator.go) validates the
ticket under the writer lock and saves `backup_ended` even if the client
disconnected while waiting for the owner check. A fresh worker can then
finish without the client or an owner restart. While the journal shows
`backing_up`, the reservation remains in force. Retry with the original
ticket only after confirming the backup has finished reading.

The worker checks for cancellation before saving `verifying`. From that
point on, it saves each new finding before the next Docker read.
If a write fails or the worker exits, a temporary change may disappear
before the next inspection.
A worker **entering** from `verifying` repeats the checks and keeps the
strongest finding per target. A confirmed change supersedes a failed
inspection. Later success cannot clear either finding. When entering
`resuming`, the worker records whether verification was interrupted.
If no specific finding survives, the warning reads
`backup verification was interrupted`. This can flag a clean snapshot
even if the first worker stopped before its first inspection.

A manual release on entry to `backup_ended` or during a verification
retry is saved before checking cancellation or inspecting another
target. Recovery still checks the released target for changes and
leaves it alone during restart.

After the final inspection, the [worker](../internal/coordinator/resume.go)
saves the result with `resuming` before any start, even if the caller
disconnected just after the final reply. An inspection interrupted by
cancellation or a write failure before rename leaves `verifying` in place.
If directory sync fails after rename, recovery may see either record.
Reentry from `verifying` requires a warning. Reentry from `resuming`
preserves the saved result, including a clean one.

When the daemon finishes on its own, it logs any warning and saves the
receipt. A matching `end` retrieves it. An error alongside a warning
follows the ordinary failure path. See the
[hook exit codes](../README.md#stop-and-resume-a-plan).

The client sends `Quiesce-Accept-Warning: 1` on `end`. Without that
header, a warning produces HTTP 409 so the client retains its ticket.
Retry with a client that accepts warnings and the same ticket before
another hook pair replaces the receipt.

## Journal format

All plans sharing `state_dir` share one reservation, even when every
target was already stopped. The [store](../internal/journal/store.go)
syncs a private temporary file, renames it atomically, then syncs the
directory. Keep `journal.lock` in place. It must be a regular file owned
by the daemon user with mode `0600` and one link.

- `active.json` holds a format 2 run. The owner ID and start time,
  ticket fingerprint, and each target's full container ID and name
  are required. Timeouts use the same policy as the plan and are
  written as integer nanoseconds. The minimum is one second.
- A target's `finding` is absent, `unverified` or `changed`. The
  `verification_interrupted` flag records reentry into verification.
  Status and completion group findings by severity in plan order.
  Only the resulting message is capped at 63 KiB. Truncation keeps
  whole target names and marks the omitted tail.
- `last-end-v2.json` holds the latest completion. Both fields are
  required. `key` is the plan and ticket fingerprint. `warning` is
  the exact message returned on replay, empty for a clean recovery.
  Writing the receipt precedes removing the active record.

[Validation](../internal/journal/run.go) rejects unsupported journal
versions, invalid transitions and incomplete identities. Both files
reject unknown or duplicate JSON fields, including case variants
and escaped duplicates. A missing or false `start_error_was_empty`
never establishes that a Docker error is new.

Version 0.1.0 used the same lock and active filename. Finish any
interrupted work with its original version. Leave its `last-end.json`
in place. The new reader ignores that file. Follow the
[upgrade steps](../README.md#upgrading-from-010) before switching versions.
