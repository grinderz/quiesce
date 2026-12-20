# Backrest 1.15.1

Use the [paired hooks](../README.md#stop-and-resume-a-plan) when Backrest
runs restic inside its own container. Both hooks below use the `appdata`
plan from [quiesce.yaml](quiesce.yaml).

## Prepare the containers

1. Set `plans.appdata.hook_owner.docker.container` to the actual Backrest
   container name. If it is `backrest`, replace `backup-agent` with
   `backrest`. Keep the owner outside the target list.
2. Start Quiesce with `serve --manage`. Give only the daemon access to the
   Docker socket and the private journal. Share the control socket directory
   at `/run/quiesce` with Backrest read-only. Use the same UID on both sides.
3. Mount the matching client binary read-only at `/opt/quiesce/quiesce`
   inside Backrest. Give that UID a private, persistent, writable directory
   at `/var/lib/backup-hooks` outside the snapshot. Keep the directory and
   ticket at the same paths throughout the backup.
4. Choose the paths to back up in Backrest. Disable its Docker stop/start
   actions for these targets. Preview the plan from inside Backrest.

```sh
/opt/quiesce/quiesce plan appdata --socket /run/quiesce/control.sock
```

**Backrest dry runs can stop services.** Backrest [runs the start hooks][start]
even in dry-run mode. Use the Quiesce preview above to inspect the plan
without changing containers.

## Configure two command hooks

Add both [command hooks](https://garethgeorge.github.io/backrest/docs/hooks)
to the Backrest **plan** only. Set both to `ON_ERROR_FATAL`. Backrest
exposes no shared run ID in its [template variables][vars]. Serialize
backups and reserve this ticket path for one plan.

**Last start hook** · `CONDITION_SNAPSHOT_START`

```sh
/opt/quiesce/quiesce begin appdata --ticket /var/lib/backup-hooks/appdata.ticket
```

**First completion hook** · `CONDITION_SNAPSHOT_END`

```sh
/opt/quiesce/quiesce end appdata --ticket /var/lib/backup-hooks/appdata.ticket
```

Only a successful `begin` permits reading. If a start hook fails with
`ON_ERROR_FATAL`, Backrest skips the end hook. Never call `end` from a
generic error hook. Check the start log for any automatic recovery.

## Handle notifications and recovery

Backrest runs [repository hooks before plan hooks][order]. Keep repository
notifications on `ON_ERROR_IGNORE` so a delivery failure cannot [stop the
hook sequence][runner]. Put plan notifications after `end`. If you need an
alert when `end` fails, send it from that command hook and preserve the
original exit code.

[Cancellation][cancel] can suppress error alerts. When Backrest runs
cleanup hooks after context cancellation, they share a 30-second timeout.
Check Quiesce status and the ticket if recovery takes longer.

| Exit from `end` | Action |
| --- | --- |
| 0 | Services resumed. Check the Backrest job result and snapshot. |
| 1 | Check `status`, the original ticket and the daemon log. Follow [manual recovery](../README.md#manual-recovery) if needed. |
| 3 | Services resumed and the ticket was removed. Treat the snapshot as suspect and take a fresh backup. Do not retry `end`. |

[vars]: https://github.com/garethgeorge/backrest/blob/v1.15.1/internal/orchestrator/tasks/hookvars.go#L15-L28
[start]: https://github.com/garethgeorge/backrest/blob/v1.15.1/internal/orchestrator/tasks/taskbackup.go#L135-L191
[order]: https://github.com/garethgeorge/backrest/blob/v1.15.1/internal/hook/hook.go#L35-L63
[runner]: https://github.com/garethgeorge/backrest/blob/v1.15.1/internal/orchestrator/taskrunnerimpl.go#L116-L140
[cancel]: https://github.com/garethgeorge/backrest/blob/v1.15.1/internal/orchestrator/tasks/errors.go#L58-L98
