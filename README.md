# Quiesce

Stop Docker services for a backup and bring them back in dependency order.

**Linux · Go 1.27 · [MIT](LICENSE)**

Quiesce stops writers before your backup tool reads their data. It records
which containers were running and restarts only those containers. Your
backup tool owns the schedule, credentials, snapshots, retention and restores.

Use Quiesce with a backup tool that runs the entire job in a Docker
container and supports before and after hooks. See the
[Backrest example](examples/backrest.md) for one integration.

## How it works

```text
Backup container                       Operator
  begin / end hooks                      plan / status
       │                                      │
       └────────── private Unix socket ───────┘
                          │
                quiesce serve --manage
                     ├── recovery journal
                     └── Docker Engine
```

One binary provides the daemon and the client. The daemon controls Docker
and stores recovery state. The client requests a configured plan by name
and keeps a private ticket between hooks. The `hook_owner` identifies
the container whose lifetime covers the backup. Quiesce can recover if
that container exits, restarts or disappears.

[Quick start](#quick-start) · [Configuration](#configuration) ·
[Hooks](#stop-and-resume-a-plan) · [Status](#status) ·
[Manual recovery](#manual-recovery) · [Development](#development)

## Quick start

From the repository root with Go 1.27 and Make, build the CLI and check
the [example plan](examples/quiesce.yaml) offline.

```sh
make build
export PATH="$PWD/artifacts:$PATH"
quiesce validate --config examples/quiesce.yaml --show-order
```

```text
Valid configuration (targets=4, plans=1)
appdata
  stop   downloads, dump, reader -> db
  start  db, downloads -> dump, reader
```

The reader and dump job must stop before PostgreSQL and wait for it to
be healthy on startup. The `downloads` service has no dependencies.
Arrows separate dependency levels. Quiesce processes each level one
container at a time.

### Using a published image

The [GHCR image](https://github.com/grinderz/quiesce/pkgs/container/quiesce)
targets Linux on amd64 and arm64. Set `QUIESCE_VERSION` in your shell to
a published tag (`X.Y.Z` without a `v` prefix). Use the same tag for the
daemon and the hook client. The following commands use Docker to extract
the executable for the local platform without starting a container.

```sh
export PATH="$HOME/.local/bin:$PATH"
(
  set -eu
  : "${QUIESCE_VERSION:?Choose a published Quiesce tag from GHCR}"
  image="ghcr.io/grinderz/quiesce:$QUIESCE_VERSION"
  id=$(docker create "$image")
  trap 'docker rm "$id" >/dev/null' EXIT
  mkdir -p "$HOME/.local/bin"
  docker cp "$id:/quiesce" "$HOME/.local/bin/quiesce"
  "$HOME/.local/bin/quiesce" --version
)
```

## Configuration

Adapt [the example](examples/quiesce.yaml) to your host and save it as
`quiesce.yaml`. Commands that load YAML default to `./quiesce.yaml`.
Use `-c PATH` for a different file or `-c -` for standard input.

- A **target** selects one container by exact name or by Compose
  `project` and `service` labels. Only the Compose selector ignores
  one-off jobs started with `docker compose run`.
- A **plan** groups targets for one backup. Include every writer to the
  data and every prerequisite. Declare `requires` explicitly, including
  dependencies already in Compose.
- For `begin`, set `hook_owner.docker` to the backup container using
  the same selector syntax. The example uses `backup-agent`. It must
  be running, separate from the daemon and outside the target set.
  A plan without an owner supports `validate` and `plan` only.

Use one YAML document with `version: 1` and at least one target and plan.
Unknown fields, duplicate keys and null values are errors. Names start
with an ASCII letter or digit and may also contain `_`, `-` and `.`.
Compose project names allow only lowercase letters, digits, `_` and `-`.
Plan names are limited to 4096 characters.

| Setting | Default | Rule |
| --- | --- | --- |
| `state_dir` | `/var/lib/quiesce` | Absolute journal path without `..` components |
| `control_socket` | `/run/quiesce/control.sock` | Clean absolute file path outside `state_dir` |
| `docker.socket` | `/var/run/docker.sock` | Absolute Docker Engine socket outside `state_dir`, distinct from the control socket and its lock |
| `defaults.stop_timeout` | `2m` | At least `1s`. Quiesce allows 10 more seconds for Docker's reply. |
| `defaults.ready_timeout` | `3m` | At least `1s` per target |
| `defaults.ready` | `running` | `running` or `healthy`. Health gating requires a Docker health check. |
| `defaults.exit_codes` | `[0]` | Distinct integers from 0 to 255, excluding 137. At least one code is required. |

Targets may override the defaults. An explicit `exit_codes` list
replaces the default list. The reader in the example accepts 143 after
SIGTERM. An OOM kill or exit 137 always fails preparation.

### Preview a live plan

Run on the daemon host with Docker access. Connect `docker.socket`
directly to Docker Engine. A socket proxy could report a failed start
while Docker still has the request queued. Quiesce ignores Docker
contexts and `DOCKER_HOST`.

```sh
quiesce validate --show-order
quiesce plan appdata
```

`validate` assumes all targets are running. `plan` inspects Docker
without changing containers. Here the dump job is already stopped.

```text
Target     Container         State    Health   Stop wave  Start wave  Ready
db         reader-db-1       running  healthy  2          1           healthy
reader     reader-app-1      running  healthy  1          2           healthy
dump       reader-db-dump-1  exited   -        -          -           skipped
downloads  downloads         running  -        1          1           running

Hook owner  backup-agent (running)
```

The waves show the order for running targets. `Health` is the current
Docker report. `Ready` is the condition Quiesce waits for on recovery.
A stopped target stays stopped. A running target with a stopped
prerequisite fails the preview.

Quiesce rejects missing or ambiguous matches, duplicate container IDs,
unsafe states and running targets with auto-removal (`--rm`). Keep the
daemon out of the plan. Custom hostnames and hidden container metadata
can prevent self-detection. The daemon checks the plan again at `begin`.

## Stop and resume a plan

### Upgrading from 0.1.0

This release uses journal format 2. Keep the YAML at `version: 1`.

1. Pause the backup scheduler and wait for all readers and hooks to finish.
2. With 0.1.0, check the original state mount, confirm `status` reports
   `idle` and check for outstanding tickets. Resolve any pending run or
   ticket with 0.1.0, including retries of `end`.
3. Switch the daemon and client together, keeping the state volume. Check
   status and complete one backup before resuming the schedule.

The new daemon refuses an older active journal. It leaves the old receipt
untouched and cannot acknowledge an old ticket. Apply the same idle and
ticket checks before rollback. See [on-disk state](docs/recovery.md#journal-format)
for the files that survive a restart.

### Prepare the daemon and client

| Location | Access and lifetime |
| --- | --- |
| Journal directory | Owned and writable only by the daemon user. Use persistent storage outside the backup sources with file locking, atomic rename and fsync. |
| Control socket directory | Share this runtime directory with the hook client. Use the same UID for both and keep the journal outside the shared mount. |
| Ticket directory | Owned and writable only by the hook client. Keep it outside the snapshot and use an absolute path without symlinks. |

Give only the daemon access to the Docker socket. Anyone with access
to the managed control socket can request downtime. The daemon creates
missing socket directories with mode `0700` and binds a `0600` socket.
The immediate parent must belong to the daemon user and disallow writes
by group or others.

Create the ticket directory in the backup container, for example
`/var/lib/backup-hooks`, on a volume that survives container replacement.
The client needs Linux `openat2`. Keep the same directory mounted at
the same path and let only Quiesce change the ticket until both hooks finish.

Start the foreground daemon on the Docker host. It loads the YAML once.
Restart it after configuration changes, while idle with no outstanding
tickets. Avoid deployments and manual container changes during a backup.

```sh
quiesce serve --manage
```

Stop the daemon with Ctrl+C or SIGTERM. After a crash, managed mode
can reclaim its own unreachable socket using the adjacent `.lock` file.

### Configure the hooks

Run the following commands inside the backup container. They use
`/run/quiesce/control.sock` by default. If mounted elsewhere, pass
the same `--socket` path to both commands.

| When | Command |
| --- | --- |
| Before reading any data | `quiesce begin appdata --ticket /var/lib/backup-hooks/appdata.ticket` |
| After a successful `begin`, once all reads have ended, even if the backup failed | `quiesce end appdata --ticket /var/lib/backup-hooks/appdata.ticket` |

**Start the backup only when `begin` exits 0.** The run ID on stdout
can appear before the final ticket check. It is safe to log. Keep the
ticket secret. Rule out delayed hooks before reusing a ticket path.

If `begin` fails, abort the backup. Never run an unconditional `end`
from an error handler. An existing ticket blocks `begin` before it
sends a request. If the reply is lost or the client fails after a
grant, the client tries `end` once with its own secret. Recovery can
take time. Even a successful recovery leaves the failed `begin` at exit 1.

| `end` exit | Meaning and next step |
| --- | --- |
| 0 | Recovery acknowledged and ticket removed. Check the backup tool's own result. |
| 1 | Check status, the original ticket and daemon logs. Repair any storage errors before retrying. |
| 3 | Services resumed and the ticket was removed. Treat the snapshot as suspect, inspect the warning and take a fresh backup. Do not retry `end`. |

Run plans sharing a `state_dir` one at a time. They share one reservation
and only the latest completion receipt. If a ticket remains, identify
the job and confirm all its reads have ended. Retry `end` with the original
plan and ticket before the next backup can replace the receipt. This
also works after a daemon restart.

## Status

Query the daemon from a client with access to the control socket.
Plain `quiesce serve` offers these read-only commands without enabling
hooks or automatic recovery.

```sh
socket=/run/quiesce/control.sock
quiesce status --socket "$socket" --json
quiesce plan appdata --socket "$socket"
```

The socket speaks HTTP. Read-only requests use `GET /v1/status` and
`GET /v1/plans/{name}`. Managed mode adds `POST /v1/begin/{name}` and
`POST /v1/end/{name}`. Use the CLI to handle the `Quiesce-Ticket` header.
With `--socket` there is no local fallback. Omit `--config` and `--state-dir`.

On the daemon host, `status` can read the journal directly without Docker.
Use the original state directory if the configuration is unavailable.

```sh
quiesce status --json
quiesce status --state-dir /var/lib/quiesce --json
```

**Check the phase.** Exit 0 means the status query succeeded. A missing
directory also reports `idle`, so verify the state mount before acting.

| Phase | Meaning |
| --- | --- |
| `idle` | No active record in this directory |
| `preparing` | Stopping writers. No permission to read yet. |
| `backing_up` | The backup may be reading. A disconnect alone cannot release it. |
| `backup_ended` | End confirmed. Verification has yet to start. |
| `verifying` | Checking for changes during the backup. An interrupted check flags the snapshot. |
| `resuming` | Restoring the original containers and checking readiness |

`pending` lists services awaiting readiness or release. It can be empty
while a final check is outstanding. Inspect `error` and `warning` and
check the daemon log for details.

The managed daemon checks for interrupted work at startup and every
two seconds. After a restore failure it retries in five seconds.
A live owner can keep a reservation indefinitely. An owner restart,
exit or confirmed removal allows recovery. Quiesce uses the IDs and
dependencies recorded at `begin` even if the YAML has changed. See the
[recovery rules](docs/recovery.md) for how Quiesce handles uncertain
Docker requests and interrupted verification.

## Manual recovery

If the end hook was lost, retry it with the original ticket once you
have independently verified that the backup is over. If that is
impossible, use `recover` on the daemon host with access to the original
journal and Docker Engine. Keep the same state mount and Docker Engine
throughout recovery. Never delete the journal, replace a live lock or
discard a ticket to clear a pending operation.

Read the active run ID from `status`. **Confirm that no process can
still read the backup sources for this job** before using that ID.
The values below are examples.

```sh
quiesce status --json
quiesce recover --run-id 7UMZQ5KPVJV3VN2X4DIT2EFZWO --confirm-backup-ended
```

Ordinary `recover` waits up to 30 seconds for the writer lock. If the
run, phase or attempt changes while waiting, inspect the situation
again. A consistency warning makes `recover` exit 1. A retained ticket
can still retrieve the result through `end` while the receipt matches.

### Unresolved Docker requests

A stopped container can still have a queued start. A running container
can still have a delayed stop. A crash before dispatch can leave a
recorded intent unresolved indefinitely.

1. Read the run ID and `action_ref` (`Action` in text output) together.
   Wait for the reference to appear before checking the outcome.
2. Independently confirm that the backup is over and **all outstanding
   Docker requests have settled**. Check the original containers and
   Docker daemon. See the [start evidence table](docs/recovery.md#resolving-an-ambiguous-start).
3. Pass the exact phase and attempt from that observation. The example
   confirms attempt 6 and all earlier requests in this run.

```sh
quiesce recover --run-id 7UMZQ5KPVJV3VN2X4DIT2EFZWO \
  --confirm-backup-ended --confirm-actions-settled resuming:6
```

Manual settlement makes one lock attempt. If the lock is busy, the
reference changes or no unresolved requests remain, read `status` and
repeat the independent checks before retrying.

If a target was removed or replaced, review the replacement first.
Use `--release db,reader` only to leave those originally running
targets as they are and let their dependents proceed without them.
Unresolved requests still require evidence or explicit confirmation.

## Development

Start with `make help`. Linting also needs Bash, Git, ShellCheck and `uvx`.
For recovery changes, use the [failure matrix](docs/failure-matrix.md)
to select regression tests.

- `make go.format` runs golines, gofumpt, goimports and gci at `@latest`.
  The default line length for golines is 120 (`GO_LINE_LENGTH`).
- `make lint.fmt lint` checks formatting with golangci-lint and runs all
  linters. `make lint.fix` applies the fixes supported by golangci-lint.
- `make test.repeat GO_TEST_REPEAT_COUNT=10` repeats shuffled race tests.
  Set `GO_TEST_TAGS` to a space- or comma-separated list of build tags.
- `make test.coverage` writes reports under `ARTIFACTS_DIR` (default
  `artifacts`). Set `GO_TEST_COVERAGE_THRESHOLD` to enforce a minimum
  percentage. It defaults to 0.
- `make test.docker`, `make test.docker.repeat` and `make test.docker.coverage`
  use named Go caches and mount the source tree read-only. Only the
  coverage target mounts a writable output directory.

`make test.integration` requires Python 3, an isolated local Docker Engine
at `/var/run/docker.sock` and a local `redis:6.2-alpine` image. It creates
disposable containers, including two competing for a loopback port.
The regular test suite runs without Docker. On pull requests and release
tags, CI runs the recovery tests with the native Linux release binary.

To test a release candidate locally on Linux with Docker Buildx, set
`QUIESCE_VERSION` to the proposed version (`X.Y.Z` without a `v` prefix)
and run `make test.release VERSION="$QUIESCE_VERSION"`.

To publish, tag the tested commit on `main` with that version. The
[publish workflow](.github/workflows/release.yml) runs
[CI](.github/workflows/ci.yml) and publishes one multi-platform GHCR
image under the exact tag. It skips `latest` and GitHub Releases. If
publishing fails, check the tag and GHCR before retrying.
