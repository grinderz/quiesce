#!/usr/bin/env bash
# Run only through make test.integration. Use the same local socket as Quiesce.
set -euo pipefail
umask 077
unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH
engine() { docker --host unix:///var/run/docker.sock "$@"; }

image=redis:6.2-alpine
if [[ ${PULL_TEST_IMAGE:-0} == 1 ]]; then
    engine pull "$image"
fi
engine image inspect "$image" >/dev/null || {
    echo "Missing local test image. Run docker pull $image first." >&2
    exit 1
}

bin=${INTEGRATION_BIN:?Run make test.integration}
"$bin" --version
tmp=$(mktemp -d /tmp/quiesce-test.XXXXXXXXXXXX)
prefix=${tmp##*/}
cfg=$tmp/quiesce.yaml
socket=$tmp/run/control.sock
journal=$tmp/state/active.json
daemon=
declare -A ids=()

cleanup() {
    local rc=$? id
    trap - EXIT
    set +e
    if [[ -n $daemon ]]; then
        kill "$daemon"
        wait "$daemon" || rc=1
    fi
    if (( rc != 0 )); then
        [[ ! -f $tmp/daemon.log ]] || cat "$tmp/daemon.log" >&2
        "$bin" status --state-dir "$tmp/state" >&2
    fi
    for id in "${ids[@]}"; do
        engine rm --force --volumes "$id" >/dev/null || rc=1
    done
    rm -rf -- "$tmp"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP

create() {
    local role=$1 id
    shift
    local entrypoint=redis-server network=none
    local -a args=(--save '' --appendonly no)
    if [[ $role == slow ]]; then
        entrypoint=/bin/sh
        args=(-c 'trap "echo stopping; sleep 2; exit 0" TERM; while :; do sleep 0.1; done')
    elif [[ $role == port || $role == blocker ]]; then
        # Docker needs a bridge to publish ports. Keep Redis private.
        network=bridge
        args+=(--bind 127.0.0.1)
    fi
    id=$(engine create --name "$prefix-$role" --label "quiesce.test=$prefix" \
        --network "$network" --read-only --tmpfs /tmp:mode=1777,size=1m --tmpfs /data:mode=1777,size=1m \
        --user 65532:65532 --cap-drop ALL --security-opt no-new-privileges:true \
        --pull=never --entrypoint "$entrypoint" "$@" "$image" "${args[@]}")
    ids[$role]=$id
}

inspect() { engine container inspect --format "{{.State.$2}}" "${ids[$1]}"; }
client() { "$bin" "$@" --socket "$socket"; }
phase() { [[ $(client status --json) == *\"phase\":\"$1\"* ]]; }
healthy() { [[ $(inspect db Health.Status) == healthy ]]; }
running() { [[ $(inspect "$1" Status) == running ]]; }
# Docker trims trailing zeros from fractional seconds, so compare numbers.
finished() { date -d "$(inspect "$1" FinishedAt)" +%s%N; }
stopped() { [[ $(inspect "$1" Status) == exited ]]; }
wait_for() {
    local until=$((SECONDS + 15))
    until "$@" 2>/dev/null; do
        if (( SECONDS >= until )); then
            echo "Timeout waiting for $*" >&2
            return 1
        fi
        sleep 0.1
    done
}
expect_exit() {
    local expected=$1 rc=0
    shift
    "$@" >"$tmp/rejected" 2>&1 || rc=$?
    if (( rc != expected )); then
        echo "Expected exit $expected, got $rc for $*" >&2
        return 1
    fi
}
reject() { expect_exit 1 "$@"; }

serve() {
    (
        umask 0777
        exec "$bin" serve --manage --config "$cfg"
    ) >>"$tmp/daemon.log" 2>&1 &
    daemon=$!
}
crash() {
    kill -KILL "$daemon"
    wait "$daemon" 2>/dev/null || [[ $? == 137 ]]
    daemon=
}
restored() {
    wait_for phase idle
    [[ ! -e $journal ]]
    healthy
    running app
    stopped skipped
    [[ $(inspect skipped StartedAt) == "$unchanged" ]]
}

# /tmp is fresh on each start. The database stays unready until the test
# opens the gate, so early client starts cannot hide behind fast health checks.
create db --health-interval=1s --health-cmd='test -f /tmp/ready && redis-cli ping | grep -qx PONG'
create app
create skipped
create owner
create slow
create transient --rm
engine start "${ids[@]}" >/dev/null
engine exec "${ids[db]}" touch /tmp/ready
engine stop "${ids[skipped]}" >/dev/null
unchanged=$(inspect skipped StartedAt)

cat >"$cfg" <<YAML
version: 1
state_dir: $tmp/state
control_socket: $socket
docker: {socket: /var/run/docker.sock}
defaults: {stop_timeout: 10s, ready_timeout: 30s}
targets:
  db: {docker: {container: $prefix-db}, ready: healthy}
  app: {docker: {container: $prefix-app}, requires: [db]}
  skipped: {docker: {container: $prefix-skipped}}
  slow: {docker: {container: $prefix-slow}}
  aux: {docker: {container: $prefix-app}}
  bad: {docker: {container: $prefix-app}, exit_codes: [42]}
  transient: {docker: {container: $prefix-transient}}
  port: {docker: {container: $prefix-port}}
plans:
  unsafe: {targets: [aux, transient], hook_owner: {docker: {container: $prefix-owner}}}
  appdata: {targets: [db, app, skipped], hook_owner: {docker: {container: $prefix-owner}}}
  interrupt: {targets: [slow], hook_owner: {docker: {container: $prefix-owner}}}
  single: {targets: [aux], hook_owner: {docker: {container: $prefix-owner}}}
  independent: {targets: [aux, db], hook_owner: {docker: {container: $prefix-owner}}}
  rollback: {targets: [bad], hook_owner: {docker: {container: $prefix-owner}}}
  published: {targets: [port], hook_owner: {docker: {container: $prefix-owner}}}
YAML
echo "Start the managed daemon under a restrictive umask"
serve
wait_for phase idle
for dir in "$tmp/run" "$tmp/state"; do
    [[ $(stat -c %a "$dir") == 700 ]]
done
for path in "$socket" "$socket.lock" "$tmp/state/journal.lock"; do
    [[ $(stat -c %a "$path") == 600 ]]
done
wait_for healthy

echo "Complete the first backup with a clean 0.1.0 receipt still on disk"
printf '"%064d"\n' 0 >"$tmp/state/last-end.json"
client begin single --ticket "$tmp/upgrade"
stopped app
cp "$journal" "$tmp/upgrade.json"
client end single --ticket "$tmp/upgrade"
[[ ! -e $tmp/upgrade ]]
restored
python3 -IB - "$tmp" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
run = json.loads((root / "upgrade.json").read_bytes())
assert run["version"] == 2 and run["phase"] == "backing_up"
assert json.loads((root / "state/last-end.json").read_bytes()) == "0" * 64
receipt = json.loads((root / "state/last-end-v2.json").read_bytes())
assert receipt == {"key": run["ticket_hash"], "warning": ""}
PY

echo "Reject auto-removal before stopping any target"
before=$(inspect app StartedAt)
reject client plan unsafe
reject client begin unsafe --ticket "$tmp/unsafe"
phase idle
[[ ! -e $tmp/unsafe && $(inspect app StartedAt) == "$before" ]]
running app
running transient

echo "Reject an unexpected exit code and roll back the completed stop"
before=$(inspect app StartedAt)
reject client begin rollback --ticket "$tmp/bad"
wait_for phase idle
running app
[[ $(inspect app StartedAt) != "$before" ]]

[[ ! -e $tmp/bad ]]

echo "Drop a successful begin reply and forward the client's end with the same ticket"
before=$(inspect app StartedAt)
python3 -IB - "$bin" "$socket" "$tmp/lost" <<'PY'
import json
import socket
import subprocess
import sys
from pathlib import Path

binary, control, ticket = sys.argv[1:]
proxy = ticket + ".sock"
listener = socket.socket(socket.AF_UNIX)
listener.bind(proxy)
listener.listen()
listener.settimeout(10)
cmd = [binary, "begin", "single", "--socket", proxy, "--ticket", ticket]
with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as hook, listener:
    for action in (b"begin", b"end"):
        client, _ = listener.accept()
        with client, socket.socket(socket.AF_UNIX) as daemon:
            client.settimeout(10)
            daemon.settimeout(45)
            request = b""
            while b"\r\n\r\n" not in request:
                chunk = client.recv(4096)
                assert chunk
                request += chunk
            assert request.startswith(b"POST /v1/" + action + b"/single ")
            if action == b"begin":
                secret = Path(ticket).read_bytes().strip()
            assert b"Quiesce-Ticket: " + secret in request.split(b"\r\n")
            daemon.connect(control)
            daemon.sendall(request)
            with daemon.makefile("rb") as stream:
                reply = stream.read()
            assert reply.startswith(b"HTTP/1.1 200 ")
            body = json.loads(reply.partition(b"\r\n\r\n")[2])
            if action == b"begin":
                assert body["run_id"]  # Closing the connection gives the client EOF.
            else:
                assert body["ended"] is True
                client.sendall(reply)
    out, err = hook.communicate(timeout=10)
    assert hook.returncode == 1 and not out and secret not in err
PY
[[ ! -e $tmp/lost && $(inspect app StartedAt) != "$before" ]]
running owner
restored
client begin single --ticket "$tmp/lost"
client end single --ticket "$tmp/lost"

echo "Recover even when writing the run ID raises SIGPIPE"
before=$(inspect app StartedAt)
python3 -IB - "$bin" "$socket" "$tmp/pipe" <<'PY'
import os
import subprocess
import sys

binary, control, ticket = sys.argv[1:]
reader, writer = os.pipe()
os.close(reader)
cmd = [binary, "begin", "single", "--socket", control, "--ticket", ticket]
with os.fdopen(writer, "wb") as pipe:
    hook = subprocess.run(cmd, stdout=pipe, stderr=subprocess.PIPE, timeout=60)
assert hook.returncode == 1 and b"broken pipe" in hook.stderr
PY
[[ ! -e $tmp/pipe && $(inspect app StartedAt) != "$before" ]]
restored

echo "Kill the daemon during a real stop and recover without granting the backup"
before=$(inspect slow StartedAt)
client begin interrupt --ticket "$tmp/prepare" >"$tmp/begin" 2>&1 &
begin_pid=$!
stopping() { [[ $(engine logs "${ids[slow]}") == *stopping* ]]; }
wait_for stopping
phase preparing
crash
if wait "$begin_pid" 2>/dev/null; then
    echo "Interrupted begin unexpectedly succeeded" >&2
    exit 1
fi
serve
restored
running slow
[[ $(inspect slow StartedAt) != "$before" ]]
client end interrupt --ticket "$tmp/prepare"

echo "Stop dependents, persist the reservation and block a second plan"
client begin appdata --ticket "$tmp/first"
cp "$tmp/first" "$tmp/stale"
[[ -s $journal && $(stat -c %a "$journal") == 600 ]]
phase backing_up
stopped app
stopped db
(( $(finished app) < $(finished db) ))
reject client begin single --ticket "$tmp/overlap"
[[ ! -e $tmp/overlap ]]
crash
serve
wait_for phase backing_up
stopped app
stopped db

echo "Withhold readiness and check that the client waits for the database"
client end appdata --ticket "$tmp/first" &
end_pid=$!
wait_for running db
phase resuming
stopped app
engine exec "${ids[db]}" touch /tmp/ready
wait "$end_pid"
[[ ! -e $tmp/first ]]
restored

echo "Keep the ticket if an independent service exits while the database is starting"
# Exercise a restrictive client umask without changing the daemon's mask.
(
    umask 0277
    client begin independent --ticket "$tmp/independent"
)
[[ $(stat -c '%a' "$tmp/independent") == 600 ]]
client end independent --ticket "$tmp/independent" >"$tmp/early-exit" 2>&1 &
end_pid=$!
# In this plan aux is ready before the coordinator starts db.
wait_for running db
running app
engine stop "${ids[app]}" >/dev/null
engine exec "${ids[db]}" touch /tmp/ready
if wait "$end_pid"; then
    echo "Recovery acknowledged a stopped service" >&2
    exit 1
else
    [[ $? == 1 ]]
fi
phase resuming
[[ -s $journal && -s $tmp/independent ]]
reject client end independent --ticket "$tmp/independent"
stopped app
engine start "${ids[app]}" >/dev/null
client end independent --ticket "$tmp/independent"
[[ ! -e $tmp/independent ]]
restored

echo "Reject a stale completion and recover an interrupted resume"
client begin appdata --ticket "$tmp/second"
reject client end appdata --ticket "$tmp/stale"
phase backing_up
stopped db
client end appdata --ticket "$tmp/second" >"$tmp/interrupted" 2>&1 &
end_pid=$!
wait_for running db
phase resuming
stopped app
crash
if wait "$end_pid" 2>/dev/null; then
    echo "Interrupted end unexpectedly succeeded" >&2
    exit 1
fi
serve
wait_for phase resuming
stopped app
engine exec "${ids[db]}" touch /tmp/ready
restored

client end appdata --ticket "$tmp/second"
[[ ! -e $tmp/second ]]

echo "Automatically recover when the original hook owner restarts"
client begin single --ticket "$tmp/owner"
stopped app
engine restart "${ids[owner]}" >/dev/null
restored

client end single --ticket "$tmp/owner"

echo "Recover offline only with the correct run ID and explicit confirmation"
recover() { "$bin" recover --config "$cfg" --run-id "$run_id" --confirm-backup-ended "$@"; }
client begin single --ticket "$tmp/manual"
run_id=$(client status | awk '/^Run ID / {print $3}')
[[ -n $run_id ]]
crash
reject "$bin" recover --config "$cfg" --run-id "$run_id"
reject "$bin" recover --config "$cfg" --run-id wrong --confirm-backup-ended
stopped app
recover
serve
restored
client end single --ticket "$tmp/manual"

echo "Confirm an unsent start offline only with the current action reference"
run_id=$(client begin single --ticket "$tmp/settle")
stopped app
crash
# Model a crash after saving the intent but before dispatch. Only touch
# this test's private journal, with the daemon down and no start in flight.
python3 -IB - "$journal" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
assert path.parent.parent.name.startswith("quiesce-test.") and path.name == "active.json"
run = json.loads(path.read_bytes())
target, = run["targets"]
assert run["phase"] == "backing_up" and target["step"] == "stopped"
target.update(step="starting", start_baseline=target["container_started_at"], start_error_was_empty=True)
run.update(phase="resuming", attempts=run["attempts"] + 1)
path.write_text(json.dumps(run) + "\n")
PY
ref=$("$bin" status --state-dir "$tmp/state" | awk '/^Action / {print $2}')
[[ $ref == resuming:2 ]]
reject recover
stopped app
for stale in resuming:1 preparing:2; do
    reject recover --confirm-actions-settled "$stale"
    grep -q 'recovery state changed' "$tmp/rejected"
    stopped app
done
recover --confirm-actions-settled "$ref"
running app
[[ ! -e $journal && -s $tmp/settle ]]
serve
restored
client end single --ticket "$tmp/settle"
[[ ! -e $tmp/settle ]]

echo "Report a target that ran during the backup"
client begin single --ticket "$tmp/changed"
engine start "${ids[app]}" >/dev/null
expect_exit 3 client end single --ticket "$tmp/changed"
grep -q 'may be inconsistent' "$tmp/rejected"
[[ ! -e $tmp/changed ]]
restored

echo "Occupy a published port after begin and retry end with the original ticket"
port=$(python3 -IB -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
create port --publish "127.0.0.1:$port:6543"
engine start "${ids[port]}" >/dev/null
client begin published --ticket "$tmp/port"
phase backing_up
stopped port
create blocker --publish "127.0.0.1:$port:6543"
engine start "${ids[blocker]}" >/dev/null
reject client end published --ticket "$tmp/port"
phase resuming
stopped port
# A background retry can briefly replace the stopped step with starting.
port_refused() {
    python3 -IB - "$journal" <<'PY'
import json
import sys

with open(sys.argv[1]) as journal:
    run = json.load(journal)
target, = run["targets"]
assert run["phase"] == "resuming" and target["step"] == "stopped"
assert target["start_failure_reported"] is True
PY
}
wait_for port_refused
[[ -s $tmp/port && -n $(inspect port Error) ]]
engine stop "${ids[blocker]}" >/dev/null
client end published --ticket "$tmp/port"
running port
[[ ! -e $tmp/port && -z $(inspect port Error) ]]
restored

echo "Release a removed target offline and replay the warning with end"
run_id=$(client begin published --ticket "$tmp/release")
stopped port
crash
engine rm "${ids[port]}" >/dev/null
unset 'ids[port]'
reject recover --release port
grep -q 'port changed during the backup' "$tmp/rejected"
[[ ! -e $journal && -s $tmp/release ]]
serve
restored
expect_exit 3 client end published --ticket "$tmp/release"
grep -q 'port changed during the backup' "$tmp/rejected"
[[ ! -e $tmp/release ]]

echo "Automatically recover when the original hook owner is removed"
client begin single --ticket "$tmp/removed"
stopped app
engine rm --force "${ids[owner]}" >/dev/null
unset 'ids[owner]'
restored
client end single --ticket "$tmp/removed"
echo "Docker integration checks passed"
