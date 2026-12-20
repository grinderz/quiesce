# Reviewing Quiesce

Start with the [recovery rules](docs/recovery.md) and
[failure matrix](docs/failure-matrix.md). The matrix maps each guarantee
to a regression test. Update the row and its test together when behavior
changes.

1. Trace the affected path from the hook or manual command through the
   coordinator and runtime to the journal. Identify the last durable
   write before a failure and the first action after a restart.
2. Check both the original attempt and a retry with a fresh worker.
   Verify container identity, dependency order, attempted starts, journal
   phase, public status, receipt, client exit code and ticket lifetime
   where applicable. Test a real adapter boundary when an error crosses
   packages. A fake runtime can bypass the failing conversion.
3. For each finding, give a reproducer, compare it with the parent
   revision and explain the operator impact. Distinguish an incorrect
   diagnosis from a false acknowledgement or an unsafe start.

When a change adds a runtime call, a durable state or a new way for a
request to fail, extend the fault tests in
`internal/coordinator/fault_test.go`. Confirm that a new invariant fails
on the parent revision before trusting it.

Run `make lint.fmt lint` and `make test.repeat GO_TEST_REPEAT_COUNT=10`.
For Docker behavior use `make test.integration` on an isolated local
Engine with the test image available. Record what you actually ran,
including any simulated failures and untested environments.
