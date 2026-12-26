#!/usr/bin/env bash
set -euo pipefail

# Substitute go tool cover in the checker, including failure after output.
go() {
    [[ $# == 3 && $1 == tool && $2 == cover && $3 == -func=profile ]] || return 2
    printf '%s\n' "$REPORT"
    return "${GO_STATUS:-0}"
}
export -f go
unset GO_STATUS

expect_exit() {
    local expected=$1 rc=0
    local -x REPORT=$2
    shift 2
    scripts/check-coverage.sh profile "$@" >/dev/null 2>&1 || rc=$?
    if (( rc != expected )); then
        echo "Expected exit $expected, got $rc for threshold '$*' and report '$REPORT'" >&2
        return 1
    fi
}

valid='total: (statements) 100%'
expect_exit 0 'total: (statements) 0.0%' 0
expect_exit 0 "$valid" 90
expect_exit 0 $'pkg/file.go:1: main 100%\ntotal: (statements) 90.5%' 90.5
expect_exit 1 'total: (statements) 90.4%' 90.5
expect_exit 1 'pkg/file.go:1: main 100%' 0
expect_exit 1 'total: (statements) 100% junk' 90
expect_exit 1 'total: broken 100%' 90
expect_exit 1 'total: (statements) n/a' 0
expect_exit 1 'total: (statements) 100' 90
expect_exit 1 'total: (statements) 100.1%' 90
expect_exit 1 $'total: (statements) 95%\ntotal: (statements) 90%' 90
expect_exit 1 $'total: broken\ntotal: (statements) 90%' 90
expect_exit 1 "$valid" invalid
expect_exit 1 "$valid" '90 101'
expect_exit 1 "$valid" 90 101
GO_STATUS=2 expect_exit 2 "$valid" 90
