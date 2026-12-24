#!/usr/bin/env bash
# Use Go's test list so renamed or excluded tests cannot keep a stale reference alive.
set -euo pipefail

go test -list '^(Test|Fuzz)' ./... | awk -F'`' '
    FILENAME == "-" { tests[$0] = 1; next }
    /^\|/ {
        for (i = 2; i <= NF; i += 2) {
            if ($i !~ /^(Test|Fuzz)/) continue
            refs++
            if (!($i in tests)) {
                printf "%s:%d: unknown test %s\n", FILENAME, FNR, $i
                failed = 1
            }
        }
    }
    END {
        if (!refs) print "No test references in the failure matrix"
        exit (failed || !refs)
    }
' - docs/failure-matrix.md
