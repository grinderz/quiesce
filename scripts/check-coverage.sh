#!/usr/bin/env bash
set -euo pipefail

profile=${1:?coverage profile is required}
threshold=${2:?coverage threshold is required}
if (( $# != 2 )); then
    echo "Expected a profile and a single coverage threshold" >&2
    exit 1
fi
export LC_ALL=C

# Reject malformed thresholds before awk can compare them as strings.
if [[ ! $threshold =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo "Invalid GO_TEST_COVERAGE_THRESHOLD: $threshold (expected a number from 0 to 100)" >&2
    exit 1
fi

go tool cover -func="$profile" | awk -v threshold="$threshold" '
    $1 == "total:" {
        count++
        if (NF == 3 && $2 == "(statements)") coverage = $3
    }
    END {
        if (count != 1 || coverage !~ /^[0-9]+([.][0-9]+)?%$/ || coverage + 0 > 100) {
            print "Missing or invalid coverage total"
            exit 1
        }
        if (coverage + 0 < threshold + 0) {
            print "coverage: " coverage ", expected threshold: " threshold "%"
            exit 1
        }
    }'
