#!/usr/bin/env bash
# Read NUL-separated paths so spaces and newlines in filenames survive the check.
set -euo pipefail

git check-attr -z --stdin text | {
    result=0
    while IFS= read -r -d '' path && IFS= read -r -d '' _ && IFS= read -r -d '' value; do
        if [[ $value == auto || $value == unspecified ]]; then
            printf 'Missing .gitattributes rule for %q\n' "$path" >&2
            result=1
        fi
    done
    exit "$result"
}
