#!/usr/bin/env bash
# Checks next-version.sh. Run it directly; it exits non-zero on the first wrong answer.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
fail=0
expect() { # <last> <labels> <wanted output on one line, or "error">
  local got
  if got="$("$here/next-version.sh" "$1" "$2" 2>/dev/null | tr '\n' ' ' | sed 's/ $//')"; then :; else got=error; fi
  [ -z "$got" ] && got=error
  if [ "$got" != "$3" ]; then echo "FAIL  last=$1 labels=[$2]  wanted [$3]  got [$got]"; fail=1; else echo "ok    $1 + [$2] -> $got"; fi
}
expect 0.1.0 ""                      "bump=patch version=0.1.1"
expect 0.1.0 "patch"                 "bump=patch version=0.1.1"
expect 0.1.9 "bug documentation"     "bump=patch version=0.1.10"
expect 0.1.4 "minor"                 "bump=minor version=0.2.0"
expect 0.9.4 "enhancement minor"     "bump=minor version=0.10.0"
expect 0.9.4 "major"                 "bump=major version=1.0.0"
expect 1.2.3 "patch minor"           "bump=minor version=1.3.0"
expect 1.2.3 "minor major patch"     "bump=major version=2.0.0"
expect 1.2.3 $'minor\npatch'         "bump=minor version=1.3.0"
expect 1.2.3 "skip-release"          "bump=none version="
expect 1.2.3 "skip-release bug"      "bump=none version="
expect 1.2.3 "skip-release minor"    "error"
expect 1.2.3 "minority majors"       "bump=patch version=1.2.4"
expect v1.2.3 "patch"                "error"
expect 1.2 "patch"                   "error"
exit $fail
