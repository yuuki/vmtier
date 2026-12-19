#!/bin/sh
# Run each step separately with the indicated restore online.
# Replace the example dates, tenant, source and evidence paths as needed.
set -eu
check_overlap() {
    vmtier history-overlap -config serve.json -plan history.json \
        -tenant 1:2 -source hot -closed -generation "$1" \
        -start "$(($2 - 60000))" -end "$(($2 + 60000))" "$3" "$4"
}
case "${1:-}" in
    A) check_overlap A 1738627200000 -save A-B.evidence ;;
    B) check_overlap A 1738627200000 -compare A-B.evidence
       check_overlap B 1741478400000 -save B-live.evidence ;;
    live) check_overlap B 1741478400000 -compare B-live.evidence ;;
    *) echo 'usage: sh history-overlap.sh A|B|live' >&2; exit 2 ;;
esac
