#!/usr/bin/env bash
# Offline only: exercise directory helpers, never the producer or approval.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/export-schema.sh"

reject() {
    local expected=$1 message
    shift
    if message=$("$@" 2>&1) || [[ $message != *"$expected"* ]]; then
        printf 'Expected rejection (%s), got: %s\n' "$expected" "$message" >&2
        exit 1
    fi
}

check_parent /tmp
root=$(cd -- "$here/../.." && pwd -P)
scratch=$(mktemp -d -- "$root/.destination-test.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
parent="$scratch/private parent"
mkdir -m 700 -- "$parent"
first=$(new_run "$parent")
private_directory "$first"
[[ ${first##*/} =~ ^zerohome-schema\.[A-Za-z0-9]{8}$ ]]
printf 'unchanged\n' >"$first/sentinel"
second=$(new_run "$parent")
private_directory "$second"
[[ $first != "$second" && $(<"$first/sentinel") == unchanged ]]

# An otherwise valid destination in this checkout must still be rejected.
reject 'outside Git' check_parent "$parent"
reject 'outside Git' check_run "$first"
reject 'canonical absolute' check_parent relative
reject 'canonical absolute' check_parent "$parent/missing"
reject 'canonical absolute' check_parent "$parent/../private parent"
ln -s -- "$parent" "$scratch/link"
reject 'without symlinks' check_parent "$scratch/link"
reject 'without symlinks' check_run "$scratch/link/${first##*/}"
ln -s -- "$first" "$scratch/alias"
if private_directory "$scratch/alias"; then exit 1; fi
chmod 750 -- "$parent"
reject '0700' check_parent "$parent"
reject 'exporter run name' check_run "$parent/not-a-run"
printf 'Offline schema destination checks passed\n'
