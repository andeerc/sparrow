#!/usr/bin/env bash
set -euo pipefail

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export SPARROW_DATA_DIR="$tmp/state"
source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/overlay-poc.sh"

calls="$tmp/calls"
batch="$tmp/batch"
sysctl_calls=0
fail_batch=0
nft() {
    printf '%s\n' "$*" >>"$calls"
    if [[ "$1" == "list" ]]; then return 0; fi
    if [[ "$1" == "-f" && "$2" == "-" ]]; then
        cat >"$batch"
        return "$fail_batch"
    fi
    return 1
}
sysctl() { sysctl_calls=$((sysctl_calls + 1)); }

ensure_state_dir
printf 'managed\n' >"$MANAGED_MARKER"
: >"$calls"
ensure_firewall 7
[[ $(grep -c '^\-f -$' "$calls") == 1 ]]
[[ $(wc -l <"$batch") == 6 ]]
grep -q '^flush chain inet sparrow_overlay forward$' "$batch"
grep -q '^flush chain inet sparrow_overlay postrouting$' "$batch"
grep -q 'ip saddr 10.42.7.0/24 ip daddr 10.42.0.0/16 snat ip to ip saddr' "$batch"
[[ "$sysctl_calls" == 1 ]]

before=$(cat "$MANAGED_MARKER")
fail_batch=1
if ensure_firewall 8; then
    printf 'firewall failure was unexpectedly ignored\n' >&2
    exit 1
fi
[[ "$(cat "$MANAGED_MARKER")" == "$before" ]]
[[ "$sysctl_calls" == 1 ]]
[[ $(grep -c '^\-f -$' "$calls") == 2 ]]
printf 'overlay firewall transaction tests passed (one nft batch; failures stop before follow-up changes)\n'
