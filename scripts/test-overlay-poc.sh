#!/usr/bin/env bash
set -euo pipefail

script="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/overlay-poc.sh"
for endpoint in 'node-2.example:51820' '192.0.2.2:51820' '[2001:db8::2]:51820' '[::1]:1'; do
  "$script" validate-endpoint "$endpoint" >/dev/null
done
for endpoint in '[::::]:51820' '[2001::db8::1]:51820' '[2001:db8::gg]:51820' '[::1]:65536'; do
  if "$script" validate-endpoint "$endpoint" >/dev/null 2>&1; then
    printf 'unexpectedly accepted invalid endpoint: %s\n' "$endpoint" >&2
    exit 1
  fi
done
printf 'overlay endpoint validation tests passed (no host networking commands invoked)\n'
