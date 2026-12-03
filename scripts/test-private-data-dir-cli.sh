#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
sparrow_bin="${SPARROW_BIN:-$repo_root/target/debug/sparrow}"
cli_timeout="20s"
test_root="$(mktemp -d)"
declare -A owned_children=()
cli() {
  timeout --signal=TERM --kill-after=2s "$cli_timeout" "$sparrow_bin" "$@"
}
expect_cli_rejection() {
  local log_file="$1"
  local message="$2"
  shift 2
  local status
  set +e
  cli "$@" >"$log_file" 2>&1
  status=$?
  set -e
  if [[ "$status" -eq 0 ]]; then
    cat "$log_file" >&2
    echo "$message" >&2
    return 1
  fi
  if [[ "$status" -eq 124 || "$status" -eq 137 ]]; then
    cat "$log_file" >&2
    echo "CLI process timed out: $message" >&2
    return 1
  fi
}
wait_for_exit() {
  local pid="$1"
  local seconds="${2:-10}"
  local deadline=$((SECONDS + seconds))
  while kill -0 "$pid" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep 0.1
  done
}

child_identity() {
  local pid="$1" stat rest
  [[ -r "/proc/$pid/stat" ]] || return 1
  IFS= read -r stat <"/proc/$pid/stat" || return 1
  # The comm field may contain spaces and parentheses; strip through its final ')'.
  rest="${stat##*) }"
  local -a fields=()
  read -r -a fields <<<"$rest"
  [[ "${fields[1]:-}" == "$$" && -n "${fields[19]:-}" ]] || return 1
  printf '%s:%s' "${fields[1]}" "${fields[19]}"
}

register_child() {
  local pid="$1" identity
  identity="$(child_identity "$pid")" || {
    echo "refusing to monitor PID $pid without child identity" >&2
    return 1
  }
  owned_children["$pid"]="$identity"
}

is_owned_unreaped_child() {
  local pid="$1" expected="${owned_children[$1]:-}" current jobs_list
  [[ -n "$expected" ]] || return 1
  current="$(child_identity "$pid")" || return 1
  [[ "$current" == "$expected" ]] || return 1
  # Query jobs in the current shell (not inside $(...)) so Bash always
  # reports live background jobs owned by this script.
  jobs -pr >"$test_root/.jobs-pr"
  jobs_list="$(<"$test_root/.jobs-pr")"
  case " ${jobs_list//$'\n'/ } " in
    *" $pid "*) return 0 ;;
    *) return 1 ;;
  esac
}

retire_child() {
  local pid="$1" name
  unset 'owned_children[$pid]'
  # Drop every convenience variable immediately after wait; cleanup enumerates
  # only owned_children, but removing aliases prevents later accidental reuse.
  for name in init_pid init_a_pid init_b_pid resume_a_pid resume_b_pid node1_two_pid node2_two_pid node2_resume_pid n1_3n_pid n2_3n_pid n3_3n_pid n1_jf_pid n2_jf_pid n3_jf_pid proxy_jf_pid ov1_pid ov2_pid f1_pid f2_pid f3_pid f4_pid f5_pid f6_pid lock_guard_pid winner_pid loser_pid cleanup_probe_pid cleanup_sentinel_pid; do
    if [[ "${!name:-}" == "$pid" ]]; then
      unset "$name"
    fi
  done
}

wait_child() {
  local pid="$1" status
  if wait "$pid"; then status=0; else status=$?; fi
  retire_child "$pid"
  CHILD_WAIT_STATUS="$status"
  return 0
}

stop_process() {
  local pid="${1:-}"
  [[ -n "$pid" ]] || return 0
  is_owned_unreaped_child "$pid" || return 1
  if kill -0 "$pid" 2>/dev/null && is_owned_unreaped_child "$pid"; then
    kill -INT "$pid" 2>/dev/null || true
    wait_for_exit "$pid" 2 || true
  fi
  if is_owned_unreaped_child "$pid" && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    wait_for_exit "$pid" 2 || true
  fi
  if is_owned_unreaped_child "$pid" && kill -0 "$pid" 2>/dev/null; then
    kill -KILL "$pid" 2>/dev/null || true
  fi
}

cleanup_children() {
  local pid
  for pid in "${!owned_children[@]}"; do
    if is_owned_unreaped_child "$pid"; then
      stop_process "$pid" || true
    fi
    wait_child "$pid"
  done
}

cleanup() {
  cleanup_children
  if [[ -n "${SPARROW_CLEANUP_MARKER:-}" ]]; then
    printf 'active=%s wait_status=%s\n' "${#owned_children[@]}" "${CHILD_WAIT_STATUS:-unset}" >"$SPARROW_CLEANUP_MARKER"
  fi
  rm -rf "$test_root"
}
trap cleanup EXIT

# Isolated failure-path mode: exercise EXIT cleanup of a still-running owned
# child and expose only the bounded result to the parent regression below.
if [[ "${SPARROW_CLEANUP_TEST_ONLY:-0}" == "1" ]]; then
  sleep 30 &
  cleanup_probe_pid=$!
  register_child "$cleanup_probe_pid"
  exit 23
fi

# Regression: a reaped PID is retired before any later cleanup, and an
# unregistered process is never signalled just because kill -0 finds it.
sleep 0.2 &
cleanup_probe_pid=$!
register_child "$cleanup_probe_pid"
wait_for_exit "$cleanup_probe_pid" 5 || {
  echo "cleanup ownership probe did not exit on time" >&2
  exit 1
}
reaped_probe_pid="$cleanup_probe_pid"
wait_child "$cleanup_probe_pid"
[[ "$CHILD_WAIT_STATUS" -eq 0 ]]
if stop_process "$reaped_probe_pid"; then
  echo "cleanup accepted a PID after it was reaped" >&2
  exit 1
fi
if stop_process "$$"; then
  echo "cleanup accepted the unregistered test-shell PID" >&2
  exit 1
fi
kill -0 "$$" 2>/dev/null || {
  echo "ownership guard unexpectedly signalled the test shell" >&2
  exit 1
}
echo "PASS: cleanup signals only registered, unreaped child processes"

set +e
SPARROW_CLEANUP_TEST_ONLY=1 \
  SPARROW_CLEANUP_MARKER="$test_root/cleanup-marker" \
  timeout --signal=TERM --kill-after=2s 8s bash "$0"
cleanup_status=$?
set -e
[[ "$cleanup_status" -eq 23 ]] || {
  echo "failure-path cleanup child did not exit with its injected status (got $cleanup_status)" >&2
  exit 1
}
grep -Eq '^active=0 wait_status=(130|143)$' "$test_root/cleanup-marker" || {
  cat "$test_root/cleanup-marker" >&2
  echo "failure-path cleanup did not stop and reap its owned child" >&2
  exit 1
}
echo "PASS: injected failure cleanup stops and reaps only its owned child"

if [[ ! -x "$sparrow_bin" ]]; then
  echo "Sparrow binary not executable: $sparrow_bin" >&2
  exit 2
fi

umask 022
cat >"$test_root/init.yaml" <<EOF
cluster:
  name: cli-init-test
  listen: "127.0.0.1:0"
  raft_port: 17444
  proxy_port: 0
  data_dir: "$test_root/init-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF

# A real CLI init must create its dedicated leaf as 0700 despite umask 022.
"$sparrow_bin" --config "$test_root/init.yaml" cluster init \
  --name cli-init-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17444 >"$test_root/init.log" 2>&1 &
init_pid=$!
register_child "$init_pid"
for _ in $(seq 1 100); do
  if [[ -d "$test_root/init-state" ]] && [[ -f "$test_root/init-state/certs/ca-key.pem" ]]; then
    break
  fi
  if ! kill -0 "$init_pid" 2>/dev/null; then
    cat "$test_root/init.log" >&2
    echo "cluster init exited before creating CA material" >&2
    exit 1
  fi
  sleep 0.1
done
[[ -f "$test_root/init-state/certs/ca-key.pem" ]] || {
  cat "$test_root/init.log" >&2
  echo "cluster init did not create CA material" >&2
  exit 1
}
[[ "$(stat -c '%a' "$test_root/init-state")" == 700 ]]
[[ "$(stat -c '%a' "$test_root/init-state/certs")" == 700 ]]
[[ "$(stat -c '%a' "$test_root/init-state/certs/ca-key.pem")" == 600 ]]
stop_process "$init_pid"
wait_child "$init_pid"

wait_for_daemon_ready() {
  local pid="$1"
  local log_file="$2"
  local pattern="$3"
  local sock_path="$4"
  local deadline=$((SECONDS + 15))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      cat "$log_file" >&2
      echo "daemon PID $pid exited before reaching readiness ($pattern)" >&2
      return 1
    fi
    if grep -Eq "$pattern" "$log_file" && [[ -S "$sock_path" ]]; then
      [[ "$(stat -c '%a' "$sock_path")" == 600 ]]
      return 0
    fi
    sleep 0.1
  done
  cat "$log_file" >&2
  echo "daemon PID $pid did not reach readiness ($pattern) within 15 seconds" >&2
  return 1
}

# Start a real cluster init daemon without any helper flock. A second init o
# resume against the same data_dir must be rejected immediately without
# modifying the persisted identity or unlinking/recreating node-admission.sock.
cat >"$test_root/concurrent.yaml" <<EOF
cluster:
  name: concurrent-init-test
  listen: "127.0.0.1:0"
  raft_port: 17445
  proxy_port: 0
  data_dir: "$test_root/concurrent-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF
cat >"$test_root/probe-join.yaml" <<EOF
cluster:
  name: cli-join-probe
  listen: "127.0.0.1:0"
  raft_port: 18445
  proxy_port: 0
  data_dir: "$test_root/probe-join-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF
probe_prepare_out="$(cli --config "$test_root/probe-join.yaml" node prepare --node-id 2 --address 127.0.0.1:18445)"
[[ -f "$test_root/probe-join-state/node-identities/2/request.csr.pem" ]]
probe_csr="$test_root/probe-join-state/node-identities/2/request.csr.pem"
bad_fp="$(printf '0%.0s' {1..64})"

"$sparrow_bin" --config "$test_root/concurrent.yaml" cluster init \
  --name concurrent-init-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17445 >"$test_root/concurrent-a.log" 2>&1 &
init_a_pid=$!
register_child "$init_a_pid"
wait_for_daemon_ready "$init_a_pid" "$test_root/concurrent-a.log" 'initialized\. API on' "$test_root/concurrent-state/node-admission.sock"

identity_before="$(sha256sum "$test_root/concurrent-state/certs/ca.pem" \
  "$test_root/concurrent-state/certs/ca-key.pem" \
  "$test_root/concurrent-state/certs/node.pem" \
  "$test_root/concurrent-state/certs/node-key.pem" | sha256sum)"
sock_before="$(stat -c '%d:%i:%a' "$test_root/concurrent-state/node-admission.sock")"

expect_cli_rejection "$test_root/concurrent-b.log" \
  "second cluster init unexpectedly succeeded while first daemon held data_dir lock" \
  --config "$test_root/concurrent.yaml" cluster init \
  --name concurrent-init-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17445
grep -q 'already owns data directory' "$test_root/concurrent-b.log"

expect_cli_rejection "$test_root/concurrent-resume-during-init.log" \
  "cluster resume unexpectedly succeeded while init daemon held data_dir lock" \
  --config "$test_root/concurrent.yaml" cluster resume --node-id 1
grep -q 'already owns data directory' "$test_root/concurrent-resume-during-init.log"

kill -0 "$init_a_pid" 2>/dev/null || {
  cat "$test_root/concurrent-a.log" >&2
  echo "first init daemon exited after rejecting concurrent processes" >&2
  exit 1
}
identity_after="$(sha256sum "$test_root/concurrent-state/certs/ca.pem" \
  "$test_root/concurrent-state/certs/ca-key.pem" \
  "$test_root/concurrent-state/certs/node.pem" \
  "$test_root/concurrent-state/certs/node-key.pem" | sha256sum)"
[[ "$identity_after" == "$identity_before" ]]
[[ "$(stat -c '%d:%i:%a' "$test_root/concurrent-state/node-admission.sock")" == "$sock_before" ]]

expect_cli_rejection "$test_root/init-socket-probe.log" \
  "admit-node probe with wrong fingerprint unexpectedly succeeded" \
  --config "$test_root/concurrent.yaml" cluster admit-node \
  --node-id 2 --generation 1 --address 127.0.0.1:18445 \
  --csr "$probe_csr" --approve-fingerprint "$bad_fp"
grep -q 'CSR public key fingerprint differs from approved fingerprint' "$test_root/init-socket-probe.log"

stop_process "$init_a_pid"
set +e
wait_child "$init_a_pid"
init_a_status="$CHILD_WAIT_STATUS"
set -e
if [[ "$init_a_status" -ne 0 ]]; then
  echo "first init daemon did not shut down cleanly after SIGINT (status $init_a_status)" >&2
  exit 1
fi
[[ "$(sha256sum "$test_root/concurrent-state/certs/ca.pem" \
  "$test_root/concurrent-state/certs/ca-key.pem" \
  "$test_root/concurrent-state/certs/node.pem" \
  "$test_root/concurrent-state/certs/node-key.pem" | sha256sum)" == "$identity_before" ]]
[[ -s "$test_root/concurrent-state/sparrow-1-raft-log.db" ]]
[[ -s "$test_root/concurrent-state/sparrow-1-raft-sm.db" ]]

# After shutdown, a real cluster resume daemon acquires the lock, restores the
# active admission socket, rejects a second concurrent resume and init without
# altering identity or socket, and releases the lock on clean shutdown.
"$sparrow_bin" --config "$test_root/concurrent.yaml" cluster resume --node-id 1 \
  >"$test_root/resume-a.log" 2>&1 &
resume_a_pid=$!
register_child "$resume_a_pid"
wait_for_daemon_ready "$resume_a_pid" "$test_root/resume-a.log" 'Resumed existing Raft node 1' "$test_root/concurrent-state/node-admission.sock"

resume_sock_before="$(stat -c '%d:%i:%a' "$test_root/concurrent-state/node-admission.sock")"
expect_cli_rejection "$test_root/resume-b.log" \
  "second cluster resume unexpectedly succeeded while first resume held data_dir lock" \
  --config "$test_root/concurrent.yaml" cluster resume --node-id 1
grep -q 'already owns data directory' "$test_root/resume-b.log"

expect_cli_rejection "$test_root/init-during-resume.log" \
  "cluster init unexpectedly succeeded while resume daemon held data_dir lock" \
  --config "$test_root/concurrent.yaml" cluster init \
  --name concurrent-init-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17445
grep -q 'already owns data directory' "$test_root/init-during-resume.log"

kill -0 "$resume_a_pid" 2>/dev/null || {
  cat "$test_root/resume-a.log" >&2
  echo "first resume daemon exited after rejecting concurrent processes" >&2
  exit 1
}
[[ "$(sha256sum "$test_root/concurrent-state/certs/ca.pem" \
  "$test_root/concurrent-state/certs/ca-key.pem" \
  "$test_root/concurrent-state/certs/node.pem" \
  "$test_root/concurrent-state/certs/node-key.pem" | sha256sum)" == "$identity_before" ]]
[[ "$(stat -c '%d:%i:%a' "$test_root/concurrent-state/node-admission.sock")" == "$resume_sock_before" ]]

expect_cli_rejection "$test_root/resume-socket-probe.log" \
  "admit-node probe during resume unexpectedly succeeded" \
  --config "$test_root/concurrent.yaml" cluster admit-node \
  --node-id 2 --generation 1 --address 127.0.0.1:18445 \
  --csr "$probe_csr" --approve-fingerprint "$bad_fp"
grep -q 'CSR public key fingerprint differs from approved fingerprint' "$test_root/resume-socket-probe.log"

stop_process "$resume_a_pid"
set +e
wait_child "$resume_a_pid"
resume_a_status="$CHILD_WAIT_STATUS"
set -e
if [[ "$resume_a_status" -ne 0 ]]; then
  echo "first resume daemon did not shut down cleanly after SIGINT (status $resume_a_status)" >&2
  exit 1
fi

"$sparrow_bin" --config "$test_root/concurrent.yaml" cluster resume --node-id 1 \
  >"$test_root/resume-reacquire.log" 2>&1 &
resume_b_pid=$!
register_child "$resume_b_pid"
wait_for_daemon_ready "$resume_b_pid" "$test_root/resume-reacquire.log" 'Resumed existing Raft node 1' "$test_root/concurrent-state/node-admission.sock"
stop_process "$resume_b_pid"
set +e
wait_child "$resume_b_pid"
resume_b_status="$CHILD_WAIT_STATUS"
set -e
if [[ "$resume_b_status" -ne 0 ]]; then
  echo "second resume daemon after shutdown did not shut down cleanly (status $resume_b_status)" >&2
  exit 1
fi

# Existing Raft state is checked before touching an incomplete TLS directory.
mkdir -m 700 -p "$test_root/raft-existing-state/certs"
printf 'keep-this-partial-identity' >"$test_root/raft-existing-state/certs/ca.pem"
chmod 600 "$test_root/raft-existing-state/certs/ca.pem"
printf 'existing-raft-log' >"$test_root/raft-existing-state/sparrow-1-raft-log.db"
chmod 600 "$test_root/raft-existing-state/sparrow-1-raft-log.db"
sed "s|$test_root/init-state|$test_root/raft-existing-state|" \
  "$test_root/init.yaml" >"$test_root/raft-existing.yaml"
expect_cli_rejection "$test_root/raft-existing.log" \
  "cluster init unexpectedly accepted pre-existing Raft state" \
  --config "$test_root/raft-existing.yaml" cluster init \
  --name raft-existing-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17444
[[ "$(cat "$test_root/raft-existing-state/certs/ca.pem")" == 'keep-this-partial-identity' ]]
[[ ! -e "$test_root/raft-existing-state/certs/ca-key.pem" ]]
compgen -G "$test_root/raft-existing-state/.certs.init-backup-*" >/dev/null && {
  echo "Raft preflight ran too late and displaced the partial TLS identity" >&2
  exit 1
}

# cluster init must reject existing public certificate symlinks without
# following them, even when the data and cert directories are private.
for public_cert in ca.pem node.pem; do
  data_dir="$test_root/symlink-$public_cert-state"
  mkdir -m 700 -p "$data_dir/certs"
  target="$test_root/external-$public_cert"
  printf 'external certificate target' >"$target"
  chmod 600 "$target"
  ln -s "$target" "$data_dir/certs/$public_cert"
  sed "s|$test_root/init-state|$data_dir|" "$test_root/init.yaml" \
    >"$test_root/symlink-$public_cert.yaml"
  expect_cli_rejection "$test_root/symlink-$public_cert.log" \
    "cluster init unexpectedly accepted symlinked $public_cert" \
    --config "$test_root/symlink-$public_cert.yaml" cluster init \
    --name symlink-test --listen 127.0.0.1:0 --advertise 127.0.0.1:17444
  [[ -L "$data_dir/certs/$public_cert" ]]
  [[ "$(cat "$target")" == 'external certificate target' ]]
done

cat >"$test_root/join.yaml" <<EOF
cluster:
  name: cli-join-test
  listen: "127.0.0.1:0"
  raft_port: 18444
  proxy_port: 0
  data_dir: "$test_root/join-state"
runtime:
  rootless: true
EOF

# Legacy SPARJOIN2 token minting and join remain fail-closed without writing
# credentials; CSR preparation and founder pinning keep private permissions.
expect_cli_rejection "$test_root/join-token.log" \
  "join-token unexpectedly succeeded while SPARJOIN2 admission is disabled" \
  --config "$test_root/init.yaml" cluster join-token \
  --node-id 2 --addr 127.0.0.1:18444 --node-address 127.0.0.1
grep -q 'new-node admission is disabled' "$test_root/join-token.log"

expect_cli_rejection "$test_root/join.log" \
  "join unexpectedly succeeded while SPARJOIN2 admission is disabled" \
  --config "$test_root/join.yaml" cluster join \
  127.0.0.1:17444 --listen 127.0.0.1:18444 --token invalid-token
grep -q 'new-node admission is disabled' "$test_root/join.log"
[[ "$(stat -c '%a' "$test_root/join-state")" == 700 ]]
[[ ! -e "$test_root/join-state/certs" ]]

cli --config "$test_root/join.yaml" node prepare --node-id 2 --address 127.0.0.1:18444 >"$test_root/prepare.log"
[[ "$(stat -c '%a' "$test_root/join-state/node-identities")" == 700 ]]
[[ "$(stat -c '%a' "$test_root/join-state/node-identities/2")" == 700 ]]
[[ "$(stat -c '%a' "$test_root/join-state/node-identities/2/operational-key.pem")" == 600 ]]
[[ "$(stat -c '%a' "$test_root/join-state/node-identities/2/request.csr.pem")" == 600 ]]

founder_fp="$(printf 'a%.0s' {1..64})"
other_fp="$(printf 'b%.0s' {1..64})"
cli --config "$test_root/join.yaml" cluster pin-founder --generation 1 --fingerprint "$founder_fp" >"$test_root/pin.log"
[[ "$(stat -c '%a' "$test_root/join-state/founder-pin.json")" == 600 ]]
expect_cli_rejection "$test_root/pin-conflict.log" \
  "cluster pin-founder unexpectedly overwrote an existing founder pin" \
  --config "$test_root/join.yaml" cluster pin-founder --generation 2 --fingerprint "$other_fp"

# An existing shared directory is rejected without modifying its mode.
mkdir "$test_root/shared-state"
chmod 755 "$test_root/shared-state"
sed "s|$test_root/join-state|$test_root/shared-state|" \
  "$test_root/join.yaml" >"$test_root/shared.yaml"
expect_cli_rejection "$test_root/shared.log" \
  "join unexpectedly accepted a pre-existing shared directory" \
  --config "$test_root/shared.yaml" cluster join \
  127.0.0.1:17444 --listen 127.0.0.1:18444 --token invalid-token
[[ "$(stat -c '%a' "$test_root/shared-state")" == 755 ]]
grep -q 'mode 0700' "$test_root/shared.log"

# Real two-node CSR-based join, learner promotion, credential replay refusal,
# and clean resume across two live Sparrow daemon processes.
cat >"$test_root/two-node-1.yaml" <<EOF
cluster:
  name: two-node-cli-test
  listen: "127.0.0.1:0"
  raft_port: 17446
  proxy_port: 0
  data_dir: "$test_root/two-node-1-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF
cat >"$test_root/two-node-2.yaml" <<EOF
cluster:
  name: two-node-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18446
  proxy_port: 0
  data_dir: "$test_root/two-node-2-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF

"$sparrow_bin" --config "$test_root/two-node-1.yaml" cluster init \
  --name two-node-cli-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17446 >"$test_root/two-node-1.log" 2>&1 &
node1_two_pid=$!
register_child "$node1_two_pid"
wait_for_daemon_ready "$node1_two_pid" "$test_root/two-node-1.log" 'initialized\. API on' "$test_root/two-node-1-state/node-admission.sock"

two_founder_fp="$(sed -n 's/.*Founder identity: generation 1, fingerprint \([0-9a-f]\{64\}\).*/\1/p' "$test_root/two-node-1.log" | head -n1)"
[[ "${#two_founder_fp}" -eq 64 ]]

node2_prep_out="$(cli --config "$test_root/two-node-2.yaml" node prepare --node-id 2 --address 127.0.0.1:18446)"
node2_fp="$(printf '%s\n' "$node2_prep_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
[[ "${#node2_fp}" -eq 64 ]]
cli --config "$test_root/two-node-2.yaml" cluster pin-founder --generation 1 --fingerprint "$two_founder_fp" >"$test_root/two-pin.log"

cli --config "$test_root/two-node-1.yaml" cluster admit-node \
  --node-id 2 --generation 1 --address 127.0.0.1:18446 \
  --csr "$test_root/two-node-2-state/node-identities/2/request.csr.pem" \
  --approve-fingerprint "$node2_fp" >"$test_root/node2-admitted-cert.pem"
grep -q 'BEGIN CERTIFICATE' "$test_root/node2-admitted-cert.pem"

"$sparrow_bin" --config "$test_root/two-node-2.yaml" cluster join-admitted \
  127.0.0.1:17446 --node-id 2 \
  --ca "$test_root/two-node-1-state/certs/ca.pem" \
  --cert "$test_root/node2-admitted-cert.pem" \
  --listen 127.0.0.1:18446 >"$test_root/two-node-2.log" 2>&1 &
node2_two_pid=$!
register_child "$node2_two_pid"
deadline=$((SECONDS + 15))
while (( SECONDS < deadline )); do
  if ! kill -0 "$node2_two_pid" 2>/dev/null; then
    cat "$test_root/two-node-2.log" >&2
    echo "node 2 join-admitted exited before joining" >&2
    exit 1
  fi
  if grep -q 'Joined cluster at 127.0.0.1:17446 as node 2' "$test_root/two-node-2.log"; then
    break
  fi
  sleep 0.1
done
grep -q 'Joined cluster at 127.0.0.1:17446 as node 2' "$test_root/two-node-2.log" || {
  cat "$test_root/two-node-2.log" >&2
  echo "node 2 did not finish CSR join within 15 seconds" >&2
  exit 1
}
[[ "$(stat -c '%a' "$test_root/two-node-2-state/certs")" == 700 ]]
[[ "$(stat -c '%a' "$test_root/two-node-2-state/certs/node-key.pem")" == 600 ]]
[[ -s "$test_root/two-node-2-state/sparrow-2-raft-log.db" ]]
[[ -s "$test_root/two-node-2-state/sparrow-2-raft-sm.db" ]]

cli --config "$test_root/two-node-1.yaml" cluster promote --node-id 2 >"$test_root/two-promote.log"
grep -q 'Promoted Raft node 2 to voter' "$test_root/two-promote.log"

stop_process "$node2_two_pid"
set +e
wait_child "$node2_two_pid"
node2_stop_status="$CHILD_WAIT_STATUS"
set -e
[[ "$node2_stop_status" -eq 0 ]]

expect_cli_rejection "$test_root/two-node-2-rejoin.log" \
  "join-admitted unexpectedly accepted an already-initialized node store" \
  --config "$test_root/two-node-2.yaml" cluster join-admitted \
  127.0.0.1:17446 --node-id 2 \
  --ca "$test_root/two-node-1-state/certs/ca.pem" \
  --cert "$test_root/node2-admitted-cert.pem" \
  --listen 127.0.0.1:18446

"$sparrow_bin" --config "$test_root/two-node-2.yaml" cluster resume --node-id 2 \
  >"$test_root/two-node-2-resume.log" 2>&1 &
node2_resume_pid=$!
register_child "$node2_resume_pid"
deadline=$((SECONDS + 15))
while (( SECONDS < deadline )); do
  if ! kill -0 "$node2_resume_pid" 2>/dev/null; then
    cat "$test_root/two-node-2-resume.log" >&2
    echo "node 2 resume exited unexpectedly" >&2
    exit 1
  fi
  if grep -q 'Resumed existing Raft node 2' "$test_root/two-node-2-resume.log"; then
    break
  fi
  sleep 0.1
done
grep -q 'Resumed existing Raft node 2' "$test_root/two-node-2-resume.log"

stop_process "$node2_resume_pid"
set +e
wait_child "$node2_resume_pid"
node2_resume_status="$CHILD_WAIT_STATUS"
set -e
[[ "$node2_resume_status" -eq 0 ]]

stop_process "$node1_two_pid"
set +e
wait_child "$node1_two_pid"
node1_stop_status="$CHILD_WAIT_STATUS"
set -e
[[ "$node1_stop_status" -eq 0 ]]

echo "PASS: CLI init creates 0700 data/certs and 0600 CA key under umask 022"
echo "PASS: live init/resume daemons hold exclusive lock, preserve identity/socket, reject concurrent init/resume, and resume after shutdown"
echo "PASS: CLI init refuses existing Raft state before changing partial TLS"
echo "PASS: CLI init rejects ca.pem/node.pem symlinks without touching targets"
echo "PASS: legacy SPARJOIN2 join-token and join remain fail-closed without writing credentials"
echo "PASS: CLI node prepare and cluster pin-founder enforce private 0700/0600 storage and immutable pin"
echo "PASS: CLI join rejects shared pre-existing data_dir without chmod"
echo "PASS: real two-node CSR admission, pinned join-admitted, learner promotion, and node-2 resume succeed"

# Helper to query Raft leader ID from a running daemon's /api/v1/cluster/status.
query_api_leader() {
  local port="$1"
  curl -sf "http://127.0.0.1:${port}/api/v1/cluster/status" 2>/dev/null \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); l=d.get("raft_leader"); print("" if l is None else l)' \
    2>/dev/null || true
}

wait_for_cli_log() {
  local pid="$1"
  local log_file="$2"
  local pattern="$3"
  local label="$4"
  local deadline=$((SECONDS + 15))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      cat "$log_file" >&2
      echo "$label exited unexpectedly" >&2
      return 1
    fi
    if grep -Eq "$pattern" "$log_file"; then
      return 0
    fi
    sleep 0.1
  done
  cat "$log_file" >&2
  echo "$label did not emit '$pattern' within 15 seconds" >&2
  return 1
}

clean_stop_registered() {
  local pid="$1"
  stop_process "$pid"
  set +e
  wait_child "$pid"
  local st="$CHILD_WAIT_STATUS"
  set -e
  if [[ "$st" -ne 0 ]]; then
    echo "daemon PID $pid exited with non-zero status $st on shutdown" >&2
    return 1
  fi
}

# Scenario A: Real 3-node CLI cluster -> founder stops, voters 2+3 elect another
# leader, founder resumes as follower (without waiting for leadership and keeping
# admin socket fail-closed while follower), then all 3 voters stop & restart
# simultaneously and recover consensus leadership.
cat >"$test_root/three-1.yaml" <<EOF
cluster:
  name: three-node-cli-test
  listen: "127.0.0.1:0"
  raft_port: 17546
  proxy_port: 0
  data_dir: "$test_root/three-1-state"
api:
  listen: "127.0.0.1:19546"
runtime:
  rootless: true
EOF
cat >"$test_root/three-2.yaml" <<EOF
cluster:
  name: three-node-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18546
  proxy_port: 0
  data_dir: "$test_root/three-2-state"
api:
  listen: "127.0.0.1:19547"
runtime:
  rootless: true
EOF
cat >"$test_root/three-3.yaml" <<EOF
cluster:
  name: three-node-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18547
  proxy_port: 0
  data_dir: "$test_root/three-3-state"
api:
  listen: "127.0.0.1:19548"
runtime:
  rootless: true
EOF

"$sparrow_bin" --config "$test_root/three-1.yaml" cluster init \
  --name three-node-cli-test --listen 127.0.0.1:19546 \
  --advertise 127.0.0.1:17546 >"$test_root/three-1.log" 2>&1 &
n1_3n_pid=$!
register_child "$n1_3n_pid"
wait_for_daemon_ready "$n1_3n_pid" "$test_root/three-1.log" 'initialized\. API on' "$test_root/three-1-state/node-admission.sock"

three_founder_fp="$(sed -n 's/.*Founder identity: generation 1, fingerprint \([0-9a-f]\{64\}\).*/\1/p' "$test_root/three-1.log" | head -n1)"
[[ "${#three_founder_fp}" -eq 64 ]]

for n in 2 3; do
  rport=$((18544 + n))
  prep_out="$(cli --config "$test_root/three-$n.yaml" node prepare --node-id "$n" --address "127.0.0.1:$rport")"
  fp="$(printf '%s\n' "$prep_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
  [[ "${#fp}" -eq 64 ]]
  cli --config "$test_root/three-$n.yaml" cluster pin-founder --generation 1 --fingerprint "$three_founder_fp" >"$test_root/three-$n-pin.log"
  cli --config "$test_root/three-1.yaml" cluster admit-node \
    --node-id "$n" --generation 1 --address "127.0.0.1:$rport" \
    --csr "$test_root/three-$n-state/node-identities/$n/request.csr.pem" \
    --approve-fingerprint "$fp" >"$test_root/three-$n-cert.pem"
done

"$sparrow_bin" --config "$test_root/three-2.yaml" cluster join-admitted \
  127.0.0.1:17546 --node-id 2 \
  --ca "$test_root/three-1-state/certs/ca.pem" \
  --cert "$test_root/three-2-cert.pem" \
  --listen 127.0.0.1:18546 >"$test_root/three-2.log" 2>&1 &
n2_3n_pid=$!
register_child "$n2_3n_pid"
wait_for_cli_log "$n2_3n_pid" "$test_root/three-2.log" 'Joined cluster at 127\.0\.0\.1:17546 as node 2' "three-node node 2 join"

"$sparrow_bin" --config "$test_root/three-3.yaml" cluster join-admitted \
  127.0.0.1:17546 --node-id 3 \
  --ca "$test_root/three-1-state/certs/ca.pem" \
  --cert "$test_root/three-3-cert.pem" \
  --listen 127.0.0.1:18547 >"$test_root/three-3.log" 2>&1 &
n3_3n_pid=$!
register_child "$n3_3n_pid"
wait_for_cli_log "$n3_3n_pid" "$test_root/three-3.log" 'Joined cluster at 127\.0\.0\.1:17546 as node 3' "three-node node 3 join"

cli --config "$test_root/three-1.yaml" cluster promote --node-id 2 >"$test_root/three-promote-2.log"
cli --config "$test_root/three-1.yaml" cluster promote --node-id 3 >"$test_root/three-promote-3.log"
grep -q 'Promoted Raft node 2 to voter' "$test_root/three-promote-2.log"
grep -q 'Promoted Raft node 3 to voter' "$test_root/three-promote-3.log"

# Stop founder 1 while voters 2 & 3 retain quorum and elect another leader.
clean_stop_registered "$n1_3n_pid"
other_leader=""
deadline=$((SECONDS + 15))
while (( SECONDS < deadline )); do
  l2="$(query_api_leader 19547)"
  l3="$(query_api_leader 19548)"
  if [[ "$l2" == "2" || "$l2" == "3" ]] && [[ "$l2" == "$l3" ]]; then
    other_leader="$l2"
    break
  fi
  sleep 0.2
done
[[ -n "$other_leader" ]] || { echo "voters 2 and 3 failed to elect another leader" >&2; exit 1; }

# Resume founder 1 as follower without expecting leadership before listeners open.
"$sparrow_bin" --config "$test_root/three-1.yaml" cluster resume --node-id 1 \
  >"$test_root/three-1-follower-resume.log" 2>&1 &
n1_3n_pid=$!
register_child "$n1_3n_pid"
wait_for_daemon_ready "$n1_3n_pid" "$test_root/three-1-follower-resume.log" 'Resumed existing Raft node 1' "$test_root/three-1-state/node-admission.sock"

# While node 1 is follower, local promote fails clearly and daemon stays healthy.
if [[ "$(query_api_leader 19546)" != "1" ]]; then
  expect_cli_rejection "$test_root/three-follower-promote.log" \
    "follower founder unexpectedly allowed local promote" \
    --config "$test_root/three-1.yaml" cluster promote --node-id 2
  grep -q 'current Raft leader' "$test_root/three-follower-promote.log"
fi
kill -0 "$n1_3n_pid"

# Stop all 3 voters and restart all 3 simultaneously.
clean_stop_registered "$n1_3n_pid"
clean_stop_registered "$n2_3n_pid"
clean_stop_registered "$n3_3n_pid"

"$sparrow_bin" --config "$test_root/three-1.yaml" cluster resume --node-id 1 \
  >"$test_root/three-1-sim.log" 2>&1 &
n1_3n_pid=$!
register_child "$n1_3n_pid"
"$sparrow_bin" --config "$test_root/three-2.yaml" cluster resume --node-id 2 \
  >"$test_root/three-2-sim.log" 2>&1 &
n2_3n_pid=$!
register_child "$n2_3n_pid"
"$sparrow_bin" --config "$test_root/three-3.yaml" cluster resume --node-id 3 \
  >"$test_root/three-3-sim.log" 2>&1 &
n3_3n_pid=$!
register_child "$n3_3n_pid"

wait_for_daemon_ready "$n1_3n_pid" "$test_root/three-1-sim.log" 'Resumed existing Raft node 1' "$test_root/three-1-state/node-admission.sock"
wait_for_cli_log "$n2_3n_pid" "$test_root/three-2-sim.log" 'Resumed existing Raft node 2' "three-node node 2 simultaneous resume"
wait_for_cli_log "$n3_3n_pid" "$test_root/three-3-sim.log" 'Resumed existing Raft node 3' "three-node node 3 simultaneous resume"

sim_leader=""
deadline=$((SECONDS + 15))
while (( SECONDS < deadline )); do
  l1="$(query_api_leader 19546)"
  l2="$(query_api_leader 19547)"
  l3="$(query_api_leader 19548)"
  if [[ -n "$l1" && "$l1" == "$l2" && "$l2" == "$l3" ]]; then
    sim_leader="$l1"
    break
  fi
  sleep 0.2
done
[[ -n "$sim_leader" ]] || { echo "simultaneously restarted 3-voter CLI cluster did not converge on a leader" >&2; exit 1; }

clean_stop_registered "$n3_3n_pid"
clean_stop_registered "$n2_3n_pid"
clean_stop_registered "$n1_3n_pid"
echo "PASS: three-node CLI cluster handles founder follower resume and simultaneous 3-voter restart"

# Scenario B: join-admitted interrupted before registration AND after leader
# credential consumption (lost HTTP response), resuming idempotently with same
# node/key/pin while rejecting conflicting credentials.
cat >"$test_root/jf-1.yaml" <<EOF
cluster:
  name: join-fail-cli-test
  listen: "127.0.0.1:0"
  raft_port: 17556
  proxy_port: 0
  data_dir: "$test_root/jf-1-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF
cat >"$test_root/jf-2.yaml" <<EOF
cluster:
  name: join-fail-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18556
  proxy_port: 0
  data_dir: "$test_root/jf-2-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF
cat >"$test_root/jf-3.yaml" <<EOF
cluster:
  name: join-fail-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18557
  proxy_port: 0
  data_dir: "$test_root/jf-3-state"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: true
EOF

"$sparrow_bin" --config "$test_root/jf-1.yaml" cluster init \
  --name join-fail-cli-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17556 >"$test_root/jf-1.log" 2>&1 &
n1_jf_pid=$!
register_child "$n1_jf_pid"
wait_for_daemon_ready "$n1_jf_pid" "$test_root/jf-1.log" 'initialized\. API on' "$test_root/jf-1-state/node-admission.sock"

jf_founder_fp="$(sed -n 's/.*Founder identity: generation 1, fingerprint \([0-9a-f]\{64\}\).*/\1/p' "$test_root/jf-1.log" | head -n1)"

for n in 2 3; do
  rport=$((18554 + n))
  prep_out="$(cli --config "$test_root/jf-$n.yaml" node prepare --node-id "$n" --address "127.0.0.1:$rport")"
  fp="$(printf '%s\n' "$prep_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
  cli --config "$test_root/jf-$n.yaml" cluster pin-founder --generation 1 --fingerprint "$jf_founder_fp" >"$test_root/jf-$n-pin.log"
  cli --config "$test_root/jf-1.yaml" cluster admit-node \
    --node-id "$n" --generation 1 --address "127.0.0.1:$rport" \
    --csr "$test_root/jf-$n-state/node-identities/$n/request.csr.pem" \
    --approve-fingerprint "$fp" >"$test_root/jf-$n-cert.pem"
done

# Pre-registration failure: stop leader 1 so node 2 creates local DBs and fails on register.
clean_stop_registered "$n1_jf_pid"
expect_cli_rejection "$test_root/jf-2-fail1.log" \
  "join-admitted unexpectedly succeeded while founder was offline" \
  --config "$test_root/jf-2.yaml" cluster join-admitted \
  127.0.0.1:17556 --node-id 2 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-2-cert.pem" \
  --listen 127.0.0.1:18556
[[ -s "$test_root/jf-2-state/sparrow-2-raft-log.db" ]]
[[ -f "$test_root/jf-2-state/join-state-2.json" ]]

# Conflicting resume attempt (wrong leader port) must fail closed.
expect_cli_rejection "$test_root/jf-2-conflict.log" \
  "join-admitted accepted conflicting leader address on retry" \
  --config "$test_root/jf-2.yaml" cluster join-admitted \
  127.0.0.1:17559 --node-id 2 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-2-cert.pem" \
  --listen 127.0.0.1:18556
grep -q 'conflicts' "$test_root/jf-2-conflict.log"

# Restart founder 1 and resume same join-admitted cleanly.
"$sparrow_bin" --config "$test_root/jf-1.yaml" cluster resume --node-id 1 \
  >"$test_root/jf-1-resume.log" 2>&1 &
n1_jf_pid=$!
register_child "$n1_jf_pid"
wait_for_daemon_ready "$n1_jf_pid" "$test_root/jf-1-resume.log" 'Resumed existing Raft node 1' "$test_root/jf-1-state/node-admission.sock"

"$sparrow_bin" --config "$test_root/jf-2.yaml" cluster join-admitted \
  127.0.0.1:17556 --node-id 2 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-2-cert.pem" \
  --listen 127.0.0.1:18556 >"$test_root/jf-2-retry.log" 2>&1 &
n2_jf_pid=$!
register_child "$n2_jf_pid"
wait_for_cli_log "$n2_jf_pid" "$test_root/jf-2-retry.log" 'Joined cluster at 127\.0\.0\.1:17556 as node 2' "node 2 join-admitted retry"

# Lost HTTP response after leader consumed cred 3 via local TCP proxy.
python3 - "$test_root/jf-1-state/sparrow-1-raft-sm.db" 17556 17558 "$test_root/jf-proxy-ready" <<'PY' &
import os, sqlite3, socket, sys, threading, time

sm_db, target_port, listen_port, ready_file = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]

def cred_consumed():
    try:
        conn = sqlite3.connect(f"file:{sm_db}?mode=ro", uri=True)
        row = conn.execute("SELECT 1 FROM raft_consumed_join_credentials WHERE node_id=3").fetchone()
        conn.close()
        return row is not None
    except Exception:
        return False

def pipe_bidir(a, b, drop_on_consumed=False):
    stop = threading.Event()
    def fwd(src, dst, check_consumed):
        try:
            while not stop.is_set():
                data = src.recv(4096)
                if not data:
                    break
                if check_consumed and cred_consumed():
                    stop.set()
                    break
                dst.sendall(data)
        except Exception:
            pass
        finally:
            stop.set()
            for s in (a, b):
                try:
                    s.close()
                except Exception:
                    pass
    t1 = threading.Thread(target=fwd, args=(a, b, False), daemon=True)
    t2 = threading.Thread(target=fwd, args=(b, a, drop_on_consumed), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", listen_port))
srv.listen(8)
with open(ready_file, "w") as f:
    f.write("ready\n")

first = True
while True:
    try:
        c, _ = srv.accept()
        s = socket.create_connection(("127.0.0.1", target_port), timeout=5)
        drop = first
        first = False
        threading.Thread(target=pipe_bidir, args=(c, s, drop), daemon=True).start()
    except Exception:
        break
PY
proxy_jf_pid=$!
register_child "$proxy_jf_pid"
for _ in $(seq 1 50); do [[ -f "$test_root/jf-proxy-ready" ]] && break; sleep 0.1; done
[[ -f "$test_root/jf-proxy-ready" ]]

expect_cli_rejection "$test_root/jf-3-lost.log" \
  "first join-admitted unexpectedly succeeded across response-dropping proxy" \
  --config "$test_root/jf-3.yaml" cluster join-admitted \
  127.0.0.1:17558 --node-id 3 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-3-cert.pem" \
  --listen 127.0.0.1:18557
python3 - "$test_root/jf-1-state/sparrow-1-raft-sm.db" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
assert conn.execute("SELECT 1 FROM raft_consumed_join_credentials WHERE node_id=3").fetchone() is not None
PY

"$sparrow_bin" --config "$test_root/jf-3.yaml" cluster join-admitted \
  127.0.0.1:17558 --node-id 3 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-3-cert.pem" \
  --listen 127.0.0.1:18557 >"$test_root/jf-3-retry.log" 2>&1 &
n3_jf_pid=$!
register_child "$n3_jf_pid"
wait_for_cli_log "$n3_jf_pid" "$test_root/jf-3-retry.log" 'Joined cluster at 127\.0\.0\.1:17558 as node 3' "node 3 join-admitted lost-response retry"

clean_stop_registered "$n3_jf_pid"
expect_cli_rejection "$test_root/jf-3-after-done.log" \
  "join-admitted accepted completed node 3 store" \
  --config "$test_root/jf-3.yaml" cluster join-admitted \
  127.0.0.1:17558 --node-id 3 \
  --ca "$test_root/jf-1-state/certs/ca.pem" \
  --cert "$test_root/jf-3-cert.pem" \
  --listen 127.0.0.1:18557

stop_process "$proxy_jf_pid" || true
wait_child "$proxy_jf_pid"
clean_stop_registered "$n2_jf_pid"
clean_stop_registered "$n1_jf_pid"
echo "PASS: join-admitted recovers idempotently after pre-registration failure and lost-response consumption"

# Scenario C: CLI flow with overlay enabled -> learner stays alive without
# failing with 403, then publishes overlay metadata once promoted to voter.
mkdir -m 700 -p "$test_root/mock-bin" "$test_root/mock-net"
cat >"$test_root/mock-bin/wg" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
state_dir="${SPARROW_MOCK_NET:?}"
cmd="${1:-}"
case "$cmd" in
  genkey)
    head -c 32 /dev/urandom | base64 -w0; echo
    ;;
  pubkey)
    python3 -c 'import base64, hashlib, sys; print(base64.b64encode(hashlib.sha256(sys.stdin.read().strip().encode()).digest()).decode())'
    ;;
  show)
    if [[ "${3:-}" == "allowed-ips" ]]; then
      :
    fi
    ;;
  setconf)
    cat >"$state_dir/last-setconf-$$"
    touch "$state_dir/setconf-called"
    ;;
  *)
    ;;
esac
SH
cat >"$test_root/mock-bin/wg-quick" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
state_dir="${SPARROW_MOCK_NET:?}"
cmd="${1:-}"
case "$cmd" in
  up)
    touch "$state_dir/iface-up"
    ;;
  down)
    rm -f "$state_dir/iface-up"
    ;;
  strip)
    cat "${2:?}"
    ;;
esac
SH
cat >"$test_root/mock-bin/ip" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
state_dir="${SPARROW_MOCK_NET:?}"
if [[ "${1:-} ${2:-} ${3:-}" == "link show sparrow0" ]]; then
  [[ -f "$state_dir/iface-up" ]]
  exit $?
fi
if [[ "${1:-} ${2:-}" == "-4 route" ]] && [[ "${3:-}" == "show" ]]; then
  exit 0
fi
exit 0
SH
cat >"$test_root/mock-bin/podman" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-} ${2:-}" == "network inspect" ]]; then
  exit 1
fi
exit 0
SH
cat >"$test_root/mock-bin/nft" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-} ${2:-}" == "list table" ]]; then
  exit 1
fi
exit 0
SH
cat >"$test_root/mock-bin/sysctl" <<'SH'
#!/usr/bin/env bash
exit 0
SH
chmod 700 "$test_root/mock-bin"/*

cat >"$test_root/ov-1.yaml" <<EOF
cluster:
  name: overlay-cli-test
  listen: "127.0.0.1:0"
  raft_port: 17566
  proxy_port: 0
  data_dir: "$test_root/ov-1-state"
  overlay:
    enabled: true
    listen_port: 51831
    advertise_endpoint: "127.0.0.1:51831"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: false
EOF
cat >"$test_root/ov-2.yaml" <<EOF
cluster:
  name: overlay-cli-test
  listen: "127.0.0.1:0"
  raft_port: 18566
  proxy_port: 0
  data_dir: "$test_root/ov-2-state"
  overlay:
    enabled: true
    listen_port: 51832
    advertise_endpoint: "127.0.0.1:51832"
api:
  listen: "127.0.0.1:0"
runtime:
  rootless: false
EOF

SPARROW_MOCK_NET="$test_root/mock-net-1" PATH="$test_root/mock-bin:$PATH" bash -c '
  mkdir -p "$SPARROW_MOCK_NET"
'
SPARROW_MOCK_NET="$test_root/mock-net-2" PATH="$test_root/mock-bin:$PATH" bash -c '
  mkdir -p "$SPARROW_MOCK_NET"
'

SPARROW_MOCK_NET="$test_root/mock-net-1" PATH="$test_root/mock-bin:$PATH" \
  "$sparrow_bin" --config "$test_root/ov-1.yaml" cluster init \
  --name overlay-cli-test --listen 127.0.0.1:0 \
  --advertise 127.0.0.1:17566 >"$test_root/ov-1.log" 2>&1 &
ov1_pid=$!
register_child "$ov1_pid"
wait_for_daemon_ready "$ov1_pid" "$test_root/ov-1.log" 'initialized\. API on' "$test_root/ov-1-state/node-admission.sock"

ov_founder_fp="$(sed -n 's/.*Founder identity: generation 1, fingerprint \([0-9a-f]\{64\}\).*/\1/p' "$test_root/ov-1.log" | head -n1)"
ov2_prep="$(cli --config "$test_root/ov-2.yaml" node prepare --node-id 2 --address 127.0.0.1:18566)"
ov2_fp="$(printf '%s\n' "$ov2_prep" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
cli --config "$test_root/ov-2.yaml" cluster pin-founder --generation 1 --fingerprint "$ov_founder_fp" >"$test_root/ov-2-pin.log"
cli --config "$test_root/ov-1.yaml" cluster admit-node \
  --node-id 2 --generation 1 --address 127.0.0.1:18566 \
  --csr "$test_root/ov-2-state/node-identities/2/request.csr.pem" \
  --approve-fingerprint "$ov2_fp" >"$test_root/ov-2-cert.pem"

SPARROW_MOCK_NET="$test_root/mock-net-2" PATH="$test_root/mock-bin:$PATH" \
  "$sparrow_bin" --config "$test_root/ov-2.yaml" cluster join-admitted \
  127.0.0.1:17566 --node-id 2 \
  --ca "$test_root/ov-1-state/certs/ca.pem" \
  --cert "$test_root/ov-2-cert.pem" \
  --listen 127.0.0.1:18566 >"$test_root/ov-2.log" 2>&1 &
ov2_pid=$!
register_child "$ov2_pid"
wait_for_cli_log "$ov2_pid" "$test_root/ov-2.log" 'Joined cluster at 127\.0\.0\.1:17566 as node 2' "overlay learner join"
grep -q 'published automatically after promotion to voter' "$test_root/ov-2.log"

# Verify node 2 did not publish overlay peer while still learner.
sleep 0.5
python3 - "$test_root/ov-1-state/sparrow.db" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
ids = [r[0] for r in conn.execute("SELECT node_id FROM overlay_peers ORDER BY node_id").fetchall()]
assert ids == [1], f"expected only founder 1 before promotion, got {ids}"
PY

cli --config "$test_root/ov-1.yaml" cluster promote --node-id 2 >"$test_root/ov-promote.log"
grep -q 'Promoted Raft node 2 to voter' "$test_root/ov-promote.log"

deadline=$((SECONDS + 10))
ov_published=0
while (( SECONDS < deadline )); do
  if python3 - "$test_root/ov-1-state/sparrow.db" "$test_root/ov-2-state/sparrow.db" <<'PY' 2>/dev/null
import sqlite3, sys
for db in sys.argv[1:]:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    rows = conn.execute("SELECT node_id FROM overlay_peers ORDER BY node_id").fetchall()
    assert [r[0] for r in rows] == [1, 2], rows
PY
  then
    ov_published=1
    break
  fi
  sleep 0.2
done
[[ "$ov_published" -eq 1 ]] || {
  cat "$test_root/ov-2.log" >&2
  echo "promoted learner did not publish overlay peer metadata" >&2
  exit 1
}

clean_stop_registered "$ov2_pid"
clean_stop_registered "$ov1_pid"
echo "PASS: CLI overlay learner remains alive before promotion and publishes automatically after promote"

# Scenario D: Real 3-voter CLI failover to node 2 as leader with founder 1
# resumed as follower: CA-independent `promote` on leader 2, clear CA refusal
# without exporting ca-key.pem, forwarded admission from follower founder 1,
# recoverable `--ca-key`, and issuer / leader-change failures.
for idx in 1 2 3 4 5 6; do
  rport=$((17580 + idx))
  aport=$((19580 + idx))
  cat >"$test_root/fo-$idx.yaml" <<EOF
cluster:
  name: failover-l2-cli-test
  listen: "127.0.0.1:0"
  raft_port: $rport
  proxy_port: 0
  data_dir: "$test_root/fo-$idx-state"
api:
  listen: "127.0.0.1:$aport"
runtime:
  rootless: true
EOF
done

"$sparrow_bin" --config "$test_root/fo-1.yaml" cluster init \
  --name failover-l2-cli-test --listen 127.0.0.1:19581 \
  --advertise 127.0.0.1:17581 >"$test_root/fo-1.log" 2>&1 &
f1_pid=$!
register_child "$f1_pid"
wait_for_daemon_ready "$f1_pid" "$test_root/fo-1.log" 'initialized\. API on' "$test_root/fo-1-state/node-admission.sock"
fo_founder_fp="$(sed -n 's/.*Founder identity: generation 1, fingerprint \([0-9a-f]\{64\}\).*/\1/p' "$test_root/fo-1.log" | head -n1)"
[[ "${#fo_founder_fp}" -eq 64 ]]

for n in 2 3; do
  rport=$((17580 + n))
  prep_out="$(cli --config "$test_root/fo-$n.yaml" node prepare --node-id "$n" --address "127.0.0.1:$rport")"
  fp="$(printf '%s\n' "$prep_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
  [[ "${#fp}" -eq 64 ]]
  if [[ "$n" -eq 2 ]]; then
    fo2_fp="$fp"
  fi
  cli --config "$test_root/fo-$n.yaml" cluster pin-founder --generation 1 --fingerprint "$fo_founder_fp" >"$test_root/fo-$n-pin.log"
  cli --config "$test_root/fo-1.yaml" cluster admit-node \
    --node-id "$n" --generation 1 --address "127.0.0.1:$rport" \
    --csr "$test_root/fo-$n-state/node-identities/$n/request.csr.pem" \
    --approve-fingerprint "$fp" >"$test_root/fo-$n-cert.pem"
done

"$sparrow_bin" --config "$test_root/fo-2.yaml" cluster join-admitted \
  127.0.0.1:17581 --node-id 2 \
  --ca "$test_root/fo-1-state/certs/ca.pem" \
  --cert "$test_root/fo-2-cert.pem" \
  --listen 127.0.0.1:17582 >"$test_root/fo-2.log" 2>&1 &
f2_pid=$!
register_child "$f2_pid"
wait_for_cli_log "$f2_pid" "$test_root/fo-2.log" 'Joined cluster at 127\.0\.0\.1:17581 as node 2' "failover node 2 join"
# Wait for node 2's local admin socket too.
deadline=$((SECONDS + 10))
while [[ ! -S "$test_root/fo-2-state/node-admission.sock" ]]; do
  (( SECONDS < deadline )) || { echo "node 2 did not create local admin socket on join" >&2; exit 1; }
  sleep 0.1
done

"$sparrow_bin" --config "$test_root/fo-3.yaml" cluster join-admitted \
  127.0.0.1:17581 --node-id 3 \
  --ca "$test_root/fo-1-state/certs/ca.pem" \
  --cert "$test_root/fo-3-cert.pem" \
  --listen 127.0.0.1:17583 >"$test_root/fo-3.log" 2>&1 &
f3_pid=$!
register_child "$f3_pid"
wait_for_cli_log "$f3_pid" "$test_root/fo-3.log" 'Joined cluster at 127\.0\.0\.1:17581 as node 3' "failover node 3 join"

cli --config "$test_root/fo-1.yaml" cluster promote --node-id 2 >"$test_root/fo-promote-2.log"
cli --config "$test_root/fo-1.yaml" cluster promote --node-id 3 >"$test_root/fo-promote-3.log"

# Stop voter 3 while admitting learner 4 on {1, 2} so node 2's log advances
# strictly past node 3; stopping node 1 and resuming node 3 then guarantees node 2
# wins leadership (3 voters {1, 2, 3}, current leader = 2).
clean_stop_registered "$f3_pid"
prep4_out="$(cli --config "$test_root/fo-4.yaml" node prepare --node-id 4 --address 127.0.0.1:17584)"
fp4="$(printf '%s\n' "$prep4_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
[[ "${#fp4}" -eq 64 ]]
cli --config "$test_root/fo-4.yaml" cluster pin-founder --generation 1 --fingerprint "$fo_founder_fp" >"$test_root/fo-4-pin.log"
cli --config "$test_root/fo-1.yaml" cluster admit-node \
  --node-id 4 --generation 1 --address 127.0.0.1:17584 \
  --csr "$test_root/fo-4-state/node-identities/4/request.csr.pem" \
  --approve-fingerprint "$fp4" >"$test_root/fo-4-cert.pem"
"$sparrow_bin" --config "$test_root/fo-4.yaml" cluster join-admitted \
  127.0.0.1:17581 --node-id 4 \
  --ca "$test_root/fo-1-state/certs/ca.pem" \
  --cert "$test_root/fo-4-cert.pem" \
  --listen 127.0.0.1:17584 >"$test_root/fo-4.log" 2>&1 &
f4_pid=$!
register_child "$f4_pid"
wait_for_cli_log "$f4_pid" "$test_root/fo-4.log" 'Joined cluster at 127\.0\.0\.1:17581 as node 4' "failover node 4 join"

# Give node 2 a moment to apply learner 4's entries before stopping founder 1.
sleep 0.5
clean_stop_registered "$f1_pid"
"$sparrow_bin" --config "$test_root/fo-3.yaml" cluster resume --node-id 3 >"$test_root/fo-3-resume.log" 2>&1 &
f3_pid=$!
register_child "$f3_pid"
wait_for_daemon_ready "$f3_pid" "$test_root/fo-3-resume.log" 'Resumed existing Raft node 3' "$test_root/fo-3-state/node-admission.sock"

deadline=$((SECONDS + 15))
while [[ "$(query_api_leader 19582)" != "2" || "$(query_api_leader 19583)" != "2" ]]; do
  (( SECONDS < deadline )) || { echo "node 2 did not become converged Raft leader (l2=$(query_api_leader 19582), l3=$(query_api_leader 19583))" >&2; exit 1; }
  sleep 0.2
done

# Resume founder 1 as follower while node 2 stays leader.
"$sparrow_bin" --config "$test_root/fo-1.yaml" cluster resume --node-id 1 >"$test_root/fo-1-resume.log" 2>&1 &
f1_pid=$!
register_child "$f1_pid"
wait_for_daemon_ready "$f1_pid" "$test_root/fo-1-resume.log" 'Resumed existing Raft node 1' "$test_root/fo-1-state/node-admission.sock"
deadline=$((SECONDS + 10))
while [[ "$(query_api_leader 19581)" != "2" || "$(query_api_leader 19582)" != "2" ]]; do
  (( SECONDS < deadline )) || { echo "resumed founder 1 did not recognize leader 2 (l1=$(query_api_leader 19581), l2=$(query_api_leader 19582))" >&2; exit 1; }
  sleep 0.2
done

# 1) Follower founder 1 must reject local `promote`, while leader 2 promotes
#    pre-admitted learner 4 WITHOUT any CA key present.
expect_cli_rejection "$test_root/fo-follower-promote.log" \
  "follower founder unexpectedly allowed promote while node 2 leads" \
  --config "$test_root/fo-1.yaml" cluster promote --node-id 4
grep -q 'current Raft leader' "$test_root/fo-follower-promote.log"

[[ ! -e "$test_root/fo-2-state/certs/ca-key.pem" ]]
cli --config "$test_root/fo-2.yaml" cluster promote --node-id 4 >"$test_root/fo-promote-4.log"
grep -q 'Promoted Raft node 4 to voter' "$test_root/fo-promote-4.log"

# 2) Leader 2 without CA key must refuse `admit-node` cleanly without exposing/copying CA key.
prep5_out="$(cli --config "$test_root/fo-5.yaml" node prepare --node-id 5 --address 127.0.0.1:17585)"
fp5="$(printf '%s\n' "$prep5_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
[[ "${#fp5}" -eq 64 ]]
cli --config "$test_root/fo-5.yaml" cluster pin-leader --node-id 2 --generation 1 --fingerprint "$fo2_fp" >"$test_root/fo-5-pin.log"
expect_cli_rejection "$test_root/fo-l2-no-ca-admit.log" \
  "leader 2 without ca-key.pem unexpectedly issued certificate" \
  --config "$test_root/fo-2.yaml" cluster admit-node \
  --node-id 5 --generation 1 --address 127.0.0.1:17585 \
  --csr "$test_root/fo-5-state/node-identities/5/request.csr.pem" \
  --approve-fingerprint "$fp5"
grep -q 'CA signing key' "$test_root/fo-l2-no-ca-admit.log"
[[ ! -e "$test_root/fo-2-state/certs/ca-key.pem" ]]

# 3) Follower founder 1 (issuer with ca-key.pem) forwards admission for node 5
#    over mTLS to leader 2, node 5 joins against leader 2 using pinned leader 2,
#    and leader 2 promotes 5 without any CA key.
cli --config "$test_root/fo-1.yaml" cluster admit-node \
  --node-id 5 --generation 1 --address 127.0.0.1:17585 \
  --csr "$test_root/fo-5-state/node-identities/5/request.csr.pem" \
  --approve-fingerprint "$fp5" >"$test_root/fo-5-cert.pem"
[[ ! -e "$test_root/fo-2-state/certs/ca-key.pem" ]]
"$sparrow_bin" --config "$test_root/fo-5.yaml" cluster join-admitted \
  127.0.0.1:17582 --node-id 5 \
  --ca "$test_root/fo-1-state/certs/ca.pem" \
  --cert "$test_root/fo-5-cert.pem" \
  --listen 127.0.0.1:17585 >"$test_root/fo-5.log" 2>&1 &
f5_pid=$!
register_child "$f5_pid"
wait_for_cli_log "$f5_pid" "$test_root/fo-5.log" 'Joined cluster at 127\.0\.0\.1:17582 as node 5' "failover node 5 join"
cli --config "$test_root/fo-2.yaml" cluster promote --node-id 5 >"$test_root/fo-promote-5.log"
grep -q 'Promoted Raft node 5 to voter' "$test_root/fo-promote-5.log"

# 4) Issuer failure (missing --ca-key) & recoverable CA failure/success when
#    founder 1 stops: ca-key.pem is never persisted to node 2's certs dir.
prep6_out="$(cli --config "$test_root/fo-6.yaml" node prepare --node-id 6 --address 127.0.0.1:17586)"
fp6="$(printf '%s\n' "$prep6_out" | sed -n 's/^SPKI SHA-256: \([0-9a-f]\{64\}\)$/\1/p' | head -n1)"
[[ "${#fp6}" -eq 64 ]]
expect_cli_rejection "$test_root/fo-bad-issuer.log" \
  "missing ca-key file unexpectedly succeeded" \
  --config "$test_root/fo-2.yaml" cluster admit-node \
  --node-id 6 --generation 1 --address 127.0.0.1:17586 \
  --csr "$test_root/fo-6-state/node-identities/6/request.csr.pem" \
  --approve-fingerprint "$fp6" \
  --ca-key "$test_root/nonexistent-ca-key.pem"

# Back up founder CA key before stopping founder 1 so leader 2 can admit with explicit recoverable `--ca-key`.
cp "$test_root/fo-1-state/certs/ca-key.pem" "$test_root/recoverable-ca-key.pem"
chmod 600 "$test_root/recoverable-ca-key.pem"
clean_stop_registered "$f1_pid"
[[ "$(query_api_leader 19582)" == "2" ]]

cli --config "$test_root/fo-2.yaml" cluster admit-node \
  --node-id 6 --generation 1 --address 127.0.0.1:17586 \
  --csr "$test_root/fo-6-state/node-identities/6/request.csr.pem" \
  --approve-fingerprint "$fp6" \
  --ca-key "$test_root/recoverable-ca-key.pem" >"$test_root/fo-6-cert.pem"
[[ ! -e "$test_root/fo-2-state/certs/ca-key.pem" ]]

# Mismatched founder-only pin must NOT bypass TLS identity check when connecting to leader 2.
cli --config "$test_root/fo-6.yaml" cluster pin-founder --generation 1 --fingerprint "$fo_founder_fp" >/dev/null
expect_cli_rejection "$test_root/fo-badpin-join.log" \
  "founder-only pin unexpectedly authenticated non-founder leader 2" \
  --config "$test_root/fo-6.yaml" cluster join-admitted \
  127.0.0.1:17582 --node-id 6 \
  --ca "$test_root/fo-1-state/certs/ca.pem" \
  --cert "$test_root/fo-6-cert.pem" \
  --listen 127.0.0.1:17586
grep -q 'could not register Raft node with leader 127.0.0.1:17582' "$test_root/fo-badpin-join.log"

# 5) Live follower rejection + leader change recovery: node 3 as follower rejects
#    admin locally; stopping leader 2 forces a leader change to {3,4,5}, where
#    the new leader keeps CA-free `promote` available while followers keep failing closed.
expect_cli_rejection "$test_root/fo-3-follower-promote.log" \
  "follower node 3 unexpectedly allowed local promote" \
  --config "$test_root/fo-3.yaml" cluster promote --node-id 4
grep -q 'current Raft leader' "$test_root/fo-3-follower-promote.log"

clean_stop_registered "$f2_pid"
expect_cli_rejection "$test_root/fo-stopped-leader-promote.log" \
  "promote against stopped node 2 unexpectedly succeeded" \
  --config "$test_root/fo-2.yaml" cluster promote --node-id 6

new_leader=""
deadline=$((SECONDS + 15))
while (( SECONDS < deadline )); do
  new_leader="$(query_api_leader 19583)"
  if [[ "$new_leader" == "3" || "$new_leader" == "4" || "$new_leader" == "5" ]]; then
    break
  fi
  sleep 0.2
done
[[ -n "$new_leader" ]] || { echo "cluster did not elect a new leader after node 2 stopped" >&2; exit 1; }
[[ ! -e "$test_root/fo-$new_leader-state/certs/ca-key.pem" ]]
expect_cli_rejection "$test_root/fo-new-leader-no-ca-admit.log" \
  "new leader $new_leader without CA key unexpectedly issued certificate" \
  --config "$test_root/fo-$new_leader.yaml" cluster admit-node \
  --node-id 6 --generation 2 --address 127.0.0.1:17586 \
  --csr "$test_root/fo-6-state/node-identities/6/request.csr.pem" \
  --approve-fingerprint "$fp6"
grep -q 'CA signing key' "$test_root/fo-new-leader-no-ca-admit.log"

clean_stop_registered "$f5_pid"
clean_stop_registered "$f4_pid"
clean_stop_registered "$f3_pid"
echo "PASS: CLI 3-voter failover with leader 2 enables CA-free promote, clear CA refusal, forwarded admission from follower founder 1, recoverable CA, and issuer/leader failures"
