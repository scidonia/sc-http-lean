#!/usr/bin/env bash
# Socket-write path micro-driver: compiles the tracked draining-peer helper, starts
# one peer on 127.0.0.1 and (when the host has an up non-loopback IPv4 interface)
# one peer on that interface address, and runs bench-socket-write against both at
# the same encoded fixed-response payload size.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-socket-write.sh
#
# The non-loopback arm runs on this same host over a different interface address;
# no second host is claimed. Raw peer and driver output is written under --out.
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

iterations=2000
out_dir="bench/results/w2-socket-write"

usage() {
  printf 'usage: bash bench/scripts/run-socket-write.sh [--iterations N] [--out DIR]\n' >&2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  --iterations) iterations="$2"; shift 2 ;;
  --iterations=*) iterations="${1#--iterations=}"; shift ;;
  --out) out_dir="$2"; shift 2 ;;
  --out=*) out_dir="${1#--out=}"; shift ;;
  -h | --help) usage; exit 0 ;;
  *) usage; exit 2 ;;
  esac
done

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/SocketWriteBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi
command -v cc >/dev/null 2>&1 || fail "cc not found; run this driver inside the dev shell"

(cd bench && lake build bench-socket-write) || fail "bench build failed"
driver_bin="$PWD/bench/.lake/build/bin/bench-socket-write"
[ -x "$driver_bin" ] || fail "missing $driver_bin"

mkdir -p "$out_dir" || fail "could not create $out_dir"
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-socket-write.XXXXXX")"
peer_bin="$tmp_dir/socket-write-peer"
cc -O2 -std=c11 -Wall -Wextra -o "$peer_bin" bench/scripts/socket-write-peer.c ||
  fail "could not compile socket-write-peer.c"

lb_pid=""
nb_pid=""
cleanup() {
  for pid in "$lb_pid" "$nb_pid"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
    if [ -n "$pid" ]; then wait "$pid" 2>/dev/null || true; fi
  done
  rm -rf "$tmp_dir"
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

wait_peer() {
  # $1 = capture path; echoes "<ip> <port>" or nothing.
  local path="$1" i=0 line
  while [ "$i" -lt 100 ]; do
    line="$(sed -n 's/^PEER //p' "$path" | head -n 1)"
    if [ -n "$line" ]; then
      printf '%s\n' "$line"
      return 0
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

"$peer_bin" 127.0.0.1 0 >"$out_dir/peer-loopback.out" 2>"$out_dir/peer-loopback.err" &
lb_pid=$!
lb_line="$(wait_peer "$out_dir/peer-loopback.out")" || fail "loopback peer did not announce its address"
read -r lb_ip lb_port <<<"$lb_line"

nonloopback_ip=""
if command -v ip >/dev/null 2>&1; then
  nonloopback_ip="$(ip -4 -o addr show up scope global 2>/dev/null | awk '{print $4}' | cut -d/ -f1 | grep -v '^127\.' | head -n 1)"
fi
if [ -z "$nonloopback_ip" ] && command -v hostname >/dev/null 2>&1; then
  nonloopback_ip="$(hostname -I 2>/dev/null | tr ' ' '\n' | grep -E '^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$' | grep -v '^127\.' | head -n 1)"
fi

nb_args=()
nb_note="no up non-loopback IPv4 interface address found"
if [ -n "$nonloopback_ip" ]; then
  "$peer_bin" "$nonloopback_ip" 0 >"$out_dir/peer-nonloopback.out" 2>"$out_dir/peer-nonloopback.err" &
  nb_pid=$!
  nb_line="$(wait_peer "$out_dir/peer-nonloopback.out")" || fail "non-loopback peer did not announce its address"
  read -r nb_ip nb_port <<<"$nb_line"
  nb_args=(--nonloopback "$nb_ip:$nb_port")
  nb_note="same host, different path: peer bound to the host's non-loopback interface address $nb_ip; no second host was available"
fi

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
lean_version="$(lean --version 2>&1 | head -n 1)"
git_head="$(git rev-parse --short HEAD 2>/dev/null)"
uname_out="$(uname -sr 2>/dev/null)"
loadavg="$(cat /proc/loadavg)"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf unknown)"
model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"

{
  printf 'socketwrite-driver-meta timestamp=%s\n' "$timestamp"
  printf 'socketwrite-driver-meta uname=%s\n' "$uname_out"
  printf 'socketwrite-driver-meta lean_version=%s\n' "$lean_version"
  printf 'socketwrite-driver-meta git_head=%s\n' "$git_head"
  printf 'socketwrite-driver-meta loadavg=%s\n' "$loadavg"
  printf 'socketwrite-driver-meta governor=%s\n' "$governor"
  printf 'socketwrite-driver-meta cpu_model=%s\n' "$model"
  printf 'socketwrite-driver-meta nonloopback=%s\n' "$nb_note"
  printf 'socketwrite-driver-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'
} | tee "$out_dir/run.log"

if ! "$driver_bin" --iterations "$iterations" --loopback "$lb_ip:$lb_port" "${nb_args[@]}" \
    >"$out_dir/socketwrite.txt" 2>"$out_dir/socketwrite.err"; then
  cat "$out_dir/socketwrite.err" >&2
  fail "bench-socket-write failed"
fi
cat "$out_dir/socketwrite.txt"
