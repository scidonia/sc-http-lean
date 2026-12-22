#!/usr/bin/env bash
# shellcheck disable=SC2329
# Client performance investigation harness.
#
# Actor: a caller running this script from the repository root through the dev shell. It builds
# `anchor-hyper`, `TransportLeanin` and `TransportStd` once (unless --no-build), copies the
# investigation driver template into a unique per-run directory under the needed package build
# directory, starts one fresh
# `anchor-hyper` server peer per run on loopback with FIFO-held stdin, and drives one client
# invocation per run with FIFO-held stdin.
#
# Boundary: each peer's announced `PORT`, stdout/stderr and exit status, each client's raw keyed
# `cinv-client` (and optional diagnostic `cinv-meter`) row, the raw callgrind profile and
# `callgrind_control` log, files written under --out, and this script's stdout and exit status.
#
# Subcommands:
#   profile   request-window-gated client callgrind profile. The driver warms up outside
#             instrumentation, prints READY, waits for GO, runs exactly --requests measured
#             operations, prints DONE, then waits for stdin EOF. The orchestrator toggles
#             callgrind_control -i on after READY (before writing GO) and -i off after DONE
#             (before closing stdin), then runs the summarizer. Host-gated for valgrind,
#             callgrind_control, taskset and python3; missing tooling exits 2 with
#             callgrind-tooling-unavailable before any build or run.
#   timing    fixed warmup/measured windows without valgrind; starts a fresh peer per round,
#             launches the timing driver with FIFO-held stdin, samples peer process-tree CPU
#             before/after the driver row (like the focused harness), and emits cinv-meta then
#             one optional cinv-meter row and one cinv-timing row per round.
#
# Native execution: `--native` (profile and timing) builds a scratch Lake executable under the
# untracked persistent cache `bench/results/client-investigation/native-build/<leanin|std>/`
# and launches that binary directly (valgrind wraps the binary in profile mode, so the spawned
# PID is the callgrind_control target). The cache is generated/updated from the driver template
# and repository toolchain, with the adapter package required by path and its already-
# materialized packages copied under the scratch `.lake/packages`; the generated LeanIn scratch
# manifest carries the pinned adapter manifest's inherited `«leanin-core»` entry when that pin
# declares it (and the copied leanin checkout is checked for leanin-core), while the std scratch
# manifest has no such entry; the cache is reused across
# invocations and removing that directory forces a clean native rebuild. The default remains
# `lake env lean --run` (interpreted), and every meta/row/summary records `execution=` so
# native and interpreted evidence are distinct.
#   compare   bounded passthrough to bench/scripts/run-client-perf.sh with the remaining
#             arguments; starts no peer itself.
#
# Declared arms: lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone
#                lean-originpool std-standalone
# Declared workloads: bodyless small upload streaming duplex subscription handshake
#   handshake is client-only: the peer is started with `--workload bodyless` while the client
#   receives `--workload handshake --handshake <cold|reuse>`.
#   std-standalone supports bodyless, small, upload and handshake (h1 only).
#   duplex and subscription require h2; duplex is refused on lean-client-n4/n8 for the known
#   HTTP/2 duplex receive-cancellation race (#211); stable duplex arms are lean-standalone,
#   lean-client-n1, lean-client-n2 and lean-originpool.
#   backpressure is refused; use the focused client-performance harness for backpressure.
#
# Raw files under --out:
#   profile: callgrind.<arm>.out, callgrind.<arm>.control.txt, callgrind.<arm>.client.txt,
#            callgrind.<arm>.client.err, callgrind.<arm>.row, callgrind.<arm>.events.txt,
#            callgrind.<arm>.server.txt, callgrind.<arm>.server.err, metadata.txt
#   timing:  round<r>-<arm>-<proto>-<workload>-<handshake>.{out,row,meter,err,
#            peer.out,peer.err} and metadata.txt
#
# Stdout schema:
#   profile: cinv-event lines as events occur, then cinv-meta lines in fixed order, then the
#            summarizer's cinv-cg lines. The raw row and meta carry execution=interpreted|native,
#            and the summarizer header records the same execution label.
#   timing:  cinv-meta lines in fixed order, then per round an optional cinv-meter row and one
#            cinv-timing row (round, arm, all driver row fields including execution=, server_cpu_s,
#            load_before, load_after, peer_port, pinning).
#   compare: passthrough output of run-client-perf.sh.
#
# Pinning: --server-cpus/--client-cpus prefix the peer/client with taskset -c LIST. Metadata
# pinning is `server=<LIST|none>;client=<LIST|none>`.
#
# Host gate note: valgrind, callgrind_control, taskset and python3 are host-gated tools not
# supplied by the flake dev shell; profile refuses with exit status 2 and a
# callgrind-tooling-unavailable diagnostic before any build/run when one is missing. Values are
# workstation development-loop measurements, recorded and never asserted.
#
# Defaults: --arm lean-standalone --protocol h1 --workload bodyless --requests 20
#           --warmup-requests 10 --concurrency 1 --max-connections default --m 8 for h2 / 1
#           for h1 --clients 2 for lean-originpool else 1 --pending-limit max(64, concurrency)
#           --warmup-seconds 2 --measure-seconds 5 --rounds 1 --out
#           bench/results/client-investigation/<profile|timing> --valgrind valgrind
#           --callgrind-control callgrind_control
set -u

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR

declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone)
declared_workloads=(bodyless small upload streaming duplex subscription handshake)

mode=""
arm="lean-standalone"
protocol="h1"
workload="bodyless"
handshake=""
requests=20
warmup_requests=10
warmup_seconds="2"
measure_seconds="5"
concurrency=1
max_connections="default"
m_opt=0
clients=0
pending_limit=0
server_cpus=""
client_cpus=""
out_dir=""
no_build=0
native_mode=0
execution_mode="interpreted"
valgrind_bin="valgrind"
callgrind_control_bin="callgrind_control"
metered=0
rounds=1
help_requested=0

work_dir=""
driver_run_dir=""
driver_parent=""
driver_parent_created=0
driver_rel_path=""
server_pid=""
client_pid=""
instrument_pid=""
server_fd_open=0
client_fd_open=0
instrumentation_on=0
out_dir_abs=""
events_file=""
rows_tmp=""
clk_tck=100
peer_port=""
anchor_bin="bench/anchor-hyper/target/release/anchor-hyper"
run_timestamp=""
meta_lines=()
pin_val="none"

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-client-investigation.sh <profile|timing|compare> [options]
       bash bench/scripts/run-client-investigation.sh --help

modes:
  profile   gated client-process callgrind profile (READY/GO/DONE + callgrind_control on/off)
  timing    fixed warmup/measure windows with in-window CPU, stage timers and server CPU
  compare   passthrough to bench/scripts/run-client-perf.sh with remaining arguments

declared arms:
  lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone lean-originpool
  std-standalone

declared workloads:
  bodyless small upload streaming duplex subscription handshake
  (std-standalone: bodyless small upload handshake, h1 only; duplex/subscription require h2;
   duplex excluded on lean-client-n4/n8 under the known #211 race; backpressure refused)

profile options:
  --arm ARM --protocol <h1|h2> --workload WL --handshake <cold|reuse>
  --requests N (default 20) --warmup-requests N (default 10)
  --concurrency N (default 1) --max-connections <default|n> --m <n>
  --clients N --pending-limit N --server-cpus LIST --client-cpus LIST
  --out DIR (default bench/results/client-investigation/profile)
  --no-build --valgrind PATH --callgrind-control PATH --native

timing options:
  --arm ARM --protocol <h1|h2> --workload WL --handshake <cold|reuse>
  --warmup-seconds S (default 2) --measure-seconds S (default 5) --rounds N (default 1)
  --metered (LeanIn arms only; emits diagnostic cinv-meter row)
  --concurrency N (default 1) --max-connections <default|n> --m <n>
  --clients N --pending-limit N --server-cpus LIST --client-cpus LIST
  --out DIR (default bench/results/client-investigation/timing) --no-build --native

common:
  --m defaults to 1 for h1 and 8 for h2; --max-connections defaults to default (effective 1;
  std-standalone fixed at 1); --clients defaults to 2 for lean-originpool and 1 otherwise;
  --pending-limit defaults to max(64, concurrency) and must be >= concurrency;
  --handshake defaults to cold for workload handshake, otherwise none.
  --native builds and runs a native scratch Lake executable under the untracked cache
  bench/results/client-investigation/native-build/<leanin|std>/ (source copied/checked each run;
  the LeanIn scratch manifest carries the pinned adapter manifest's inherited `«leanin-core»`
  entry when declared; remove the cache directory for a clean native rebuild); the default is
  interpreted `lake env lean --run`. All meta/row/summary outputs carry
  execution=interpreted|native.
  -h, --help prints this usage and exits 0 without building or starting a peer.

host gate note:
  profile requires valgrind, callgrind_control, taskset and python3, which are host-gated tools
  not supplied by the flake dev shell; a missing tool exits 2 with a
  callgrind-tooling-unavailable diagnostic before any build or run. Values are workstation
  development-loop measurements, recorded and never asserted.
EOF
}

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

in_list() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

validate_name() {
  local label="$1" value="$2"
  shift 2
  local candidate
  for candidate in "$@"; do
    if [ "$value" = "$candidate" ]; then return 0; fi
  done
  fail "unknown $label entry: $value"
}

validate_positive_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a positive integer, got: $value"
  [ "$((10#$value))" -ge 1 ] || fail "$flag must be at least 1, got: $value"
}

validate_natural() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a nonnegative integer, got: $value"
}

validate_seconds() {
  local flag="$1" value="$2" positive="$3"
  [[ $value =~ ^[0-9]+([.][0-9]{1,3})?$ ]] || fail "$flag expects seconds, got: $value"
  if [ "$positive" = yes ]; then
    awk -v v="$value" 'BEGIN { exit !(v + 0 > 0) }' ||
      fail "$flag must be positive, got: $value"
  fi
}

validate_cpu_list() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]] ||
    fail "$flag expects a CPU list such as 0-3 or 0,2, got: $value"
}

three_decimal() {
  awk -v v="$1" 'BEGIN { printf "%.3f", v + 0 }'
}

clean_meta() {
  local value="$1"
  value="${value//$'\n'/ }"
  value="${value//$'\r'/ }"
  value="$(printf '%s' "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  if [ -z "$value" ]; then value="unknown"; fi
  printf '%s' "$value"
}

loadavg_one() {
  local value
  value="$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

proc_tree_ticks() {
  local root="$1"
  # shellcheck disable=SC2002
  cat /proc/[0-9]*/stat 2>/dev/null | awk -v root="$root" '
    {
      line = $0
      pid = $1
      sub(/^.*\) /, "", line)
      n = split(line, f, " ")
      if (n < 13) next
      ppid[pid] = f[2] + 0
      ticks[pid] = (f[12] + f[13]) + 0
      seen[pid] = 1
    }
    END {
      total = 0
      roots = root + 0
      for (p in seen) {
        cur = p + 0
        hops = 0
        while (cur > 0 && hops < 64) {
          if (cur == roots) { total += ticks[p]; break }
          if (!(cur in ppid)) break
          cur = ppid[cur]
          hops++
        }
      }
      printf "%d\n", total
    }
  '
}

wait_for_exit_ticks() {
  local pid="$1" ticks="$2" i=0
  while [ "$i" -lt "$ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.05
    i=$((i + 1))
  done
  return 1
}

cleanup() {
  set +e
  if [ "$instrumentation_on" -eq 1 ] && [ -n "$instrument_pid" ] &&
    kill -0 "$instrument_pid" 2>/dev/null; then
    "$callgrind_control_bin" -i off "$instrument_pid" >>"${control_log:-/dev/null}" 2>&1 || true
    instrumentation_on=0
  fi
  if [ "$client_fd_open" -eq 1 ]; then
    exec 4>&-
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$client_pid" ]; then
    if kill -0 "$client_pid" 2>/dev/null; then kill "$client_pid" 2>/dev/null; fi
    if [ -n "$instrument_pid" ] && kill -0 "$instrument_pid" 2>/dev/null; then
      kill "$instrument_pid" 2>/dev/null
    fi
    wait "$client_pid" 2>/dev/null
    client_pid=""
  fi
  instrument_pid=""
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null; fi
    wait "$server_pid" 2>/dev/null
    server_pid=""
  fi
  if [ -n "$driver_run_dir" ]; then
    rm -rf "$driver_run_dir"
    driver_run_dir=""
  fi
  if [ "$driver_parent_created" -eq 1 ] && [ -n "$driver_parent" ]; then
    rmdir "$driver_parent" 2>/dev/null || true
    driver_parent=""
    driver_parent_created=0
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir"
    work_dir=""
  fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

if [ "$#" -eq 0 ]; then
  usage >&2
  fail "expected subcommand profile|timing|compare"
fi
case "$1" in
-h | --help)
  usage
  exit 0
  ;;
profile | timing | compare)
  mode="$1"
  shift
  ;;
--mode)
  [ "$#" -ge 2 ] || fail "--mode expects a value"
  mode="$2"
  shift 2
  ;;
*)
  usage >&2
  fail "expected subcommand profile|timing|compare, got '$1'"
  ;;
esac

if [ "$mode" = "compare" ]; then
  if [ ! -f bench/scripts/run-client-perf.sh ]; then
    fail "compare: bench/scripts/run-client-perf.sh not found; run from the repository root"
  fi
  exec bash bench/scripts/run-client-perf.sh "$@"
fi

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    help_requested=1
    shift
    ;;
  --arm | --protocol | --workload | --handshake | --max-connections | --out | --valgrind | --callgrind-control)
    [ "$#" -ge 2 ] || fail "$1 expects a value"
    case "$1" in
    --arm) arm="$2" ;;
    --protocol) protocol="$2" ;;
    --workload) workload="$2" ;;
    --handshake) handshake="$2" ;;
    --max-connections) max_connections="$2" ;;
    --out) out_dir="$2" ;;
    --valgrind) valgrind_bin="$2" ;;
    --callgrind-control) callgrind_control_bin="$2" ;;
    esac
    shift 2
    ;;
  --arm=* | --protocol=* | --workload=* | --handshake=* | --max-connections=* | --out=* | --valgrind=* | --callgrind-control=*)
    key="${1%%=*}"
    value="${1#*=}"
    case "$key" in
    --arm) arm="$value" ;;
    --protocol) protocol="$value" ;;
    --workload) workload="$value" ;;
    --handshake) handshake="$value" ;;
    --max-connections) max_connections="$value" ;;
    --out) out_dir="$value" ;;
    --valgrind) valgrind_bin="$value" ;;
    --callgrind-control) callgrind_control_bin="$value" ;;
    esac
    shift
    ;;
  --requests | --warmup-requests | --concurrency | --m | --clients | --pending-limit | --rounds)
    [ "$#" -ge 2 ] || fail "$1 expects a value"
    case "$1" in
    --requests) requests="$2" ;;
    --warmup-requests) warmup_requests="$2" ;;
    --concurrency) concurrency="$2" ;;
    --m) m_opt="$2" ;;
    --clients) clients="$2" ;;
    --pending-limit) pending_limit="$2" ;;
    --rounds) rounds="$2" ;;
    esac
    shift 2
    ;;
  --requests=* | --warmup-requests=* | --concurrency=* | --m=* | --clients=* | --pending-limit=* | --rounds=*)
    key="${1%%=*}"
    value="${1#*=}"
    case "$key" in
    --requests) requests="$value" ;;
    --warmup-requests) warmup_requests="$value" ;;
    --concurrency) concurrency="$value" ;;
    --m) m_opt="$value" ;;
    --clients) clients="$value" ;;
    --pending-limit) pending_limit="$value" ;;
    --rounds) rounds="$value" ;;
    esac
    shift
    ;;
  --warmup-seconds | --measure-seconds | --server-cpus | --client-cpus)
    [ "$#" -ge 2 ] || fail "$1 expects a value"
    case "$1" in
    --warmup-seconds) warmup_seconds="$2" ;;
    --measure-seconds) measure_seconds="$2" ;;
    --server-cpus) server_cpus="$2" ;;
    --client-cpus) client_cpus="$2" ;;
    esac
    shift 2
    ;;
  --warmup-seconds=* | --measure-seconds=* | --server-cpus=* | --client-cpus=*)
    key="${1%%=*}"
    value="${1#*=}"
    case "$key" in
    --warmup-seconds) warmup_seconds="$value" ;;
    --measure-seconds) measure_seconds="$value" ;;
    --server-cpus) server_cpus="$value" ;;
    --client-cpus) client_cpus="$value" ;;
    esac
    shift
    ;;
  --no-build)
    no_build=1
    shift
    ;;
  --native)
    native_mode=1
    shift
    ;;
  --metered)
    metered=1
    shift
    ;;
  *)
    usage >&2
    fail "unknown argument $1"
    ;;
  esac
done

if [ "$help_requested" -eq 1 ]; then
  usage
  exit 0
fi
if [ "$native_mode" -eq 1 ]; then execution_mode="native"; else execution_mode="interpreted"; fi

[ -f bench/lakefile.lean ] && [ -f packages/transport-leanin/lakefile.lean ] &&
  [ -f packages/transport-std/lakefile.lean ] &&
  [ -f bench/scripts/client-investigation-leanin-driver.lean ] &&
  [ -f bench/scripts/client-investigation-std-driver.lean ] &&
  [ -f bench/scripts/client-callgrind-summarize.py ] ||
  fail "run from the repository root (lakefiles or investigation driver templates not found)"

validate_name "arm" "$arm" "${declared_arms[@]}"
case "$protocol" in h1 | h2) ;; *) fail "--protocol expects h1 or h2, got '$protocol'" ;; esac
case "$workload" in
backpressure)
  fail "--workload backpressure is not supported by the client investigation harness; use the focused client-performance harness"
  ;;
esac
validate_name "workload" "$workload" "${declared_workloads[@]}"

if [ "$arm" = "std-standalone" ]; then
  [ "$protocol" = "h1" ] || fail "std-standalone plans HTTP/1.1 only; --protocol expects h1, got '$protocol'"
  case "$workload" in
  bodyless | small | upload | handshake) ;;
  *) fail "--workload $workload is not applicable to std-standalone (no streaming or source-body route)" ;;
  esac
fi
if [ "$protocol" = "h1" ] && { [ "$workload" = "duplex" ] || [ "$workload" = "subscription" ]; }; then
  fail "--workload $workload requires --protocol h2"
fi
if [ "$workload" = "duplex" ]; then
  case "$arm" in
  lean-client-n4 | lean-client-n8)
    fail "--workload duplex on arm $arm is excluded by the known HTTP/2 duplex receive-cancellation race (#211); use lean-standalone, lean-client-n1, lean-client-n2 or lean-originpool"
    ;;
  esac
fi
if [ "$workload" = "handshake" ]; then
  if [ -z "$handshake" ]; then handshake="cold"; fi
  case "$handshake" in cold | reuse) ;; *) fail "--workload handshake requires --handshake cold|reuse, got '$handshake'" ;; esac
else
  if [ -z "$handshake" ]; then handshake="none"; fi
  case "$handshake" in
  none) ;;
  *) fail "--handshake $handshake applies only to --workload handshake" ;;
  esac
fi

validate_positive_int "--concurrency" "$concurrency"
concurrency=$((10#$concurrency))
validate_natural "--warmup-requests" "$warmup_requests"
warmup_requests=$((10#$warmup_requests))
validate_positive_int "--rounds" "$rounds"
rounds=$((10#$rounds))
if [ "$mode" = "profile" ]; then
  validate_positive_int "--requests" "$requests"
  requests=$((10#$requests))
  if [ "$metered" -eq 1 ]; then fail "--metered applies only to timing mode"; fi
else
  validate_natural "--requests" "$requests"
  requests=$((10#$requests))
  validate_seconds "--warmup-seconds" "$warmup_seconds" no
  validate_seconds "--measure-seconds" "$measure_seconds" yes
  if [ "$metered" -eq 1 ] && [ "$arm" = "std-standalone" ]; then
    fail "--metered is only available for LeanIn arms"
  fi
fi

if [ -z "$out_dir" ]; then
  out_dir="bench/results/client-investigation/$mode"
fi
[ -n "$valgrind_bin" ] || fail "--valgrind expects a non-empty path or command"
[ -n "$callgrind_control_bin" ] || fail "--callgrind-control expects a non-empty path or command"

case "$arm" in
lean-client-n1) workers=1 ;;
lean-client-n2) workers=2 ;;
lean-client-n4) workers=4 ;;
lean-client-n8) workers=8 ;;
*) workers=1 ;;
esac
declared_workers="$workers"

if [ "$arm" = "std-standalone" ]; then
  case "$max_connections" in
  default | 1) max_conn_label="1" ;;
  *) fail "std-standalone is fixed at --max-connections 1, got '$max_connections'" ;;
  esac
  effective_max_conn=1
else
  if [ "$max_connections" = "default" ]; then
    max_conn_label="default"
    effective_max_conn=1
  else
    validate_positive_int "--max-connections" "$max_connections"
    effective_max_conn=$((10#$max_connections))
    max_conn_label="$effective_max_conn"
  fi
fi

validate_natural "--m" "$m_opt"
m_opt=$((10#$m_opt))
validate_natural "--clients" "$clients"
clients=$((10#$clients))
if [ "$protocol" = "h1" ] || [ "$arm" = "std-standalone" ]; then
  if [ "$m_opt" -ne 0 ] && [ "$m_opt" -ne 1 ]; then
    fail "--m for h1/std-standalone must be 1, got $m_opt"
  fi
  m_val=1
else
  if [ "$m_opt" -eq 0 ]; then m_val=8; else m_val="$m_opt"; fi
fi

if [ "$arm" = "lean-originpool" ]; then
  if [ "$clients" -eq 0 ] || [ "$clients" -eq 2 ]; then clients=2
  else fail "--clients for lean-originpool must be 2, got $clients"
  fi
else
  if [ "$clients" -eq 0 ] || [ "$clients" -eq 1 ]; then clients=1
  else fail "--clients for arm $arm must be 1, got $clients"
  fi
fi

if [ "$pending_limit" -eq 0 ]; then
  pending_limit="$concurrency"
  if [ "$pending_limit" -lt 64 ]; then pending_limit=64; fi
else
  validate_positive_int "--pending-limit" "$pending_limit"
  pending_limit=$((10#$pending_limit))
fi
[ "$pending_limit" -ge "$concurrency" ] ||
  fail "--pending-limit $pending_limit is below offered concurrency $concurrency"

if [ "$protocol" = "h1" ] || [ "$arm" = "std-standalone" ]; then
  case "$arm" in
  lean-standalone | lean-originpool | std-standalone) connections="$effective_max_conn" ;;
  *) connections=$((workers * effective_max_conn)) ;;
  esac
else
  case "$arm" in
  lean-standalone | lean-originpool) connections=1 ;;
  *) connections="$workers" ;;
  esac
fi
if [ "$arm" = "std-standalone" ]; then connections=1; fi

if [ -n "$server_cpus" ]; then validate_cpu_list "--server-cpus" "$server_cpus"; fi
if [ -n "$client_cpus" ]; then validate_cpu_list "--client-cpus" "$client_cpus"; fi
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pin_val="none"
else
  pin_val="server=${server_cpus:-none};client=${client_cpus:-none}"
fi

gate_fail() {
  local label="$1" tool="$2"
  printf 'FAIL callgrind-tooling-unavailable: %s not found (%s); client callgrind profiling needs host-gated tools not supplied by the flake dev shell (valgrind, callgrind_control, util-linux taskset) plus python3\n' \
    "$label" "$tool" >&2
  exit 2
}

resolve_gate_tool() {
  local label="$1" tool="$2"
  if [[ $tool == */* ]]; then
    [ -x "$tool" ] || gate_fail "$label" "$tool"
  else
    command -v "$tool" >/dev/null 2>&1 || gate_fail "$label" "$tool"
  fi
}

if [ "$mode" = "profile" ]; then
  resolve_gate_tool valgrind "$valgrind_bin"
  resolve_gate_tool callgrind_control "$callgrind_control_bin"
  resolve_gate_tool taskset taskset
  resolve_gate_tool python3 python3
  if [[ $valgrind_bin == */* ]]; then
    valgrind_bin="$(cd "$(dirname "$valgrind_bin")" && pwd)/$(basename "$valgrind_bin")"
  fi
  if [[ $callgrind_control_bin == */* ]]; then
    callgrind_control_bin="$(cd "$(dirname "$callgrind_control_bin")" && pwd)/$(basename "$callgrind_control_bin")"
  fi
fi

for tool in lake lean git timeout mkfifo sed awk getconf nproc hostname date uname sha256sum find sort python3; do
  if [ "$tool" = "python3" ] && [ "$mode" != "profile" ]; then continue; fi
  if [ "$tool" = "python3" ] && [ "$mode" = "profile" ]; then continue; fi
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done
if [ "$mode" = "timing" ] && { [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; }; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

if [ "$no_build" -eq 0 ]; then
  command -v cargo >/dev/null 2>&1 || fail "cargo not found (required to build anchor-hyper unless --no-build)"
  command -v rustc >/dev/null 2>&1 || fail "rustc not found (required to build anchor-hyper unless --no-build)"
  cargo build --release --offline --manifest-path bench/anchor-hyper/Cargo.toml >&2 ||
    fail "failed to build bench/anchor-hyper release binary (offline)"
  (cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
    fail "failed to build TransportLeanin"
  (cd packages/transport-std && lake build TransportStd) >&2 ||
    fail "failed to build TransportStd"
fi
[ -x "$anchor_bin" ] || fail "anchor-hyper binary missing at $anchor_bin"

# Copy the driver template into a unique per-run directory under the needed package's build
# tree so concurrent invocations never share or remove each other's driver files. Only this
# invocation's run directory (and the parent if this invocation created it and it is empty) is
# removed by cleanup.
driver_pkg_dir="packages/transport-leanin"
driver_template="bench/scripts/client-investigation-leanin-driver.lean"
if [ "$arm" = "std-standalone" ]; then
  driver_pkg_dir="packages/transport-std"
  driver_template="bench/scripts/client-investigation-std-driver.lean"
fi
driver_parent="$driver_pkg_dir/.lake/build/client-investigation"
if [ ! -d "$driver_parent" ]; then
  mkdir -p "$driver_parent" || fail "failed to create driver build directory $driver_parent"
  driver_parent_created=1
fi
driver_run_dir="$(mktemp -d "$driver_parent/run.XXXXXX")" ||
  fail "failed to create a per-run driver directory under $driver_parent"
cp "$driver_template" "$driver_run_dir/Driver.lean" ||
  fail "failed to copy $driver_template into $driver_run_dir"
driver_rel_path=".lake/build/client-investigation/$(basename "$driver_run_dir")/Driver.lean"

mkdir -p "$out_dir" || fail "failed to create --out directory: $out_dir"
out_dir_abs="$(cd "$out_dir" && pwd)"
work_dir="$(mktemp -d)" || fail "failed to create temporary directory"
rows_tmp="$work_dir/rows.out"
: >"$rows_tmp" || fail "failed to create temporary row buffer"
native_build_root="bench/results/client-investigation/native-build"
native_dir=""
native_bin=""
native_pkg=""
native_provenance=""
if [ "$arm" = "std-standalone" ]; then native_pkg="std"; else native_pkg="leanin"; fi
clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"
run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"

leanin_dynlibs=(
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
)

row_keys=(client mode execution protocol workload arm runtime workers declared_workers connections
  max_connections m concurrency pending_limit handshake warmup_s measure_s requests wall_s
  completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns
  source_open_calls source_next_calls source_open_ns source_next_ns)

leanin_tail_keys=(total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)

meter_keys=(client mode protocol workload arm workers ready parked carriers fired busy_ns busy_s poll_count)

validate_cinv_row() {
  local row="$1" exp_client="$2" exp_mode="$3" exp_arm="$4" exp_proto="$5" exp_workload="$6"
  local exp_handshake="$7" exp_workers="$8" exp_declared="$9" exp_connections="${10}"
  local exp_maxconn="${11}" exp_m="${12}" exp_concurrency="${13}" exp_pending="${14}"
  local exp_requests="${15}" exp_warmup_s="${16}" exp_measure_s="${17}" exp_execution="${18}"
  local -a tokens
  read -r -a tokens <<<"$row"
  local joined="${tokens[*]}"
  if [[ $row != cinv-client\ * ]]; then
    printf 'row invalid: does not start with cinv-client: %s\n' "$row" >&2
    return 1
  fi
  if [ "$row" != "$joined" ]; then
    printf 'row invalid: leading, trailing or repeated whitespace\n' >&2
    return 1
  fi
  local -a keys=("${row_keys[@]}")
  if [ "$exp_client" = "leanin" ]; then
    keys+=("${leanin_tail_keys[@]}")
  fi
  local expected_tokens=$((1 + ${#keys[@]}))
  if [ "${#tokens[@]}" -ne "$expected_tokens" ]; then
    printf 'row invalid: expected %s tokens, got %s\n' "$expected_tokens" "${#tokens[@]}" >&2
    return 1
  fi
  declare -A vals=()
  local idx key token
  for ((idx = 0; idx < ${#keys[@]}; idx++)); do
    key="${keys[$idx]}"
    token="${tokens[$((idx + 1))]}"
    if [[ $token != "$key="* ]]; then
      printf 'row invalid: position %s expected %s=<value>, got %s\n' "$((idx + 2))" "$key" "$token" >&2
      return 1
    fi
    if [ -z "${token#*=}" ]; then
      printf 'row invalid: empty value for %s\n' "$key" >&2
      return 1
    fi
    vals[$key]="${token#*=}"
  done
  local field
  if [ "${vals[client]}" != "$exp_client" ]; then
    printf 'row invalid: client=%s expected %s\n' "${vals[client]}" "$exp_client" >&2; return 1
  fi
  if [ "${vals[mode]}" != "$exp_mode" ]; then
    printf 'row invalid: mode=%s expected %s\n' "${vals[mode]}" "$exp_mode" >&2; return 1
  fi
  if [ "${vals[execution]}" != "$exp_execution" ]; then
    printf 'row invalid: execution=%s expected %s\n' "${vals[execution]}" "$exp_execution" >&2; return 1
  fi
  if [ "${vals[arm]}" != "$exp_arm" ]; then
    printf 'row invalid: arm=%s expected %s\n' "${vals[arm]}" "$exp_arm" >&2; return 1
  fi
  if [ "${vals[protocol]}" != "$exp_proto" ]; then
    printf 'row invalid: protocol=%s expected %s\n' "${vals[protocol]}" "$exp_proto" >&2; return 1
  fi
  if [ "${vals[workload]}" != "$exp_workload" ]; then
    printf 'row invalid: workload=%s expected %s\n' "${vals[workload]}" "$exp_workload" >&2; return 1
  fi
  if [ "${vals[handshake]}" != "$exp_handshake" ]; then
    printf 'row invalid: handshake=%s expected %s\n' "${vals[handshake]}" "$exp_handshake" >&2; return 1
  fi
  local exp_runtime="leanin"
  if [ "$exp_client" = "std" ]; then exp_runtime="std"; fi
  if [ "${vals[runtime]}" != "$exp_runtime" ]; then
    printf 'row invalid: runtime=%s expected %s\n' "${vals[runtime]}" "$exp_runtime" >&2; return 1
  fi
  if [ "${vals[workers]}" != "$exp_workers" ] || [ "${vals[declared_workers]}" != "$exp_declared" ]; then
    printf 'row invalid: workers/declared_workers mismatch (%s/%s vs %s/%s)\n' \
      "${vals[workers]}" "${vals[declared_workers]}" "$exp_workers" "$exp_declared" >&2; return 1
  fi
  if [ "${vals[connections]}" != "$exp_connections" ]; then
    printf 'row invalid: connections=%s expected %s\n' "${vals[connections]}" "$exp_connections" >&2; return 1
  fi
  if [ "${vals[max_connections]}" != "$exp_maxconn" ]; then
    printf 'row invalid: max_connections=%s expected %s\n' "${vals[max_connections]}" "$exp_maxconn" >&2; return 1
  fi
  if [ "${vals[m]}" != "$exp_m" ] || [ "${vals[concurrency]}" != "$exp_concurrency" ]; then
    printf 'row invalid: m/concurrency mismatch (%s/%s vs %s/%s)\n' \
      "${vals[m]}" "${vals[concurrency]}" "$exp_m" "$exp_concurrency" >&2; return 1
  fi
  if [ "${vals[pending_limit]}" != "$exp_pending" ]; then
    printf 'row invalid: pending_limit=%s expected %s\n' "${vals[pending_limit]}" "$exp_pending" >&2; return 1
  fi
  for field in workers declared_workers connections m concurrency pending_limit requests \
    completed failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns \
    h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls \
    source_open_ns source_next_ns; do
    if ! [[ ${vals[$field]} =~ ^[0-9]+$ ]]; then
      printf 'row invalid: %s is not an unsigned integer: %s\n' "$field" "${vals[$field]}" >&2
      return 1
    fi
  done
  for field in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s; do
    if ! [[ ${vals[$field]} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
      printf 'row invalid: %s is not a three-decimal number: %s\n' "$field" "${vals[$field]}" >&2
      return 1
    fi
  done
  if [ "$exp_client" = "leanin" ]; then
    if ! [[ ${vals[total_wall_s]} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
      printf 'row invalid: total_wall_s is not a three-decimal number: %s\n' \
        "${vals[total_wall_s]}" >&2
      return 1
    fi
    if ! [[ ${vals[max_ns]} =~ ^[0-9]+$ ]]; then
      printf 'row invalid: max_ns is not an unsigned integer: %s\n' "${vals[max_ns]}" >&2
      return 1
    fi
    for field in sampler_buckets task_count; do
      if ! [[ ${vals[$field]} =~ ^[1-9][0-9]*$ ]]; then
        printf 'row invalid: %s is not a positive integer: %s\n' "$field" "${vals[$field]}" >&2
        return 1
      fi
    done
    if [ "${vals[sampler_kind]}" != "bounded-log-histogram" ]; then
      printf 'row invalid: sampler_kind=%s expected bounded-log-histogram\n' \
        "${vals[sampler_kind]}" >&2
      return 1
    fi
    if ! [[ ${vals[lane_loops]} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]]; then
      printf 'row invalid: lane_loops is malformed: %s\n' "${vals[lane_loops]}" >&2
      return 1
    fi
  fi
  if [ "${vals[completed]}" -le 0 ]; then
    printf 'row invalid: completed must be > 0: %s\n' "${vals[completed]}" >&2
    return 1
  fi
  if [ "${vals[failed]}" -ne 0 ]; then
    printf 'row invalid: failed must be 0: %s\n' "${vals[failed]}" >&2
    return 1
  fi
  if [ "${vals[p50_ns]}" -gt "${vals[p99_ns]}" ]; then
    printf 'row invalid: p50_ns > p99_ns: %s > %s\n' "${vals[p50_ns]}" "${vals[p99_ns]}" >&2
    return 1
  fi
  local attempted=$((vals[completed] + vals[failed] + vals[busy]))
  if [ "${vals[requests]}" -ne "$attempted" ]; then
    printf 'row invalid: requests %s != completed+failed+busy %s\n' "${vals[requests]}" "$attempted" >&2
    return 1
  fi
  if [ "$exp_requests" != "-" ] && [ "${vals[requests]}" -ne "$exp_requests" ]; then
    printf 'row invalid: requests=%s expected %s\n' "${vals[requests]}" "$exp_requests" >&2
    return 1
  fi
  if [ "$exp_warmup_s" != "-" ] && [ "${vals[warmup_s]}" != "$exp_warmup_s" ]; then
    printf 'row invalid: warmup_s=%s expected %s\n' "${vals[warmup_s]}" "$exp_warmup_s" >&2
    return 1
  fi
  if [ "$exp_measure_s" != "-" ] && [ "${vals[measure_s]}" != "$exp_measure_s" ]; then
    printf 'row invalid: measure_s=%s expected %s\n' "${vals[measure_s]}" "$exp_measure_s" >&2
    return 1
  fi
  return 0
}

validate_meter_row() {
  local row="$1" exp_mode="$2" exp_arm="$3" exp_proto="$4" exp_workload="$5" exp_workers="$6"
  local -a tokens
  read -r -a tokens <<<"$row"
  if [[ $row != cinv-meter\ * ]]; then
    printf 'meter row invalid: does not start with cinv-meter\n' >&2; return 1
  fi
  local joined="${tokens[*]}"
  if [ "$row" != "$joined" ]; then
    printf 'meter row invalid: whitespace\n' >&2; return 1
  fi
  local expected=$((1 + ${#meter_keys[@]}))
  if [ "${#tokens[@]}" -ne "$expected" ]; then
    printf 'meter row invalid: expected %s tokens, got %s\n' "$expected" "${#tokens[@]}" >&2
    return 1
  fi
  declare -A vals=()
  local idx key token
  for ((idx = 0; idx < ${#meter_keys[@]}; idx++)); do
    key="${meter_keys[$idx]}"
    token="${tokens[$((idx + 1))]}"
    if [[ $token != "$key="* ]] || [ -z "${token#*=}" ]; then
      printf 'meter row invalid: malformed %s token\n' "$key" >&2; return 1
    fi
    vals[$key]="${token#*=}"
  done
  if [ "${vals[client]}" != "leanin" ] || [ "${vals[mode]}" != "$exp_mode" ] ||
    [ "${vals[arm]}" != "$exp_arm" ] || [ "${vals[protocol]}" != "$exp_proto" ] ||
    [ "${vals[workload]}" != "$exp_workload" ] || [ "${vals[workers]}" != "$exp_workers" ]; then
    printf 'meter row invalid: identity fields do not match the run\n' >&2; return 1
  fi
  local field
  for field in ready parked carriers fired busy_ns poll_count; do
    if ! [[ ${vals[$field]} =~ ^[0-9]+$ ]]; then
      printf 'meter row invalid: %s is not an unsigned integer\n' "$field" >&2; return 1
    fi
  done
  if ! [[ ${vals[busy_s]} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
    printf 'meter row invalid: busy_s is not a three-decimal number\n' >&2; return 1
  fi
  return 0
}

emit_event() {
  local seq="$1" name="$2" ts line
  ts="$(python3 -c 'import time; print(time.monotonic_ns())')" ||
    fail "python3 could not read the monotonic clock for cinv-event seq=$seq"
  [[ $ts =~ ^[1-9][0-9]*$ ]] || fail "monotonic clock returned invalid timestamp '$ts' for seq=$seq"
  line="cinv-event seq=$seq name=$name ts_ns=$ts"
  if [ -n "$events_file" ]; then
    printf '%s\n' "$line" >>"$events_file" || fail "could not append to $events_file"
  fi
  printf '%s\n' "$line"
}

resolve_instrument_child() {
  local parent="$1" pid="" i=0
  while [ "$i" -lt 100 ]; do
    pid="$(cat /proc/[0-9]*/stat 2>/dev/null | awk -v p="$parent" '{
      line = $0; cpid = $1;
      sub(/^.*\) /, "", line);
      n = split(line, f, " ");
      if (n >= 2 && f[2] + 0 == p + 0) { print cpid; exit }
    }')"
    if [ -n "$pid" ]; then
      printf '%s' "$pid"
      return 0
    fi
    if ! kill -0 "$parent" 2>/dev/null; then return 1; fi
    sleep 0.05
    i=$((i + 1))
  done
  return 1
}

start_peer() {
  local proto="$1" wl="$2" mval="$3" out="$4" err="$5"
  local fifo="$work_dir/server.fifo" i="" p=""
  # `handshake` is a client-only workload: the client sends bodyless GETs and opens a fresh
  # connection per operation for cold, or reuses one for reuse. The peer serves bodyless.
  local server_wl="$wl"
  if [ "$server_wl" = "handshake" ]; then server_wl="bodyless"; fi
  rm -f "$fifo"
  mkfifo "$fifo" || fail "mkfifo failed for peer"
  local -a cmd=()
  if [ -n "$server_cpus" ]; then cmd+=(taskset -c "$server_cpus"); fi
  cmd+=("$anchor_bin" --role server --proto "$proto" --workload "$server_wl")
  if [ "$proto" = "h2" ]; then cmd+=(--max-streams "$mval"); fi
  "${cmd[@]}" <"$fifo" >"$out" 2>"$err" &
  server_pid=$!
  exec 3>"$fifo"
  server_fd_open=1
  for i in $(seq 1 2400); do
    p="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$out" 2>/dev/null | head -n1)"
    if [ -n "$p" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$p" ]; then
    printf 'peer stderr: %s\n' "$(tail -n 5 "$err" 2>/dev/null | tr '\n' ' ')" >&2
    exec 3>&-
    server_fd_open=0
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null; fi
    wait "$server_pid" 2>/dev/null
    server_pid=""
    fail "peer did not announce PORT within 120s"
  fi
  peer_port="$p"
}

stop_peer() {
  local rc=0
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    if wait_for_exit_ticks "$server_pid" 600; then
      wait "$server_pid"
      rc=$?
    else
      kill "$server_pid" 2>/dev/null
      wait "$server_pid" 2>/dev/null
      rc=124
    fi
    server_pid=""
  fi
  return "$rc"
}

build_meta() {
  local load_before="$1" load_after="$2" req_val="$3" warmreq_val="$4"
  local ws_val="$5" ms_val="$6"
  local lscpu_txt="$work_dir/lscpu.txt"
  lscpu >"$lscpu_txt" 2>/dev/null || true
  lscpu_field() {
    sed -n "s/^[[:space:]]*$1:[[:space:]]*//p" "$lscpu_txt" | head -n 1
  }
  local host_val kernel_val arch_val nproc_val nproc_all_val cpu_model_val governor_raw
  local cpu_governor_val lscpu_arch_val lscpu_online_val lscpu_threads_val lscpu_cores_val
  local lscpu_sockets_val lscpu_numa_val online_raw allowed_raw cpu_online_val cpus_allowed_val
  local omp_threads_val lean_threads_val node_version_val cargo_version_val rustc_version_val
  local valgrind_version_val lean_version_val lean_commit_val git_head_val leanin_pin_val
  local server_cpus_val client_cpus_val caveat_val
  host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
  kernel_val="$(clean_meta "$(uname -r)")"
  arch_val="$(clean_meta "$(uname -m)")"
  nproc_val="$(nproc 2>/dev/null)"
  [[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
  nproc_all_val="$(nproc --all 2>/dev/null)"
  [[ $nproc_all_val =~ ^[1-9][0-9]*$ ]] || fail "nproc --all is not a positive integer: '$nproc_all_val'"
  cpu_model_val="$(clean_meta "$(lscpu_field 'Model name')")"
  governor_raw="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
  cpu_governor_val="$(clean_meta "$governor_raw")"
  lscpu_arch_val="$(clean_meta "$(lscpu_field 'Architecture')")"
  lscpu_online_val="$(clean_meta "$(lscpu_field 'On-line CPU(s) list')")"
  lscpu_threads_val="$(clean_meta "$(lscpu_field 'Thread(s) per core')")"
  lscpu_cores_val="$(clean_meta "$(lscpu_field 'Core(s) per socket')")"
  lscpu_sockets_val="$(clean_meta "$(lscpu_field 'Socket(s)')")"
  lscpu_numa_val="$(clean_meta "$(lscpu_field 'NUMA node(s)')")"
  online_raw="$(cat /sys/devices/system/cpu/online 2>/dev/null || true)"
  if [ -z "$online_raw" ]; then online_raw="$lscpu_online_val"; fi
  cpu_online_val="$(clean_meta "$online_raw")"
  allowed_raw="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null | head -n 1)"
  cpus_allowed_val="$(clean_meta "$allowed_raw")"
  if [ -n "${OMP_NUM_THREADS:-}" ]; then omp_threads_val="$(clean_meta "$OMP_NUM_THREADS")"; else omp_threads_val="unset"; fi
  if [ -n "${LEAN_NUM_THREADS:-}" ]; then lean_threads_val="$(clean_meta "$LEAN_NUM_THREADS")"; else lean_threads_val="unset"; fi
  if command -v node >/dev/null 2>&1; then node_version_val="$(clean_meta "$(node --version 2>/dev/null | head -n 1)")"; else node_version_val="unknown"; fi
  if command -v cargo >/dev/null 2>&1; then cargo_version_val="$(clean_meta "$(cargo --version 2>/dev/null | head -n 1)")"; else cargo_version_val="unknown"; fi
  if command -v rustc >/dev/null 2>&1; then rustc_version_val="$(clean_meta "$(rustc --version 2>/dev/null | head -n 1)")"; else rustc_version_val="unknown"; fi
  if command -v "$valgrind_bin" >/dev/null 2>&1 || [ -x "$valgrind_bin" ]; then
    valgrind_version_val="$(clean_meta "$("$valgrind_bin" --version 2>&1 | head -n 1)")"
  else
    valgrind_version_val="unknown"
  fi
  lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
  lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
  if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi
  git_head_val="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
  [[ $git_head_val =~ ^[0-9a-f]{40}$ ]] || fail "git HEAD is not 40 lowercase hex digits: '$git_head_val'"
  leanin_pin_val="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
    packages/transport-leanin/lakefile.lean | head -n 1)"
  if [ -z "$leanin_pin_val" ]; then
    leanin_pin_val="$(awk '
      /"name": "leanin"/ { in_leanin = 1 }
      in_leanin && /"inputRev":/ {
        if (match($0, /"inputRev": "[^"]*"/)) {
          value = substr($0, RSTART, RLENGTH)
          sub(/^"inputRev": "/, "", value)
          sub(/"$/, "", value)
          print value
          exit
        }
      }
    ' packages/transport-leanin/lake-manifest.json 2>/dev/null)"
  fi
  leanin_pin_val="$(clean_meta "$leanin_pin_val")"
  server_cpus_val="${server_cpus:-none}"
  client_cpus_val="${client_cpus:-none}"
  caveat_val="same-host loopback client and peer; callgrind profile Ir is for instruction attribution only and not wall-clock timing; #211 duplex race excluded from n4/n8; workstation development-loop measurements, not canonical reference-instance figures"
  declare -A meta_vals=()
  meta_vals[timestamp]="$run_timestamp"
  meta_vals[host]="$host_val"
  meta_vals[kernel]="$kernel_val"
  meta_vals[arch]="$arch_val"
  meta_vals[nproc]="$nproc_val"
  meta_vals[nproc_all]="$nproc_all_val"
  meta_vals[cpu_model]="$cpu_model_val"
  meta_vals[cpu_governor]="$cpu_governor_val"
  meta_vals[lscpu_architecture]="$lscpu_arch_val"
  meta_vals[lscpu_cpu_online]="$lscpu_online_val"
  meta_vals[lscpu_threads_per_core]="$lscpu_threads_val"
  meta_vals[lscpu_cores_per_socket]="$lscpu_cores_val"
  meta_vals[lscpu_sockets]="$lscpu_sockets_val"
  meta_vals[lscpu_numa_nodes]="$lscpu_numa_val"
  meta_vals[cpu_online]="$cpu_online_val"
  meta_vals[cpus_allowed_list]="$cpus_allowed_val"
  meta_vals[OMP_NUM_THREADS]="$omp_threads_val"
  meta_vals[LEAN_NUM_THREADS]="$lean_threads_val"
  meta_vals[node_version]="$node_version_val"
  meta_vals[cargo_version]="$cargo_version_val"
  meta_vals[rustc_version]="$rustc_version_val"
  meta_vals[valgrind_version]="$valgrind_version_val"
  meta_vals[lean_version]="$lean_version_val"
  meta_vals[lean_commit]="$lean_commit_val"
  meta_vals[git_head]="$git_head_val"
  meta_vals[leanin_pin]="$leanin_pin_val"
  meta_vals[pinning]="$pin_val"
  meta_vals[server_cpus]="$server_cpus_val"
  meta_vals[client_cpus]="$client_cpus_val"
  meta_vals[load_before]="$load_before"
  meta_vals[load_after]="$load_after"
  meta_vals[mode]="$mode"
  meta_vals[execution]="$execution_mode"
  meta_vals[native_provenance]="${native_provenance:-none}"
  meta_vals[arm]="$arm"
  meta_vals[protocol]="$protocol"
  meta_vals[workload]="$workload"
  meta_vals[handshake]="$handshake"
  meta_vals[concurrency]="$concurrency"
  meta_vals[max_connections]="$max_conn_label"
  meta_vals[m]="$m_val"
  meta_vals[clients]="$clients"
  meta_vals[requests]="$req_val"
  meta_vals[warmup_requests]="$warmreq_val"
  meta_vals[warmup_seconds]="$ws_val"
  meta_vals[measure_seconds]="$ms_val"
  meta_vals[out_dir]="$out_dir_abs"
  meta_vals[caveat]="$caveat_val"
  local meta_keys=(timestamp host kernel arch nproc nproc_all cpu_model cpu_governor
    lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket
    lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS
    node_version cargo_version rustc_version valgrind_version lean_version lean_commit git_head
    leanin_pin pinning server_cpus client_cpus load_before load_after mode execution
    native_provenance arm protocol
    workload handshake concurrency max_connections m clients requests warmup_requests
    warmup_seconds measure_seconds out_dir caveat)
  meta_lines=()
  local key value
  for key in "${meta_keys[@]}"; do
    value="${meta_vals[$key]:-}"
    [ -n "$value" ] || fail "metadata value for $key is empty"
    meta_lines+=("cinv-meta $key=$value")
  done
  local metadata_file="$out_dir_abs/metadata.txt"
  {
    for line in "${meta_lines[@]}"; do printf '%s\n' "$line"; done
    printf '# raw topology\n'
    printf '# lscpu\n'
    cat "$lscpu_txt" 2>/dev/null || true
    printf '# cpu_online\n'
    cat /sys/devices/system/cpu/online 2>/dev/null || true
    printf '\n# affinity\n'
    grep -E '^(Cpus_allowed_list|Mems_allowed_list):' /proc/self/status 2>/dev/null || true
    printf '# loadavg\n'
    cat /proc/loadavg 2>/dev/null || true
    printf '# uname\n'
    uname -a
    printf '# toolchain\n'
    printf 'node_version=%s\n' "$node_version_val"
    printf 'cargo_version=%s\n' "$cargo_version_val"
    printf 'rustc_version=%s\n' "$rustc_version_val"
    printf 'valgrind_version=%s\n' "$valgrind_version_val"
    printf 'lean_version=%s\n' "$lean_version_val"
    printf 'lean_commit=%s\n' "$lean_commit_val"
    printf 'git_head=%s\n' "$git_head_val"
    printf 'leanin_pin=%s\n' "$leanin_pin_val"
    printf 'pinning=%s\n' "$pin_val"
  } >"$metadata_file" || fail "could not write $metadata_file"
}

print_meta() {
  local line
  for line in "${meta_lines[@]}"; do
    printf '%s\n' "$line"
  done
}

manifest_field() {
  local file="$1" pkg="$2" field="$3"
  awk -v want="$pkg" -v field="$field" '
    BEGIN { RS = "}" }
    $0 ~ "\"name\": \"" want "\"" {
      if (match($0, "\"" field "\": \"[^\"]*\"")) {
        value = substr($0, RSTART, RLENGTH)
        sub("^\"" field "\": \"", "", value)
        sub(/"$/, "", value)
        print value
        exit
      }
    }
  ' "$file" 2>/dev/null
}

write_if_changed() {
  local target="$1" tmp="$work_dir/native-write.XXXXXX"
  tmp="$(mktemp "$work_dir/native-write.XXXXXX")" || fail "could not create a temporary write file"
  cat >"$tmp" || fail "could not buffer $target"
  if ! cmp -s "$tmp" "$target" 2>/dev/null; then
    cp "$tmp" "$target" || fail "could not write $target"
  fi
  rm -f "$tmp"
}

git_head_rev() {
  local dir="$1"
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR \
    git -C "$dir" rev-parse HEAD 2>/dev/null || true
}

git_dirty_tracked() {
  local dir="$1" status_output
  if ! status_output="$(env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE \
    -u GIT_OBJECT_DIRECTORY -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR \
    git -C "$dir" status --porcelain --untracked-files=no 2>/dev/null)"; then
    return 2
  fi
  if [ -n "$status_output" ]; then
    return 1
  fi
  return 0
}

ensure_cached_dep() {
  local label="$1" src="$2" dst="$3" want_rev="$4" required_subpath="${5:-}"
  [ -d "$src" ] ||
    fail "missing materialized dependency $label at $src for native build (expected manifest rev $want_rev)"
  local src_head
  src_head="$(git_head_rev "$src")"
  [[ $src_head =~ ^[0-9a-f]{40}$ ]] ||
    fail "materialized dependency $label at $src has no readable git HEAD (expected manifest rev $want_rev)"
  if [ "$src_head" != "$want_rev" ]; then
    fail "materialized dependency $label at $src HEAD $src_head does not match manifest rev $want_rev"
  fi
  local src_status
  git_dirty_tracked "$src"
  src_status=$?
  if [ "$src_status" -eq 2 ]; then
    fail "could not inspect tracked-file status of materialized dependency $label at $src (expected clean at manifest rev $want_rev)"
  fi
  if [ "$src_status" -ne 0 ]; then
    fail "materialized dependency $label at $src has modified tracked files (expected clean source at manifest rev $want_rev)"
  fi
  if [ -n "$required_subpath" ] && [ ! -f "$src/$required_subpath" ]; then
    fail "materialized dependency $label at $src is missing $required_subpath (expected package files at manifest rev $want_rev)"
  fi
  if [ -d "$dst" ]; then
    local cached_head cached_status
    cached_head="$(git_head_rev "$dst")"
    if [ "$cached_head" != "$want_rev" ]; then
      rm -rf "$dst" ||
        fail "could not remove stale cached dependency $label at $dst (cached HEAD ${cached_head:-unreadable}, expected $want_rev)"
    else
      git_dirty_tracked "$dst"
      cached_status=$?
      if [ "$cached_status" -ne 0 ]; then
        rm -rf "$dst" ||
          fail "could not remove dirty cached dependency $label at $dst (expected clean tracked files at $want_rev)"
      fi
    fi
  fi
  if [ ! -d "$dst" ]; then
    mkdir -p "$(dirname "$dst")" || fail "could not create native scratch packages directory"
    cp -a "$src" "$dst" ||
      fail "could not copy materialized dependency $label from $src into native scratch package"
  fi
  local final_head final_status
  final_head="$(git_head_rev "$dst")"
  if [ "$final_head" != "$want_rev" ]; then
    fail "cached dependency $label at $dst HEAD ${final_head:-unreadable} does not match manifest rev $want_rev after refresh"
  fi
  git_dirty_tracked "$dst"
  final_status=$?
  if [ "$final_status" -eq 2 ]; then
    fail "could not inspect tracked-file status of cached dependency $label at $dst after refresh"
  fi
  if [ "$final_status" -ne 0 ]; then
    fail "cached dependency $label at $dst has modified tracked files after refresh (expected clean at manifest rev $want_rev)"
  fi
  if [ -n "$required_subpath" ] && [ ! -f "$dst/$required_subpath" ]; then
    fail "cached dependency $label at $dst is missing $required_subpath (expected package files at manifest rev $want_rev)"
  fi
}

native_provenance_fingerprint() {
  local pkg="$1"
  local pkg_dir adapter_name transport_dir pkg_manifest template
  local sc_tls_rev sc_tls_irev leanin_rev leanin_irev
  if [ "$pkg" = "leanin" ]; then
    pkg_dir="packages/transport-leanin"
    transport_dir="$pkg_dir/TransportLeanin"
    adapter_name="transport-leanin"
    template="bench/scripts/client-investigation-leanin-driver.lean"
    pkg_manifest="$pkg_dir/lake-manifest.json"
    sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
    sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
    leanin_rev="$(manifest_field "$pkg_manifest" leanin rev)"
    leanin_irev="$(manifest_field "$pkg_manifest" leanin inputRev)"
    [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] &&
      [ -n "$leanin_rev" ] && [ -n "$leanin_irev" ] ||
      fail "could not read native provenance dependency pins from $pkg_manifest"
  else
    pkg_dir="packages/transport-std"
    transport_dir="$pkg_dir/TransportStd"
    adapter_name="transport-std"
    template="bench/scripts/client-investigation-std-driver.lean"
    pkg_manifest="$pkg_dir/lake-manifest.json"
    sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
    sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
    [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] ||
      fail "could not read native provenance dependency pins from $pkg_manifest"
  fi
  [ -d "$transport_dir" ] || fail "native provenance input missing: $transport_dir"
  [ -f "$pkg_dir/lakefile.lean" ] || fail "native provenance input missing: $pkg_dir/lakefile.lean"
  [ -f "$pkg_manifest" ] || fail "native provenance input missing: $pkg_manifest"
  [ -d Http ] || fail "native provenance input missing: Http"
  [ -f lakefile.lean ] || fail "native provenance input missing: lakefile.lean"
  [ -f lake-manifest.json ] || fail "native provenance input missing: lake-manifest.json"
  [ -f lean-toolchain ] || fail "native provenance input missing: lean-toolchain"
  [ -f "$native_dir/Main.lean" ] || fail "native provenance input missing: $native_dir/Main.lean"
  [ -f "$native_dir/lakefile.lean" ] || fail "native provenance input missing: $native_dir/lakefile.lean"
  [ -f "$native_dir/lake-manifest.json" ] || fail "native provenance input missing: $native_dir/lake-manifest.json"
  cmp -s "$template" "$native_dir/Main.lean" ||
    fail "native scratch Main.lean does not match $template"
  # v3 provenance covers every configuration/source input consumed by the scratch build:
  # root Lake config (http path dependency target), generated scratch config, toolchain,
  # driver Main/template, adapter and Http .lean sources, and dependency pins.
  {
    printf 'schema=cinv-native-provenance-v3\n'
    printf 'build_recipe=cinv-native-lake-build-v1\n'
    printf 'kind=%s\n' "$pkg"
    printf 'adapter=%s\n' "$adapter_name"
    printf 'template_sha256=%s\n' "$(sha256sum "$template" | awk '{print $1}')"
    printf 'main_sha256=%s\n' "$(sha256sum "$native_dir/Main.lean" | awk '{print $1}')"
    printf 'lean_toolchain_sha256=%s\n' "$(sha256sum lean-toolchain | awk '{print $1}')"
    printf 'root_lakefile_sha256=%s\n' "$(sha256sum lakefile.lean | awk '{print $1}')"
    printf 'root_manifest_sha256=%s\n' "$(sha256sum lake-manifest.json | awk '{print $1}')"
    printf 'root_lean_toolchain_sha256=%s\n' "$(sha256sum lean-toolchain | awk '{print $1}')"
    printf 'scratch_lakefile_sha256=%s\n' "$(sha256sum "$native_dir/lakefile.lean" | awk '{print $1}')"
    printf 'scratch_manifest_sha256=%s\n' "$(sha256sum "$native_dir/lake-manifest.json" | awk '{print $1}')"
    printf 'pin:sc_tls:rev=%s\n' "$sc_tls_rev"
    printf 'pin:sc_tls:inputRev=%s\n' "$sc_tls_irev"
    if [ "$pkg" = "leanin" ]; then
      printf 'pin:leanin:rev=%s\n' "$leanin_rev"
      printf 'pin:leanin:inputRev=%s\n' "$leanin_irev"
    fi
    {
      find "$transport_dir" -type f -name '*.lean' -print
      printf '%s\n' "$pkg_dir/lakefile.lean" "$pkg_manifest"
      if [ -f Http.lean ]; then printf '%s\n' Http.lean; fi
      find Http -type f -name '*.lean' -print
    } | LC_ALL=C sort -u | while IFS= read -r path; do
      sha256sum "$path"
    done
  } | sha256sum | awk '{print $1}'
}

prepare_native_driver() {
  local pkg="$1"
  native_dir="$native_build_root/$pkg"
  native_bin="$native_dir/.lake/build/bin/cinv_driver"
  mkdir -p "$native_dir/.lake" || fail "could not create native scratch directory $native_dir"

  if ! cmp -s lean-toolchain "$native_dir/lean-toolchain" 2>/dev/null; then
    cp lean-toolchain "$native_dir/lean-toolchain" ||
      fail "could not copy lean-toolchain into native scratch package"
  fi

  local template main_src
  if [ "$pkg" = "leanin" ]; then
    template="bench/scripts/client-investigation-leanin-driver.lean"
  else
    template="bench/scripts/client-investigation-std-driver.lean"
  fi
  if ! cmp -s "$template" "$native_dir/Main.lean" 2>/dev/null; then
    cp "$template" "$native_dir/Main.lean" ||
      fail "could not copy $template into native scratch package"
  fi

  local pkg_manifest=""
  local adapter_path="" adapter_name="" adapter_pkg="" sc_tls_rev="" sc_tls_irev=""
  local leanin_rev="" leanin_irev=""
  local leanin_core_dir="" leanin_core_config="" leanin_core_required=""
  local leanin_core_rel="" leanin_core_entry=""
  if [ "$pkg" = "leanin" ]; then
    adapter_path="../../../../../packages/transport-leanin"
    adapter_name="transport-leanin"
    adapter_pkg="«transport-leanin»"
    pkg_manifest="packages/transport-leanin/lake-manifest.json"
    sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
    sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
    leanin_rev="$(manifest_field "$pkg_manifest" leanin rev)"
    leanin_irev="$(manifest_field "$pkg_manifest" leanin inputRev)"
    [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] && [ -n "$leanin_rev" ] && [ -n "$leanin_irev" ] ||
      fail "could not read leanin/sc_tls pin revisions from $pkg_manifest"
    leanin_core_dir="$(manifest_field "$pkg_manifest" '«leanin-core»' dir)"
    if [ -n "$leanin_core_dir" ]; then
      leanin_core_config="$(manifest_field "$pkg_manifest" '«leanin-core»' configFile)"
      if [ -z "$leanin_core_config" ]; then
        leanin_core_config="lakefile.lean"
      fi
      if [[ "$leanin_core_dir" == .lake/packages/leanin/* ]]; then
        leanin_core_rel="${leanin_core_dir#.lake/packages/leanin/}"
      fi
      if [ -n "$leanin_core_rel" ]; then
        leanin_core_required="$leanin_core_rel/lakefile.lean"
      else
        leanin_core_required="leanin-core/lakefile.lean"
      fi
      leanin_core_entry=",
  {\"type\": \"path\",
   \"scope\": \"\",
   \"name\": \"«leanin-core»\",
   \"manifestFile\": \"lake-manifest.json\",
   \"inherited\": true,
   \"dir\": \"$leanin_core_dir\",
   \"copy\": false,
   \"configFile\": \"$leanin_core_config\"}"
    fi
    ensure_cached_dep leanin "packages/transport-leanin/.lake/packages/leanin" \
      "$native_dir/.lake/packages/leanin" "$leanin_rev" "$leanin_core_required"
    ensure_cached_dep sc_tls "packages/transport-leanin/.lake/packages/sc_tls" \
      "$native_dir/.lake/packages/sc_tls" "$sc_tls_rev"
  else
    adapter_path="../../../../../packages/transport-std"
    adapter_name="transport-std"
    adapter_pkg="«transport-std»"
    pkg_manifest="packages/transport-std/lake-manifest.json"
    sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
    sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
    [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] ||
      fail "could not read sc_tls pin revision from $pkg_manifest"
    ensure_cached_dep sc_tls "packages/transport-std/.lake/packages/sc_tls" \
      "$native_dir/.lake/packages/sc_tls" "$sc_tls_rev"
  fi

  if [ "$pkg" = "leanin" ]; then
    write_if_changed "$native_dir/lakefile.lean" <<'EOF'
import Lake
open Lake DSL

package cinv_native_leanin where
  fixedToolchain := true

require «transport-leanin» from "../../../../../packages/transport-leanin"

lean_exe cinv_driver where
  root := `Main
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
EOF
    write_if_changed "$native_dir/lake-manifest.json" <<EOF
{"version": "1.3.0",
 "packagesDir": ".lake/packages",
 "packages":
 [{"type": "path",
   "scope": "",
   "name": "«transport-leanin»",
   "manifestFile": "lake-manifest.json",
   "inherited": false,
   "dir": "$adapter_path",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"type": "path",
   "scope": "",
   "name": "http",
   "manifestFile": "lake-manifest.json",
   "inherited": true,
   "dir": "../../../../../",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"url": "https://github.com/scidonia/sc-tls-lean.git",
   "type": "git",
   "subDir": null,
   "scope": "",
   "rev": "$sc_tls_rev",
   "name": "sc_tls",
   "manifestFile": "lake-manifest.json",
   "inputRev": "$sc_tls_irev",
   "inherited": true,
   "configFile": "lakefile.lean"},
  {"url": "https://github.com/scidonia/leanin",
   "type": "git",
   "subDir": null,
   "scope": "",
   "rev": "$leanin_rev",
   "name": "leanin",
   "manifestFile": "lake-manifest.json",
   "inputRev": "$leanin_irev",
   "inherited": true,
   "configFile": "lakefile.lean"}$leanin_core_entry],
 "name": "cinv_native_leanin",
 "lakeDir": ".lake",
 "fixedToolchain": true}
EOF
  else
    write_if_changed "$native_dir/lakefile.lean" <<'EOF'
import Lake
open Lake DSL

package cinv_native_std where
  fixedToolchain := true

require «transport-std» from "../../../../../packages/transport-std"

lean_exe cinv_driver where
  root := `Main
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
EOF
    write_if_changed "$native_dir/lake-manifest.json" <<EOF
{"version": "1.3.0",
 "packagesDir": ".lake/packages",
 "packages":
 [{"type": "path",
   "scope": "",
   "name": "«transport-std»",
   "manifestFile": "lake-manifest.json",
   "inherited": false,
   "dir": "$adapter_path",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"type": "path",
   "scope": "",
   "name": "http",
   "manifestFile": "lake-manifest.json",
   "inherited": true,
   "dir": "../../../../../",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"url": "https://github.com/scidonia/sc-tls-lean.git",
   "type": "git",
   "subDir": null,
   "scope": "",
   "rev": "$sc_tls_rev",
   "name": "sc_tls",
   "manifestFile": "lake-manifest.json",
   "inputRev": "$sc_tls_irev",
   "inherited": true,
   "configFile": "lakefile.lean"}],
 "name": "cinv_native_std",
 "lakeDir": ".lake",
 "fixedToolchain": true}
EOF
  fi

  local current_provenance provenance_file stored_provenance provenance_tmp
  current_provenance="$(native_provenance_fingerprint "$pkg")" ||
    fail "could not compute native provenance fingerprint for $pkg"
  [[ $current_provenance =~ ^[0-9a-f]{64}$ ]] ||
    fail "native provenance fingerprint is not 64 lowercase hex digits: '$current_provenance'"
  provenance_file="$native_dir/.lake/cinv-provenance"
  if [ "$no_build" -eq 0 ]; then
    (cd "$native_dir" && timeout 600s lake build cinv_driver) >&2 ||
      fail "failed to build native investigation driver for $pkg under $native_dir"
    [ -x "$native_bin" ] ||
      fail "native driver binary missing at $native_bin after build"
    provenance_tmp="$(mktemp "$native_dir/.lake/cinv-provenance.XXXXXX")" ||
      fail "could not create temporary native provenance file"
    printf '%s\n' "$current_provenance" >"$provenance_tmp" || {
      rm -f "$provenance_tmp"
      fail "could not write native provenance file for $pkg"
    }
    mv "$provenance_tmp" "$provenance_file" || {
      rm -f "$provenance_tmp"
      fail "could not persist native provenance file for $pkg"
    }
    native_provenance="$current_provenance"
  else
    stored_provenance=""
    if [ -f "$provenance_file" ]; then
      stored_provenance="$(tr -d '[:space:]' <"$provenance_file" 2>/dev/null || true)"
    fi
    if [ "$stored_provenance" != "$current_provenance" ]; then
      fail "native binary provenance does not match current template/toolchain/adapter/dependency inputs; rerun without --no-build"
    fi
    [ -x "$native_bin" ] ||
      fail "native driver binary missing at $native_bin (build without --no-build or remove $native_dir for a clean rebuild)"
    native_provenance="$current_provenance"
  fi
}

run_profile() {
  local run_load_before run_load_after
  local profile_file="$out_dir_abs/callgrind.$arm.out"
  local control_log="$out_dir_abs/callgrind.$arm.control.txt"
  local driver_out="$out_dir_abs/callgrind.$arm.client.txt"
  local driver_err="$out_dir_abs/callgrind.$arm.client.err"
  local server_out="$out_dir_abs/callgrind.$arm.server.txt"
  local server_err="$out_dir_abs/callgrind.$arm.server.err"
  local row_file="$out_dir_abs/callgrind.$arm.row"
  events_file="$out_dir_abs/callgrind.$arm.events.txt"
  : >"$events_file" || fail "could not create $events_file"
  rm -f "$profile_file" "$control_log" "$driver_out" "$driver_err" "$server_out" "$server_err" "$row_file"
  local client_fifo="$work_dir/client.fifo"

  run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"
  start_peer "$protocol" "$workload" "$m_val" "$server_out" "$server_err"

  rm -f "$client_fifo"
  mkfifo "$client_fifo" || fail "mkfifo failed for client"
  local pkg dynlib_args=()
  if [ "$arm" = "std-standalone" ]; then
    pkg="packages/transport-std"
  else
    pkg="packages/transport-leanin"
    dynlib_args=("${leanin_dynlibs[@]}")
  fi
  local -a driver_args=(
    --mode profile --execution "$execution_mode" --arm "$arm" --port "$peer_port"
    --protocol "$protocol" --workload "$workload" --workers "$workers"
    --max-connections "$max_conn_label" --m "$m_val" --concurrency "$concurrency"
    --handshake "$handshake" --clients "$clients" --pending-limit "$pending_limit"
    --requests "$requests" --warmup-requests "$warmup_requests"
  )
  local -a valgrind_cmd=()
  valgrind_cmd=("$valgrind_bin" --tool=callgrind --instr-atstart=no
    --callgrind-out-file="$profile_file")
  if [ "$native_mode" -eq 1 ]; then
    (
      if [ -n "$client_cpus" ]; then
        exec taskset -c "$client_cpus" "${valgrind_cmd[@]}" "$native_bin" \
          "${driver_args[@]}"
      else
        exec "${valgrind_cmd[@]}" "$native_bin" "${driver_args[@]}"
      fi
    ) <"$client_fifo" >"$driver_out" 2>"$driver_err" &
  else
    (
      cd "$pkg" || exit 1
      if [ -n "$client_cpus" ]; then
        exec lake env taskset -c "$client_cpus" "${valgrind_cmd[@]}" \
          lean "${dynlib_args[@]}" --run "$driver_rel_path" \
          "${driver_args[@]}"
      else
        exec lake env "${valgrind_cmd[@]}" \
          lean "${dynlib_args[@]}" --run "$driver_rel_path" \
          "${driver_args[@]}"
      fi
    ) <"$client_fifo" >"$driver_out" 2>"$driver_err" &
  fi
  client_pid=$!
  exec 4>"$client_fifo"
  client_fd_open=1

  local i ready=0
  for i in $(seq 1 1200); do
    if grep -q '^READY$' "$driver_out" 2>/dev/null; then ready=1; break; fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$ready" -ne 1 ]; then
    printf 'driver stderr:\n' >&2
    tail -n 20 "$driver_err" >&2 || true
    fail "driver did not report READY within 60s"
  fi
  emit_event 1 ready

  if [ "$native_mode" -eq 1 ]; then
    instrument_pid="$client_pid"
  else
    instrument_pid="$(resolve_instrument_child "$client_pid")" ||
      fail "could not resolve the valgrind child process for callgrind_control"
  fi
  local on_rc=0
  "$callgrind_control_bin" -i on "$instrument_pid" >>"$control_log" 2>&1 || on_rc=$?
  if [ "$on_rc" -ne 0 ]; then
    tail -n 20 "$control_log" >&2 || true
    fail "callgrind_control -i on failed for pid $instrument_pid (exit $on_rc)"
  fi
  instrumentation_on=1
  emit_event 2 instrument_on

  printf 'GO\n' >&4
  emit_event 3 go

  local done_found=0
  for i in $(seq 1 2400); do
    if grep -q '^DONE ' "$driver_out" 2>/dev/null; then done_found=1; break; fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$done_found" -ne 1 ]; then
    printf 'driver stdout:\n' >&2; tail -n 20 "$driver_out" >&2 || true
    printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
    fail "driver did not print DONE within 120s after GO"
  fi
  local done_count done_line
  done_count="$(grep -c '^DONE ' "$driver_out" 2>/dev/null || true)"
  [ "$done_count" -eq 1 ] || fail "driver printed $done_count DONE rows, expected one"
  done_line="$(grep '^DONE ' "$driver_out" | head -n 1)"
  local -a done_tokens=()
  read -r -a done_tokens <<<"$done_line"
  [ "${#done_tokens[@]}" -eq 5 ] || fail "DONE row has unexpected shape: $done_line"
  [ "${done_tokens[0]}" = "DONE" ] || fail "DONE row has unexpected shape: $done_line"
  local d_req d_comp d_fail d_busy d_field
  d_req="${done_tokens[1]#requests=}"
  d_comp="${done_tokens[2]#completed=}"
  d_fail="${done_tokens[3]#failed=}"
  d_busy="${done_tokens[4]#busy=}"
  [[ ${done_tokens[1]} =~ ^requests=[0-9]+$ ]] || fail "DONE requests field invalid: $done_line"
  [[ ${done_tokens[2]} =~ ^completed=[0-9]+$ ]] || fail "DONE completed field invalid: $done_line"
  [[ ${done_tokens[3]} =~ ^failed=[0-9]+$ ]] || fail "DONE failed field invalid: $done_line"
  [[ ${done_tokens[4]} =~ ^busy=[0-9]+$ ]] || fail "DONE busy field invalid: $done_line"
  [ "$d_req" -eq "$requests" ] || fail "DONE requests=$d_req does not bind to --requests $requests"
  [ $((d_comp + d_fail + d_busy)) -eq "$d_req" ] ||
    fail "DONE counts do not sum to requests: $done_line"
  if ! kill -0 "$client_pid" 2>/dev/null; then
    fail "client exited before instrumentation stopped (connection must wait for stdin EOF)"
  fi
  emit_event 4 done_validated

  local off_rc=0
  "$callgrind_control_bin" -i off "$instrument_pid" >>"$control_log" 2>&1 || off_rc=$?
  if [ "$off_rc" -ne 0 ]; then
    tail -n 20 "$control_log" >&2 || true
    fail "callgrind_control -i off failed for pid $instrument_pid (exit $off_rc)"
  fi
  instrumentation_on=0
  emit_event 5 instrument_off

  exec 4>&-
  client_fd_open=0
  emit_event 6 client_stdin_closed
  if ! wait_for_exit_ticks "$client_pid" 600; then
    printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
    fail "client did not exit within 30s after stdin EOF"
  fi
  local client_rc=0
  wait "$client_pid" || client_rc=$?
  client_pid=""
  instrument_pid=""
  emit_event 7 client_exit
  if [ "$client_rc" -ne 0 ]; then
    printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
    fail "client exited with status $client_rc"
  fi
  if [ "$d_fail" -ne 0 ]; then
    fail "driver reported failed=$d_fail in DONE ($done_line)"
  fi

  if [ "$(grep -c '^cinv-client ' "$driver_out" 2>/dev/null || true)" -ne 1 ]; then
    printf 'driver stdout:\n' >&2; tail -n 20 "$driver_out" >&2 || true
    fail "driver did not print exactly one cinv-client row"
  fi
  local row_line exp_profile_client="leanin"
  if [ "$arm" = "std-standalone" ]; then exp_profile_client="std"; fi
  row_line="$(grep '^cinv-client ' "$driver_out" | head -n 1)"
  validate_cinv_row "$row_line" "$exp_profile_client" "profile" "$arm" "$protocol" "$workload" \
    "$handshake" "$workers" "$declared_workers" "$connections" "$max_conn_label" "$m_val" \
    "$concurrency" "$pending_limit" "$requests" "-" "-" "$execution_mode" ||
    fail "raw cinv-client row failed validation"
  printf '%s\n' "$row_line" >"$row_file" || fail "could not write $row_file"

  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  emit_event 8 server_stdin_closed
  local peer_rc=0
  if [ -n "$server_pid" ]; then
    if wait_for_exit_ticks "$server_pid" 600; then
      wait "$server_pid" || peer_rc=$?
    else
      kill "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
      peer_rc=124
    fi
    server_pid=""
  fi
  emit_event 9 server_exit
  if [ "$peer_rc" -ne 0 ]; then
    fail "peer exited nonzero"
  fi
  run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

  [ -s "$profile_file" ] || fail "callgrind profile missing or empty at $profile_file"
  local summary_file="$work_dir/summary.txt" summary_err="$work_dir/summary.err"
  local summary_rc=0
  python3 bench/scripts/client-callgrind-summarize.py --profile "$profile_file" \
    --requests "$requests" --execution "$execution_mode" >"$summary_file" 2>"$summary_err" ||
    summary_rc=$?
  if [ "$summary_rc" -ne 0 ]; then
    tail -n 10 "$summary_err" >&2 || true
    fail "callgrind summarizer failed (exit $summary_rc)"
  fi
  [ -s "$summary_file" ] || fail "callgrind summarizer produced empty output"

  build_meta "$run_load_before" "$run_load_after" "$requests" "$warmup_requests" "0.000" "0.000"
  print_meta
  cat "$summary_file" || fail "could not read summarizer output"
}

run_timing() {
  local overall_load_before overall_load_after
  overall_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"
  local round base driver_out driver_err row_file meter_file peer_out peer_err client_fifo
  local load_before load_after server_ticks_before server_ticks_after server_cpu_s
  local row_count row_line meter_count meter_line client_rc wait_seconds wait_ticks i
  local expected_warmup3 expected_measure3
  expected_warmup3="$(three_decimal "$warmup_seconds")"
  expected_measure3="$(three_decimal "$measure_seconds")"
  local pkg dynlib_args=()
  if [ "$arm" = "std-standalone" ]; then
    pkg="packages/transport-std"
  else
    pkg="packages/transport-leanin"
    dynlib_args=("${leanin_dynlibs[@]}")
  fi
  local client_timeout
  client_timeout="$(awk -v w="$warmup_seconds" -v m="$measure_seconds" \
    'BEGIN { printf "%d", int(w + m + 60 + 0.999) }')"

  for ((round = 1; round <= rounds; round++)); do
    base="$out_dir_abs/round${round}-${arm}-${protocol}-${workload}-${handshake}"
    driver_out="$base.out"
    row_file="$base.row"
    meter_file="$base.meter"
    driver_err="$base.err"
    peer_out="$base.peer.out"
    peer_err="$base.peer.err"
    rm -f "$driver_out" "$row_file" "$meter_file" "$driver_err" "$peer_out" "$peer_err"
    client_fifo="$work_dir/client.fifo"
    rm -f "$client_fifo"
    mkfifo "$client_fifo" || fail "mkfifo failed for client"

    start_peer "$protocol" "$workload" "$m_val" "$peer_out" "$peer_err"
    load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before round $round"
    server_ticks_before="$(proc_tree_ticks "$server_pid")"
    server_ticks_before="${server_ticks_before:-0}"

    local -a driver_args=(
      --mode timing --execution "$execution_mode" --arm "$arm" --port "$peer_port"
      --protocol "$protocol" --workload "$workload" --workers "$workers"
      --max-connections "$max_conn_label" --m "$m_val" --concurrency "$concurrency"
      --handshake "$handshake" --clients "$clients" --pending-limit "$pending_limit"
      --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
    )
    if [ "$metered" -eq 1 ]; then driver_args+=(--metered); fi
    local -a driver_cmd=()
    if [ -n "$client_cpus" ]; then driver_cmd+=(taskset -c "$client_cpus"); fi
    if [ "$native_mode" -eq 1 ]; then
      timeout --kill-after=5s "${client_timeout}s" "${driver_cmd[@]}" "$native_bin" \
        "${driver_args[@]}" <"$client_fifo" >"$driver_out" 2>"$driver_err" &
    else
      (
        cd "$pkg" || exit 1
        exec timeout --kill-after=5s "${client_timeout}s" "${driver_cmd[@]}" \
          lake env lean "${dynlib_args[@]}" --run "$driver_rel_path" \
          "${driver_args[@]}"
      ) <"$client_fifo" >"$driver_out" 2>"$driver_err" &
    fi
    client_pid=$!
    exec 4>"$client_fifo"
    client_fd_open=1

    wait_seconds="$(awk -v w="$warmup_seconds" -v m="$measure_seconds" \
      'BEGIN { printf "%d", int(w + m + 60 + 0.999) }')"
    wait_ticks=$((wait_seconds * 20))
    local found=0
    for ((i = 1; i <= wait_ticks; i++)); do
      if grep -q '^cinv-client ' "$driver_out" 2>/dev/null; then found=1; break; fi
      if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
      sleep 0.05
    done
    if [ "$found" -ne 1 ]; then
      printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
      fail "timing driver did not print a cinv-client row in round $round"
    fi
    server_ticks_after="$(proc_tree_ticks "$server_pid")"
    server_ticks_after="${server_ticks_after:-0}"
    exec 4>&-
    client_fd_open=0
    if ! wait_for_exit_ticks "$client_pid" 600; then
      printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
      fail "timing driver did not exit after stdin EOF in round $round"
    fi
    client_rc=0
    wait "$client_pid" || client_rc=$?
    client_pid=""
    load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after round $round"
    if [ "$client_rc" -ne 0 ]; then
      printf 'driver stderr:\n' >&2; tail -n 20 "$driver_err" >&2 || true
      fail "timing driver exited with status $client_rc in round $round"
    fi

    row_count="$(grep -c '^cinv-client ' "$driver_out" 2>/dev/null || true)"
    [ "$row_count" -eq 1 ] || fail "round $round printed $row_count cinv-client rows, expected one"
    row_line="$(grep '^cinv-client ' "$driver_out" | head -n 1)"
    local exp_client="leanin"
    if [ "$arm" = "std-standalone" ]; then exp_client="std"; fi
    validate_cinv_row "$row_line" "$exp_client" "timing" "$arm" "$protocol" "$workload" \
      "$handshake" "$workers" "$declared_workers" "$connections" "$max_conn_label" "$m_val" \
      "$concurrency" "$pending_limit" "-" "$expected_warmup3" "$expected_measure3" \
      "$execution_mode" ||
      fail "raw cinv-client row failed validation in round $round"
    printf '%s\n' "$row_line" >"$row_file" || fail "could not write $row_file"

    meter_count="$(grep -c '^cinv-meter ' "$driver_out" 2>/dev/null || true)"
    if [ "$metered" -eq 1 ]; then
      [ "$meter_count" -eq 1 ] || fail "round $round printed $meter_count cinv-meter rows, expected one"
      meter_line="$(grep '^cinv-meter ' "$driver_out" | head -n 1)"
      validate_meter_row "$meter_line" "timing" "$arm" "$protocol" "$workload" "$workers" ||
        fail "raw cinv-meter row failed validation in round $round"
      printf '%s\n' "$meter_line" >"$meter_file" || fail "could not write $meter_file"
    else
      [ "$meter_count" -eq 0 ] || fail "round $round printed unexpected cinv-meter row"
      meter_line=""
    fi

    if [ "$server_ticks_after" -lt "$server_ticks_before" ]; then
      server_ticks_after="$server_ticks_before"
    fi
    server_cpu_s="$(awk -v t="$((server_ticks_after - server_ticks_before))" -v c="$clk_tck" \
      'BEGIN { printf "%.3f", t / c }')"

    if ! stop_peer; then fail "peer exited nonzero in round $round"; fi

    local -a toks=()
    read -r -a toks <<<"$row_line"
    local arm_value="" tok field
    local -a field_tokens=()
    for tok in "${toks[@]:1}"; do
      if [[ $tok == arm=* ]]; then
        arm_value="${tok#arm=}"
      else
        field_tokens+=("$tok")
      fi
    done
    [ -n "$arm_value" ] || fail "raw row missing arm field"
    local timing_line="cinv-timing round=$round arm=$arm_value ${field_tokens[*]} server_cpu_s=$server_cpu_s load_before=$load_before load_after=$load_after peer_port=$peer_port pinning=$pin_val"
    if [ -n "$meter_line" ]; then printf '%s\n' "$meter_line" >>"$rows_tmp" || fail "could not append meter row"; fi
    printf '%s\n' "$timing_line" >>"$rows_tmp" || fail "could not append timing row"
  done

  overall_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"
  build_meta "$overall_load_before" "$overall_load_after" "0" "0" "$warmup_seconds" "$measure_seconds"
  print_meta
  cat "$rows_tmp" || fail "could not read collected timing rows"
}

if [ "$native_mode" -eq 1 ]; then
  prepare_native_driver "$native_pkg"
fi

if [ "$mode" = "profile" ]; then
  run_profile
else
  run_timing
fi
exit 0
