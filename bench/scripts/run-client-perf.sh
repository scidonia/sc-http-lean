#!/usr/bin/env bash
# shellcheck disable=SC2329
# Focused client-performance harness — initial Lean-only driving path.
#
# Actor: a caller running this script from the repository root through the dev shell. It
# builds `TransportLeanin` and `TransportStd` once, copies the owned Lean driver templates
# into the package build directories, starts one fresh `anchor-hyper` server peer per row on
# loopback with FIFO-held stdin, and drives one Lean arm/workload invocation per row.
#
# Boundary: each peer's announced `PORT`, stdout/stderr and exit status, each driver's one
# keyed `cperf-client` row and exit status, the raw files written under `--out`, and this
# script's stdout and exit status. No client or server internals are named.
#
# Arms (Lean-only in this slice):
#   lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
#   lean-standalone lean-originpool std-standalone
#
# Workloads and construction:
#   * H1 configurable arms: bodyless with the maxConnections default/1/2/4 sweep at offered
#     concurrency 8; small, upload, streaming at concurrency 8; handshake cold/reuse at
#     concurrency == workers; backpressure at maxConnections=1 and concurrency 8.
#   * H1 std-standalone: bodyless (maxConnections=1), small, upload, handshake cold/reuse
#     and backpressure; streaming/duplex/subscription are not applicable to this surface.
#   * H2 arms: m=8; bodyless concurrency sweep 1/8/32/64; small and upload at concurrency 8;
#     streaming at 1; duplex and subscription at 2; handshake cold/reuse at concurrency ==
#     workers; backpressure at 1. The peer is started with `--max-streams 8` for H2 rows.
#     LeanIn H2 backpressure validates a 96 KiB response prefix (past the 64 KiB HTTP/2
#     window, below the production 1024-frame response cap) and cancels; its row carries the
#     two suffix keys `backpressure_prefix_bytes=98304 backpressure_cancel=true`.
#   * `pending_limit` is 64 (>= every offered concurrency) so smoke has `busy=0`.
#
# Driver templates live at `bench/scripts/client-perf-leanin-driver.lean` and
# `bench/scripts/client-perf-std-driver.lean`; they are copied into
# `packages/transport-leanin/.lake/build/client-perf/Driver.lean` and
# `packages/transport-std/.lake/build/client-perf/Driver.lean` and removed on EXIT/INT/TERM.
# Temporary FIFOs and capture files live under one temporary directory removed by the same
# trap. Raw row, client error and peer output files are kept under `--out`.
#
# Options:
#   --rounds N              rounds to run (positive integer, default 3)
#   --warmup-seconds S      same-process discard warmup seconds (default 2)
#   --measure-seconds S     measured window seconds (default 5)
#   --out DIR               raw output directory (default bench/results/client-perf)
#   --arms LIST             comma-separated arm subset (default all Lean arms)
#   --workloads LIST        comma-separated workload subset (default all)
#   --server-cpus LIST      pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the client with `taskset -c LIST`
#   -h, --help              print this usage and exit
set -u

declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone)
all_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)

rounds=3
warmup_seconds=2
measure_seconds=5
out_dir="bench/results/client-perf"
arms_arg="lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone"
workloads_arg="bodyless,small,upload,streaming,duplex,subscription,handshake,backpressure"
server_cpus=""
client_cpus=""

work_dir=""
server_pid=""
client_pid=""
server_fd_open=0
client_fd_open=0
anchor_bin="bench/anchor-hyper/target/release/anchor-hyper"
out_dir_abs=""

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-client-perf.sh [OPTIONS]

Focused client-performance harness (initial Lean-only path). Run from the repository root
through the dev shell.

Arms:
  lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone

Workloads:
  bodyless small upload streaming duplex subscription handshake backpressure

Options:
  --rounds N            rounds to run (positive integer, default 3)
  --warmup-seconds S    same-process discard warmup seconds (default 2)
  --measure-seconds S   measured window seconds (default 5)
  --out DIR             raw output directory (default bench/results/client-perf)
  --arms LIST           comma-separated arm subset (default all Lean arms)
  --workloads LIST      comma-separated workload subset (default all)
  --server-cpus LIST    pin the peer with taskset -c LIST
  --client-cpus LIST    pin the client with taskset -c LIST
  -h, --help            print this usage and exit
EOF
}

fail() {
  printf 'run-client-perf: %s\n' "$*" >&2
  exit 1
}

in_list() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

validate_name_list() {
  local label="$1" list="$2"
  shift 2
  local allowed=("$@")
  [ -n "$list" ] || fail "$label must not be empty"
  local -a parts
  IFS=',' read -r -a parts <<<"$list"
  local item ok
  for item in "${parts[@]}"; do
    [ -n "$item" ] || fail "$label contains an empty entry"
    ok=0
    for candidate in "${allowed[@]}"; do
      if [ "$item" = "$candidate" ]; then ok=1; fi
    done
    [ "$ok" -eq 1 ] || fail "unknown $label entry: $item"
  done
}

validate_seconds() {
  local flag="$1" value="$2" positive="$3"
  if ! [[ $value =~ ^[0-9]+([.][0-9]{1,3})?$ ]]; then
    fail "$flag expects seconds, got: $value"
  fi
  if [ "$positive" = yes ]; then
    if ! awk -v v="$value" 'BEGIN { exit !(v + 0 > 0) }'; then
      fail "$flag must be positive, got: $value"
    fi
  fi
}

validate_cpu_list() {
  local flag="$1" value="$2"
  if ! [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]]; then
    fail "$flag expects a CPU list such as 0-3 or 0,2, got: $value"
  fi
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds requires a value"
    [[ $2 =~ ^[1-9][0-9]*$ ]] || fail "--rounds expects a positive integer, got: $2"
    rounds="$2"
    shift 2
    ;;
  --warmup-seconds)
    [ "$#" -ge 2 ] || fail "--warmup-seconds requires a value"
    validate_seconds "--warmup-seconds" "$2" no
    warmup_seconds="$2"
    shift 2
    ;;
  --measure-seconds)
    [ "$#" -ge 2 ] || fail "--measure-seconds requires a value"
    validate_seconds "--measure-seconds" "$2" yes
    measure_seconds="$2"
    shift 2
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out requires a value"
    [ -n "$2" ] || fail "--out must not be empty"
    out_dir="$2"
    shift 2
    ;;
  --arms)
    [ "$#" -ge 2 ] || fail "--arms requires a value"
    arms_arg="$2"
    shift 2
    ;;
  --workloads)
    [ "$#" -ge 2 ] || fail "--workloads requires a value"
    workloads_arg="$2"
    shift 2
    ;;
  --server-cpus)
    [ "$#" -ge 2 ] || fail "--server-cpus requires a value"
    validate_cpu_list "--server-cpus" "$2"
    server_cpus="$2"
    shift 2
    ;;
  --client-cpus)
    [ "$#" -ge 2 ] || fail "--client-cpus requires a value"
    validate_cpu_list "--client-cpus" "$2"
    client_cpus="$2"
    shift 2
    ;;
  *)
    fail "unexpected argument: $1"
    ;;
  esac
done

validate_name_list "arm" "$arms_arg" "${declared_arms[@]}"
validate_name_list "workload" "$workloads_arg" "${all_workloads[@]}"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f bench/lakefile.lean ] && [ -f packages/transport-leanin/lakefile.lean ] &&
  [ -f packages/transport-std/lakefile.lean ] ||
  fail "run from the repository root (bench or package lakefiles not found)"
[ -f bench/scripts/client-perf-leanin-driver.lean ] ||
  fail "missing bench/scripts/client-perf-leanin-driver.lean"
[ -f bench/scripts/client-perf-std-driver.lean ] ||
  fail "missing bench/scripts/client-perf-std-driver.lean"
for tool in lake lean git timeout mkfifo sed awk cargo; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

cleanup() {
  set +e
  if [ -n "$client_pid" ]; then
    kill "$client_pid" 2>/dev/null
    wait "$client_pid" 2>/dev/null
    client_pid=""
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    server_pid=""
  fi
  if [ "$client_fd_open" -eq 1 ]; then
    exec 4>&-
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir"
  fi
  rm -rf packages/transport-leanin/.lake/build/client-perf \
    packages/transport-std/.lake/build/client-perf
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

if [ ! -x "$anchor_bin" ]; then
  cargo build --release --manifest-path bench/anchor-hyper/Cargo.toml >&2 ||
    fail "failed to build bench/anchor-hyper release binary"
fi
[ -x "$anchor_bin" ] || fail "anchor-hyper binary missing at $anchor_bin"

(cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
  fail "failed to build TransportLeanin"
(cd packages/transport-std && lake build TransportStd) >&2 ||
  fail "failed to build TransportStd"

mkdir -p packages/transport-leanin/.lake/build/client-perf \
  packages/transport-std/.lake/build/client-perf ||
  fail "failed to create driver build directories"
cp bench/scripts/client-perf-leanin-driver.lean \
  packages/transport-leanin/.lake/build/client-perf/Driver.lean ||
  fail "failed to copy Leanin driver template"
cp bench/scripts/client-perf-std-driver.lean \
  packages/transport-std/.lake/build/client-perf/Driver.lean ||
  fail "failed to copy TransportStd driver template"

mkdir -p "$out_dir" || fail "failed to create --out directory: $out_dir"
out_dir_abs="$(cd "$out_dir" && pwd)"
work_dir="$(mktemp -d)" || fail "failed to create temporary directory"

leanin_dynlibs=(
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so
)

jobs=()

add_job() {
  # arm|protocol|workload|server_workload|workers|max_connections|m|concurrency|handshake|pending_limit|clients
  jobs+=("$1|$2|$3|$4|$5|$6|$7|$8|$9|${10}|${11}")
}

is_workload_selected() {
  in_list "$1" "$workloads_arg"
}

build_jobs() {
  local arm workers clients wl
  for arm in "${declared_arms[@]}"; do
    in_list "$arm" "$arms_arg" || continue
    if [ "$arm" = "std-standalone" ]; then
      if is_workload_selected bodyless; then
        add_job "$arm" h1 bodyless bodyless 1 1 1 8 none 64 1
      fi
      if is_workload_selected small; then
        add_job "$arm" h1 small small 1 1 1 8 none 64 1
      fi
      if is_workload_selected upload; then
        add_job "$arm" h1 upload upload 1 1 1 8 none 64 1
      fi
      if is_workload_selected handshake; then
        add_job "$arm" h1 handshake bodyless 1 1 1 1 cold 64 1
        add_job "$arm" h1 handshake bodyless 1 1 1 1 reuse 64 1
      fi
      if is_workload_selected backpressure; then
        add_job "$arm" h1 backpressure backpressure 1 1 1 8 none 64 1
      fi
      continue
    fi
    case "$arm" in
    lean-client-n1) workers=1 ;;
    lean-client-n2) workers=2 ;;
    lean-client-n4) workers=4 ;;
    lean-client-n8) workers=8 ;;
    *) workers=1 ;;
    esac
    clients=1
    if [ "$arm" = "lean-originpool" ]; then clients=2; fi

    # H1 rows.
    if is_workload_selected bodyless; then
      for wl in default 1 2 4; do
        add_job "$arm" h1 bodyless bodyless "$workers" "$wl" 1 8 none 64 "$clients"
      done
    fi
    if is_workload_selected small; then
      add_job "$arm" h1 small small "$workers" default 1 8 none 64 "$clients"
    fi
    if is_workload_selected upload; then
      add_job "$arm" h1 upload upload "$workers" default 1 8 none 64 "$clients"
    fi
    if is_workload_selected streaming; then
      add_job "$arm" h1 streaming streaming "$workers" default 1 8 none 64 "$clients"
    fi
    if is_workload_selected handshake; then
      add_job "$arm" h1 handshake bodyless "$workers" default 1 "$workers" cold 64 "$clients"
      add_job "$arm" h1 handshake bodyless "$workers" default 1 "$workers" reuse 64 "$clients"
    fi
    if is_workload_selected backpressure; then
      add_job "$arm" h1 backpressure backpressure "$workers" 1 1 8 none 64 "$clients"
    fi

    # H2 rows.
    if is_workload_selected bodyless; then
      for wl in 1 8 32 64; do
        add_job "$arm" h2 bodyless bodyless "$workers" default 8 "$wl" none 64 "$clients"
      done
    fi
    if is_workload_selected small; then
      add_job "$arm" h2 small small "$workers" default 8 8 none 64 "$clients"
    fi
    if is_workload_selected upload; then
      add_job "$arm" h2 upload upload "$workers" default 8 8 none 64 "$clients"
    fi
    if is_workload_selected streaming; then
      add_job "$arm" h2 streaming streaming "$workers" default 8 1 none 64 "$clients"
    fi
    if is_workload_selected duplex; then
      add_job "$arm" h2 duplex duplex "$workers" default 8 2 none 64 "$clients"
    fi
    if is_workload_selected subscription; then
      add_job "$arm" h2 subscription subscription "$workers" default 8 2 none 64 "$clients"
    fi
    if is_workload_selected handshake; then
      add_job "$arm" h2 handshake bodyless "$workers" default 8 "$workers" cold 64 "$clients"
      add_job "$arm" h2 handshake bodyless "$workers" default 8 "$workers" reuse 64 "$clients"
    fi
    if is_workload_selected backpressure; then
      add_job "$arm" h2 backpressure backpressure "$workers" default 8 1 none 64 "$clients"
    fi
  done
}

wait_for_exit() {
  local pid="$1" ticks="$2" i=0
  while [ "$i" -lt "$ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.05
    i=$((i + 1))
  done
  return 1
}

run_job() {
  local round="$1" spec="$2"
  local arm proto workload server_wl workers maxconn m concurrency handshake pending clients
  IFS='|' read -r arm proto workload server_wl workers maxconn m concurrency handshake pending clients <<<"$spec"
  local base="$out_dir_abs/round${round}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local server_out="$base.peer.out" server_err="$base.peer.err"
  local row_file="$base.row" err_file="$base.err"
  local server_fifo="$work_dir/server.fifo" client_fifo="$work_dir/client.fifo"
  rm -f "$server_fifo" "$client_fifo"
  mkfifo "$server_fifo" "$client_fifo" || {
    printf 'run-client-perf: mkfifo failed\n' >&2
    return 1
  }

  local -a server_cmd=()
  if [ -n "$server_cpus" ]; then server_cmd+=(taskset -c "$server_cpus"); fi
  server_cmd+=("$anchor_bin" --role server --proto "$proto" --workload "$server_wl")
  if [ "$proto" = h2 ]; then server_cmd+=(--max-streams "$m"); fi
  "${server_cmd[@]}" <"$server_fifo" >"$server_out" 2>"$server_err" &
  server_pid=$!
  exec 3>"$server_fifo"
  server_fd_open=1

  local port="" i
  for i in $(seq 1 600); do
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$server_out" 2>/dev/null | head -n1)"
    if [ -n "$port" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$port" ]; then
    printf 'run-client-perf: %s: peer announced no PORT (stderr: %s)\n' \
      "$base" "$(tail -n 3 "$server_err" 2>/dev/null | tr '\n' ' ')" >&2
    exec 3>&-
    server_fd_open=0
    wait "$server_pid" 2>/dev/null
    server_pid=""
    return 1
  fi

  local -a driver_cmd=()
  if [ -n "$client_cpus" ]; then driver_cmd+=(taskset -c "$client_cpus"); fi
  local pkg dynlib_args=()
  if [ "$arm" = "std-standalone" ]; then
    pkg="packages/transport-std"
  else
    pkg="packages/transport-leanin"
    dynlib_args=("${leanin_dynlibs[@]}")
  fi
  local -a driver_args=(
    --arm "$arm" --port "$port" --protocol "$proto" --workload "$workload"
    --workers "$workers" --max-connections "$maxconn" --m "$m"
    --concurrency "$concurrency" --handshake "$handshake"
    --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
    --clients "$clients" --pending-limit "$pending"
  )
  (cd "$pkg" && timeout --kill-after=5s 60s "${driver_cmd[@]}" \
    lake env lean "${dynlib_args[@]}" --run .lake/build/client-perf/Driver.lean \
    "${driver_args[@]}") <"$client_fifo" >"$row_file" 2>"$err_file" &
  client_pid=$!
  exec 4>"$client_fifo"
  client_fd_open=1

  local waited=0
  while [ "$waited" -lt 1200 ]; do
    if grep -q '^cperf-client ' "$row_file" 2>/dev/null; then break; fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
    waited=$((waited + 1))
  done
  exec 4>&-
  client_fd_open=0

  local status=0 client_rc=0 server_rc=0
  if wait_for_exit "$client_pid" 600; then
    wait "$client_pid"
    client_rc=$?
  else
    kill "$client_pid" 2>/dev/null
    wait "$client_pid" 2>/dev/null
    client_rc=124
  fi
  client_pid=""

  exec 3>&-
  server_fd_open=0
  if wait_for_exit "$server_pid" 600; then
    wait "$server_pid"
    server_rc=$?
  else
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    server_rc=124
  fi
  server_pid=""

  local line_count row_line
  line_count="$(wc -l <"$row_file" 2>/dev/null | tr -d ' ')"
  row_line="$(head -n 1 "$row_file" 2>/dev/null)"
  if [ "$client_rc" -ne 0 ]; then
    printf 'run-client-perf: %s: client exited %s: %s\n' "$base" "$client_rc" \
      "$(tail -n 5 "$err_file" 2>/dev/null | tr '\n' ' ')" >&2
    status=1
  elif [ "$server_rc" -ne 0 ]; then
    printf 'run-client-perf: %s: peer exited %s: %s\n' "$base" "$server_rc" \
      "$(tail -n 5 "$server_err" 2>/dev/null | tr '\n' ' ')" >&2
    status=1
  elif [ "$line_count" -ne 1 ] || ! [[ $row_line == cperf-client\ * ]]; then
    printf 'run-client-perf: %s: driver emitted %s stdout line(s), expected one cperf-client row\n' \
      "$base" "$line_count" >&2
    status=1
  else
    printf '%s\n' "$row_line"
  fi
  return "$status"
}

build_jobs
if [ "${#jobs[@]}" -eq 0 ]; then
  fail "no applicable arm/workload rows resolved from the requested selection"
fi

for ((round = 1; round <= rounds; round++)); do
  if [ $((round % 2)) -eq 1 ]; then
    for spec in "${jobs[@]}"; do
      run_job "$round" "$spec" || exit 1
    done
  else
    for ((index = ${#jobs[@]} - 1; index >= 0; index--)); do
      run_job "$round" "${jobs[index]}" || exit 1
    done
  fi
done

exit 0
