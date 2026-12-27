#!/usr/bin/env bash
# shellcheck disable=SC2329
# Loopback TLS mixed HTTP/2 and HTTP/1.1 client benchmark harness for the public
# `TransportLeanin.Client` receive-window and many-stream flow-control shape.
#
# Actor: a caller running this script from the repository root through the dev shell. It builds
# `TransportLeanin` once, compiles the loopback TLS peer `bench/scripts/http2-mixed-peer.c` into
# a temporary directory outside the repository, generates a loopback CA and `localhost` leaf
# certificate pair with `openssl` in that temporary directory (no certificate is written into
# the repository), copies the driver template `bench/scripts/client-h2-mixed-driver.lean` into a
# dedicated package build directory, and for every pass starts fresh H1 (`http/1.1`) and H2 (`h2`)
# loopback peers on 127.0.0.1 ephemeral ports, runs the driver, stops and reaps both peers, and
# keeps the measured pass raw files under `--out`. Warmup passes are discarded.
#
# Boundary: each peer's announced `PORT`/`LISTENING`, stderr accept lines and `peer summary`
# line; each driver's one raw keyed `h2mixdriver` row, stderr and exit status; the raw files
# written under `--out`; this script's stdout and exit status; process-level `/proc/loadavg`. No
# client, pool or connection private state is named and no measured value is asserted.
#
# Arms and defaults:
#   * Blob H1 `.negotiate` small page (`/blob/page`, 4096 B) closed-loop 1000 requests with
#     `maxConnections` ladder 1/2/4/8 at concurrency 16 (baseline workers 4, pendingLimit 64),
#     concurrency ladder 8/16/32 at maxConnections 4, and Executor workers ladder 1/2/4/8 on the
#     representative `c16-mc4` arm (`blob-small-h1-c16-mc4` covers workers 4).
#   * Blob large non-retaining `.streaming` (`/blob/large`, `--large-sizes` MiB, default 16,64;
#     optional e.g. 450 only when requested) at concurrency 1/2/4 on the H1 port.
#   * Cosmos H2 `.streaming` mix (manifest100/manifest500/slice/title/point/body, weights
#     4:2:1:2:4:4, 120 requests) at concurrency 2/4/8 under each selected H2 receive profile:
#     `default` (65535/65535/0), `tuned` (262144/1048576/65536), optional `large`
#     (1048576/8388608/262144); Cosmos H1 comparison at concurrency 2/4/8 over the H1 peer.
#   * Mixed shared-Executor: sustained small page GETs (`--requests` default 400) at concurrency
#     16 or 32 plus 2 concurrent coalesced large H2 streams (`coalesceChunkSize := some 65536`)
#     and 4 concurrent Cosmos queries.
#   * Coalesce H2 streaming non-retaining `/blob/large` (4 requests, concurrency 1) with
#     `coalesceChunkSize` none (0) vs 65536.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `h2mixmeta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc cpu_model lean_version git_head leanin_pin sc_tls_pin
#        pinning load_before load_after arms workers max_connections concurrency requests
#        large_sizes_mib rounds warmup certs public_network execution out_dir script_sha256
#        driver_sha256 peer_sha256 cadence caveat
#      The same lines are written to `<out>/metadata.txt`.
#   2. per round/arm, one `h2mix` row combining the driver's fields in order with the measured
#      pass peer observations appended: `connections` (observed accepts), `max_active`,
#      `peer_h2_streams`, `peer_h1_requests`, `peer_bytes`.
#   Raw per-run files are kept under `--out` as
#     `<out>/round<r>-<arm>.{driver.out,driver.err,peer.out,peer.err,row}`.
#
# Loopback only: both peers bind `127.0.0.1`; requests use `https://localhost:<port>` with the
# run-time generated CA trusted via `caFile`. No public network is used. No measured threshold
# is asserted.
#
# Options:
#   --arms LIST               comma-separated arm subset or `all` (default all configured arms)
#   --matrix LIST             alias for --arms
#   --workers-list LIST       comma-separated Executor worker counts subset of 1,2,4,8 (default 1,2,4,8)
#   --max-connections-list LIST comma-separated maxConnections subset (default 1,2,4,8)
#   --concurrency-list LIST   comma-separated concurrency subset (default 1,2,4,8,16,32)
#   --requests N              override row request count for bounded dry runs (optional)
#   --large-sizes LIST        comma-separated large-body MiB sizes (default 16,64; e.g. 16,64,450)
#   --h2-profiles LIST        comma-separated H2 receive profiles subset of default,tuned,large (default default,tuned)
#   --rounds N                measured rounds, 1..20 (default 1)
#   --warmup N                discard warmup passes per arm, 0..20 (default 1)
#   --out DIR                 raw output directory (required)
#   --server-cpus LIST        pin peers with `taskset -c LIST`
#   --client-cpus LIST        pin the driver with `taskset -c LIST`
#   --driver-timeout N        per-driver timeout seconds, 1..3600 (default 300)
#   -h, --help                print this usage and exit
set -u

driver_timeout_seconds=300
max_requests=100000
max_rounds=20
max_warmup=20

arms_arg="all"
workers_list_arg="1,2,4,8"
max_connections_list_arg="1,2,4,8"
concurrency_list_arg="1,2,4,8,16,32"
requests_override=""
large_sizes_arg="16,64"
h2_profiles_arg="default,tuned"
rounds=1
warmup=1
out_dir=""
server_cpus=""
client_cpus=""

work_dir=""
driver_dir=""
peer_bin=""
out_dir_abs=""
rows_file=""
certs_dir=""
run_timestamp=""
run_load_before=""
run_load_after=""
peer_h1_pid=""
peer_h2_pid=""
ready_port=""

usage() {
  printf '%s\n' \
    'usage: bash bench/scripts/run-client-h2-mixed-bench.sh [options]' \
    '  --arms LIST                comma-separated arm subset or all (default all configured arms)' \
    '  --matrix LIST              alias for --arms' \
    '  --workers-list LIST        Executor workers subset of 1,2,4,8 (default 1,2,4,8)' \
    '  --max-connections-list LIST maxConnections subset (default 1,2,4,8)' \
    '  --concurrency-list LIST    concurrency subset (default 1,2,4,8,16,32)' \
    '  --requests N               override row request count for bounded dry runs' \
    '  --large-sizes LIST         large-body sizes in MiB (default 16,64; e.g. 16,64,450)' \
    '  --h2-profiles LIST         H2 receive profiles subset of default,tuned,large (default default,tuned)' \
    '  --rounds N                 measured rounds, 1..20 (default 1)' \
    '  --warmup N                 discard warmup passes per arm, 0..20 (default 1)' \
    '  --out DIR                  raw output directory (required)' \
    '  --server-cpus LIST         pin peers with taskset -c LIST' \
    '  --client-cpus LIST         pin driver with taskset -c LIST' \
    '  --driver-timeout N         per-driver timeout seconds, 1..3600 (default 300)' \
    '  -h, --help                 print this usage and exit'
}

fail() {
  printf 'run-client-h2-mixed-bench: %s\n' "$*" >&2
  exit 1
}

# Help runs without inspecting files, tools, peers, certificates or building anything.
for arg in "$@"; do
  case "$arg" in
  -h | --help)
    usage
    exit 0
    ;;
  esac
done

in_list() {
  local needle="$1"
  shift
  local item
  for item in "$@"; do
    if [ "$item" = "$needle" ]; then return 0; fi
  done
  return 1
}

csv_has() {
  local csv="$1" needle="$2"
  case ",$csv," in
  *",$needle,"*) return 0 ;;
  *) return 1 ;;
  esac
}

validate_positive_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[1-9][0-9]*$ ]] || fail "$flag expects a positive integer, got: $value"
}

validate_nonnegative_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^(0|[1-9][0-9]*)$ ]] || fail "$flag expects a non-negative integer, got: $value"
}

validate_cpu_list() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]] ||
    fail "$flag expects a CPU list such as 0 or 2-3, got: $value"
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

parse_csv() {
  local flag="$1" value="$2"
  [ -n "$value" ] || fail "$flag must not be empty"
  local parts=()
  IFS=',' read -r -a parts <<<"$value"
  local part
  declare -A seen_local=()
  for part in "${parts[@]}"; do
    [ -n "$part" ] || fail "$flag has an empty entry: $value"
    [ -z "${seen_local[$part]+x}" ] || fail "$flag has duplicate entry: $part"
    seen_local[$part]=1
  done
}

declare -A seen_opts=()
while [ "$#" -gt 0 ]; do
  arg="$1"
  shift
  case "$arg" in
  --*=*)
    name="${arg%%=*}"
    value="${arg#*=}"
    [ -n "$value" ] || fail "$name requires a value"
    ;;
  --*)
    name="$arg"
    [ "$#" -ge 1 ] || fail "$name requires a value"
    value="$1"
    case "$value" in
    --*) fail "$name requires a value" ;;
    esac
    shift
    ;;
  *)
    fail "unexpected argument: $arg"
    ;;
  esac
  key="$name"
  if [ "$name" = "--matrix" ]; then key="--arms"; fi
  [ -z "${seen_opts[$key]+x}" ] || fail "duplicate option: $key"
  seen_opts[$key]=1
  case "$key" in
  --arms) arms_arg="$value" ;;
  --workers-list) workers_list_arg="$value" ;;
  --max-connections-list) max_connections_list_arg="$value" ;;
  --concurrency-list) concurrency_list_arg="$value" ;;
  --requests)
    validate_positive_int "--requests" "$value"
    [ "$value" -le "$max_requests" ] || fail "--requests must be at most $max_requests"
    requests_override="$value"
    ;;
  --large-sizes) large_sizes_arg="$value" ;;
  --h2-profiles) h2_profiles_arg="$value" ;;
  --rounds)
    validate_positive_int "--rounds" "$value"
    [ "$value" -le "$max_rounds" ] || fail "--rounds must be at most $max_rounds"
    rounds="$value"
    ;;
  --warmup)
    validate_nonnegative_int "--warmup" "$value"
    [ "$value" -le "$max_warmup" ] || fail "--warmup must be at most $max_warmup"
    warmup="$value"
    ;;
  --out)
    [ -n "$value" ] || fail "--out must not be empty"
    out_dir="$value"
    ;;
  --server-cpus)
    validate_cpu_list "--server-cpus" "$value"
    server_cpus="$value"
    ;;
  --client-cpus)
    validate_cpu_list "--client-cpus" "$value"
    client_cpus="$value"
    ;;
  --driver-timeout)
    validate_positive_int "--driver-timeout" "$value"
    [ "$value" -le 3600 ] || fail "--driver-timeout must be at most 3600"
    driver_timeout_seconds="$value"
    ;;
  *)
    fail "unknown option: $key"
    ;;
  esac
done

# Validate lists.
parse_csv "--workers-list" "$workers_list_arg"
IFS=',' read -r -a worker_parts <<<"$workers_list_arg"
for part in "${worker_parts[@]}"; do
  case "$part" in 1 | 2 | 4 | 8) ;; *) fail "--workers-list entries must be 1, 2, 4 or 8, got: $part" ;; esac
done
workers_csv="$(
  IFS=,
  printf '%s' "${worker_parts[*]}"
)"

parse_csv "--max-connections-list" "$max_connections_list_arg"
IFS=',' read -r -a maxconn_parts <<<"$max_connections_list_arg"
for part in "${maxconn_parts[@]}"; do
  validate_positive_int "--max-connections-list" "$part"
  [ "$part" -le 1024 ] || fail "--max-connections-list entry is too large: $part"
done
max_connections_csv="$(
  IFS=,
  printf '%s' "${maxconn_parts[*]}"
)"

parse_csv "--concurrency-list" "$concurrency_list_arg"
IFS=',' read -r -a conc_parts <<<"$concurrency_list_arg"
for part in "${conc_parts[@]}"; do
  validate_positive_int "--concurrency-list" "$part"
  [ "$part" -le 4096 ] || fail "--concurrency-list entry is too large: $part"
done
concurrency_csv="$(
  IFS=,
  printf '%s' "${conc_parts[*]}"
)"

parse_csv "--large-sizes" "$large_sizes_arg"
IFS=',' read -r -a large_parts <<<"$large_sizes_arg"
for part in "${large_parts[@]}"; do
  validate_positive_int "--large-sizes" "$part"
  [ "$part" -le 1024 ] || fail "--large-sizes entry is too large: $part"
done
large_sizes_csv="$(
  IFS=,
  printf '%s' "${large_parts[*]}"
)"

parse_csv "--h2-profiles" "$h2_profiles_arg"
IFS=',' read -r -a profile_parts <<<"$h2_profiles_arg"
for part in "${profile_parts[@]}"; do
  case "$part" in default | tuned | large) ;; *) fail "--h2-profiles entries must be default, tuned or large, got: $part" ;; esac
done
[ -n "$out_dir" ] || fail "--out is required"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

# Baseline worker/max-connection values for arms that do not name them explicitly.
if csv_has "$workers_csv" 4; then baseline_workers=4; else baseline_workers="${worker_parts[0]}"; fi
if csv_has "$max_connections_csv" 4; then baseline_mc=4; else baseline_mc="${maxconn_parts[0]}"; fi
large_first_mib="${large_parts[0]}"
large_first_bytes=$((large_first_mib * 1048576))

# Build the configured arm list in declared order for the selected ladders.
configured_arms=()
add_small_arm() {
  local name="$1" c="$2" mc="$3" w="$4"
  if csv_has "$concurrency_csv" "$c" && csv_has "$max_connections_csv" "$mc" &&
    csv_has "$workers_csv" "$w"; then
    configured_arms+=("$name")
  fi
}
add_small_arm blob-small-h1-c16-mc1 16 1 "$baseline_workers"
add_small_arm blob-small-h1-c16-mc2 16 2 "$baseline_workers"
add_small_arm blob-small-h1-c16-mc4 16 4 "$baseline_workers"
add_small_arm blob-small-h1-c16-mc8 16 8 "$baseline_workers"
add_small_arm blob-small-h1-c8-mc4 8 4 "$baseline_workers"
add_small_arm blob-small-h1-c32-mc4 32 4 "$baseline_workers"
add_small_arm blob-small-h1-c16-mc4-w1 16 4 1
add_small_arm blob-small-h1-c16-mc4-w2 16 4 2
add_small_arm blob-small-h1-c16-mc4-w8 16 4 8
for size in "${large_parts[@]}"; do
  for c in 1 2 4; do
    if csv_has "$concurrency_csv" "$c"; then
      configured_arms+=("blob-large-s${size}-c${c}")
    fi
  done
done
for profile in "${profile_parts[@]}"; do
  for c in 2 4 8; do
    if csv_has "$concurrency_csv" "$c"; then
      configured_arms+=("cosmos-h2-${profile}-c${c}")
    fi
  done
done
for c in 2 4 8; do
  if csv_has "$concurrency_csv" "$c"; then
    configured_arms+=("cosmos-h1-c${c}")
  fi
done
for c in 16 32; do
  if csv_has "$concurrency_csv" "$c"; then
    configured_arms+=("mixed-c${c}")
  fi
done
configured_arms+=(coalesce-none coalesce-65536)

if [ "$arms_arg" = "all" ]; then
  selected_arms=("${configured_arms[@]}")
else
  [ -n "$arms_arg" ] || fail "--arms must not be empty"
  IFS=',' read -r -a requested_arms <<<"$arms_arg"
  declare -A seen_arms=()
  for part in "${requested_arms[@]}"; do
    [ -n "$part" ] || fail "--arms has an empty entry: $arms_arg"
    in_list "$part" "${configured_arms[@]}" ||
      fail "unknown or unconfigured arm: $part"
    [ -z "${seen_arms[$part]+x}" ] || fail "--arms has duplicate entry: $part"
    seen_arms[$part]=1
  done
  selected_arms=()
  for candidate in "${configured_arms[@]}"; do
    if csv_has "$arms_arg" "$candidate"; then selected_arms+=("$candidate"); fi
  done
fi
[ "${#selected_arms[@]}" -gt 0 ] || fail "no arms selected"
arms_csv="$(
  IFS=,
  printf '%s' "${selected_arms[*]}"
)"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  pinning_val="server=${server_cpus:-none};client=${client_cpus:-none}"
else
  pinning_val="none"
fi

[ -f packages/transport-leanin/lakefile.lean ] ||
  fail "run from the repository root (packages/transport-leanin/lakefile.lean not found)"
[ -f bench/scripts/http2-mixed-peer.c ] || fail "missing bench/scripts/http2-mixed-peer.c"
[ -f bench/scripts/client-h2-mixed-driver.lean ] ||
  fail "missing bench/scripts/client-h2-mixed-driver.lean"
for tool in lake lean git cc openssl timeout sed awk getconf nproc hostname date uname mkdir cp rm mktemp sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

cleanup() {
  local pid
  for pid in "${peer_h1_pid:-}" "${peer_h2_pid:-}"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
    fi
  done
  peer_h1_pid=""
  peer_h2_pid=""
  if [ -n "$driver_dir" ]; then
    rm -rf "$driver_dir"
    driver_dir=""
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir"
    work_dir=""
  fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd -P)" ||
  fail "failed to create --out directory: $out_dir"

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-client-h2-mixed-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd -P)" || fail "could not resolve the temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "could not create temporary row buffer"
peer_bin="$work_dir/http2-mixed-peer"
certs_dir="$work_dir/certs"
mkdir -p "$certs_dir" || fail "could not create certificate directory"

cc -O2 -std=c11 -Wall -Wextra -pthread -o "$peer_bin" \
  bench/scripts/http2-mixed-peer.c -lssl -lcrypto >&2 ||
  fail "could not compile http2-mixed-peer.c"

openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/ca.key" -out "$certs_dir/ca.crt" -days 2 \
  -subj "/CN=h2 mixed bench CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1 ||
  fail "could not generate the loopback CA certificate"
openssl req -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/server.key" -out "$certs_dir/leaf.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1 ||
  fail "could not generate the loopback leaf key and request"
printf '%s\n' \
  'subjectAltName=DNS:localhost' \
  'basicConstraints=critical,CA:FALSE' \
  'keyUsage=critical,digitalSignature,keyEncipherment' \
  'extendedKeyUsage=serverAuth' >"$certs_dir/leaf.ext" ||
  fail "could not write the leaf extension file"
openssl x509 -req -in "$certs_dir/leaf.csr" -CA "$certs_dir/ca.crt" \
  -CAkey "$certs_dir/ca.key" -CAcreateserial -out "$certs_dir/server.crt" -days 2 \
  -sha256 -extfile "$certs_dir/leaf.ext" >/dev/null 2>&1 ||
  fail "could not sign the loopback leaf certificate"

(cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
  fail "failed to build TransportLeanin"

driver_dir="packages/transport-leanin/.lake/build/client-h2-mixed-bench"
mkdir -p "$driver_dir" || fail "could not create $driver_dir"
cp bench/scripts/client-h2-mixed-driver.lean "$driver_dir/Driver.lean" ||
  fail "could not copy the driver template"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

arm_spec() {
  local arm="$1"
  local rest c mc w prof size req sw cw ut bytes
  case "$arm" in
  blob-small-h1-c*-mc*-w*)
    rest="${arm#blob-small-h1-c}"
    c="${rest%%-mc*}"
    rest="${rest#*-mc}"
    mc="${rest%%-w*}"
    w="${rest##*-w}"
    req="${requests_override:-1000}"
    printf 'blob-small|h1|%s|%s|%s|%s|%s|65535|65535|0|0\n' "$w" "$c" "$mc" "$req" "$large_first_bytes"
    ;;
  blob-small-h1-c*-mc*)
    rest="${arm#blob-small-h1-c}"
    c="${rest%%-mc*}"
    mc="${rest#*-mc}"
    req="${requests_override:-1000}"
    printf 'blob-small|h1|%s|%s|%s|%s|%s|65535|65535|0|0\n' "$baseline_workers" "$c" "$mc" "$req" "$large_first_bytes"
    ;;
  blob-large-s*-c*)
    rest="${arm#blob-large-s}"
    size="${rest%%-c*}"
    c="${rest#*-c}"
    req="${requests_override:-$c}"
    bytes=$((size * 1048576))
    printf 'blob-large|h1|%s|%s|%s|%s|%s|65535|65535|0|0\n' "$baseline_workers" "$c" "$baseline_mc" "$req" "$bytes"
    ;;
  cosmos-h2-*-c*)
    rest="${arm#cosmos-h2-}"
    prof="${rest%-c*}"
    c="${rest##*-c}"
    req="${requests_override:-120}"
    case "$prof" in
    default)
      sw=65535
      cw=65535
      ut=0
      ;;
    tuned)
      sw=262144
      cw=1048576
      ut=65536
      ;;
    large)
      sw=1048576
      cw=8388608
      ut=262144
      ;;
    *) return 1 ;;
    esac
    printf 'cosmos-h2|h2|%s|%s|%s|%s|%s|%s|%s|%s|0\n' "$baseline_workers" "$c" "$baseline_mc" "$req" "$large_first_bytes" "$sw" "$cw" "$ut"
    ;;
  cosmos-h1-c*)
    c="${arm#cosmos-h1-c}"
    req="${requests_override:-120}"
    printf 'cosmos-h1|h1|%s|%s|%s|%s|%s|65535|65535|0|0\n' "$baseline_workers" "$c" "$baseline_mc" "$req" "$large_first_bytes"
    ;;
  mixed-c*)
    c="${arm#mixed-c}"
    req="${requests_override:-400}"
    printf 'mixed|mixed|%s|%s|%s|%s|%s|65535|65535|0|65536\n' "$baseline_workers" "$c" "$baseline_mc" "$req" "$large_first_bytes"
    ;;
  coalesce-none)
    req="${requests_override:-4}"
    printf 'coalesce|h2|%s|1|%s|%s|%s|65535|65535|0|0\n' "$baseline_workers" "$baseline_mc" "$req" "$large_first_bytes"
    ;;
  coalesce-65536)
    req="${requests_override:-4}"
    printf 'coalesce|h2|%s|1|%s|%s|%s|65535|65535|0|65536\n' "$baseline_workers" "$baseline_mc" "$req" "$large_first_bytes"
    ;;
  *)
    return 1
    ;;
  esac
}

summary_sum() {
  local file="$1" key="$2"
  awk -v k="$key=" '/^peer summary / { for (i = 1; i <= NF; i++) if (index($i, k) == 1) { s += substr($i, length(k) + 1) } } END { print s + 0 }' "$file"
}

row_field() {
  local row="$1" key="$2"
  printf '%s\n' "$row" | awk -v k="$key=" '{ for (i = 1; i <= NF; i++) if (index($i, k) == 1) { print substr($i, length(k) + 1); exit } }'
}

wait_peer_ready() {
  local pid="$1" out_file="$2" err_file="$3" label="$4"
  local snapshot="" port="" listening=0 attempt
  for ((attempt = 0; attempt < 200; attempt++)); do
    snapshot="$(cat -- "$out_file" 2>/dev/null || true)"
    if [[ $snapshot == *"PORT "* && $snapshot == *"LISTENING"* ]]; then
      port="$(printf '%s\n' "$snapshot" | awk '$1 == "PORT" {print $2; exit}')"
      if [ -n "$port" ]; then
        listening=1
        break
      fi
    fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$port" ] || [ "$listening" -ne 1 ]; then
    printf 'run-client-h2-mixed-bench: peer did not announce a port and LISTENING (%s): %s\n' \
      "$label" "$(cat -- "$err_file" 2>/dev/null || true)" >&2
    return 1
  fi
  [[ $port =~ ^[1-9][0-9]*$ ]] || {
    printf 'run-client-h2-mixed-bench: peer announced an invalid port (%s): %s\n' "$label" "$port" >&2
    return 1
  }
  ready_port="$port"
}

stop_peers() {
  local pid
  for pid in "$peer_h1_pid" "$peer_h2_pid"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
    fi
  done
  peer_h1_pid=""
  peer_h2_pid=""
}

server_prefix=()
if [ -n "$server_cpus" ]; then
  server_prefix=(taskset -c "$server_cpus")
fi

run_driver() {
  local h1_port="$1" h2_port="$2" workers="$3" workload="$4" concurrency="$5"
  local max_connections="$6" requests="$7" large_bytes="$8" stream_window="$9"
  local connection_window="${10}" update_threshold="${11}" coalesce_chunk="${12}"
  local out_path="${13}" err_path="${14}"
  local -a prefix=()
  local -a dynlibs=(
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
    --load-dynlib=.lake/packages/sc_tls/.lake/build/lib/libopenssl.so
    --load-dynlib=.lake/packages/sc_tls/.lake/build/lib/libtls_Tls.so
  )
  if [ -n "$client_cpus" ]; then
    prefix+=(taskset -c "$client_cpus")
  fi
  (
    cd packages/transport-leanin || exit 1
    exec timeout --kill-after=5s "${driver_timeout_seconds}s" "${prefix[@]}" \
      lake env lean "${dynlibs[@]}" --run .lake/build/client-h2-mixed-bench/Driver.lean \
      --h1-port "$h1_port" --h2-port "$h2_port" --host localhost --ca "$certs_dir/ca.crt" \
      --workers "$workers" --workload "$workload" --concurrency "$concurrency" \
      --max-connections "$max_connections" --pending-limit 64 --requests "$requests" \
      --large-bytes "$large_bytes" --h2-stream-window "$stream_window" \
      --h2-connection-window "$connection_window" \
      --h2-update-threshold "$update_threshold" \
      --coalesce-chunk-size "$coalesce_chunk" --clkTck "$clk_tck"
  ) >"$out_path" 2>"$err_path"
}

run_pass() {
  local round="$1" arm="$2" pass_name="$3" row_prefix="$4"
  local spec workload _kind workers conc maxconn req_arg large_bytes sw cw ut cchunk
  spec="$(arm_spec "$arm")" || fail "no specification for arm $arm"
  IFS='|' read -r workload _kind workers conc maxconn req_arg large_bytes sw cw ut cchunk <<<"$spec"
  local h1_out="$work_dir/pass-h1.peer.out"
  local h1_err="$work_dir/pass-h1.peer.err"
  local h2_out="$work_dir/pass-h2.peer.out"
  local h2_err="$work_dir/pass-h2.peer.err"
  rm -f "$h1_out" "$h1_err" "$h2_out" "$h2_err"

  "${server_prefix[@]}" "$peer_bin" --alpn http/1.1 --cert "$certs_dir/server.crt" \
    --key "$certs_dir/server.key" --large-bytes "$large_bytes" \
    >"$h1_out" 2>"$h1_err" &
  peer_h1_pid=$!
  if ! wait_peer_ready "$peer_h1_pid" "$h1_out" "$h1_err" "h1 $arm $pass_name"; then
    stop_peers
    fail "h1 peer failed to start for arm=$arm pass=$pass_name"
  fi
  local h1_port="$ready_port"

  "${server_prefix[@]}" "$peer_bin" --alpn h2 --cert "$certs_dir/server.crt" \
    --key "$certs_dir/server.key" --large-bytes "$large_bytes" \
    >"$h2_out" 2>"$h2_err" &
  peer_h2_pid=$!
  if ! wait_peer_ready "$peer_h2_pid" "$h2_out" "$h2_err" "h2 $arm $pass_name"; then
    stop_peers
    fail "h2 peer failed to start for arm=$arm pass=$pass_name"
  fi
  local h2_port="$ready_port"

  local rc=0
  run_driver "$h1_port" "$h2_port" "$workers" "$workload" "$conc" "$maxconn" \
    "$req_arg" "$large_bytes" "$sw" "$cw" "$ut" "$cchunk" \
    "${row_prefix}.driver.out" "${row_prefix}.driver.err" || rc=$?
  stop_peers

  cat "$h1_out" "$h2_out" >"${row_prefix}.peer.out" 2>/dev/null || true
  cat "$h1_err" "$h2_err" >"${row_prefix}.peer.err" 2>/dev/null || true

  if [ "$rc" -ne 0 ]; then
    printf 'run-client-h2-mixed-bench: driver failed (rc=%s) for round=%s arm=%s pass=%s\n' \
      "$rc" "$round" "$arm" "$pass_name" >&2
    grep -v '^[[:space:]]*$' "${row_prefix}.driver.err" >&2 || true
    fail "driver failed for round=$round arm=$arm pass=$pass_name"
  fi
  if [ "$pass_name" = "measured" ]; then
    local row_line rest
    row_line="$(grep -v '^[[:space:]]*$' "${row_prefix}.driver.out" || true)"
    [ -n "$row_line" ] || fail "driver produced no h2mixdriver row for arm $arm"
    if [ "$(printf '%s\n' "$row_line" | wc -l)" -ne 1 ]; then
      fail "driver produced more than one line for arm $arm"
    fi
    case "$row_line" in
    "h2mixdriver workload=$workload "*) ;;
    *) fail "driver row for arm $arm does not start with h2mixdriver workload=$workload: $row_line" ;;
    esac
    rest="${row_line#h2mixdriver }"
    local field
    for field in workload route protocol workers concurrency max_connections pending_limit \
      requests completed failed body_bytes total_bytes wall_s mib_per_s requests_per_s \
      ttfb_p50_us ttfb_p99_us p50_us p99_us pieces_per_stream piece_count rss_before_kib \
      rss_after_kib rss_peak_kib client_cpu_s cpu_s_per_mib large_active_small_done \
      large_small_max_gap_us large_pieces_during_small coalesce_chunk_size h2_stream_window \
      h2_connection_window h2_update_threshold execution; do
      case " $rest " in
      *" $field="*) ;;
      *) fail "driver row for arm $arm is missing field $field: $row_line" ;;
      esac
    done
    for expected in "workers=$workers" "concurrency=$conc" "max_connections=$maxconn" \
      "pending_limit=64" "coalesce_chunk_size=$cchunk" "h2_stream_window=$sw" \
      "h2_connection_window=$cw" "h2_update_threshold=$ut" "execution=interpreted"; do
      case " $rest " in
      *" $expected "*) ;;
      *) fail "driver row for arm $arm does not bind $expected: $row_line" ;;
      esac
    done
    if ! grep -q '^peer summary ' "${row_prefix}.peer.err"; then
      fail "peer summary missing for arm $arm"
    fi
    local connections max_active peer_h2_streams peer_h1_requests peer_bytes completed
    connections="$(summary_sum "${row_prefix}.peer.err" accepts)"
    max_active="$(summary_sum "${row_prefix}.peer.err" max_active)"
    peer_h2_streams="$(summary_sum "${row_prefix}.peer.err" h2_streams)"
    peer_h1_requests="$(summary_sum "${row_prefix}.peer.err" h1_requests)"
    peer_bytes="$(summary_sum "${row_prefix}.peer.err" bytes)"
    completed="$(row_field "$row_line" completed)"
    [[ $completed =~ ^[0-9]+$ ]] || fail "completed field is not an integer for arm $arm: $completed"
    if [ "$completed" -gt 0 ] && [ "$connections" -eq 0 ]; then
      fail "peer observed zero connections for completed=$completed in arm $arm"
    fi
    local h2mix_line
    h2mix_line="h2mix ${rest} connections=$connections max_active=$max_active peer_h2_streams=$peer_h2_streams peer_h1_requests=$peer_h1_requests peer_bytes=$peer_bytes"
    printf '%s\n' "$h2mix_line" >"${row_prefix}.row" || fail "could not write row file for $arm"
    printf '%s\n' "$h2mix_line" >>"$rows_file" || fail "could not buffer row for $arm"
  fi
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

for ((round = 1; round <= rounds; round++)); do
  for arm in "${selected_arms[@]}"; do
    for ((warm = 0; warm < warmup; warm++)); do
      run_pass "$round" "$arm" "warmup" "$work_dir/warmup"
    done
    run_pass "$round" "$arm" "measured" "$out_dir_abs/round${round}-${arm}"
  done
done

run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

lscpu >"$work_dir/lscpu.txt" 2>/dev/null || true
host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
kernel_val="$(clean_meta "$(uname -r)")"
arch_val="$(clean_meta "$(uname -m)")"
nproc_val="$(nproc 2>/dev/null)"
[[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
cpu_model_val="$(clean_meta "$(lscpu 2>/dev/null | awk -F: '/^Model name:/ {sub(/^[ \t]+/, "", $2); print $2; exit}')")"
lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
git_head_val="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
[[ $git_head_val =~ ^[0-9a-f]{40}$ ]] || fail "git HEAD is not 40 lowercase hex digits: '$git_head_val'"
leanin_pin_val="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
sc_tls_pin_val="$(sed -n 's/.*require sc_tls from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
if [ -z "$leanin_pin_val" ] || [ -z "$sc_tls_pin_val" ]; then
  fail "could not read the LeanIn and sc_tls pins from packages/transport-leanin/lakefile.lean"
fi
leanin_pin_val="$(clean_meta "$leanin_pin_val")"
sc_tls_pin_val="$(clean_meta "$sc_tls_pin_val")"
script_sha256="$(sha256sum bench/scripts/run-client-h2-mixed-bench.sh | awk '{print $1}')" ||
  fail "could not hash the harness script"
driver_sha256="$(sha256sum bench/scripts/client-h2-mixed-driver.lean | awk '{print $1}')" ||
  fail "could not hash the driver template"
peer_sha256="$(sha256sum bench/scripts/http2-mixed-peer.c | awk '{print $1}')" ||
  fail "could not hash the peer source"
if [ -n "$requests_override" ]; then requests_meta="$requests_override"; else requests_meta="per-arm-default"; fi
cadence_val="re-measure when the H2 client flow-control path, driver, peer or harness changes"
caveat_val="loopback workstation diagnostics; no thresholds"

declare -A meta_vals=()
meta_vals[timestamp]="$run_timestamp"
meta_vals[host]="$host_val"
meta_vals[kernel]="$kernel_val"
meta_vals[arch]="$arch_val"
meta_vals[nproc]="$nproc_val"
meta_vals[cpu_model]="$cpu_model_val"
meta_vals[lean_version]="$lean_version_val"
meta_vals[git_head]="$git_head_val"
meta_vals[leanin_pin]="$leanin_pin_val"
meta_vals[sc_tls_pin]="$sc_tls_pin_val"
meta_vals[pinning]="$pinning_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[arms]="$arms_csv"
meta_vals[workers]="$workers_csv"
meta_vals[max_connections]="$max_connections_csv"
meta_vals[concurrency]="$concurrency_csv"
meta_vals[requests]="$requests_meta"
meta_vals[large_sizes_mib]="$large_sizes_csv"
meta_vals[rounds]="$rounds"
meta_vals[warmup]="$warmup"
meta_vals[certs]="generated"
meta_vals[public_network]="none"
meta_vals[execution]="interpreted"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[script_sha256]="$script_sha256"
meta_vals[driver_sha256]="$driver_sha256"
meta_vals[peer_sha256]="$peer_sha256"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version git_head leanin_pin sc_tls_pin
  pinning load_before load_after arms workers max_connections concurrency requests
  large_sizes_mib rounds warmup certs public_network execution out_dir script_sha256
  driver_sha256 peer_sha256 cadence caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  meta_lines+=("h2mixmeta $key=${meta_vals[$key]}")
done

metadata_file="$out_dir_abs/metadata.txt"
{
  printf '%s\n' "${meta_lines[@]}"
} >"$metadata_file" || fail "could not write $metadata_file"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read temporary row buffer"

exit 0
