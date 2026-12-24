#!/usr/bin/env bash
# shellcheck disable=SC2329
# Adaptive ALPN HTTPS/TLS loopback benchmark harness for the public pooled/multiplexed
# `TransportLeanin.Client` `.negotiate` route, whose first verified TLS handshake offers ALPN
# `["h2", "http/1.1"]`. One loopback peer mode selects `h2` and the other selects `http/1.1`,
# so the same script and workload compare adaptive H2 selection against adaptive H1 selection.
#
# Actor: a caller running this script from the repository root through the dev shell. It
# builds `TransportLeanin` once, compiles the loopback TLS peer `bench/scripts/tls-client-peer.c`
# into a temporary directory outside the repository, generates a loopback CA and
# `localhost`-leaf certificate pair with `openssl` in that temporary directory (no
# certificate is written into the repository), copies the driver template
# `bench/scripts/client-adaptive-alpn-driver.lean` into the package build tree, and for each selected
# arm and round starts one fresh peer, runs `--warmup` discard passes and one measured pass
# against it, and keeps each pass's raw driver stdout/stderr and peer output under `--out`.
#
# Boundary: each peer's announced `PORT`/`LISTENING`, stderr accept lines and exit status;
# each driver's one raw keyed `tlsdriver` row, stderr and exit status; the raw files written
# under `--out`; this script's stdout and exit status; process-level `/proc/loadavg`. No
# client, pool or connection private state is named and no measured value is asserted.
#
# Arms (bodyless GET `/bench`, one worker, one `Client`, one shared owner worker lane, all
# using protocol `.negotiate`, `maxConnections := concurrency`, and the same peer
# `bench/scripts/tls-client-peer.c`):
#   * adaptive-h2-tls-c1: peer `h2` mode, concurrency 1, driver expects response major 2.
#   * adaptive-h2-tls-c8: peer `h2` mode, concurrency 8, driver expects response major 2.
#   * adaptive-h1-tls-c1: peer `http1` mode, concurrency 1, driver expects response major 1.
#   * adaptive-h1-tls-c8: peer `http1` mode, concurrency 8, driver expects response major 1.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `tlsmeta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
#        leanin_pin sc_tls_pin pinning load_before load_after arms workloads concurrency
#        requests warmup rounds certs peer execution out_dir script_sha256 driver_sha256
#        peer_sha256 cadence caveat
#      The same header lines are written to `<out>/metadata.txt`.
#   2. per round and arm, one `tlsbench` row in the fixed field order:
#        route protocol workload concurrency workers connections requests completed failed
#        wall_s req_per_s p50_us p99_us client_cpu_s execution
#      `connections` is the peer-observed accept count during the measured pass (the warmup
#      pass's accepts are excluded), `p50_us`/`p99_us` are nearest-rank percentiles over the
#      per-request durations from just before `Client.run` until it returned, and
#      `req_per_s` is `completed / wall_s`.
#   Raw per-run files are kept under `--out` as
#     `<out>/round<r>-<arm>.{row,err,peer.out,peer.err}`.
#
# Loopback only: the peer binds `127.0.0.1` on an ephemeral port; requests use
# `https://localhost:<port>` with the run-time generated CA trusted via `caFile`. No public
# network is used.
#
# Options:
#   --arms LIST             comma-separated arm subset of adaptive-h2-tls-c1,adaptive-h2-tls-c8,adaptive-h1-tls-c1,adaptive-h1-tls-c8
#   --requests N            bodyless GET requests per row (positive integer 1..100000, default 400)
#   --rounds N              measured rounds per arm (positive integer 1..20, default 1)
#   --warmup N              discard warmup passes per row (non-negative integer 0..20, default 1)
#   --out DIR               raw output directory (required; must resolve outside the repository)
#   --server-cpus LIST      pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the driver with `taskset -c LIST`
#   -h, --help              print this usage and exit
set -u

declared_arms=(adaptive-h2-tls-c1 adaptive-h2-tls-c8 adaptive-h1-tls-c1 adaptive-h1-tls-c8)
driver_timeout_seconds=300
max_requests=100000
max_rounds=20
max_warmup=20

arms_arg="adaptive-h2-tls-c1,adaptive-h2-tls-c8,adaptive-h1-tls-c1,adaptive-h1-tls-c8"
requests=400
rounds=1
warmup=1
out_dir=""
server_cpus=""
client_cpus=""

work_dir=""
driver_dir=""
peer_pid=""
peer_bin=""
out_dir_abs=""
rows_file=""
certs_dir=""
run_timestamp=""
run_load_before=""
run_load_after=""

usage() {
  printf '%s\n' \
    'usage: bash bench/scripts/run-client-adaptive-alpn-bench.sh [options]' \
    '  --arms LIST             arm subset of adaptive-h2-tls-c1,adaptive-h2-tls-c8,adaptive-h1-tls-c1,adaptive-h1-tls-c8 (default all)' \
    '  --requests N            bodyless GET requests per row, 1..100000 (default 400)' \
    '  --rounds N              measured rounds per arm, 1..20 (default 1)' \
    '  --warmup N              discard warmup passes per row, 0..20 (default 1)' \
    '  --out DIR               raw output directory (required; must resolve outside the repository)' \
    '  --server-cpus LIST      pin the peer with taskset -c LIST' \
    '  --client-cpus LIST      pin the driver with taskset -c LIST' \
    '  -h, --help              print this usage and exit'
}

fail() {
  printf 'run-client-adaptive-alpn-bench: %s\n' "$*" >&2
  exit 1
}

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

arm_protocol() {
  printf 'negotiate'
}

arm_route() {
  case "$1" in
  adaptive-h2-tls-*) printf 'adaptive-h2-tls' ;;
  adaptive-h1-tls-*) printf 'adaptive-h1-tls' ;;
  *) return 1 ;;
  esac
}

arm_peer_mode() {
  case "$1" in
  adaptive-h2-tls-*) printf 'h2' ;;
  adaptive-h1-tls-*) printf 'http1' ;;
  *) return 1 ;;
  esac
}

arm_expected_major() {
  case "$1" in
  adaptive-h2-tls-*) printf '2' ;;
  adaptive-h1-tls-*) printf '1' ;;
  *) return 1 ;;
  esac
}

arm_concurrency() {
  case "$1" in
  *-c1) printf '1' ;;
  *-c8) printf '8' ;;
  *) return 1 ;;
  esac
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  --arms)
    [ "$#" -ge 2 ] || fail "--arms requires a value"
    arms_arg="$2"
    shift 2
    ;;
  --requests)
    [ "$#" -ge 2 ] || fail "--requests requires a value"
    validate_positive_int "--requests" "$2"
    requests="$2"
    shift 2
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds requires a value"
    validate_positive_int "--rounds" "$2"
    rounds="$2"
    shift 2
    ;;
  --warmup)
    [ "$#" -ge 2 ] || fail "--warmup requires a value"
    validate_nonnegative_int "--warmup" "$2"
    warmup="$2"
    shift 2
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out requires a value"
    [ -n "$2" ] || fail "--out must not be empty"
    out_dir="$2"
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

[ -n "$arms_arg" ] || fail "--arms must not be empty"
IFS=',' read -r -a arm_parts <<<"$arms_arg"
for part in "${arm_parts[@]}"; do
  [ -n "$part" ] || fail "--arms has an empty entry: $arms_arg"
  in_list "$part" "${declared_arms[@]}" || fail "unknown arms entry: $part"
done
selected_arms=()
for candidate in "${declared_arms[@]}"; do
  if csv_has "$arms_arg" "$candidate"; then selected_arms+=("$candidate"); fi
done
arms_csv="$(
  IFS=,
  printf '%s' "${selected_arms[*]}"
)"
[ "$requests" -ge "${#selected_arms[@]}" ] || fail "--requests must be at least the number of requests per concurrency task"
[ "$requests" -le "$max_requests" ] || fail "--requests must be at most $max_requests"
[ "$rounds" -le "$max_rounds" ] || fail "--rounds must be at most $max_rounds"
[ "$warmup" -le "$max_warmup" ] || fail "--warmup must be at most $max_warmup"
[ -n "$out_dir" ] || fail "--out is required and must name a directory outside the repository"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f packages/transport-leanin/lakefile.lean ] ||
  fail "run from the repository root (packages/transport-leanin/lakefile.lean not found)"
[ -f bench/scripts/tls-client-peer.c ] || fail "missing bench/scripts/tls-client-peer.c"
[ -f bench/scripts/client-adaptive-alpn-driver.lean ] ||
  fail "missing bench/scripts/client-adaptive-alpn-driver.lean"
for tool in lake lean git cc openssl timeout sed awk getconf nproc hostname date uname mkdir cp rm mktemp sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

repo_root="$(pwd -P)" || fail "could not resolve the repository root"
out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd -P)" ||
  fail "failed to create --out directory: $out_dir"
case "$out_dir_abs/" in
"$repo_root/"*) fail "--out must resolve outside the repository: $out_dir_abs" ;;
esac

cleanup() {
  if [ -n "$peer_pid" ]; then
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
  fi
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

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-client-adaptive-alpn-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd)" || fail "could not resolve the temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "could not create temporary row buffer"
peer_bin="$work_dir/tls-client-peer"
certs_dir="$work_dir/certs"
mkdir -p "$certs_dir" || fail "could not create certificate directory"

cc -O2 -std=c11 -Wall -Wextra -pthread -o "$peer_bin" \
  bench/scripts/tls-client-peer.c -lssl -lcrypto >&2 ||
  fail "could not compile tls-client-peer.c"

openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/ca.key" -out "$certs_dir/ca.crt" -days 2 \
  -subj "/CN=tls client bench CA" \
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

driver_dir="packages/transport-leanin/.lake/build/client-adaptive-alpn-bench"
mkdir -p "$driver_dir" || fail "could not create $driver_dir"
cp bench/scripts/client-adaptive-alpn-driver.lean "$driver_dir/Driver.lean" ||
  fail "could not copy the driver template"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

count_accepts() {
  awk '/^peer accept [0-9]+$/ {n++} END {print n+0}' "$1"
}

run_driver() {
  local port="$1" protocol="$2" route="$3" concurrency="$4" expected_major="$5" out_path="$6" err_path="$7"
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
      lake env lean "${dynlibs[@]}" --run .lake/build/client-adaptive-alpn-bench/Driver.lean \
      --port "$port" --host localhost --ca "$certs_dir/ca.crt" \
      --protocol "$protocol" --expected-major "$expected_major" --route "$route" \
      --concurrency "$concurrency" --requests "$requests" --clk-tck "$clk_tck"
  ) >"$out_path" 2>"$err_path"
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

server_prefix=()
if [ -n "$server_cpus" ]; then
  server_prefix=(taskset -c "$server_cpus")
fi

for ((round = 1; round <= rounds; round++)); do
  for arm in "${selected_arms[@]}"; do
    protocol="$(arm_protocol "$arm")" || fail "no protocol for arm $arm"
    route="$(arm_route "$arm")" || fail "no route for arm $arm"
    concurrency="$(arm_concurrency "$arm")" || fail "no concurrency for arm $arm"
    peer_mode="$(arm_peer_mode "$arm")" || fail "no peer mode for arm $arm"
    expected_major="$(arm_expected_major "$arm")" || fail "no expected major for arm $arm"
    base="$out_dir_abs/round${round}-${arm}"
    peer_out="${base}.peer.out"
    peer_err="${base}.peer.err"
    row_out="${base}.row"
    row_err="${base}.err"
    rm -f -- "$peer_out" "$peer_err" "$row_out" "$row_err"
    "${server_prefix[@]}" "$peer_bin" "$peer_mode" \
      --cert "$certs_dir/server.crt" --key "$certs_dir/server.key" \
      >"$peer_out" 2>"$peer_err" &
    peer_pid=$!
    port=""
    listening=0
    for ((attempt = 0; attempt < 200; attempt++)); do
      snapshot="$(cat -- "$peer_out" 2>/dev/null || true)"
      if [[ $snapshot == *"PORT "* && $snapshot == *"LISTENING"* ]]; then
        port="$(printf '%s\n' "$snapshot" | awk '$1 == "PORT" {print $2; exit}')"
        if [ -n "$port" ]; then
          listening=1
          break
        fi
      fi
      if ! kill -0 "$peer_pid" 2>/dev/null; then break; fi
      sleep 0.05
    done
    if [ -z "$port" ] || [ "$listening" -ne 1 ]; then
      kill "$peer_pid" 2>/dev/null
      wait "$peer_pid" 2>/dev/null
      peer_pid=""
      fail "peer did not announce a port and LISTENING for $base ($(cat "$peer_err" 2>/dev/null))"
    fi
    [[ $port =~ ^[1-9][0-9]*$ ]] || {
      kill "$peer_pid" 2>/dev/null
      wait "$peer_pid" 2>/dev/null
      peer_pid=""
      fail "peer announced an invalid port for $base: $port"
    }

    for ((warm = 0; warm < warmup; warm++)); do
      run_driver "$port" "$protocol" "$route" "$concurrency" "$expected_major" \
        "$work_dir/warmup.out" "$work_dir/warmup.err"
      warm_rc=$?
      if [ "$warm_rc" -ne 0 ]; then
        kill "$peer_pid" 2>/dev/null
        wait "$peer_pid" 2>/dev/null
        peer_pid=""
        printf '%s\n' "run-client-adaptive-alpn-bench: warmup driver failed (rc=$warm_rc) for round=$round arm=$arm" >&2
        cat "$work_dir/warmup.err" >&2 || true
        fail "warmup failed for $base"
      fi
    done

    accepts_before="$(count_accepts "$peer_err")"
    run_driver "$port" "$protocol" "$route" "$concurrency" "$expected_major" "$row_out" "$row_err"
    row_rc=$?
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
    if [ "$row_rc" -ne 0 ]; then
      printf '%s\n' "run-client-adaptive-alpn-bench: driver failed (rc=$row_rc) for round=$round arm=$arm" >&2
      cat "$row_err" >&2 || true
      fail "driver failed for $base"
    fi
    accepts_after="$(count_accepts "$peer_err")"
    connections=$((accepts_after - accepts_before))

    row_line="$(grep -v '^[[:space:]]*$' "$row_out" || true)"
    if [ -z "$row_line" ]; then
      fail "driver produced no tlsdriver row for $base"
    fi
    if [ "$(printf '%s\n' "$row_line" | wc -l)" -ne 1 ]; then
      fail "driver produced more than one tlsdriver row for $base"
    fi
    case "$row_line" in
    "tlsdriver route=$route protocol=$protocol workload=bodyless concurrency=$concurrency workers=1 requests=$requests "*) ;;
    *) fail "driver row for $base does not match the expected prefix: $row_line" ;;
    esac
    rest="${row_line#tlsdriver }"
    bench_rest=""
    for token in $rest; do
      case "$token" in
      workers=1) bench_rest+=" workers=1 connections=$connections" ;;
      *) bench_rest+=" $token" ;;
      esac
    done
    bench_line="tlsbench${bench_rest}"
    for field in route protocol workload concurrency workers connections requests completed failed wall_s req_per_s p50_us p99_us client_cpu_s execution; do
      case " $bench_rest " in
      *" $field="*) ;;
      *) fail "driver row for $base is missing field $field: $row_line" ;;
      esac
    done
    case " $bench_rest " in
    *" execution=interpreted "*) ;;
    *) fail "driver row for $base does not report execution=interpreted: $row_line" ;;
    esac
    printf '%s\n' "$bench_line" >>"$rows_file" || fail "could not append row for $base"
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
lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi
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
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pinning_val="none"
else
  pinning_val="server=${server_cpus:-none};client=${client_cpus:-none}"
fi
script_sha256="$(sha256sum bench/scripts/run-client-adaptive-alpn-bench.sh | awk '{print $1}')" ||
  fail "could not hash the harness script"
driver_sha256="$(sha256sum bench/scripts/client-adaptive-alpn-driver.lean | awk '{print $1}')" ||
  fail "could not hash the driver template"
peer_sha256="$(sha256sum bench/scripts/tls-client-peer.c | awk '{print $1}')" ||
  fail "could not hash the peer source"
cadence_val="re-measure when the adaptive client TLS/ALPN selection path, LeanIn or sc_tls pin, or the benchmark peer/driver changes"
caveat_val="same-host loopback client and TLS peer with adaptive .negotiate ALPN selection; interpreted Lean driver; run-time generated loopback certificates; local measurements are not reference-instance figures and no threshold is asserted"

declare -A meta_vals=()
meta_vals[timestamp]="$run_timestamp"
meta_vals[host]="$host_val"
meta_vals[kernel]="$kernel_val"
meta_vals[arch]="$arch_val"
meta_vals[nproc]="$nproc_val"
meta_vals[cpu_model]="$cpu_model_val"
meta_vals[lean_version]="$lean_version_val"
meta_vals[lean_commit]="$lean_commit_val"
meta_vals[git_head]="$git_head_val"
meta_vals[leanin_pin]="$leanin_pin_val"
meta_vals[sc_tls_pin]="$sc_tls_pin_val"
meta_vals[pinning]="$pinning_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[arms]="$arms_csv"
meta_vals[workloads]="bodyless"
meta_vals[concurrency]="1,8"
meta_vals[requests]="$requests"
meta_vals[warmup]="$warmup"
meta_vals[rounds]="$rounds"
meta_vals[certs]="openssl-generated loopback CA and localhost leaf in a temporary directory outside the repository"
meta_vals[peer]="bench/scripts/tls-client-peer.c (unchanged loopback TLS h2/http1 peer; h2 mode selects h2, http1 mode selects http/1.1)"
meta_vals[execution]="interpreted"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[script_sha256]="$script_sha256"
meta_vals[driver_sha256]="$driver_sha256"
meta_vals[peer_sha256]="$peer_sha256"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
  leanin_pin sc_tls_pin pinning load_before load_after arms workloads concurrency
  requests warmup rounds certs peer execution out_dir script_sha256 driver_sha256
  peer_sha256 cadence caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  meta_lines+=("tlsmeta $key=${meta_vals[$key]}")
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
