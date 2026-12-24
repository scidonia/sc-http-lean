#!/usr/bin/env bash
# shellcheck disable=SC2329
# Loopback server-side TLS serving benchmark harness comparing server TLS H1 and H2 against
# cleartext H1 and H2 (h2c prior knowledge) through the public `http-server-leanin` routes and
# `TransportLeanin.Client`.
#
# Actor: a caller running this script from the repository root through the dev shell. It builds
# the native `bench-serve-tls` and `bench-tls-serving-client` drivers once, generates a loopback
# CA and `localhost`-leaf certificate pair with `openssl` in a temporary directory outside the
# repository (no certificate is written into the repository), and for each selected arm and round
# starts one fresh server process on loopback, runs `--warmup` discard passes and one measured
# pass against it, and keeps each pass's raw server/client stdout and stderr under `--out`.
#
# Boundary: each server's announced `PORT`/`serve-tls-server` metadata row, stderr and exit
# status; each client's one raw keyed `tlsclient` row, stderr and exit status; the raw files
# written under `--out`; this script's stdout and exit status; process-level `/proc/loadavg`. No
# client, pool or connection private state is named and no measured value is asserted.
#
# Arms (bodyless `GET /` with a fixed 200-byte response, one worker, one sequential client task on
# one configured connection):
#   * h1-cleartext: `serveH1CarrierGroupPinnedStreaming`, cleartext HTTP/1.1.
#   * h2-cleartext: `serveH2CarrierGroupPinnedStreamingInline`, h2c prior knowledge.
#   * h1-tls: `serveTlsH1CarrierGroupPinnedStreaming`, TLS 1.3, ALPN `http/1.1`.
#   * h2-tls: `serveTlsH2CarrierGroupPinnedStreaming`, TLS 1.3, ALPN `h2`.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `tlsmeta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
#        leanin_pin sc_tls_pin pinning load_before load_after arms workload concurrency
#        requests warmup rounds certs server client execution out_dir script_sha256
#        server_sha256 client_sha256 cadence caveat
#      The same header lines are written to `<out>/metadata.txt`.
#   2. per round and arm, one `tls-serve` row in the fixed field order:
#        round arm protocol scheme server_mode server_route workload requests completed failed
#        wall_s req_per_s p50_us p99_us client_cpu_s execution
#      `p50_us`/`p99_us` are nearest-rank percentiles over the per-request durations from just
#      before `Client.run` until it returned, and `req_per_s` is `completed / wall_s`.
#   Raw per-run files are kept under `--out` as
#     `<out>/round<r>-<arm>.{server.out,server.err,client.out,client.err}`.
#
# Loopback only: the server binds `127.0.0.1` on an ephemeral port; requests use
# `http://localhost:<port>` or `https://localhost:<port>` with the run-time generated CA trusted
# via `caFile`. No public network is used.
#
# Options:
#   --arms LIST             comma-separated arm subset of h1-cleartext,h2-cleartext,h1-tls,h2-tls
#   --requests N            bodyless GET requests per row (positive integer, default 400)
#   --rounds N              measured rounds per arm (positive integer, default 1)
#   --warmup N              discard warmup passes per row (non-negative integer, default 1)
#   --out DIR               raw output directory (default bench/results/tls-server-bench)
#   --server-cpus LIST      pin the server with `taskset -c LIST`
#   --client-cpus LIST      pin the client with `taskset -c LIST`
#   --dry-run               validate arguments, files and tools, print one dry-run line and exit
#   -h, --help              print this usage and exit
set -u

declared_arms=(h1-cleartext h2-cleartext h1-tls h2-tls)
client_timeout_seconds=300
port_wait_seconds=60
server_exit_wait_seconds=30

arms_arg="h1-cleartext,h2-cleartext,h1-tls,h2-tls"
requests=400
rounds=1
warmup=1
out_dir="bench/results/tls-server-bench"
server_cpus=""
client_cpus=""
dry_run=0

work_dir=""
certs_dir=""
server_fifo=""
server_pid=""
server_fd_open=0
out_dir_abs=""
rows_file=""
run_timestamp=""
run_load_before=""
run_load_after=""

usage() {
  printf '%s\n' \
    'usage: bash bench/scripts/run-tls-server-bench.sh [options]' \
    '  --arms LIST             arm subset of h1-cleartext,h2-cleartext,h1-tls,h2-tls (default all)' \
    '  --requests N            bodyless GET requests per row (default 400)' \
    '  --rounds N              measured rounds per arm (positive integer, default 1)' \
    '  --warmup N              discard warmup passes per row (non-negative integer, default 1)' \
    '  --out DIR               raw output directory (default bench/results/tls-server-bench)' \
    '  --server-cpus LIST      pin the server with taskset -c LIST' \
    '  --client-cpus LIST      pin the client with taskset -c LIST' \
    '  --dry-run               validate arguments, files and tools without measuring' \
    '  -h, --help              print this usage and exit'
}

fail() {
  printf 'run-tls-server-bench: %s\n' "$*" >&2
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
  case "$1" in
  h1-cleartext | h1-tls) printf 'h1' ;;
  h2-cleartext | h2-tls) printf 'h2' ;;
  *) return 1 ;;
  esac
}

arm_scheme() {
  case "$1" in
  h1-cleartext | h2-cleartext) printf 'http' ;;
  h1-tls | h2-tls) printf 'https' ;;
  *) return 1 ;;
  esac
}

arm_server_route() {
  case "$1" in
  h1-cleartext) printf 'serveH1CarrierGroupPinnedStreaming' ;;
  h2-cleartext) printf 'serveH2CarrierGroupPinnedStreamingInline' ;;
  h1-tls) printf 'serveTlsH1CarrierGroupPinnedStreaming' ;;
  h2-tls) printf 'serveTlsH2CarrierGroupPinnedStreaming' ;;
  *) return 1 ;;
  esac
}

arm_server_tls() {
  case "$1" in
  *-tls) printf 'tls' ;;
  *) printf 'none' ;;
  esac
}

arm_alpn() {
  case "$1" in
  h1-tls) printf 'http/1.1' ;;
  h2-tls) printf 'h2' ;;
  *) printf 'none' ;;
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
  --dry-run)
    dry_run=1
    shift
    ;;
  *)
    fail "unexpected argument: $1"
    ;;
  esac
done

[ -n "$arms_arg" ] || fail "--arms must not be empty"
IFS=',' read -r -a arm_parts <<<"$arms_arg"
seen_arms=""
for part in "${arm_parts[@]}"; do
  [ -n "$part" ] || fail "--arms has an empty entry: $arms_arg"
  in_list "$part" "${declared_arms[@]}" || fail "unknown arms entry: $part"
  csv_has "$seen_arms" "$part" && fail "--arms has a duplicate entry: $part"
  if [ -n "$seen_arms" ]; then seen_arms="$seen_arms,$part"; else seen_arms="$part"; fi
done
selected_arms=()
for candidate in "${declared_arms[@]}"; do
  if csv_has "$arms_arg" "$candidate"; then selected_arms+=("$candidate"); fi
done
arms_csv="$(
  IFS=,
  printf '%s' "${selected_arms[*]}"
)"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f bench/lakefile.lean ] ||
  fail "run from the repository root (bench/lakefile.lean not found)"
[ -f bench/ServeTlsBench.lean ] || fail "missing bench/ServeTlsBench.lean"
[ -f bench/TlsServeClientBench.lean ] || fail "missing bench/TlsServeClientBench.lean"
[ -f bench/scripts/run-tls-server-bench.sh ] ||
  fail "missing bench/scripts/run-tls-server-bench.sh"
for tool in lake lean git openssl cc timeout sed awk getconf nproc hostname date uname mkdir cp rm mktemp sha256sum mkfifo; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

case "$out_dir" in
/*) out_abs_candidate="$out_dir" ;;
*) out_abs_candidate="$PWD/$out_dir" ;;
esac

if [ "$dry_run" -eq 1 ]; then
  printf 'tls-dry-run arms=%s requests=%s warmup=%s rounds=%s out_dir=%s\n' \
    "$arms_csv" "$requests" "$warmup" "$rounds" "$out_abs_candidate"
  exit 0
fi

cleanup() {
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&- 2>/dev/null || true
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  if [ -n "$server_fifo" ]; then
    rm -f "$server_fifo" || true
    server_fifo=""
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir" || true
    work_dir=""
  fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

umask 077
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-tls-server-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd)" || fail "could not resolve the temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "could not create temporary row buffer"
certs_dir="$work_dir/certs"
mkdir -p "$certs_dir" || fail "could not create certificate directory"
server_fifo="$work_dir/server.stdin"
mkfifo "$server_fifo" || fail "could not create the server stdin FIFO"

(cd bench && lake build bench-serve-tls bench-tls-serving-client) >&2 ||
  fail "failed to build bench-serve-tls and bench-tls-serving-client"

server_bin="bench/.lake/build/bin/bench-serve-tls"
client_bin="bench/.lake/build/bin/bench-tls-serving-client"
[ -x "$server_bin" ] || fail "missing built server executable: $server_bin"
[ -x "$client_bin" ] || fail "missing built client executable: $client_bin"

openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/ca.key" -out "$certs_dir/ca.crt" -days 2 \
  -subj "/CN=tls server bench CA" \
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
rm -f "$certs_dir/ca.key" "$certs_dir/leaf.csr" "$certs_dir/leaf.ext" "$certs_dir/ca.srl"

out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd)" ||
  fail "failed to create --out directory: $out_dir"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

server_prefix=()
if [ -n "$server_cpus" ]; then
  server_prefix=(taskset -c "$server_cpus")
fi
client_prefix=()
if [ -n "$client_cpus" ]; then
  client_prefix=(taskset -c "$client_cpus")
fi

process_alive() {
  local pid="$1"
  if [ -r "/proc/$pid/stat" ]; then
    local state
    state="$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null)"
    [ -n "$state" ] && [ "$state" != "Z" ] && [ "$state" != "X" ]
  else
    kill -0 "$pid" 2>/dev/null
  fi
}

run_client() {
  local port="$1" scheme="$2" protocol="$3" arm="$4" out_path="$5" err_path="$6"
  timeout --kill-after=5s "${client_timeout_seconds}s" "${client_prefix[@]}" \
    "$client_bin" --port "$port" --host localhost --scheme "$scheme" \
    --protocol "$protocol" --route "$arm" --requests "$requests" \
    --ca "$certs_dir/ca.crt" --clk-tck "$clk_tck" \
    >"$out_path" 2>"$err_path"
}

check_row_fields() {
  local line="$1"
  local -a toks=()
  read -r -a toks <<<"$line"
  local -a keys=(route protocol scheme workload requests completed failed wall_s req_per_s p50_us p99_us client_cpu_s execution)
  [ "${#toks[@]}" -eq 14 ] || return 1
  [ "${toks[0]}" = "tlsclient" ] || return 1
  local i
  for ((i = 0; i < 13; i++)); do
    case "${toks[$((i + 1))]}" in
    "${keys[$i]}="*) ;;
    *) return 1 ;;
    esac
  done
  return 0
}

field_value() {
  local line="$1" key="$2" token
  local -a toks=()
  read -r -a toks <<<"$line"
  for token in "${toks[@]}"; do
    case "$token" in
    "$key="*)
      printf '%s' "${token#*=}"
      return 0
      ;;
    esac
  done
  return 1
}

for ((round = 1; round <= rounds; round++)); do
  for arm in "${selected_arms[@]}"; do
    protocol="$(arm_protocol "$arm")" || fail "no protocol for arm $arm"
    scheme="$(arm_scheme "$arm")" || fail "no scheme for arm $arm"
    route="$(arm_server_route "$arm")" || fail "no server route for arm $arm"
    tls_mode="$(arm_server_tls "$arm")" || fail "no tls mode for arm $arm"
    alpn="$(arm_alpn "$arm")" || fail "no alpn for arm $arm"
    base="$out_dir_abs/round${round}-${arm}"
    server_out="${base}.server.out"
    server_err="${base}.server.err"
    client_out="${base}.client.out"
    client_err="${base}.client.err"
    rm -f -- "$server_out" "$server_err" "$client_out" "$client_err"

    server_args=(--mode "$arm")
    if [ "$tls_mode" = "tls" ]; then
      server_args+=(--cert "$certs_dir/server.crt" --key "$certs_dir/server.key")
    fi
    "${server_prefix[@]}" "$server_bin" "${server_args[@]}" \
      <"$server_fifo" >"$server_out" 2>"$server_err" &
    server_pid=$!
    exec 3>"$server_fifo" || fail "could not open the server stdin FIFO"
    server_fd_open=1

    port=""
    for ((attempt = 0; attempt < port_wait_seconds * 10; attempt++)); do
      snapshot="$(cat -- "$server_out" 2>/dev/null || true)"
      port="$(printf '%s\n' "$snapshot" | sed -n 's/^PORT \([0-9][0-9]*\)$/\1/p' | head -n 1)"
      if [ -n "$port" ]; then break; fi
      if ! process_alive "$server_pid"; then break; fi
      sleep 0.1
    done
    if [ -z "$port" ]; then
      cat -- "$server_err" >&2 2>/dev/null || true
      fail "server did not announce a port for round=$round arm=$arm"
    fi
    [[ $port =~ ^[1-9][0-9]*$ ]] && [ "$port" -le 65535 ] || {
      fail "server announced an invalid port for round=$round arm=$arm: $port"
    }

    expected_meta="serve-tls-server mode=$arm runtime=leanin workers=1 route=$route protocol=$protocol tls=$tls_mode alpn=$alpn"
    meta_count="$(grep -cxF -- "$expected_meta" "$server_out" || true)"
    if [ "${meta_count:-0}" -ne 1 ]; then
      cat -- "$server_err" >&2 2>/dev/null || true
      fail "server metadata row missing or mismatched for round=$round arm=$arm (expected: $expected_meta)"
    fi

    for ((warm = 0; warm < warmup; warm++)); do
      run_client "$port" "$scheme" "$protocol" "$arm" \
        "$work_dir/warmup.out" "$work_dir/warmup.err"
      warm_rc=$?
      if [ "$warm_rc" -ne 0 ]; then
        cat -- "$work_dir/warmup.err" >&2 2>/dev/null || true
        cat -- "$server_err" >&2 2>/dev/null || true
        fail "warmup client failed (rc=$warm_rc) for round=$round arm=$arm"
      fi
    done

    run_client "$port" "$scheme" "$protocol" "$arm" "$client_out" "$client_err"
    client_rc=$?
    if [ "$client_rc" -ne 0 ]; then
      cat -- "$client_err" >&2 2>/dev/null || true
      cat -- "$server_err" >&2 2>/dev/null || true
      fail "client failed (rc=$client_rc) for round=$round arm=$arm"
    fi

    row_line="$(grep -v '^[[:space:]]*$' "$client_out" || true)"
    if [ -z "$row_line" ]; then
      fail "client produced no tlsclient row for round=$round arm=$arm"
    fi
    if [ "$(printf '%s\n' "$row_line" | wc -l)" -ne 1 ]; then
      fail "client produced more than one tlsclient row for round=$round arm=$arm"
    fi
    check_row_fields "$row_line" ||
      fail "client row for round=$round arm=$arm has unexpected field order: $row_line"
    for expected in \
      "route=$arm" "protocol=$protocol" "scheme=$scheme" "workload=bodyless" \
      "requests=$requests"; do
      case " $row_line " in
      *" $expected "*) ;;
      *) fail "client row for round=$round arm=$arm does not report $expected: $row_line" ;;
      esac
    done
    completed="$(field_value "$row_line" completed)" || fail "client row missing completed field"
    failed="$(field_value "$row_line" failed)" || fail "client row missing failed field"
    if [ "$failed" != "0" ]; then
      fail "client row reports failed=$failed for round=$round arm=$arm"
    fi
    if [ "$completed" != "$requests" ]; then
      fail "client row reports completed=$completed, expected $requests for round=$round arm=$arm"
    fi
    wall_s="$(field_value "$row_line" wall_s)" || fail "client row missing wall_s field"
    req_per_s="$(field_value "$row_line" req_per_s)" || fail "client row missing req_per_s field"
    p50_us="$(field_value "$row_line" p50_us)" || fail "client row missing p50_us field"
    p99_us="$(field_value "$row_line" p99_us)" || fail "client row missing p99_us field"
    client_cpu_s="$(field_value "$row_line" client_cpu_s)" || fail "client row missing client_cpu_s field"
    execution="$(field_value "$row_line" execution)" || fail "client row missing execution field"
    if [ "$execution" != "native" ]; then
      fail "client row for round=$round arm=$arm does not report execution=native: $row_line"
    fi

    exec 3>&-
    server_fd_open=0
    for ((attempt = 0; attempt < server_exit_wait_seconds * 10; attempt++)); do
      if ! process_alive "$server_pid"; then break; fi
      sleep 0.1
    done
    if process_alive "$server_pid"; then
      kill "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
      server_pid=""
      fail "server did not exit within ${server_exit_wait_seconds}s for round=$round arm=$arm"
    fi
    wait "$server_pid"
    server_rc=$?
    server_pid=""
    if [ "$server_rc" -ne 0 ]; then
      cat -- "$server_err" >&2 2>/dev/null || true
      fail "server exited rc=$server_rc for round=$round arm=$arm"
    fi

    final_line="tls-serve round=$round arm=$arm protocol=$protocol scheme=$scheme server_mode=$arm server_route=$route workload=bodyless requests=$requests completed=$completed failed=$failed wall_s=$wall_s req_per_s=$req_per_s p50_us=$p50_us p99_us=$p99_us client_cpu_s=$client_cpu_s execution=$execution"
    printf '%s\n' "$final_line" >>"$rows_file" ||
      fail "could not append row for round=$round arm=$arm"
  done
done

run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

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
script_sha256="$(sha256sum bench/scripts/run-tls-server-bench.sh | awk '{print $1}')" ||
  fail "could not hash the harness script"
server_sha256="$(sha256sum bench/ServeTlsBench.lean | awk '{print $1}')" ||
  fail "could not hash the server driver source"
client_sha256="$(sha256sum bench/TlsServeClientBench.lean | awk '{print $1}')" ||
  fail "could not hash the client driver source"
cadence_val="re-measure when the server TLS routes, LeanIn or sc_tls pin, or the TLS serving bench drivers change"
caveat_val="same-host loopback server/client; one sequential client on one configured connection; runtime-generated loopback certificates; local measurements are not reference-instance figures and no threshold is asserted"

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
meta_vals[workload]="bodyless-get-slash"
meta_vals[concurrency]="1"
meta_vals[requests]="$requests"
meta_vals[warmup]="$warmup"
meta_vals[rounds]="$rounds"
meta_vals[certs]="openssl-generated loopback CA and localhost leaf in a temporary directory outside the repository"
meta_vals[server]="bench/ServeTlsBench.lean (bench-serve-tls)"
meta_vals[client]="bench/TlsServeClientBench.lean (bench-tls-serving-client)"
meta_vals[execution]="native"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[script_sha256]="$script_sha256"
meta_vals[server_sha256]="$server_sha256"
meta_vals[client_sha256]="$client_sha256"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
  leanin_pin sc_tls_pin pinning load_before load_after arms workload concurrency
  requests warmup rounds certs server client execution out_dir script_sha256
  server_sha256 client_sha256 cadence caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  meta_lines+=("tlsmeta $key=${meta_vals[$key]}")
done

metadata_file="$out_dir_abs/metadata.txt"
rows_dest="$out_dir_abs/rows.txt"
{
  printf '%s\n' "${meta_lines[@]}"
} >"$metadata_file" || fail "could not write $metadata_file"
cp -- "$rows_file" "$rows_dest" || fail "could not write $rows_dest"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read temporary row buffer"

exit 0
