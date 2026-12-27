#!/usr/bin/env bash
# shellcheck disable=SC2329
# End-to-end HTTP/3 client benchmark over the standalone `TransportQuic` client and a
# benchmark-owned loopback HTTP/3 peer.
#
# Actor: a caller running this script from the repository root (inside the dev shell, or with
# `nix` available so the script can re-enter `nix develop --offline "path:$ROOT"`).
# Boundary: the peer process stdout (`port=<n>` and its `h3bench-peer` summary), the client's
# `h3bench` rows on stdout, their exit status, process-level `/proc/<pid>` CPU/RSS readings, the
# raw files written under `--out`, and this script's stdout and exit status. No measured value is
# asserted as a threshold.
#
# Loopback only: the peer binds 127.0.0.1 on an ephemeral port. `openssl` generates a fresh
# temporary CA and `DNS:localhost` leaf in a temporary directory outside the repository; nothing
# is tracked. The build uses the tracked fixture bundles as file:// git mirrors
# (`GIT_ALLOW_PROTOCOL=file`, `url.file://...insteadOf`) and never invokes `lake update` or
# reaches the public network.
#
# Heavy build lock: this script takes `/tmp/maren-heavy-build.lock` itself (via `flock`) around
# the offline build and the measured series. Do NOT wrap this script in the same `flock`: the
# nested lock would deadlock.
#
# Stdout schema: only these lines are printed on stdout, in fixed order:
#   1. `h3bench-meta <key>=<value>` lines, keys in order:
#        timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
#        leanin_quic_pin leanin_pin sc_tls_pin sc_crypto_pin pin_status pinning load_before
#        load_after rounds warmup scenarios execution out_dir cadence caveat
#   2. per (round, scenario, arm) `h3bench` rows collected from the client (fixed key order).
#   3. per round one `h3bench-peer` row from the peer summary plus round, `peer_cpu_s` measured
#      from `/proc/<pid>/stat` over the measured client pass, and `peer_rss_peak_kib` from
#      `/proc/<pid>/status` `VmHWM`.
# Raw files are kept under `--out` (default `bench/results/h3-client-bench`, gitignored):
#   metadata.txt, rows.txt, round<r>-peer.{out,err}, round<r>-client.{out,err}.
# Warmup passes are run by this script against the same fresh peer before the measured pass.
#
# Options:
#   --requests N            requests/connections per arm (positive integer, default 100)
#   --rounds N              measured rounds, one fresh peer per round (positive integer, default 1)
#   --warmup N              discard warmup passes per round (non-negative integer, default 1)
#   --scenarios LIST        comma-separated scenario subset (default all declared)
#   --large-mib LIST        large-body arms in MiB (default 1,4,16)
#   --idle-ms N             harness-clock idle window for reuse-idle (default 100, < 30000)
#   --out DIR               raw output directory (default bench/results/h3-client-bench)
#   --peer-cpus LIST        pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the client with `taskset -c LIST`
#   --timeout-seconds N     per client invocation timeout (positive integer, default 300)
#   -h, --help              print this usage and exit
set -u

script_dir="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || {
  printf 'run-h3-client-bench: cannot resolve the script directory\n' >&2
  exit 2
}
root="$(CDPATH='' cd -- "$script_dir/../.." && pwd)" || {
  printf 'run-h3-client-bench: cannot resolve the repository root\n' >&2
  exit 2
}

declared_scenarios=(handshake small-request concurrent large-body paused-backpressure upload-flow-control cancel-deadline-reset reuse-idle)
requests=100
rounds=1
warmup=1
scenarios_arg="handshake,small-request,concurrent,large-body,paused-backpressure,upload-flow-control,cancel-deadline-reset,reuse-idle"
large_mib_arg="1,4,16"
idle_ms=100
out_dir="bench/results/h3-client-bench"
peer_cpus=""
client_cpus=""
timeout_seconds=300

work_dir=""
peer_pid=""
peer_out=""
peer_err=""
lock_fd=""

usage() {
  printf '%s\n' \
    'usage: bash bench/scripts/run-h3-client-bench.sh [options]' \
    '  --requests N            requests/connections per arm (default 100)' \
    '  --rounds N              measured rounds, one fresh peer per round (default 1)' \
    '  --warmup N              discard warmup passes per round (default 1)' \
    '  --scenarios LIST        comma-separated subset of the declared scenarios (default all)' \
    '  --large-mib LIST        large-body arms in MiB (default 1,4,16)' \
    '  --idle-ms N             harness-clock idle window for reuse-idle (default 100, < 30000)' \
    '  --out DIR               raw output directory (default bench/results/h3-client-bench)' \
    '  --peer-cpus LIST        pin the peer with taskset -c LIST' \
    '  --client-cpus LIST      pin the client with taskset -c LIST' \
    '  --timeout-seconds N     per client invocation timeout (default 300)' \
    '  -h, --help              print this usage and exit' \
    '' \
    '  scenarios: handshake, small-request, concurrent, large-body, paused-backpressure, upload-flow-control, cancel-deadline-reset, reuse-idle'
}

fail() {
  printf 'run-h3-client-bench: %s\n' "$*" >&2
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

validate_scenarios() {
  local value="$1"
  [ -n "$value" ] || fail "--scenarios must not be empty"
  local -a parts=()
  local IFS=','
  read -r -a parts <<<"$value"
  local part
  for part in "${parts[@]}"; do
    [ -n "$part" ] || fail "--scenarios has an empty entry: $value"
    in_list "$part" "${declared_scenarios[@]}" || fail "unknown scenario entry: $part"
  done
}

validate_large_mib() {
  local value="$1"
  [ -n "$value" ] || fail "--large-mib must not be empty"
  local -a parts=()
  local IFS=','
  read -r -a parts <<<"$value"
  local part
  for part in "${parts[@]}"; do
    [[ $part =~ ^[1-9][0-9]*$ ]] || fail "--large-mib expects positive integers, got: $value"
  done
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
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
  --scenarios)
    [ "$#" -ge 2 ] || fail "--scenarios requires a value"
    validate_scenarios "$2"
    scenarios_arg="$2"
    shift 2
    ;;
  --large-mib)
    [ "$#" -ge 2 ] || fail "--large-mib requires a value"
    validate_large_mib "$2"
    large_mib_arg="$2"
    shift 2
    ;;
  --idle-ms)
    [ "$#" -ge 2 ] || fail "--idle-ms requires a value"
    validate_nonnegative_int "--idle-ms" "$2"
    if [ "$2" -ge 30000 ]; then fail "--idle-ms must be below the 30000 ms idle timeout, got: $2"; fi
    idle_ms="$2"
    shift 2
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out requires a value"
    [ -n "$2" ] || fail "--out must not be empty"
    out_dir="$2"
    shift 2
    ;;
  --peer-cpus)
    [ "$#" -ge 2 ] || fail "--peer-cpus requires a value"
    validate_cpu_list "--peer-cpus" "$2"
    peer_cpus="$2"
    shift 2
    ;;
  --client-cpus)
    [ "$#" -ge 2 ] || fail "--client-cpus requires a value"
    validate_cpu_list "--client-cpus" "$2"
    client_cpus="$2"
    shift 2
    ;;
  --timeout-seconds)
    [ "$#" -ge 2 ] || fail "--timeout-seconds requires a value"
    validate_positive_int "--timeout-seconds" "$2"
    timeout_seconds="$2"
    shift 2
    ;;
  *)
    fail "unexpected argument: $1"
    ;;
  esac
done

# Resolve the selected scenario list in canonical order.
selected_scenarios=()
IFS=',' read -r -a requested_scenarios <<<"$scenarios_arg"
for candidate in "${declared_scenarios[@]}"; do
  if in_list "$candidate" "${requested_scenarios[@]}"; then
    selected_scenarios+=("$candidate")
  fi
done
[ "${#selected_scenarios[@]}" -gt 0 ] || fail "--scenarios selected no scenarios"
scenarios_csv="$(
  IFS=,
  printf '%s' "${selected_scenarios[*]}"
)"

cd "$root" || fail "cannot enter repository root $root"

# Re-enter the pinned dev shell when the caller did not already run inside it. Argument
# validation (and --help) has already happened before any build or nix evaluation.
if ! command -v lake >/dev/null 2>&1; then
  if [ "${H3BENCH_IN_NIX:-}" != "1" ] && command -v nix >/dev/null 2>&1; then
    if [ -d "$root/.git" ]; then
      exec env H3BENCH_IN_NIX=1 nix develop --offline -c bash "$0" "$@"
    else
      exec env H3BENCH_IN_NIX=1 nix develop --offline "path:$root" -c bash "$0" "$@"
    fi
  fi
  fail "lake is not on PATH; run inside the dev shell or make nix available"
fi

if [ -n "$peer_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --peer-cpus or --client-cpus is set"
fi

[ -f packages/transport-quic/lakefile.lean ] ||
  fail "run from the repository root (packages/transport-quic/lakefile.lean not found)"
[ -f packages/transport-quic/lake-manifest.json ] ||
  fail "missing packages/transport-quic/lake-manifest.json"
for tool in lake lean git openssl timeout sed awk getconf nproc hostname date uname mkdir cp rm mktemp sha256sum python3; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

pkg="packages/transport-quic"
fixtures="$pkg/tests/fixtures"
leanin_bundle="$fixtures/leanin-v0.34.2.bundle"
tls_bundle="$fixtures/sc-tls-lean-v0.9.0.bundle"
crypto_bundle="$fixtures/sc-crypto-lean-v0.2.0.bundle"
quic_bundle="$fixtures/leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle"
for bundle in "$leanin_bundle" "$tls_bundle" "$crypto_bundle" "$quic_bundle"; do
  [ -s "$bundle" ] || fail "missing fixture bundle: $bundle"
done

# Read pins before the build so pin_status is known for both metadata and client rows.
quic_pin="$(sed -n 's/.*require «quic-driver» from git ".*" @ "\([^"]*\)".*/\1/p' \
  "$pkg/lakefile.lean" | head -n 1)"
leanin_pin="$(sed -n 's/.*require leanin from git ".*" @ "\([^"]*\)".*/\1/p' \
  "$pkg/lakefile.lean" | head -n 1)"
[ -n "$quic_pin" ] || fail "could not read the quic-driver pin from $pkg/lakefile.lean"
[ -n "$leanin_pin" ] || fail "could not read the leanin pin from $pkg/lakefile.lean"
pins_out="$(
  python3 - "$pkg/lake-manifest.json" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as handle:
    data = json.load(handle)
by_name = {}
for entry in data.get("packages", []):
    if isinstance(entry, dict) and isinstance(entry.get("name"), str):
        by_name[entry["name"]] = entry
print(by_name.get("tls", {}).get("inputRev", "unknown"))
print(by_name.get("«sc-crypto-ffi»", {}).get("inputRev", "unknown"))
PY
)" || fail "could not read the inherited pins from $pkg/lake-manifest.json"
sc_tls_pin="$(printf '%s\n' "$pins_out" | sed -n '1p')"
sc_crypto_pin="$(printf '%s\n' "$pins_out" | sed -n '2p')"
[ -n "$sc_tls_pin" ] && [ "$sc_tls_pin" != "unknown" ] ||
  fail "could not read the sc_tls pin from $pkg/lake-manifest.json"
[ -n "$sc_crypto_pin" ] && [ "$sc_crypto_pin" != "unknown" ] ||
  fail "could not read the sc-crypto-ffi pin from $pkg/lake-manifest.json"
if [ "$quic_pin" = "c0e1c747cc8051aea057573b5f2c1610e278fc1a" ]; then
  pin_status="provisional"
else
  pin_status="final"
fi

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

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

format_fixed6() {
  local micro="$1"
  [[ $micro =~ ^[0-9]+$ ]] || micro=0
  printf '%d.%06d' $((micro / 1000000)) $((micro % 1000000))
}

format_cpu_seconds() {
  local ticks="$1"
  local micro=$(((ticks * 1000000) / clk_tck))
  format_fixed6 "$micro"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  eval "exec 9>&-" 2>/dev/null || true
  if [ -n "${peer_pid:-}" ]; then
    kill "$peer_pid" 2>/dev/null || true
    wait "$peer_pid" 2>/dev/null || true
    peer_pid=""
  fi
  if [ -n "${lock_fd:-}" ]; then
    eval "exec ${lock_fd}>&-" 2>/dev/null || true
    lock_fd=""
  fi
  if [ -n "${work_dir:-}" ] && [ -d "$work_dir" ]; then
    rm -rf "$work_dir"
    work_dir=""
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/h3-client-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd)" || fail "could not resolve the temporary directory"
certs_dir="$work_dir/certs"
mkdir -p "$certs_dir" || fail "could not create certificate directory"

# Generate the loopback CA and DNS:localhost server leaf outside the repository.
openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/ca.key" -out "$certs_dir/ca.crt" -days 2 \
  -subj "/CN=transport-quic h3 bench CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1 ||
  fail "could not generate the loopback CA certificate"
openssl req -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/server.key" -out "$certs_dir/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1 ||
  fail "could not generate the loopback leaf key and request"
printf '%s\n' \
  'basicConstraints=critical,CA:FALSE' \
  'keyUsage=critical,digitalSignature,keyEncipherment' \
  'extendedKeyUsage=serverAuth' \
  'subjectAltName=DNS:localhost' >"$certs_dir/localhost.ext" ||
  fail "could not write the leaf extension file"
openssl x509 -req -in "$certs_dir/server.csr" -CA "$certs_dir/ca.crt" \
  -CAkey "$certs_dir/ca.key" -CAcreateserial -out "$certs_dir/server.crt" -days 2 \
  -sha256 -extfile "$certs_dir/localhost.ext" >/dev/null 2>&1 ||
  fail "could not sign the loopback leaf certificate"
openssl req -newkey rsa:2048 -nodes -sha256 \
  -keyout "$certs_dir/client.key" -out "$certs_dir/client.csr" \
  -subj "/CN=transport-quic h3 bench client" >/dev/null 2>&1 ||
  fail "could not generate the client identity key and request"
printf '%s\n' \
  'basicConstraints=critical,CA:FALSE' \
  'keyUsage=critical,digitalSignature,keyEncipherment' \
  'extendedKeyUsage=clientAuth' >"$certs_dir/client.ext" ||
  fail "could not write the client extension file"
openssl x509 -req -in "$certs_dir/client.csr" -CA "$certs_dir/ca.crt" \
  -CAkey "$certs_dir/ca.key" -CAcreateserial -out "$certs_dir/client.crt" -days 2 \
  -sha256 -extfile "$certs_dir/client.ext" >/dev/null 2>&1 ||
  fail "could not sign the client identity certificate"

export H3BENCH_CA="$certs_dir/ca.crt"
export H3BENCH_SERVER_CERT="$certs_dir/server.crt"
export H3BENCH_SERVER_KEY="$certs_dir/server.key"
export H3BENCH_CLIENT_CERT="$certs_dir/client.crt"
export H3BENCH_CLIENT_KEY="$certs_dir/client.key"
export H3BENCH_CLK_TCK="$clk_tck"
export H3BENCH_PIN_STATUS="$pin_status"

# Acquire the shared heavy build lock for the offline build and the measured series.
lock_path=/tmp/maren-heavy-build.lock
flock_bin=/run/current-system/sw/bin/flock
if [ ! -x "$flock_bin" ]; then flock_bin="$(command -v flock || true)"; fi
[ -n "$flock_bin" ] || fail "flock not found"
exec {lock_fd}>"$lock_path" || fail "could not open the heavy build lock $lock_path"
"$flock_bin" -x "$lock_fd" || fail "could not acquire the heavy build lock $lock_path"

# Materialize the four tracked fixture bundles as temporary bare file:// mirrors.
prepare_tagged_bare() {
  local bare="$1" bundle="$2" tag="$3" pinned="$4"
  git init --bare "$bare" >/dev/null 2>&1 ||
    fail "could not create temporary bare repository $bare"
  git -C "$bare" bundle verify "$bundle" >/dev/null 2>&1 ||
    fail "git bundle verify failed for $bundle"
  git -C "$bare" fetch "$bundle" "refs/tags/${tag}:refs/tags/${tag}" >/dev/null 2>&1 ||
    fail "could not fetch refs/tags/${tag} from $bundle into $bare"
  git -C "$bare" update-ref refs/heads/main "$pinned" ||
    fail "could not set refs/heads/main to $pinned in $bare"
  git -C "$bare" symbolic-ref HEAD refs/heads/main ||
    fail "could not point HEAD at refs/heads/main in $bare"
}

prepare_quic_bare() {
  local bare="$1" bundle="$2" pinned="$3"
  git init --bare "$bare" >/dev/null 2>&1 ||
    fail "could not create temporary bare repository $bare"
  git -C "$bare" bundle verify "$bundle" >/dev/null 2>&1 ||
    fail "git bundle verify failed for $bundle"
  git -C "$bare" fetch "$bundle" "HEAD:refs/heads/main" >/dev/null 2>&1 ||
    fail "could not fetch HEAD from $bundle into $bare"
  git -C "$bare" update-ref refs/heads/main "$pinned" ||
    fail "could not set refs/heads/main to $pinned in $bare"
  git -C "$bare" symbolic-ref HEAD refs/heads/main ||
    fail "could not point HEAD at refs/heads/main in $bare"
}

# Reuse the already-materialized dependency checkouts when present so repeated runs do not
# re-fetch dependencies or replay their build jobs; otherwise materialize the tracked fixture
# bundles into a stable per-package mirror cache (persisted under gitignored `.lake/`) so the
# mirror URL does not change from run to run. Reuse requires each checkout's HEAD to match the
# pinned revision so a stale pin materialization is refreshed instead of reused.
quic_pin_rev="1dedd4dd56bb7dcdd9072ad612bf157817d77ae8"
leanin_pin_rev="10af664b9d93b25d63bb23b7f5d16472c01a5964"
tls_pin_rev="d6496a88f9a08288b9fb418a40144095175deb86"
crypto_pin_rev="8541e02454cc9202f4bc681607d2ef726efc6662"
checkout_at() {
  local dir="$1" pinned="$2" current
  [ -d "$dir/.git" ] || return 1
  current="$(git -C "$dir" rev-parse HEAD 2>/dev/null || true)"
  [ "$current" = "$pinned" ]
}
mirror_root="$pkg/.lake/offline-mirrors"
if [ -f "$pkg/.lake/packages/quic-driver/packages/quic-driver/lakefile.lean" ] &&
  [ -f "$pkg/.lake/packages/leanin/leanin-core/lakefile.lean" ] &&
  checkout_at "$pkg/.lake/packages/quic-driver" "$quic_pin_rev" &&
  checkout_at "$pkg/.lake/packages/leanin" "$leanin_pin_rev" &&
  checkout_at "$pkg/.lake/packages/tls" "$tls_pin_rev" &&
  checkout_at "$pkg/.lake/packages/sc-crypto-ffi" "$crypto_pin_rev"; then
  (cd "$root/$pkg" && env GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    GIT_ALLOW_PROTOCOL=file GIT_TERMINAL_PROMPT=0 lake build transport-quic-bench) >&2 ||
    fail "offline build of transport-quic-bench failed"
else
  mkdir -p "$root/$mirror_root" || fail "could not create the offline mirror cache"
  bare_crypto="$root/$mirror_root/sc-crypto-lean.git"
  bare_tls="$root/$mirror_root/sc-tls-lean.git"
  bare_leanin="$root/$mirror_root/leanin.git"
  bare_quic="$root/$mirror_root/leanin-quic.git"

  ensure_tagged_bare() {
    local bare="$1" bundle="$2" tag="$3" pinned="$4"
    if [ -d "$bare" ]; then
      local current
      current="$(git -C "$bare" rev-parse refs/heads/main 2>/dev/null || true)"
      if [ "$current" = "$pinned" ]; then return 0; fi
      rm -rf "$bare"
    fi
    prepare_tagged_bare "$bare" "$bundle" "$tag" "$pinned"
  }
  ensure_quic_bare() {
    local bare="$1" bundle="$2" pinned="$3"
    if [ -d "$bare" ]; then
      local current
      current="$(git -C "$bare" rev-parse refs/heads/main 2>/dev/null || true)"
      if [ "$current" = "$pinned" ]; then return 0; fi
      rm -rf "$bare"
    fi
    prepare_quic_bare "$bare" "$bundle" "$pinned"
  }
  ensure_tagged_bare "$bare_crypto" "$root/$crypto_bundle" "v0.2.0" "$crypto_pin_rev"
  ensure_tagged_bare "$bare_tls" "$root/$tls_bundle" "v0.9.0" "$tls_pin_rev"
  ensure_tagged_bare "$bare_leanin" "$root/$leanin_bundle" "v0.34.2" "$leanin_pin_rev"
  ensure_quic_bare "$bare_quic" "$root/$quic_bundle" "$quic_pin_rev"

  rewrite_git_env=(
    env
    GIT_CONFIG_COUNT=4
    GIT_CONFIG_KEY_0="url.file://$bare_crypto.insteadOf"
    GIT_CONFIG_VALUE_0="https://github.com/scidonia/sc-crypto-lean.git"
    GIT_CONFIG_KEY_1="url.file://$bare_tls.insteadOf"
    GIT_CONFIG_VALUE_1="https://github.com/scidonia/sc-tls-lean.git"
    GIT_CONFIG_KEY_2="url.file://$bare_leanin.insteadOf"
    GIT_CONFIG_VALUE_2="https://github.com/scidonia/leanin.git"
    GIT_CONFIG_KEY_3="url.file://$bare_quic.insteadOf"
    GIT_CONFIG_VALUE_3="https://github.com/scidonia/leanin-quic.git"
    GIT_CONFIG_GLOBAL=/dev/null
    GIT_CONFIG_NOSYSTEM=1
    GIT_ALLOW_PROTOCOL=file
    GIT_TERMINAL_PROMPT=0
  )
  (cd "$root/$pkg" && "${rewrite_git_env[@]}" lake build transport-quic-bench) >&2 ||
    fail "offline build of transport-quic-bench failed"
fi

bench_bin="$root/$pkg/.lake/build/bin/transport-quic-bench"
[ -x "$bench_bin" ] || fail "built benchmark executable is missing: $bench_bin"

out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd)" ||
  fail "failed to create --out directory: $out_dir"
rows_all="$work_dir/rows.txt"
peer_rows="$work_dir/peer-rows.txt"
: >"$rows_all" || fail "could not create temporary row buffer"
: >"$peer_rows" || fail "could not create temporary peer row buffer"

peer_ticks() {
  awk '{ sub(/^.*\) /, ""); print $12 + $13 }' "/proc/$1/stat" 2>/dev/null
}

peer_vmhwm_kib() {
  awk '/^VmHWM:/ { print $2; exit }' "/proc/$1/status" 2>/dev/null
}

stop_peer() {
  eval "exec 9>&-" 2>/dev/null || true
  if [ -n "${peer_pid:-}" ]; then
    local i=0
    while kill -0 "$peer_pid" 2>/dev/null && [ "$i" -lt 200 ]; do
      sleep 0.05
      i=$((i + 1))
    done
    if kill -0 "$peer_pid" 2>/dev/null; then
      kill "$peer_pid" 2>/dev/null || true
      sleep 0.1
      kill -9 "$peer_pid" 2>/dev/null || true
    fi
    wait "$peer_pid" 2>/dev/null || true
    peer_pid=""
  fi
}

run_client() {
  local round="$1" out_path="$2" err_path="$3"
  local -a prefix=()
  if [ -n "$client_cpus" ]; then prefix=(taskset -c "$client_cpus"); fi
  "${prefix[@]}" timeout --kill-after=5s "${timeout_seconds}s" \
    "$bench_bin" --role client --port "$port" --host localhost --ca "$certs_dir/ca.crt" \
    --client-cert "$certs_dir/client.crt" --client-key "$certs_dir/client.key" \
    --scenarios "$scenarios_csv" --requests "$requests" --large-mib "$large_mib_arg" \
    --idle-ms "$idle_ms" --round "$round" --warmup 0 >"$out_path" 2>"$err_path"
}

summary_value() {
  local key="$1" line="$2"
  local token
  for token in $line; do
    case "$token" in
    "$key"=*)
      printf '%s' "${token#*=}"
      return 0
      ;;
    esac
  done
  return 1
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

peer_prefix=()
if [ -n "$peer_cpus" ]; then peer_prefix=(taskset -c "$peer_cpus"); fi

for ((round = 1; round <= rounds; round++)); do
  peer_out="$out_dir_abs/round${round}-peer.out"
  peer_err="$out_dir_abs/round${round}-peer.err"
  client_out="$out_dir_abs/round${round}-client.out"
  client_err="$out_dir_abs/round${round}-client.err"
  rm -f -- "$peer_out" "$peer_err" "$client_out" "$client_err"

  peer_in="$work_dir/peer-in-${round}"
  rm -f -- "$peer_in"
  mkfifo "$peer_in" || fail "could not create peer stdin FIFO"
  exec 9<>"$peer_in" || fail "could not open peer stdin FIFO"
  "${peer_prefix[@]}" "$bench_bin" --role peer 9>&- <"$peer_in" >"$peer_out" 2>"$peer_err" &
  peer_pid=$!
  port=""
  for ((attempt = 0; attempt < 400; attempt++)); do
    port="$(sed -n 's/^port=\([0-9][0-9]*\)$/\1/p' "$peer_out" 2>/dev/null | head -n 1)"
    if [ -n "$port" ]; then break; fi
    if ! kill -0 "$peer_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$port" ] || ! [[ $port =~ ^[1-9][0-9]*$ ]] || [ "$port" -gt 65535 ]; then
    cat "$peer_err" >&2 2>/dev/null || true
    stop_peer
    fail "peer did not announce a valid port for round $round"
  fi

  for ((w = 0; w < warmup; w++)); do
    if ! run_client "$round" "$work_dir/warmup-${round}-${w}.out" "$work_dir/warmup-${round}-${w}.err"; then
      cat "$work_dir/warmup-${round}-${w}.err" >&2 || true
      stop_peer
      fail "warmup client failed for round $round (pass $w)"
    fi
  done

  peer_ticks_before="$(peer_ticks "$peer_pid")"
  [[ $peer_ticks_before =~ ^[0-9]+$ ]] || {
    stop_peer
    fail "could not read peer CPU ticks before the measured pass for round $round"
  }
  peer_rss_before="$(peer_vmhwm_kib "$peer_pid")"
  [[ $peer_rss_before =~ ^[0-9]+$ ]] || peer_rss_before=0

  if ! run_client "$round" "$client_out" "$client_err"; then
    cat "$client_err" >&2 || true
    stop_peer
    cat "$peer_err" >&2 2>/dev/null || true
    grep '^h3bench-peer ' "$peer_out" >&2 2>/dev/null || true
    fail "measured client failed for round $round"
  fi

  peer_ticks_after="$(peer_ticks "$peer_pid")"
  [[ $peer_ticks_after =~ ^[0-9]+$ ]] || {
    stop_peer
    fail "could not read peer CPU ticks after the measured pass for round $round"
  }
  peer_rss_after="$(peer_vmhwm_kib "$peer_pid")"
  [[ $peer_rss_after =~ ^[0-9]+$ ]] || peer_rss_after=0
  if [ "$peer_rss_after" -lt "$peer_rss_before" ]; then peer_rss_after="$peer_rss_before"; fi
  peer_ticks_before="$(clean_meta "$peer_ticks_before")"
  peer_ticks_after="$(clean_meta "$peer_ticks_after")"

  stop_peer

  # Validate the client rows: stdout contains only `h3bench` rows.
  row_count=0
  saw_bad=0
  while IFS= read -r line || [ -n "$line" ]; do
    [ -n "$line" ] || continue
    case "$line" in
    "h3bench "*) ;;
    *)
      printf '%s\n' "run-h3-client-bench: unexpected client stdout line: $line" >&2
      saw_bad=1
      ;;
    esac
    row_count=$((row_count + 1))
  done <"$client_out"
  [ "$saw_bad" -eq 0 ] || fail "client stdout contained non-row output for round $round"
  [ "$row_count" -gt 0 ] || fail "client produced no h3bench rows for round $round"
  cat "$client_out" >>"$rows_all" || fail "could not append client rows"

  if [ "$peer_ticks_after" -lt "$peer_ticks_before" ]; then
    peer_ticks_after="$peer_ticks_before"
  fi
  peer_cpu_delta=$((peer_ticks_after - peer_ticks_before))
  peer_cpu_s="$(format_cpu_seconds "$peer_cpu_delta")"

  summary_line="$(grep '^h3bench-peer ' "$peer_out" | tail -n 1)"
  [ -n "$summary_line" ] || {
    cat "$peer_err" >&2 2>/dev/null || true
    fail "peer produced no h3bench-peer summary for round $round"
  }
  for key in accepted_connections requests request_body_bytes response_body_bytes resets stops; do
    value="$(summary_value "$key" "$summary_line")" || fail "peer summary missing $key for round $round"
    [[ $value =~ ^(0|[1-9][0-9]*)$ ]] || fail "peer summary $key is not a non-negative integer: $value"
    case "$key" in
    accepted_connections) accepted_connections="$value" ;;
    requests) peer_requests="$value" ;;
    request_body_bytes) peer_request_body_bytes="$value" ;;
    response_body_bytes) peer_response_body_bytes="$value" ;;
    resets) peer_resets="$value" ;;
    stops) peer_stops="$value" ;;
    esac
  done
  peer_row="h3bench-peer round=$round accepted_connections=$accepted_connections requests=$peer_requests request_body_bytes=$peer_request_body_bytes response_body_bytes=$peer_response_body_bytes resets=$peer_resets stops=$peer_stops peer_cpu_s=$peer_cpu_s peer_rss_peak_kib=$peer_rss_after"
  printf '%s\n' "$peer_row" >>"$peer_rows" || fail "could not append peer row"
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
if [ -z "$peer_cpus" ] && [ -z "$client_cpus" ]; then
  pinning_val="none"
else
  pinning_val="peer=${peer_cpus:-none};client=${client_cpus:-none}"
fi
cadence_val="re-measure when the TransportQuic adapter, Http.H3/QPACK engine, leanin-quic pin, or the benchmark peer/driver changes"
caveat_val="same-host loopback client and benchmark-owned peer; native executable; run-time generated loopback certificates; QPACK encoder static-table/literal-only; one owner lane; loopback peer is not an independent HTTP/3 implementation; values are recorded and never asserted as thresholds"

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
meta_vals[leanin_quic_pin]="$quic_pin"
meta_vals[leanin_pin]="$leanin_pin"
meta_vals[sc_tls_pin]="$sc_tls_pin"
meta_vals[sc_crypto_pin]="$sc_crypto_pin"
meta_vals[pin_status]="$pin_status"
meta_vals[pinning]="$pinning_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[rounds]="$rounds"
meta_vals[warmup]="$warmup"
meta_vals[scenarios]="$scenarios_csv"
meta_vals[execution]="native"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
  leanin_quic_pin leanin_pin sc_tls_pin sc_crypto_pin pin_status pinning load_before
  load_after rounds warmup scenarios execution out_dir cadence caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  meta_lines+=("h3bench-meta $key=${meta_vals[$key]}")
done

metadata_file="$out_dir_abs/metadata.txt"
rows_file="$out_dir_abs/rows.txt"
{
  printf '%s\n' "${meta_lines[@]}"
} >"$metadata_file" || fail "could not write $metadata_file"
{
  cat "$rows_all"
  cat "$peer_rows"
} >"$rows_file" || fail "could not write $rows_file"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read $rows_file"

exit 0
