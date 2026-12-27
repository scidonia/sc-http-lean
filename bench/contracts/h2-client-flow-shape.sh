#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the mixed HTTP/2 and HTTP/1.1 loopback client benchmark harness, peer,
# driver, and recorded docs section agree with the documented process and row
# boundary.
#
# Actor: a caller running bench/scripts/run-client-h2-mixed-bench.sh from the
# repository root inside the dev shell, and a reader of docs/PERFORMANCE.md.
# Boundary: CLI arguments, stdout/stderr/exit status, the fixed-key `h2mixmeta`
# and `h2mix` rows, raw files under --out, loopback peers on 127.0.0.1 ephemeral
# ports, temporary directory and process cleanup, and the recorded mixed
# benchmark section in docs/PERFORMANCE.md. No Lean private state is read and no
# measured throughput, latency, CPU or RSS value is asserted.
# Outcome: `--help` exits 0 without build, compile, certificate, peer or temp
# work; invalid CLI options refuse nonzero with a diagnostic before any work;
# same-run positive and negative controls prove the row/meta parsers, claim
# detectors, temp/cert/process detectors first; a bounded loopback dry run under
# the shared heavy lock emits the fixed-order metadata block and one fixed-order
# `h2mix <key>=<value>` row per selected arm with exact arithmetic relations,
# raw files, peer accepts, and no leftover temp directory, cert, or peer process;
# docs/PERFORMANCE.md carries the recorded mixed benchmark section, provenance,
# command and absence guards. The dry-run section acquires the shared heavy lock
# with a bounded wait (H2MIX_SHAPE_LOCK_WAIT, default 300 s) and fails when the
# lock remains unavailable so a green run never skips it.
# Run from the repository root.
set -u

fail=0
fail_count=0
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  fail=1
  fail_count=$((fail_count + 1))
}

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)" || {
  printf 'FAIL: cannot resolve the repository root\n' >&2
  exit 1
}
cd "$repo_root" || {
  printf 'FAIL: cannot enter repository root\n' >&2
  exit 1
}
bash_bin="$(command -v bash)" || {
  printf 'FAIL: bash not found\n' >&2
  exit 1
}

contract_tmp="$(mktemp -d "${TMPDIR:-/tmp}/h2-client-flow-shape.XXXXXX")" || {
  printf 'FAIL: cannot create a temporary directory\n' >&2
  exit 1
}
cleanup_contract_tmp() {
  rm -rf -- "$contract_tmp"
}
trap cleanup_contract_tmp EXIT INT TERM

harness_script="$repo_root/bench/scripts/run-client-h2-mixed-bench.sh"
peer_source="$repo_root/bench/scripts/http2-mixed-peer.c"
driver_source="$repo_root/bench/scripts/client-h2-mixed-driver.lean"
shape_script="$repo_root/bench/contracts/h2-client-flow-shape.sh"
performance_doc="$repo_root/docs/PERFORMANCE.md"

META_KEY_LIST="timestamp host kernel arch nproc cpu_model lean_version git_head leanin_pin sc_tls_pin pinning load_before load_after arms workers max_connections concurrency requests large_sizes_mib rounds warmup certs public_network execution out_dir script_sha256 driver_sha256 peer_sha256 cadence caveat"
declare -a META_KEYS=()
read -r -a META_KEYS <<<"$META_KEY_LIST"
ROW_KEY_LIST="workload route protocol workers concurrency max_connections pending_limit requests completed failed body_bytes total_bytes wall_s mib_per_s requests_per_s ttfb_p50_us ttfb_p99_us p50_us p99_us pieces_per_stream piece_count rss_before_kib rss_after_kib rss_peak_kib client_cpu_s cpu_s_per_mib large_active_small_done large_small_max_gap_us large_pieces_during_small coalesce_chunk_size h2_stream_window h2_connection_window h2_update_threshold execution connections max_active peer_h2_streams peer_h1_requests peer_bytes"

declare -A META=()
declare -A ROW=()
why=""

# --- Claim and path-text detectors, with same-run controls below ---

file_matches_regex() {
  local file="$1" regex="$2"
  tr '\n' ' ' <"$file" | tr -s '[:space:]' ' ' | grep -qiP -- "$regex"
}

# Split flattened prose into clauses on sentence punctuation, semicolons,
# commas, and coordinating conjunctions, and test each clause only when the
# clause itself carries no negation.
file_has_unnegated_clause() {
  local file="$1" regex="$2" clause
  local -a clauses=()
  mapfile -t clauses < <(
    tr '\n' ' ' <"$file" |
      tr -s '[:space:]' ' ' |
      sed -E 's/([.!?;]+|,)|[[:space:]]+(and|but)[[:space:]]+/\n/g'
  )
  for clause in "${clauses[@]}"; do
    clause="${clause#"${clause%%[![:space:]]*}"}"
    clause="${clause%"${clause##*[![:space:]]}"}"
    [ -n "$clause" ] || continue
    grep -qiP -- '\b(no|not|never|without|none)\b' <<<"$clause" && continue
    grep -qiP -- "$regex" <<<"$clause" && return 0
  done
  return 1
}

guard_threshold_claim() {
  file_has_unnegated_clause "$1" '(\b(row|rows|result|results|benchmark|benchmarks|upload|download|throughput|latency|handshake|req_per_s|mib_per_s|p50_us|p99_us|ttfb_p50_us|ttfb_p99_us|cpu_s_per_mib|cpu|rss)\b[^.]{0,100}\b(must|should|shall) (?!not\b)(be|stay|remain) (above|below|under|at least|at most|over|exceed)\b|\b(must|should|shall) (?!not\b)(be|stay|remain) (above|below|under|at least|at most|over|exceed)\b[^.]{0,100}\b(MiB/s|req/s|µs|us|ms|ns|%|threshold)\b|\bfails? (when|if)\b[^.]{0,160}\b(above|below|under|at least|at most)\b)'
}

guard_public_network_claim() {
  file_has_unnegated_clause "$1" '(\b(runs?|benchmarks?|measures?|executes?) (over|on|against|through) (a |an |the )?(public (network|internet)|remote public)|\bpublic (network|internet)\b[^.]{0,80}\b(HTTP/[23] )?(server|endpoint)\b|\bpublic\s+(HTTP/[23]\s+)?(server|endpoint)\b)'
}

contains_literal() {
  grep -qF -- "$2" "$1"
}

contains_regex() {
  file_matches_regex "$1" "$2"
}

# --- Keyed row and metadata parsers ---

# shellcheck disable=SC2034
parse_row_tokens() {
  local line="$1" expected="$2" out_name="$3"
  local -n out="$out_name"
  local -a keys=() toks=()
  local rest tok key val i
  case "$line" in
  "h2mix "*) ;;
  *) return 1 ;;
  esac
  [[ $line != *$'\t'* ]] || return 1
  [[ $line != *"  "* ]] || return 1
  [[ $line != *" " ]] || return 1
  rest="${line#h2mix }"
  read -r -a keys <<<"$expected"
  read -r -a toks <<<"$rest"
  [ "${#toks[@]}" -eq "${#keys[@]}" ] || return 1
  out=()
  for ((i = 0; i < ${#keys[@]}; i++)); do
    tok="${toks[$i]}"
    case "$tok" in
    *=*) ;;
    *) return 1 ;;
    esac
    key="${tok%%=*}"
    val="${tok#*=}"
    [ "$key" = "${keys[$i]}" ] || return 1
    [ -n "$val" ] || return 1
    out["$key"]="$val"
  done
  return 0
}

parse_row_line() {
  parse_row_tokens "$1" "$ROW_KEY_LIST" ROW
}

parse_meta_block_file() {
  local file="$1"
  local line value i=0 expected rest
  META=()
  while IFS= read -r line || [ -n "$line" ]; do
    [ "$i" -lt "${#META_KEYS[@]}" ] || return 1
    case "$line" in
    "h2mixmeta "*) ;;
    *) return 1 ;;
    esac
    expected="${META_KEYS[$i]}"
    rest="${line#h2mixmeta }"
    case "$rest" in
    "$expected="*) ;;
    *) return 1 ;;
    esac
    value="${rest#"$expected"=}"
    [ -n "$value" ] || return 1
    META["$expected"]="$value"
    i=$((i + 1))
  done <"$file"
  [ "$i" -eq "${#META_KEYS[@]}" ]
}

# --- Field grammar and structural-relation validators ---

validate_meta_values() {
  why=""
  local k
  [[ ${META[nproc]} =~ ^[1-9][0-9]*$ ]] || {
    why="nproc is not a positive integer"
    return 1
  }
  [[ ${META[load_before]} =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    why="load_before is not a non-negative decimal"
    return 1
  }
  [[ ${META[load_after]} =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    why="load_after is not a non-negative decimal"
    return 1
  }
  [[ ${META[timestamp]} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] || {
    why="timestamp is not UTC ISO-8601 seconds"
    return 1
  }
  [[ ${META[git_head]} =~ ^[0-9a-f]{40}$ ]] || {
    why="git_head is not 40 lowercase hex digits"
    return 1
  }
  for k in script_sha256 driver_sha256 peer_sha256; do
    [[ ${META[$k]} =~ ^[0-9a-f]{64}$ ]] || {
      why="$k is not 64 lowercase hex digits"
      return 1
    }
  done
  [[ ${META[rounds]} =~ ^[1-9][0-9]*$ ]] || {
    why="rounds is not a positive integer"
    return 1
  }
  [[ ${META[warmup]} =~ ^[0-9]+$ ]] || {
    why="warmup is not a non-negative integer"
    return 1
  }
  [ "${META[certs]}" = "generated" ] || {
    why="certs=${META[certs]} (expected generated)"
    return 1
  }
  [ "${META[public_network]}" = "none" ] || {
    why="public_network=${META[public_network]} (expected none)"
    return 1
  }
  [ "${META[execution]}" = "interpreted" ] || {
    why="execution=${META[execution]} (expected interpreted)"
    return 1
  }
  for k in host kernel arch cpu_model lean_version leanin_pin sc_tls_pin pinning arms \
    workers max_connections concurrency requests large_sizes_mib out_dir cadence caveat; do
    [ -n "${META[$k]}" ] || {
      why="$k is empty"
      return 1
    }
  done
  for k in leanin_pin sc_tls_pin; do
    [ "${META[$k]}" != "unknown" ] || {
      why="$k is unknown"
      return 1
    }
  done
  return 0
}

validate_row_grammar() {
  why=""
  local k
  for k in workers concurrency max_connections pending_limit requests completed failed \
    body_bytes total_bytes piece_count rss_before_kib rss_after_kib \
    rss_peak_kib large_active_small_done large_pieces_during_small coalesce_chunk_size \
    h2_stream_window h2_connection_window h2_update_threshold connections max_active \
    peer_h2_streams peer_h1_requests peer_bytes; do
    [[ ${ROW[$k]} =~ ^[0-9]+$ ]] || {
      why="$k is not a non-negative integer"
      return 1
    }
  done
  for k in wall_s mib_per_s requests_per_s ttfb_p50_us ttfb_p99_us p50_us p99_us \
    pieces_per_stream client_cpu_s cpu_s_per_mib large_small_max_gap_us; do
    [[ ${ROW[$k]} =~ ^[0-9]+\.[0-9]{3}$ ]] || {
      why="$k is not a non-negative three-decimal value"
      return 1
    }
  done
  case "${ROW[workload]}" in
  blob-small | blob-large | cosmos-h2 | cosmos-h1 | mixed | coalesce) ;;
  *)
    why="workload=${ROW[workload]}"
    return 1
    ;;
  esac
  case "${ROW[route]}" in
  h1 | h2 | mixed) ;;
  *)
    why="route=${ROW[route]}"
    return 1
    ;;
  esac
  case "${ROW[protocol]}" in
  none | http1 | h2 | mixed) ;;
  *)
    why="protocol=${ROW[protocol]}"
    return 1
    ;;
  esac
  [ "${ROW[execution]}" = "interpreted" ] || {
    why="execution=${ROW[execution]}"
    return 1
  }
  case "${ROW[workers]}" in
  1 | 2 | 4 | 8) ;;
  *)
    why="workers=${ROW[workers]} is not 1, 2, 4 or 8"
    return 1
    ;;
  esac
  [ "$((10#${ROW[concurrency]}))" -ge 1 ] && [ "$((10#${ROW[concurrency]}))" -le 4096 ] || {
    why="concurrency out of range"
    return 1
  }
  [ "$((10#${ROW[max_connections]}))" -ge 1 ] &&
    [ "$((10#${ROW[max_connections]}))" -le 1024 ] || {
    why="max_connections out of range"
    return 1
  }
  [ "$((10#${ROW[pending_limit]}))" -ge 1 ] || {
    why="pending_limit is not positive"
    return 1
  }
  [ "$((10#${ROW[requests]}))" -ge 1 ] || {
    why="requests is not positive"
    return 1
  }
  case "${ROW[coalesce_chunk_size]}" in
  0 | 65536) ;;
  *)
    why="coalesce_chunk_size=${ROW[coalesce_chunk_size]}"
    return 1
    ;;
  esac
  [ "$((10#${ROW[h2_stream_window]}))" -ge 1 ] || {
    why="h2_stream_window is not positive"
    return 1
  }
  [ "$((10#${ROW[h2_connection_window]}))" -ge 65535 ] || {
    why="h2_connection_window is below 65535"
    return 1
  }
  [ "$((10#${ROW[completed]} + 10#${ROW[failed]}))" -eq "$((10#${ROW[requests]}))" ] || {
    why="completed+failed != requests"
    return 1
  }
  [ "$((10#${ROW[total_bytes]}))" -eq "$((10#${ROW[body_bytes]}))" ] || {
    why="total_bytes != body_bytes"
    return 1
  }
  [ "$((10#${ROW[p50_us]%.*}))" -le "$((10#${ROW[p99_us]%.*}))" ] || {
    why="p50_us > p99_us"
    return 1
  }
  [ "$((10#${ROW[ttfb_p50_us]%.*}))" -le "$((10#${ROW[ttfb_p99_us]%.*}))" ] || {
    why="ttfb_p50_us > ttfb_p99_us"
    return 1
  }
  [ "$((10#${ROW[ttfb_p50_us]%.*}))" -le "$((10#${ROW[p50_us]%.*}))" ] || {
    why="ttfb_p50_us > p50_us"
    return 1
  }
  [ "$((10#${ROW[ttfb_p99_us]%.*}))" -le "$((10#${ROW[p99_us]%.*}))" ] || {
    why="ttfb_p99_us > p99_us"
    return 1
  }
  if [ "$((10#${ROW[completed]}))" -gt 0 ]; then
    [ "$((10#${ROW[connections]}))" -gt 0 ] || {
      why="connections is zero while completed is positive"
      return 1
    }
    [ "$((10#${ROW[peer_bytes]}))" -gt 0 ] || {
      why="peer_bytes is zero while completed is positive"
      return 1
    }
    case "${ROW[route]}" in
    h1)
      [ "${ROW[protocol]}" = "http1" ] || {
        why="route h1 with protocol ${ROW[protocol]}"
        return 1
      }
      [ "$((10#${ROW[peer_h1_requests]}))" -gt 0 ] || {
        why="route h1 with zero peer_h1_requests"
        return 1
      }
      ;;
    h2)
      [ "${ROW[protocol]}" = "h2" ] || {
        why="route h2 with protocol ${ROW[protocol]}"
        return 1
      }
      [ "$((10#${ROW[peer_h2_streams]}))" -gt 0 ] || {
        why="route h2 with zero peer_h2_streams"
        return 1
      }
      ;;
    mixed)
      [ "${ROW[protocol]}" = "mixed" ] || {
        why="route mixed with protocol ${ROW[protocol]}"
        return 1
      }
      [ "$((10#${ROW[peer_h1_requests]}))" -gt 0 ] &&
        [ "$((10#${ROW[peer_h2_streams]}))" -gt 0 ] || {
        why="route mixed missing one peer observation"
        return 1
      }
      ;;
    esac
  fi
  local max_conn_bound=$((10#${ROW[workers]} * (10#${ROW[max_connections]} + 1)))
  [ "$((10#${ROW[connections]}))" -le "$max_conn_bound" ] || {
    why="connections exceeds workers*(max_connections+1)"
    return 1
  }
  [ "$((10#${ROW[max_active]}))" -le "$((10#${ROW[connections]}))" ] || {
    why="max_active > connections"
    return 1
  }
  if [ "$((10#${ROW[body_bytes]}))" -eq 0 ]; then
    [ "${ROW[mib_per_s]}" = "0.000" ] || {
      why="body_bytes=0 but mib_per_s=${ROW[mib_per_s]}"
      return 1
    }
    [ "${ROW[cpu_s_per_mib]}" = "0.000" ] || {
      why="body_bytes=0 but cpu_s_per_mib=${ROW[cpu_s_per_mib]}"
      return 1
    }
  fi
  if [ "$((10#${ROW[completed]}))" -eq 0 ]; then
    [ "${ROW[requests_per_s]}" = "0.000" ] || {
      why="completed=0 but requests_per_s=${ROW[requests_per_s]}"
      return 1
    }
    [ "${ROW[pieces_per_stream]}" = "0.000" ] || {
      why="completed=0 but pieces_per_stream=${ROW[pieces_per_stream]}"
      return 1
    }
  fi
  return 0
}

# --- Same-run schema, detector and cleanup controls (before repository inspection) ---

before=$fail_count
schema_tmp="$contract_tmp/schema-probe"
mkdir -p "$schema_tmp" || fail "cannot create schema control directory"

cat >"$schema_tmp/meta-ok.txt" <<'EOF'
h2mixmeta timestamp=2026-01-02T03:04:05Z
h2mixmeta host=control-host
h2mixmeta kernel=6.1.0-control
h2mixmeta arch=x86_64
h2mixmeta nproc=8
h2mixmeta cpu_model=Example CPU Model 9000
h2mixmeta lean_version=Lean (version 4.35.0, x86_64-linux)
h2mixmeta git_head=0123456789abcdef0123456789abcdef01234567
h2mixmeta leanin_pin=v0.34.1
h2mixmeta sc_tls_pin=v0.9.0
h2mixmeta pinning=none
h2mixmeta load_before=0.50
h2mixmeta load_after=0.55
h2mixmeta arms=blob-small-h1-c16-mc4,cosmos-h2-tuned-c2
h2mixmeta workers=4
h2mixmeta max_connections=4
h2mixmeta concurrency=16,2
h2mixmeta requests=2
h2mixmeta large_sizes_mib=1
h2mixmeta rounds=1
h2mixmeta warmup=0
h2mixmeta certs=generated
h2mixmeta public_network=none
h2mixmeta execution=interpreted
h2mixmeta out_dir=/tmp/control-out
h2mixmeta script_sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
h2mixmeta driver_sha256=1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
h2mixmeta peer_sha256=2123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
h2mixmeta cadence=re-measure when the H2 client flow-control path changes
h2mixmeta caveat=loopback workstation diagnostics; no thresholds
EOF
awk 'NR == 1 { line = $0; next } NR == 2 { print $0; print line; next } { print }' \
  "$schema_tmp/meta-ok.txt" >"$schema_tmp/meta-swapped.txt"
sed '5d' "$schema_tmp/meta-ok.txt" >"$schema_tmp/meta-missing.txt"
{
  cat "$schema_tmp/meta-ok.txt"
  printf 'h2mixmeta extra=1\n'
} >"$schema_tmp/meta-extra.txt"
sed '1s/^h2mixmeta /h2mixmeta/' "$schema_tmp/meta-ok.txt" >"$schema_tmp/meta-no-space.txt"

if ! { parse_meta_block_file "$schema_tmp/meta-ok.txt" && validate_meta_values; }; then
  fail "schema control: well-formed meta sample did not pass ($why)"
fi
for bad in meta-swapped meta-missing meta-extra meta-no-space; do
  if parse_meta_block_file "$schema_tmp/$bad.txt"; then
    fail "schema control: $bad meta sample passed"
  fi
done

row_ok='h2mix workload=blob-small route=h1 protocol=http1 workers=4 concurrency=16 max_connections=4 pending_limit=64 requests=2 completed=2 failed=0 body_bytes=8192 total_bytes=8192 wall_s=0.012 mib_per_s=0.650 requests_per_s=165.000 ttfb_p50_us=0.000 ttfb_p99_us=0.000 p50_us=10.000 p99_us=20.000 pieces_per_stream=0.000 piece_count=0 rss_before_kib=10000 rss_after_kib=11000 rss_peak_kib=12000 client_cpu_s=0.001 cpu_s_per_mib=0.125 large_active_small_done=0 large_small_max_gap_us=0.000 large_pieces_during_small=0 coalesce_chunk_size=0 h2_stream_window=65535 h2_connection_window=65535 h2_update_threshold=0 execution=interpreted connections=1 max_active=1 peer_h2_streams=0 peer_h1_requests=2 peer_bytes=9000'

if ! { parse_row_line "$row_ok" && validate_row_grammar; }; then
  fail "schema control: well-formed row sample did not pass ($why)"
fi

expect_row_reject() {
  local label="$1" line="$2"
  if parse_row_line "$line" && validate_row_grammar; then
    fail "schema control: $label row sample passed"
  fi
}

expect_row_reject prefix-bug "${row_ok/h2mix /h2mix}"
expect_row_reject swapped-order "${row_ok/requests=2 completed=2 failed=0/requests=2 failed=0 completed=2}"
expect_row_reject missing-key "${row_ok/ failed=0/}"
expect_row_reject extra-key "${row_ok} extra=1"
expect_row_reject bad-sum "${row_ok/requests=2 /requests=3 }"
expect_row_reject p50-above-p99 "${row_ok/p50_us=10.000 p99_us=20.000/p50_us=30.000 p99_us=20.000}"
expect_row_reject ttfb-above-p99 "${row_ok/ttfb_p99_us=0.000/ttfb_p99_us=30.000}"
expect_row_reject total-bytes-mismatch "${row_ok/total_bytes=8192/total_bytes=9000}"
expect_row_reject zero-connections "${row_ok/connections=1 max_active=1/connections=0 max_active=0}"
expect_row_reject zero-peer-bytes "${row_ok/peer_bytes=9000/peer_bytes=0}"
expect_row_reject native-execution "${row_ok/execution=interpreted/execution=native}"
expect_row_reject short-float "${row_ok/wall_s=0.012/wall_s=0.01}"
expect_row_reject wrong-protocol "${row_ok/protocol=http1/protocol=h2}"
expect_row_reject routes-contained "${row_ok/blob-small route=h1/not-a-workload route=h1}"

printf '%s\n' 'Measured values are recorded and no thresholds are asserted.' \
  >"$schema_tmp/clean-threshold.txt"
printf '%s\n' 'No measured row must stay above a threshold.' \
  >"$schema_tmp/clean-threshold-negated.txt"
printf '%s\n' 'The upload row must stay above 100 MiB/s.' \
  >"$schema_tmp/dirty-threshold.txt"
printf '%s\n' 'The benchmark runs loopback-only on 127.0.0.1 and uses no public network.' \
  >"$schema_tmp/clean-public.txt"
printf '%s\n' 'No public network or remote server is used' \
  >"$schema_tmp/clean-public-negated.txt"
printf '%s\n' "No public network is contacted; real Azure/Cosmos server numbers stay tv-fuse's side" \
  >"$schema_tmp/clean-public-negated-server.txt"
printf '%s\n' 'The benchmark runs against a public internet HTTP/2 server.' \
  >"$schema_tmp/dirty-public.txt"
printf '%s\n' 'The runner uses no cache and the benchmark must stay above 100 MiB/s.' \
  >"$schema_tmp/dirty-threshold-beside-negation.txt"
printf '%s\n' 'With no cache, the benchmark runs against a public internet server.' \
  >"$schema_tmp/dirty-public-negation-comma.txt"
printf '%s\n' 'The benchmark does not use loopback and runs over a public network.' \
  >"$schema_tmp/dirty-public-loopback-and.txt"
printf '%s\n' 'It is measured on a public HTTP/2 endpoint.' \
  >"$schema_tmp/dirty-public-http2-endpoint.txt"

if guard_threshold_claim "$schema_tmp/dirty-threshold.txt"; then
  :
else
  fail "self-control: threshold-claim detector did not reject dirty text"
fi
if guard_threshold_claim "$schema_tmp/clean-threshold.txt"; then
  fail "self-control: threshold-claim detector rejected clean text"
fi
if guard_threshold_claim "$schema_tmp/clean-threshold-negated.txt"; then
  fail "self-control: threshold-claim detector rejected negated clean text"
fi
if guard_public_network_claim "$schema_tmp/dirty-public.txt"; then
  :
else
  fail "self-control: public-network detector did not reject dirty text"
fi
if guard_public_network_claim "$schema_tmp/clean-public.txt"; then
  fail "self-control: public-network detector rejected clean text"
fi
if guard_public_network_claim "$schema_tmp/clean-public-negated.txt"; then
  fail "self-control: public-network detector rejected negated clean text"
fi
if guard_public_network_claim "$schema_tmp/clean-public-negated-server.txt"; then
  fail "self-control: public-network detector rejected negated clean text with server mention"
fi
if guard_threshold_claim "$schema_tmp/dirty-threshold-beside-negation.txt"; then
  :
else
  fail "self-control: threshold-claim detector missed claim beside unrelated negation"
fi
if guard_public_network_claim "$schema_tmp/dirty-public-negation-comma.txt"; then
  :
else
  fail "self-control: public-network detector missed claim after comma-separated negation"
fi
if guard_public_network_claim "$schema_tmp/dirty-public-loopback-and.txt"; then
  :
else
  fail "self-control: public-network detector missed claim beside negated clause"
fi
if guard_public_network_claim "$schema_tmp/dirty-public-http2-endpoint.txt"; then
  :
else
  fail "self-control: public-network detector missed public HTTP/2 endpoint claim"
fi

# Temp-directory emptiness detector control.
dir_is_empty() {
  [ -d "$1" ] && [ -z "$(find "$1" -mindepth 1 -print -quit 2>/dev/null)" ]
}
mkdir -p "$schema_tmp/tmp-probe"
if ! dir_is_empty "$schema_tmp/tmp-probe"; then
  fail "temp-directory control: empty probe reported non-empty"
fi
touch "$schema_tmp/tmp-probe/entry"
if dir_is_empty "$schema_tmp/tmp-probe"; then
  fail "temp-directory control: non-empty probe reported empty"
fi
rm -f "$schema_tmp/tmp-probe/entry"
if ! dir_is_empty "$schema_tmp/tmp-probe"; then
  fail "temp-directory control: probe still non-empty after removal"
fi

# Certificate-search detector control.
find_cert_files() {
  find "$@" \( -name '.lake' -type d -prune \) -o -type f \
    \( -name '*.crt' -o -name '*.key' -o -name '*.csr' \) -print 2>/dev/null
}
mkdir -p "$schema_tmp/cert-probe"
if [ -n "$(find_cert_files "$schema_tmp/cert-probe")" ]; then
  fail "certificate-search control: clean probe reported a certificate"
fi
: >"$schema_tmp/cert-probe/leaf.crt"
if [ -z "$(find_cert_files "$schema_tmp/cert-probe")" ]; then
  fail "certificate-search control: probe certificate not found"
fi
rm -f "$schema_tmp/cert-probe/leaf.crt"
if [ -n "$(find_cert_files "$schema_tmp/cert-probe")" ]; then
  fail "certificate-search control: probe still reports a certificate after removal"
fi

# Peer-process detector and control.
find_peer_pids() {
  local pid joined
  local -a args=()
  for pid in /proc/[0-9]*; do
    [ "$pid" = "/proc/$$" ] && continue
    [ -r "$pid/cmdline" ] || continue
    args=()
    mapfile -d '' -t args <"$pid/cmdline" 2>/dev/null || true
    [ "${#args[@]}" -gt 0 ] || continue
    joined="${args[*]}"
    if [[ $joined =~ (^|[[:space:]]|[=/])http2-mixed-peer([[:space:]]|$) ]]; then
      printf '%s\n' "${pid#/proc/}"
    fi
  done
}
"$bash_bin" -c 'trap : 0; while :; do :; done' http2-mixed-peer &
control_peer=$!
peer_found=""
for ((attempt = 0; attempt < 200; attempt++)); do
  peer_found="$(find_peer_pids)"
  [ -n "$peer_found" ] && break
  sleep 0.02
done
if [ -z "$peer_found" ]; then
  fail "peer process detector control: synthetic peer process not found"
fi
kill "$control_peer" 2>/dev/null || true
wait "$control_peer" 2>/dev/null || true
if [ -n "$(find_peer_pids)" ]; then
  fail "peer process detector control: process still matched after reap"
fi

if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS schema and detector controls\n'
fi

# --- Required file presence ---

before=$fail_count
for file in "$peer_source" "$driver_source" "$harness_script" "$shape_script" "$performance_doc"; do
  [ -f "$file" ] || fail "missing required file: ${file#"$repo_root"/}"
  [ -s "$file" ] || fail "required file is empty: ${file#"$repo_root"/}"
done
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS file presence: peer, driver, harness, shape script and PERFORMANCE.md present\n'
fi

# --- Help and CLI refusal paths (no build, compile, certificate, peer or --out side effect) ---

restricted_bin="$contract_tmp/restricted-bin"
mkdir -p "$restricted_bin"
help_tmp="$contract_tmp/tmp-help"
refuse_tmp="$contract_tmp/tmp-refuse"
mkdir -p "$help_tmp" "$refuse_tmp"

output_has_usage_words() {
  grep -qF -- 'usage: bash bench/scripts/run-client-h2-mixed-bench.sh' "$1" &&
    grep -qF -- 'run-client-h2-mixed-bench.sh' "$1"
}

help_has_option() {
  local file="$1" opt="$2"
  if [ "$opt" = "-h" ]; then
    grep -qE -- '(^|[[:space:]])-h([,[:space:]]|$)' "$file"
  else
    grep -qE -- "(^|[[:space:]])${opt}([,[:space:]]|$)" "$file"
  fi
}

before=$fail_count
for help_flag in --help -h; do
  label="${help_flag#--}"
  help_out="$contract_tmp/help-out-$label"
  help_stdout="$contract_tmp/help-$label.out"
  help_stderr="$contract_tmp/help-$label.err"
  rm -rf -- "$help_out"
  env PATH="$restricted_bin" TMPDIR="$help_tmp" "$bash_bin" "$harness_script" \
    --out "$help_out" "$help_flag" >"$help_stdout" 2>"$help_stderr"
  help_status=$?
  [ "$help_status" -eq 0 ] || fail "help $help_flag: exit status $help_status"
  output_has_usage_words "$help_stdout" || fail "help $help_flag: usage line missing"
  for option in --arms --matrix --workers-list --max-connections-list --concurrency-list \
    --requests --large-sizes --h2-profiles --rounds --warmup --out --server-cpus \
    --client-cpus --driver-timeout -h --help; do
    help_has_option "$help_stdout" "$option" || fail "help $help_flag: option $option missing"
  done
  if grep -qE '^h2mix(meta)? ' "$help_stdout"; then
    fail "help $help_flag: printed a benchmark row on stdout"
  fi
  [ ! -e "$help_out" ] || fail "help $help_flag: created --out path"
  dir_is_empty "$help_tmp" || fail "help $help_flag: TMPDIR not empty"
done

check_refusal() {
  local label="$1" expected="$2" out_probe="$3"
  shift 3
  local stdout_file="$contract_tmp/refuse-$label.out"
  local stderr_file="$contract_tmp/refuse-$label.err"
  local status
  rm -rf -- "$out_probe"
  env PATH="$restricted_bin" TMPDIR="$refuse_tmp" "$bash_bin" "$harness_script" \
    "$@" >"$stdout_file" 2>"$stderr_file"
  status=$?
  [ "$status" -ne 0 ] || fail "refusal $label: exited 0"
  grep -qF -- "$expected" "$stderr_file" ||
    fail "refusal $label: missing diagnostic '$expected'"
  if grep -qE '^h2mix(meta)? ' "$stdout_file"; then
    fail "refusal $label: printed a benchmark row on stdout"
  fi
  if grep -qE 'required tool not found|run from the repository root|missing bench' "$stderr_file"; then
    fail "refusal $label: reached a tool or repository check"
  fi
  [ ! -e "$out_probe" ] || fail "refusal $label: created --out path"
  dir_is_empty "$refuse_tmp" || fail "refusal $label: TMPDIR not empty"
}

refuse_out="$contract_tmp/refuse-out"
check_refusal unknown-option 'unknown option: --bogus' "$refuse_out" \
  --out "$refuse_out" --bogus x
check_refusal missing-requests-value '--requests requires a value' "$refuse_out" \
  --out "$refuse_out" --requests
check_refusal duplicate-out 'duplicate option: --out' "$refuse_out" \
  --out "$refuse_out" --out "$refuse_out"
check_refusal rounds-zero '--rounds expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --rounds 0
check_refusal warmup-too-large '--warmup must be at most 20' "$refuse_out" \
  --out "$refuse_out" --warmup 21
check_refusal bad-workers '--workers-list entries must be 1, 2, 4 or 8' "$refuse_out" \
  --out "$refuse_out" --workers-list 3
check_refusal bad-large-sizes '--large-sizes expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --large-sizes 0
check_refusal missing-out '--out is required' "$refuse_out" --arms coalesce-none
check_refusal empty-out '--out must not be empty' "$refuse_out" --out ''
check_refusal unknown-arm 'unknown or unconfigured arm: nope' "$refuse_out" \
  --out "$refuse_out" --arms nope
check_refusal duplicate-arm '--arms has duplicate entry: coalesce-none' "$refuse_out" \
  --out "$refuse_out" --arms coalesce-none,coalesce-none
check_refusal bad-profile '--h2-profiles entries must be default, tuned or large' "$refuse_out" \
  --out "$refuse_out" --h2-profiles nope
check_refusal bad-cpu-list '--client-cpus expects a CPU list' "$refuse_out" \
  --out "$refuse_out" --client-cpus x
check_refusal timeout-zero '--driver-timeout expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --driver-timeout 0
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS help and CLI refusal paths\n'
fi

# --- Harness, peer and driver documented shape literals ---

before=$fail_count
check_harness_literals() {
  local file="$1"
  shift
  local literal
  for literal in "$@"; do
    contains_literal "$file" "$literal" || fail "harness shape: missing literal '$literal'"
  done
}
check_harness_literals "$harness_script" \
  '--arms' '--matrix' '--workers-list' '--max-connections-list' '--concurrency-list' \
  '--requests' '--large-sizes' '--h2-profiles' '--rounds' '--warmup' '--out' \
  '--server-cpus' '--client-cpus' '--driver-timeout' '--help' \
  'bench/scripts/http2-mixed-peer.c' 'bench/scripts/client-h2-mixed-driver.lean' \
  'blob-small-h1-c16-mc1' 'blob-small-h1-c16-mc2' 'blob-small-h1-c16-mc4' \
  'blob-small-h1-c16-mc8' 'blob-small-h1-c8-mc4' 'blob-small-h1-c32-mc4' \
  'blob-small-h1-c16-mc4-w1' 'blob-small-h1-c16-mc4-w2' 'blob-small-h1-c16-mc4-w8' \
  'blob-large-s' 'cosmos-h2-' 'cosmos-h1-c' 'mixed-c' 'coalesce-none' 'coalesce-65536' \
  'h2mixmeta' 'h2mix ' 'certs' 'generated' 'public_network' 'none' \
  'meta_vals[certs]="generated"' 'meta_vals[public_network]="none"' \
  'peer summary' 'driver.out' 'driver.err' 'peer.out' 'peer.err' '.row'

check_harness_literals "$peer_source" \
  '127.0.0.1' '--alpn' 'h2' 'http/1.1' 'PORT ' 'LISTENING' 'peer summary' \
  '/blob/page' '/blob/large' '/cosmos/'

check_harness_literals "$driver_source" \
  'TransportLeanin.Client' 'Client.run' 'Client.openStream' '.negotiate' \
  'h2mixdriver' 'large_active_small_done' 'large_small_max_gap_us' \
  'large_pieces_during_small' 'coalesce_chunk_size' 'h2_stream_window' \
  'h2_connection_window' 'h2_update_threshold' 'execution=interpreted'

for file in "$harness_script" "$peer_source" "$driver_source"; do
  if guard_threshold_claim "$file"; then
    fail "guards: threshold claim matched in ${file#"$repo_root"/}"
  fi
  if guard_public_network_claim "$file"; then
    fail "guards: public-network claim matched in ${file#"$repo_root"/}"
  fi
done
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS harness, peer and driver shape literals and claim guards\n'
fi

# --- Recorded docs/PERFORMANCE.md mixed benchmark section ---

before=$fail_count
section_file="$contract_tmp/performance-mixed-section.md"
awk '
  /^## Recorded workstation development-loop mixed HTTP\/2 and HTTP\/1\.1 client benchmark/ { on = 1; print; next }
  on && /^## / { exit }
  on { print }
' "$performance_doc" >"$section_file"
if [ ! -s "$section_file" ]; then
  fail "docs section: missing heading '## Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1 client benchmark'"
else
  for literal in \
    'bench/scripts/run-client-h2-mixed-bench.sh' \
    'bench/contracts/h2-client-flow-shape.sh' \
    'bench/scripts/http2-mixed-peer.c' \
    'bench/scripts/client-h2-mixed-driver.lean' \
    'h2mixmeta' 'h2mix' 'script_sha256' 'driver_sha256' 'peer_sha256' 'git_head' \
    'certs=generated' 'public_network=none' \
    'flock /run/current-system/sw/bin/flock /tmp/maren-heavy-build.lock' \
    '--out' '127.0.0.1' 'p50_us' 'p99_us' 'ttfb_p50_us' 'ttfb_p99_us' \
    'connections' 'peer_bytes' 'h2_stream_window' 'h2_connection_window' \
    'h2_update_threshold' 'coalesce_chunk_size' 'execution=interpreted'; do
    contains_literal "$section_file" "$literal" ||
      fail "docs section: missing literal '$literal'"
  done
  for pattern in 'loopback' 'runtime-generated|openssl' 're-measure' \
    'no thresholds|never asserted|not asserted|no measured threshold'; do
    contains_regex "$section_file" "$pattern" ||
      fail "docs section: missing fact matching '$pattern'"
  done
  if guard_threshold_claim "$section_file"; then
    fail "docs section: threshold claim matched"
  fi
  if guard_public_network_claim "$section_file"; then
    fail "docs section: public-network claim matched"
  fi
fi
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS docs section: recorded mixed benchmark heading, provenance, command and guards\n'
fi

# --- Bounded loopback dry run under the shared heavy lock ---

dry_out="$contract_tmp/dry-out"
dry_tmp="$contract_tmp/dry-tmp"
dry_stdout="$contract_tmp/dry.stdout"
dry_stderr="$contract_tmp/dry.stderr"
mkdir -p "$dry_tmp"
lock_path=/tmp/maren-heavy-build.lock
flock_bin=/run/current-system/sw/bin/flock
[ -x "$flock_bin" ] || flock_bin="$(command -v flock || true)"
lock_wait="${H2MIX_SHAPE_LOCK_WAIT:-300}"
dry_status=0
dry_deferred=0

if [ -z "$flock_bin" ] || [ ! -e "$lock_path" ]; then
  dry_deferred=1
  fail "dry-run deferred: shared heavy lock or flock unavailable ($lock_path)"
elif ! [[ $lock_wait =~ ^[0-9]+$ ]]; then
  dry_deferred=1
  fail "dry-run deferred: H2MIX_SHAPE_LOCK_WAIT is not a non-negative integer: $lock_wait"
else
  set +e
  (
    exec 9>"$lock_path" || exit 74
    if [ "$lock_wait" -eq 0 ]; then
      "$flock_bin" -n 9 || exit 75
    else
      "$flock_bin" -w "$lock_wait" 9 || exit 75
    fi
    env TMPDIR="$dry_tmp" timeout --kill-after=10s 900s "$bash_bin" "$harness_script" \
      --arms blob-small-h1-c16-mc4,cosmos-h2-tuned-c2 \
      --workers-list 4 --max-connections-list 4 --concurrency-list 16,2 \
      --h2-profiles tuned --large-sizes 1 --requests 2 --rounds 1 --warmup 0 \
      --out "$dry_out" >"$dry_stdout" 2>"$dry_stderr"
  )
  dry_status=$?
  if [ "$dry_status" -eq 75 ] || [ "$dry_status" -eq 74 ]; then
    dry_deferred=1
    fail "dry-run deferred: shared heavy lock unavailable within ${lock_wait}s ($lock_path)"
  fi
fi

if [ "$dry_deferred" -eq 0 ]; then
  before=$fail_count
  if [ "$dry_status" -ne 0 ]; then
    fail "dry-run exited $dry_status: $(tail -n 5 "$dry_stderr" 2>/dev/null | tr '\n' ' ')"
  elif [ ! -d "$dry_out" ]; then
    fail "dry-run --out directory missing"
  else
    dry_out_abs="$(cd "$dry_out" && pwd -P)"
    mapfile -t dry_raw_lines <"$dry_stdout"
    dry_lines=()
    dry_banner_seen=0
    dry_unexpected=0
    dry_meta_count="${#META_KEYS[@]}"
    dry_row_count=2
    for dry_line in "${dry_raw_lines[@]}"; do
      if [[ $dry_line == 'sc-http: Lean '* ]]; then
        if [ "$dry_banner_seen" -eq 0 ] && [ "${#dry_lines[@]}" -eq 0 ]; then
          dry_banner_seen=1
        else
          dry_unexpected=1
          fail "dry-run stdout: unexpected dev-shell banner line: $dry_line"
        fi
      elif [[ $dry_line == 'h2mixmeta '* || $dry_line == 'h2mix '* ]]; then
        dry_lines+=("$dry_line")
      else
        dry_unexpected=1
        fail "dry-run stdout: unexpected non-h2mix line: $dry_line"
      fi
    done
    if [ "$dry_unexpected" -ne 0 ]; then
      :
    elif [ "${#dry_lines[@]}" -ne $((dry_meta_count + dry_row_count)) ]; then
      fail "dry-run stdout: expected $((dry_meta_count + dry_row_count)) lines (${dry_meta_count} meta + ${dry_row_count} rows), got ${#dry_lines[@]}"
    else
      printf '%s\n' "${dry_lines[@]:0:dry_meta_count}" >"$contract_tmp/dry-meta-lines.txt"
      printf '%s\n' "${dry_lines[@]:dry_meta_count:dry_row_count}" >"$contract_tmp/dry-row-lines.txt"

      if ! { parse_meta_block_file "$contract_tmp/dry-meta-lines.txt" && validate_meta_values; }; then
        fail "dry-run meta: $why"
      else
        [ "${META[rounds]}" = "1" ] || fail "dry-run meta: rounds=${META[rounds]}"
        [ "${META[warmup]}" = "0" ] || fail "dry-run meta: warmup=${META[warmup]}"
        [ "${META[out_dir]}" = "$dry_out_abs" ] ||
          fail "dry-run meta: out_dir=${META[out_dir]} (expected $dry_out_abs)"
        [ "${META[arms]}" = "blob-small-h1-c16-mc4,cosmos-h2-tuned-c2" ] ||
          fail "dry-run meta: arms=${META[arms]}"
        [ "${META[requests]}" = "2" ] || fail "dry-run meta: requests=${META[requests]}"
        [ "${META[large_sizes_mib]}" = "1" ] ||
          fail "dry-run meta: large_sizes_mib=${META[large_sizes_mib]}"
        expected_script_sha="$(sha256sum "$harness_script" | awk '{print $1}')"
        expected_driver_sha="$(sha256sum "$driver_source" | awk '{print $1}')"
        expected_peer_sha="$(sha256sum "$peer_source" | awk '{print $1}')"
        [ "${META[script_sha256]}" = "$expected_script_sha" ] ||
          fail "dry-run meta: script_sha256 disagrees with the harness"
        [ "${META[driver_sha256]}" = "$expected_driver_sha" ] ||
          fail "dry-run meta: driver_sha256 disagrees with the driver"
        [ "${META[peer_sha256]}" = "$expected_peer_sha" ] ||
          fail "dry-run meta: peer_sha256 disagrees with the peer"
        expected_git_head="$(git rev-parse HEAD 2>/dev/null || true)"
        [ "${META[git_head]}" = "$expected_git_head" ] ||
          fail "dry-run meta: git_head disagrees with HEAD"
        expected_leanin_pin="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
          packages/transport-leanin/lakefile.lean | head -n 1)"
        expected_sc_tls_pin="$(sed -n 's/.*require sc_tls from git ".*"@"\([^"]*\)".*/\1/p' \
          packages/transport-leanin/lakefile.lean | head -n 1)"
        [ -n "$expected_leanin_pin" ] && [ -n "$expected_sc_tls_pin" ] ||
          fail "dry-run meta: could not derive lakefile pins"
        [ "${META[leanin_pin]}" = "$expected_leanin_pin" ] ||
          fail "dry-run meta: leanin_pin disagrees with lakefile"
        [ "${META[sc_tls_pin]}" = "$expected_sc_tls_pin" ] ||
          fail "dry-run meta: sc_tls_pin disagrees with lakefile"
        if guard_threshold_claim "$contract_tmp/dry-meta-lines.txt"; then
          fail "dry-run meta: threshold claim matched"
        fi
        if guard_public_network_claim "$contract_tmp/dry-meta-lines.txt"; then
          fail "dry-run meta: public-network claim matched"
        fi
      fi
      cmp -s "$dry_out/metadata.txt" "$contract_tmp/dry-meta-lines.txt" ||
        fail "dry-run metadata.txt differs from the 29 meta lines on stdout"

      expected_arms=(blob-small-h1-c16-mc4 cosmos-h2-tuned-c2)
      expected_workloads=(blob-small cosmos-h2)
      expected_routes=(h1 h2)
      expected_protocols=(http1 h2)
      expected_cons=(16 2)
      expected_sw=(65535 262144)
      expected_cw=(65535 1048576)
      expected_ut=(0 65536)
      expected_cc=(0 0)

      for ((i = 0; i < 2; i++)); do
        arm="${expected_arms[$i]}"
        line="${dry_lines[$((dry_meta_count + i))]}"
        if ! parse_row_line "$line"; then
          fail "dry-run row $i: key order or token grammar violated"
          continue
        fi
        if ! validate_row_grammar; then
          fail "dry-run row $i: $why"
          continue
        fi
        [ "${ROW[workload]}" = "${expected_workloads[$i]}" ] ||
          fail "dry-run row $i: workload=${ROW[workload]}"
        [ "${ROW[route]}" = "${expected_routes[$i]}" ] ||
          fail "dry-run row $i: route=${ROW[route]}"
        [ "${ROW[protocol]}" = "${expected_protocols[$i]}" ] ||
          fail "dry-run row $i: protocol=${ROW[protocol]}"
        [ "${ROW[workers]}" = "4" ] || fail "dry-run row $i: workers=${ROW[workers]}"
        [ "${ROW[concurrency]}" = "${expected_cons[$i]}" ] ||
          fail "dry-run row $i: concurrency=${ROW[concurrency]}"
        [ "${ROW[max_connections]}" = "4" ] ||
          fail "dry-run row $i: max_connections=${ROW[max_connections]}"
        [ "${ROW[pending_limit]}" = "64" ] ||
          fail "dry-run row $i: pending_limit=${ROW[pending_limit]}"
        [ "${ROW[requests]}" = "2" ] || fail "dry-run row $i: requests=${ROW[requests]}"
        [ "${ROW[completed]}" = "2" ] || fail "dry-run row $i: completed=${ROW[completed]}"
        [ "${ROW[failed]}" = "0" ] || fail "dry-run row $i: failed=${ROW[failed]}"
        [ "${ROW[coalesce_chunk_size]}" = "${expected_cc[$i]}" ] ||
          fail "dry-run row $i: coalesce_chunk_size=${ROW[coalesce_chunk_size]}"
        [ "${ROW[h2_stream_window]}" = "${expected_sw[$i]}" ] ||
          fail "dry-run row $i: h2_stream_window=${ROW[h2_stream_window]}"
        [ "${ROW[h2_connection_window]}" = "${expected_cw[$i]}" ] ||
          fail "dry-run row $i: h2_connection_window=${ROW[h2_connection_window]}"
        [ "${ROW[h2_update_threshold]}" = "${expected_ut[$i]}" ] ||
          fail "dry-run row $i: h2_update_threshold=${ROW[h2_update_threshold]}"

        arm_prefix="$dry_out/round1-$arm"
        [ -f "$arm_prefix.row" ] || fail "dry-run raw file missing: round1-$arm.row"
        [ -f "$arm_prefix.driver.out" ] || fail "dry-run raw file missing: round1-$arm.driver.out"
        [ -f "$arm_prefix.driver.err" ] || fail "dry-run raw file missing: round1-$arm.driver.err"
        [ -f "$arm_prefix.peer.out" ] || fail "dry-run raw file missing: round1-$arm.peer.out"
        [ -f "$arm_prefix.peer.err" ] || fail "dry-run raw file missing: round1-$arm.peer.err"
        if [ -f "$arm_prefix.row" ]; then
          printf '%s\n' "$line" >"$contract_tmp/expected-row-$i.txt"
          cmp -s "$arm_prefix.row" "$contract_tmp/expected-row-$i.txt" ||
            fail "dry-run row file for arm $arm differs from stdout row"
        fi
        if [ -f "$arm_prefix.driver.out" ]; then
          grep -q '^h2mixdriver ' "$arm_prefix.driver.out" ||
            fail "dry-run driver.out for arm $arm lacks an h2mixdriver row"
        fi
        if [ -f "$arm_prefix.peer.out" ]; then
          if ! grep -qF -- 'PORT ' "$arm_prefix.peer.out" ||
            ! grep -qF -- 'LISTENING' "$arm_prefix.peer.out"; then
            fail "dry-run peer.out for arm $arm lacks PORT/LISTENING"
          fi
        fi
        if [ -f "$arm_prefix.peer.err" ]; then
          grep -q '^peer summary ' "$arm_prefix.peer.err" ||
            fail "dry-run peer.err for arm $arm lacks peer summary"
        fi
      done

      expected_listing="$(printf '%s\n' metadata.txt \
        round1-blob-small-h1-c16-mc4.driver.out \
        round1-blob-small-h1-c16-mc4.driver.err \
        round1-blob-small-h1-c16-mc4.peer.out \
        round1-blob-small-h1-c16-mc4.peer.err \
        round1-blob-small-h1-c16-mc4.row \
        round1-cosmos-h2-tuned-c2.driver.out \
        round1-cosmos-h2-tuned-c2.driver.err \
        round1-cosmos-h2-tuned-c2.peer.out \
        round1-cosmos-h2-tuned-c2.peer.err \
        round1-cosmos-h2-tuned-c2.row | LC_ALL=C sort)"
      actual_listing="$(cd "$dry_out" && find . -mindepth 1 -printf '%P\n' 2>/dev/null | LC_ALL=C sort)"
      [ "$actual_listing" = "$expected_listing" ] ||
        fail "dry-run --out does not contain exactly metadata.txt and the documented raw files"
      if [ -n "$(find_cert_files "$dry_out")" ]; then
        fail "dry-run --out contains a certificate-like file"
      fi
    fi
  fi

  if ! dir_is_empty "$dry_tmp"; then
    fail "dry-run left entries in TMPDIR: $(find "$dry_tmp" -mindepth 1 -printf '%P ' 2>/dev/null)"
  fi
  if [ -n "$(find_peer_pids)" ]; then
    fail "dry-run left a http2-mixed-peer process running"
  fi
  if [ -e packages/transport-leanin/.lake/build/client-h2-mixed-bench ]; then
    fail "dry-run left the temporary driver build directory"
  fi
  if [ -n "$(find_cert_files "$repo_root/bench" "$repo_root/packages/transport-leanin/check")" ]; then
    fail "dry-run left a certificate-like file in bench/ or packages/transport-leanin/check/"
  fi
  if [ "$fail_count" -eq "$before" ]; then
    printf 'PASS bounded loopback dry run: fixed-key meta/rows, arithmetic relations, raw files and cleanup\n'
  fi
fi

if [ "$fail" -eq 0 ]; then
  printf 'PASS h2-client-flow-shape\n'
fi
exit "$fail"
