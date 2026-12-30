#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the documented client-side HTTP/3 surface, pins, check commands, honest limits,
# pure-codec benchmark rows, and absence of premature route advertisement agree with the
# repository's H3 sources and bench targets. H3D2 additionally pins the client protocol
# policy facts in the six protocol documents and the absence of hidden Alt-Svc/QUIC/UDP/H3
# paths in the client policy sources.
#
# Actor: a reader of README.md, AGENTS.md, docs/PERFORMANCE.md, and docs/THIRD_PARTY.md,
# the three transport READMEs, and a developer running the pure H3 codec benchmarks and the
# shape check.
# Boundary: the documents' bytes, the three bench/H3*.lean sources, the client policy
# sources (Http/Protocol.lean, Http/Client/, Http/Session/,
# packages/transport-leanin/TransportLeanin/, packages/transport-std/TransportStd/), the H3
# contract scenario text, and bench/lakefile.lean target declarations. No source is compiled
# and no benchmark is run here; measured values are never asserted.
# Outcome: the documents state the pure Http.H3 core and standalone TransportQuic adapter,
# the leanin-quic pin 1dedd4dd56bb7dcdd9072ad612bf157817d77ae8 and inherited LeanIn v0.34.1 /
# sc_tls v0.9.0 / sc-crypto-ffi v0.2.0 revisions, the core and package check commands, the
# honest limits (no independent H3 peer in the dev shell, QPACK encoder static/literal only,
# no Http.Client integration, ALPN mismatch upstream hang/local configuration refusal), the
# three pure-codec benchmark executables and arms with construction, limits, and cadence,
# and the shape and reproduction commands. The documents and new H3 sources contain no
# premature Http.Client/HTTP/3 or server-route claim, no independent-peer claim, no changed
# Http.Protocol .http3 decision, and no local session/path identifiers or escape artifacts.
# The six protocol documents state default `.negotiate` HTTP/2 eligibility with HTTP/1.1
# fallback in one ALPN handshake, H3 explicit opt-in only, typed `.http3` refusal, no
# Alt-Svc/UDP/QUIC probe while H3 is disabled, TransportQuic as the only explicit H3 route
# over UDP/QUIC separate from the TCP/TLS H1/H2 routes, no silent fallback/upgrade, and the
# pure policy helpers where documented. After stripping Lean block (including nested doc)
# and line comments, the client policy source code contains no Alt-Svc, QUIC/QuicDriver/
# TransportQuic, UDP/Net.Udp, or `"h3"` token; the H3D2 affirmative, negative, clean, and
# comment-stripper preservation controls prove the detector and stripper on the same run.
#
# H3D2/H3B4 extension: the documents also record the end-to-end HTTP/3 client benchmark
# (provisional leanin-quic c0e1c747 section, construction, rows, honest H1/H2 comparison,
# limits, cadence, pending-final condition), the benchmark executable `transport-quic-bench`
# and runner `bench/scripts/run-h3-client-bench.sh`, and package README benchmark/honest
# limit facts, while the pure-codec H3 benchmark sources, targets, and rows stay preserved.
# Threshold-claim and public-network-claim guards are proved with same-run controls before
# the repository files are inspected. No measured value is asserted.
# Same-run positive and negative self-controls prove the presence detectors and absence
# detectors before the repository files are inspected.
# Run from the repository root.
set -u

fail=0
docs=(README.md AGENTS.md docs/PERFORMANCE.md docs/THIRD_PARTY.md)
h3_sources=(bench/H3FrameDecode.lean bench/H3QpackDecode.lean bench/H3QpackEncode.lean)
h3_contract=bench/contracts/h3-client-contract.md
policy_docs=(README.md AGENTS.md docs/PERFORMANCE.md packages/transport-leanin/README.md packages/transport-std/README.md packages/transport-quic/README.md)
h3_e2e_sources=(
  packages/transport-quic/bench/TransportQuicBench.lean
  packages/transport-quic/bench/TransportQuicBenchMain.lean
  packages/transport-quic/bench/TransportQuicBenchSupport.lean
  packages/transport-quic/bench/TransportQuicBench/Driver.lean
  packages/transport-quic/bench/TransportQuicBench/Metrics.lean
  packages/transport-quic/bench/TransportQuicBench/Peer.lean
  packages/transport-quic/bench/TransportQuicBench/Support.lean
)
h3_e2e_contract=bench/contracts/h3-client-bench-contract.md
h3_e2e_files=(
  "${h3_e2e_sources[@]}"
  bench/scripts/run-h3-client-bench.sh
  bench/contracts/h3-client-bench-shape.sh
  bench/contracts/microbench-structure.sh
  "$h3_e2e_contract"
  packages/transport-quic/lakefile.lean
  packages/transport-quic/README.md
)

for file in "${docs[@]}" "${h3_sources[@]}" "$h3_contract" bench/lakefile.lean "${h3_e2e_files[@]}"; do
  if [ ! -f "$file" ]; then
    printf 'FAIL files: %s does not exist\n' "$file" >&2
    exit 1
  fi
done

for file in "${policy_docs[@]}"; do
  if [ ! -f "$file" ]; then
    printf 'FAIL files: %s does not exist\n' "$file" >&2
    exit 1
  fi
done

control_tmp="$(mktemp -d "${TMPDIR:-/tmp}/h3-client-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
cleanup_control_tmp() {
  rm -rf -- "$control_tmp"
}
trap cleanup_control_tmp EXIT

contains_literal() {
  grep -qF -- "$2" "$1"
}

contains_regex() {
  tr '\n' ' ' <"$1" | tr -s '[:space:]' ' ' | grep -qiE -- "$2"
}

contains_line_regex() {
  grep -qiE -- "$2" "$1"
}

check_literals() {
  local group="$1" file="$2"
  shift 2
  local ok=0
  for literal in "$@"; do
    if ! contains_literal "$file" "$literal"; then
      printf 'FAIL %s: %s is missing required text: %s\n' "$group" "$file" "$literal" >&2
      ok=1
    fi
  done
  if [ "$ok" -eq 0 ]; then
    printf 'PASS %s: required facts present in %s\n' "$group" "$file"
  else
    fail=1
  fi
}

check_regexes() {
  local group="$1" file="$2"
  shift 2
  local ok=0
  for pattern in "$@"; do
    if ! contains_regex "$file" "$pattern"; then
      printf 'FAIL %s: %s is missing required pattern: %s\n' "$group" "$file" "$pattern" >&2
      ok=1
    fi
  done
  if [ "$ok" -eq 0 ]; then
    printf 'PASS %s: required patterns present in %s\n' "$group" "$file"
  else
    fail=1
  fi
}

# --- Same-run positive and negative controls for the presence detectors ---
present_literal="$control_tmp/present-literal.md"
absent_literal="$control_tmp/absent-literal.md"
printf 'alpha required-token omega\n' >"$present_literal"
printf 'alpha omega\n' >"$absent_literal"
if contains_literal "$present_literal" 'required-token' &&
  ! contains_literal "$absent_literal" 'required-token'; then
  printf 'PASS self-control: literal presence detector accepts present text and rejects absent text\n'
else
  printf 'FAIL self-control: literal presence detector\n' >&2
  fail=1
fi

present_regex="$control_tmp/present-regex.md"
absent_regex="$control_tmp/absent-regex.md"
printf 'alpha\nbeta phrase\ngamma\n' >"$present_regex"
printf 'alpha gamma\n' >"$absent_regex"
if contains_regex "$present_regex" 'alpha beta phrase gamma' &&
  ! contains_regex "$absent_regex" 'alpha beta phrase gamma'; then
  printf 'PASS self-control: flattened regex detector matches across lines and rejects absent text\n'
else
  printf 'FAIL self-control: flattened regex detector\n' >&2
  fail=1
fi

present_heading="$control_tmp/present-heading.md"
absent_heading="$control_tmp/absent-heading.md"
printf '## Recorded HTTP/3 codec benchmark\n' >"$present_heading"
printf '### Other benchmark\n' >"$absent_heading"
if contains_line_regex "$present_heading" '^#{2,4} .*(HTTP/3|H3)' &&
  ! contains_line_regex "$absent_heading" '^#{2,4} .*(HTTP/3|H3)'; then
  printf 'PASS self-control: heading detector accepts an H3 heading and rejects another heading\n'
else
  printf 'FAIL self-control: heading detector\n' >&2
  fail=1
fi

# --- Absence guards and their same-run controls ---
guard_http_client_h3_claim() {
  contains_regex "$1" \
    'Http\.Client[^.]{0,140}(supports|speaks|offers|implements|uses)[^.]{0,120}HTTP/3|HTTP/3[^.]{0,120}(support|integration|route)[^.]{0,120}Http\.Client|HTTP/3 support in [^.]{0,120}Http\.Client'
}

guard_server_route_claim() {
  contains_regex "$1" \
    'serveH3|HTTP/3 server route[^.]{0,120}(shipped|provided|available|implemented|delivered)|ships? (an? )?HTTP/3 server|server-side HTTP/3 is (shipped|implemented|delivered)'
}

guard_independent_peer_claim() {
  contains_regex "$1" \
    'independent (HTTP/3|H3) peer[^.]{0,140}(interop[^.]{0,60}(verified|passes|succeeds|supported)|is verified|passes|is supported)|(interoperates|interop verified) with (nghttp3|ngtcp2|curl)|nghttp3[^.]{0,80}(passes|verified)'
}

guard_protocol_h3_claim() {
  contains_regex "$1" \
    'Http\.Protocol[^.]{0,140}(supports|negotiates|selects) HTTP/3|decide \.http3[^.]{0,100}(supports|selects) (HTTP/3|h3)|\.http3 is now supported'
}

guard_local_session_identifiers() {
  grep -qE \
    '(/home/[A-Za-z0-9._-]+/|dag-v[0-9]+|stage-slice|checkpoints/|scratch/|\bN[0-9]{2,4}\b)' "$1"
}

guard_escape_artifacts() {
  grep -qF -e '\u2014' -e '\u2192' "$1"
}

guard_threshold_claim() {
  contains_regex "$1" \
    '\b(row|rows|result|results|benchmark|benchmarks|upload|download|throughput|latency|handshake|req_per_s|mib_per_s|p50|p99|cpu|rss)\b[^.]{0,100}\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b|\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b[^.]{0,100}\b(threshold|MiB/s|req/s|us|ns|%)|\bfails? (when|if)\b[^.]{0,160}\b(above|below|under|at least|at most)\b'
}

guard_public_network_claim() {
  contains_regex "$1" \
    '\b(runs?|benchmarks?|measures?|executes?) (over|on|against|through) (a |an |the )?(public (network|internet)|remote public)|\bpublic (network|internet)\b[^.]{0,80}\b(HTTP/3 )?(server|endpoint)\b'
}

check_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4"
  if ! "$detector" "$dirty"; then
    printf 'FAIL self-control: %s detector did not reject dirty text\n' "$name" >&2
    fail=1
    return 0
  fi
  if "$detector" "$clean"; then
    printf 'FAIL self-control: %s detector rejected clean text\n' "$name" >&2
    fail=1
    return 0
  fi
  printf 'PASS self-control: %s detector rejects dirty and accepts clean\n' "$name"
}

control_clean="$control_tmp/clean-control.md"
cat >"$control_clean" <<'EOF'
The pure `Http.H3` core and standalone `TransportQuic` adapter are client-side only.
There is no independent HTTP/3 peer in the dev shell.
No `Http.Client` integration is provided, and the QPACK encoder is static-table/literal-only.
An ALPN mismatch hangs upstream and is refused by local configuration validation.
`Http.Protocol` keeps its typed `.http3` refusal.
EOF

write_dirty_control() {
  local target="$1" line="$2"
  cp -- "$control_clean" "$target"
  printf '\n%s\n' "$line" >>"$target"
}

write_dirty_control "$control_tmp/dirty-http-client.md" \
  'Http.Client supports HTTP/3 over TransportQuic.'
check_absence_control http-client-http3-claim guard_http_client_h3_claim \
  "$control_tmp/dirty-http-client.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-server-route.md" \
  'The library ships a serveH3 route for server-side HTTP/3.'
check_absence_control server-h3-route-claim guard_server_route_claim \
  "$control_tmp/dirty-server-route.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-independent-peer.md" \
  'Independent HTTP/3 peer interop is verified with nghttp3.'
check_absence_control independent-peer-claim guard_independent_peer_claim \
  "$control_tmp/dirty-independent-peer.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-protocol.md" \
  'Http.Protocol supports HTTP/3 and .http3 is now supported.'
check_absence_control protocol-http3-claim guard_protocol_h3_claim \
  "$control_tmp/dirty-protocol.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-local.md" \
  'See /home/example/worktree and checkpoints/run-state for local paths.'
check_absence_control local-session-path-identifiers guard_local_session_identifiers \
  "$control_tmp/dirty-local.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-escape.md" '\u2014'
check_absence_control escape-artifact-u2014 guard_escape_artifacts \
  "$control_tmp/dirty-escape.md" "$control_clean"

write_dirty_control "$control_tmp/dirty-escape-arrow.md" '\u2192'
check_absence_control escape-artifact-u2192 guard_escape_artifacts \
  "$control_tmp/dirty-escape-arrow.md" "$control_clean"

printf '%s\n' 'Measured values are recorded and no thresholds are asserted.' \
  >"$control_tmp/clean-threshold.md"
printf '%s\n' 'The upload row must stay above 100 MiB/s.' \
  >"$control_tmp/dirty-threshold.md"
check_absence_control threshold-claim guard_threshold_claim \
  "$control_tmp/dirty-threshold.md" "$control_tmp/clean-threshold.md"

printf '%s\n' 'The benchmark runs loopback-only on 127.0.0.1 and uses no public network.' \
  >"$control_tmp/clean-public-network.md"
printf '%s\n' 'The benchmark runs against a public internet HTTP/3 server.' \
  >"$control_tmp/dirty-public-network.md"
check_absence_control public-network-claim guard_public_network_claim \
  "$control_tmp/dirty-public-network.md" "$control_tmp/clean-public-network.md"

# --- Actual absence guards on documents and the new H3 bench/contract files ---
guards_fail=0
for file in \
  "${docs[@]}" \
  packages/transport-quic/README.md \
  "${h3_sources[@]}" \
  "${h3_e2e_sources[@]}" \
  bench/scripts/run-h3-client-bench.sh \
  bench/contracts/h3-client-bench-shape.sh \
  "$h3_e2e_contract" \
  "$h3_contract"; do
  for guard in \
    guard_http_client_h3_claim \
    guard_server_route_claim \
    guard_independent_peer_claim \
    guard_protocol_h3_claim \
    guard_local_session_identifiers \
    guard_escape_artifacts \
    guard_threshold_claim \
    guard_public_network_claim; do
    if "$guard" "$file"; then
      printf 'FAIL guards: %s matched in %s\n' "$guard" "$file" >&2
      guards_fail=1
      fail=1
    fi
  done
done
if [ "$guards_fail" -eq 0 ]; then
  printf 'PASS guards: no premature route/peer/protocol claim, threshold claim, public-network claim, local identifier, or escape artifact\n'
fi

# --- Required documented facts ---
check_literals readme-surface README.md \
  'Http.H3' \
  'packages/transport-quic' \
  'TransportQuic' \
  '1dedd4dd56bb7dcdd9072ad612bf157817d77ae8'

check_regexes readme-limits README.md \
  'no independent (HTTP/3|H3) peer' \
  'QPACK encoder[^.]{0,140}(static/literal|static-table/literal|static table/literal)' \
  '(no|not)[^.]{0,100}Http\.Client[^.]{0,100}integration|Http\.Client[^.]{0,100}(not integrated|no integration|integration is not)' \
  'ALPN mismatch[^.]{0,240}(hang|forever)' \
  'ALPN mismatch[^.]{0,240}(local|configuration)[^.]{0,120}refus|ALPN mismatch[^.]{0,240}refus[^.]{0,120}(local|configuration)|(local|configuration)[^.]{0,120}refus[^.]{0,240}ALPN mismatch|refus[^.]{0,120}(local|configuration)[^.]{0,240}ALPN mismatch' \
  '\.http3[^.]{0,120}refus|refus[^.]{0,120}\.http3'

check_literals agents-surface AGENTS.md \
  'Http/H3' \
  'Http.H3' \
  'TransportQuic' \
  'packages/transport-quic' \
  'tests/h3'

check_literals agents-commands AGENTS.md \
  'tests/h3/FrameContract.lean' \
  'tests/h3/QpackContract.lean' \
  'tests/h3/QpackDynamicContract.lean' \
  'tests/h3/ConnectionContract.lean' \
  'tests/h3/ImportClosureCheck.lean' \
  'packages/transport-quic/tests/contract-package.sh' \
  'packages/transport-quic/tests/check.sh' \
  'transport-quic-check' \
  'bench/contracts/h3-client-shape.sh'

check_literals agents-pins AGENTS.md \
  'leanin-quic' \
  '1dedd4dd56bb7dcdd9072ad612bf157817d77ae8' \
  'v0.34.1' \
  '8fd028ee28d00368e40c2fcfad1c31258f4ef099' \
  'v0.34.2' \
  '10af664b9d93b25d63bb23b7f5d16472c01a5964' \
  'v0.35.0' \
  '919801f4aae2acb81992d727fce05d5dc84fe33e' \
  'v0.36.0' \
  '02b5feb520ee03e2a33eef7cb38591c84be6e70a' \
  'v0.37.0' \
  '2e26b6a4ba14334a3b6ccef70828019dda986a52' \
  'v0.9.0' \
  'd6496a88f9a08288b9fb418a40144095175deb86' \
  'v0.2.0' \
  '8541e02454cc9202f4bc681607d2ef726efc6662'

check_regexes agents-limits AGENTS.md \
  'no independent (HTTP/3|H3) peer' \
  'QPACK encoder[^.]{0,140}(static/literal|static-table/literal|static table/literal)' \
  '(no|not)[^.]{0,100}Http\.Client[^.]{0,100}integration|Http\.Client[^.]{0,100}(not integrated|no integration|integration is not)' \
  'ALPN mismatch[^.]{0,240}(hang|forever)' \
  'ALPN mismatch[^.]{0,240}(local|configuration)[^.]{0,120}refus|ALPN mismatch[^.]{0,240}refus[^.]{0,120}(local|configuration)|(local|configuration)[^.]{0,120}refus[^.]{0,240}ALPN mismatch|refus[^.]{0,120}(local|configuration)[^.]{0,240}ALPN mismatch' \
  '\.http3[^.]{0,120}refus|refus[^.]{0,120}\.http3'

check_literals performance-names docs/PERFORMANCE.md \
  'bench-h3-frame-decode' \
  'bench-h3-qpack-decode' \
  'bench-h3-qpack-encode' \
  'decodeHeader' \
  'decodeFieldSection' \
  'decodeDynamicInsert' \
  'encodeFieldSection' \
  'Http.H3.Frame' \
  'Http.H3.Qpack' \
  'ns/op' \
  '10000 calls per pass' \
  'two separately timed passes' \
  'lake exe bench-h3-frame-decode' \
  'lake exe bench-h3-qpack-decode' \
  'lake exe bench-h3-qpack-encode' \
  'bench/contracts/h3-client-shape.sh'

if contains_line_regex docs/PERFORMANCE.md '^#{2,4} .*(HTTP/3|H3)'; then
  printf 'PASS performance-section: HTTP/3 or H3 benchmark heading present in docs/PERFORMANCE.md\n'
else
  printf 'FAIL performance-section: docs/PERFORMANCE.md has no level 2-4 HTTP/3 or H3 heading\n' >&2
  fail=1
fi

check_regexes performance-construction-limits-cadence docs/PERFORMANCE.md \
  'fixed in-memory' \
  'rotat(e|ed|ion)' \
  'fresh[^.]{0,100}(decoder|state)' \
  'pure[- ]codec' \
  'no independent (HTTP/3|H3) peer' \
  '(re-measure|re-measured|re-measurement)[^.]{0,240}(H3|HTTP/3|QPACK)|(H3|HTTP/3|QPACK)[^.]{0,240}(re-measure|re-measured|re-measurement)' \
  'unrelated pin'

# --- H3D2 documented end-to-end HTTP/3 client benchmark facts ---
if contains_line_regex docs/PERFORMANCE.md '^## Recorded workstation development-loop HTTP/3 end-to-end client benchmark .*leanin-quic c0e1c747.*provisional'; then
  printf 'PASS performance-e2e-heading: provisional HTTP/3 end-to-end client benchmark heading present in docs/PERFORMANCE.md\n'
else
  printf 'FAIL performance-e2e-heading: docs/PERFORMANCE.md has no level-2 provisional leanin-quic c0e1c747 HTTP/3 end-to-end client benchmark heading\n' >&2
  fail=1
fi

check_literals performance-e2e-names docs/PERFORMANCE.md \
  'leanin-quic c0e1c747' \
  'bench/scripts/run-h3-client-bench.sh' \
  'bench/contracts/h3-client-bench-shape.sh' \
  'h3bench-meta' \
  'h3bench' \
  'h3bench-peer' \
  'handshake' \
  'small-request' \
  'concurrent' \
  'large-body' \
  'paused-backpressure' \
  'upload-flow-control' \
  'cancel-deadline-reset' \
  'reuse-idle' \
  'p50_us' \
  'p99_us' \
  'handshake_us' \
  'req_per_s' \
  'mib_per_s' \
  'client_cpu_s' \
  'peer_cpu_s' \
  'client_rss_peak_kib' \
  'peer_rss_peak_kib' \
  'sha256' \
  'bench/results/' \
  'pin_status=provisional' \
  'pending-final' \
  'leanin-quic#22' \
  '#254'

check_regexes performance-e2e-construction-limits-cadence docs/PERFORMANCE.md \
  'runtime-generated' \
  'DNS:localhost' \
  'mTLS' \
  'loopback-only' \
  'benchmark-owned' \
  'not an? independent (HTTP/3|H3) (implementation|peer)' \
  'static-table/literal-only|static/literal-only' \
  'one owner lane' \
  'separate client and peer processes' \
  'requests=10' \
  'warmup=0' \
  'rounds=1' \
  'Recorded HTTPS/TLS client H2 vs H1 benchmark' \
  'not (an )?apples-to-apples' \
  'no independent (HTTP/3|H3) peer' \
  'quadratic|O\(n\^2\)' \
  '16 MiB[^.]{0,160}(supported|not recorded)|supported[^.]{0,120}not recorded' \
  'paused[^.]{0,200}4 MiB|4 MiB[^.]{0,200}paused' \
  '(~|roughly|about) 80 s|80 s' \
  'maxDatagramSize' \
  'pacing|retry' \
  'congestion' \
  'no thresholds' \
  'not (a )?reference-instance|not canonical reference-instance' \
  're-measure[^.]{0,320}(TransportQuic|adapter)[^.]{0,320}(Http\.H3|leanin-quic|peer|driver|runner)|re-measure[^.]{0,320}(Http\.H3|leanin-quic pin|benchmark peer)'

check_literals package-readme-bench packages/transport-quic/README.md \
  'bench/scripts/run-h3-client-bench.sh' \
  'bench/contracts/h3-client-bench-shape.sh' \
  'transport-quic-bench' \
  'H3S5' \
  '#254'

check_regexes package-readme-bench-limits packages/transport-quic/README.md \
  'loopback' \
  'no independent (HTTP/3|H3) peer' \
  'static-table/literal-only|static/literal-only' \
  'leanin-quic#22' \
  'congestion[^.]{0,200}(refus|retry)|refus[^.]{0,120}congestion'

check_regexes readme-e2e README.md \
  'HTTP/3 end-to-end client benchmark' \
  'bench/scripts/run-h3-client-bench.sh' \
  'bench/contracts/h3-client-bench-shape.sh' \
  'H3S5' \
  'leanin-quic#22' \
  'no thresholds|never asserted|recorded, never asserted'

check_literals agents-e2e AGENTS.md \
  'H3S5' \
  'bench/scripts/run-h3-client-bench.sh' \
  'bench/contracts/h3-client-bench-shape.sh' \
  '#254' \
  'leanin-quic#22'

check_regexes agents-e2e-facts AGENTS.md \
  'congestion[^.]{0,200}(refus|retry)|refus[^.]{0,120}congestion' \
  'HTTP/3 end-to-end client benchmark' \
  'loopback' \
  'no thresholds|never asserted|recorded, never asserted'

check_literals third-party-pins docs/THIRD_PARTY.md \
  'leanin-quic' \
  '1dedd4dd56bb7dcdd9072ad612bf157817d77ae8' \
  'v0.34.1' \
  '8fd028ee28d00368e40c2fcfad1c31258f4ef099' \
  'v0.37.0' \
  '2e26b6a4ba14334a3b6ccef70828019dda986a52' \
  'v0.9.0' \
  'd6496a88f9a08288b9fb418a40144095175deb86' \
  'v0.2.0' \
  '8541e02454cc9202f4bc681607d2ef726efc6662' \
  'sc-tls-lean' \
  'sc-crypto-ffi' \
  'leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle' \
  'leanin-v0.37.0.bundle' \
  'sc-tls-lean-v0.9.0.bundle' \
  'sc-crypto-lean-v0.2.0.bundle'

# --- Bench source and lake target shape ---
check_literals bench-lakefile bench/lakefile.lean \
  'lean_exe «bench-h3-frame-decode»' \
  'lean_exe «bench-h3-qpack-decode»' \
  'lean_exe «bench-h3-qpack-encode»'

check_literals frame-source bench/H3FrameDecode.lean \
  'import Http.H3.Frame' \
  'import Bench' \
  'Http.H3.Frame.decodeHeader' \
  'Http.H3.Frame.decode'

check_literals qpack-decode-source bench/H3QpackDecode.lean \
  'import Http.H3.Qpack' \
  'import Bench' \
  'Http.H3.Qpack.Decoder.decodeFieldSection' \
  'Http.H3.Qpack.Decoder.feedEncoderStream'

check_literals qpack-encode-source bench/H3QpackEncode.lean \
  'import Http.H3.Qpack' \
  'import Bench' \
  'Http.H3.Qpack.Encoder.encodeFieldSection'

# --- H3D2 end-to-end benchmark source, target, and runner shape ---
check_literals bench-package-lakefile packages/transport-quic/lakefile.lean \
  'lean_lib TransportQuicBenchSupport' \
  'lean_exe «transport-quic-bench»'

check_literals bench-e2e-runner bench/scripts/run-h3-client-bench.sh \
  '--requests' \
  '--rounds' \
  '--warmup' \
  '--scenarios' \
  '--large-mib' \
  '--idle-ms' \
  '--out' \
  '--timeout-seconds' \
  '--client-cpus' \
  '--peer-cpus' \
  '--help' \
  'H3BENCH_CLIENT_CERT' \
  'H3BENCH_CLIENT_KEY' \
  'flock'

check_literals bench-e2e-main packages/transport-quic/bench/TransportQuicBenchMain.lean \
  '--role peer' \
  '--role client' \
  'H3BENCH_CLIENT_CERT' \
  'H3BENCH_CLIENT_KEY' \
  'h3bench-peer'

check_literals bench-e2e-driver packages/transport-quic/bench/TransportQuicBench/Driver.lean \
  'allScenarios' \
  'paused-backpressure' \
  'upload-flow-control' \
  'cancel-deadline-reset' \
  'reuse-idle'

check_literals bench-e2e-peer packages/transport-quic/bench/TransportQuicBench/Peer.lean \
  'QuicDriver.Server' \
  '127.0.0.1' \
  'maxDatagramSize := 40000' \
  'retryableSendError' \
  'h3bench-peer'

check_literals bench-e2e-metrics packages/transport-quic/bench/TransportQuicBench/Metrics.lean \
  'h3bench round=' \
  'p50_us' \
  'p99_us' \
  'client_cpu_s' \
  'client_rss_peak_kib' \
  'execution=native' \
  'pin_status'

# --- H3B4 pure-codec H3 benchmark preservation ---
check_literals bench-microbench-h3 bench/contracts/microbench-structure.sh \
  'bench-h3-frame-decode' \
  'bench-h3-qpack-decode' \
  'bench-h3-qpack-encode'

bench_import_fail=0
for source in "${h3_sources[@]}"; do
  if grep -qE '^import (LeanIn|QuicDriver|Quic|TransportQuic|Std\.Async)|^open .*(LeanIn|QuicDriver|TransportQuic|Std\.Async)' "$source"; then
    printf 'FAIL bench-deps: %s imports or opens an adapter/runtime module\n' "$source" >&2
    bench_import_fail=1
    fail=1
  fi
done
if [ "$bench_import_fail" -eq 0 ]; then
  printf 'PASS bench-deps: pure H3 bench sources import only the root http package and Bench\n'
fi

# --- H3D2: client protocol policy documentation and client-policy source absence ---
strip_lean_comments() {
  awk '
  BEGIN { state = 0; depth = 0 }
  {
    line = $0
    n = length(line)
    out = ""
    i = 1
    while (i <= n) {
      c = substr(line, i, 1)
      c2 = (i < n) ? substr(line, i, 2) : ""
      if (state == 0) {
        if (c2 == "/-") {
          state = 1
          depth = 1
          out = out " "
          i += 2
          continue
        }
        if (c2 == "--") {
          state = 2
          i += 2
          continue
        }
        if (c == "\"") {
          state = 3
          out = out c
          i += 1
          continue
        }
        out = out c
        i += 1
        continue
      }
      if (state == 1) {
        if (c2 == "/-") {
          depth += 1
          i += 2
          continue
        }
        if (c2 == "-/") {
          depth -= 1
          i += 2
          if (depth == 0) state = 0
          continue
        }
        i += 1
        continue
      }
      if (state == 2) {
        i = n + 1
        continue
      }
      if (state == 3) {
        out = out c
        if (c == "\\") {
          if (i < n) {
            out = out substr(line, i + 1, 1)
            i += 2
            continue
          }
          i += 1
          continue
        }
        if (c == "\"") {
          state = 0
          i += 1
          continue
        }
        i += 1
        continue
      }
    }
    if (state == 2) state = 0
    print out
  }' "$1"
}

detects_hidden_h3_path() {
  local file="$1"
  grep -qiE -- 'alt-svc|altsvc' "$file" ||
    grep -qiE -- 'quic|quicdriver|transportquic' "$file" ||
    grep -qiE -- '(^|[^A-Za-z0-9_])udp([^A-Za-z0-9_]|$)' "$file" ||
    grep -qiE -- '"h3"' "$file" ||
    grep -qE -- '(^|[^A-Za-z0-9_])(QuicDriver|Net\.Udp)([^A-Za-z0-9_]|$)' "$file"
}

# Same-run controls for the source-absence detector and comment stripper.
cat >"$control_tmp/affirmative-alt-svc.lean" <<'EOF'
def x := "alt-svc"
EOF
strip_lean_comments "$control_tmp/affirmative-alt-svc.lean" >"$control_tmp/affirmative-alt-svc.stripped"
if detects_hidden_h3_path "$control_tmp/affirmative-alt-svc.stripped"; then
  printf 'PASS self-control: source-absence detector flags code string Alt-Svc token\n'
else
  printf 'FAIL self-control: source-absence detector missed code Alt-Svc token\n' >&2
  fail=1
fi

cat >"$control_tmp/affirmative-quic.lean" <<'EOF'
import QuicDriver
def y := "h3"
def addr : Net.Udp := default
EOF
strip_lean_comments "$control_tmp/affirmative-quic.lean" >"$control_tmp/affirmative-quic.stripped"
if detects_hidden_h3_path "$control_tmp/affirmative-quic.stripped"; then
  printf 'PASS self-control: source-absence detector flags QuicDriver/Net.Udp identifiers and "h3" literal\n'
else
  printf 'FAIL self-control: source-absence detector missed QuicDriver/Net.Udp or "h3" code token\n' >&2
  fail=1
fi

cat >"$control_tmp/negative-comments.lean" <<'EOF'
/-! Alt-Svc QUIC UDP TransportQuic "h3" QuicDriver Net.Udp -/
/- outer comment
  /- nested alt-svc quic udp "h3" -/
  still outer QuicDriver
-/
def clean := 1 -- line comment alt-svc quic udp "h3" QuicDriver Net.Udp
EOF
strip_lean_comments "$control_tmp/negative-comments.lean" >"$control_tmp/negative-comments.stripped"
if ! detects_hidden_h3_path "$control_tmp/negative-comments.stripped"; then
  printf 'PASS self-control: source-absence detector ignores block, nested/doc, and line comment tokens\n'
else
  printf 'FAIL self-control: source-absence detector flagged comment-only tokens\n' >&2
  fail=1
fi

cat >"$control_tmp/clean-code.lean" <<'EOF'
def protocol := "http/1.1"
def negotiate := "h2"
EOF
strip_lean_comments "$control_tmp/clean-code.lean" >"$control_tmp/clean-code.stripped"
if ! detects_hidden_h3_path "$control_tmp/clean-code.stripped"; then
  printf 'PASS self-control: source-absence detector accepts clean client policy code\n'
else
  printf 'FAIL self-control: source-absence detector flagged clean code\n' >&2
  fail=1
fi

cat >"$control_tmp/strip-mixed.lean" <<'EOF'
/- block comment quic -/
def keepToken := "alt-svc" -- trailing comment quic
EOF
strip_lean_comments "$control_tmp/strip-mixed.lean" >"$control_tmp/strip-mixed.stripped"
if grep -qF -- 'def keepToken := "alt-svc"' "$control_tmp/strip-mixed.stripped" &&
  ! grep -qiE -- 'quic' "$control_tmp/strip-mixed.stripped" &&
  detects_hidden_h3_path "$control_tmp/strip-mixed.stripped"; then
  printf 'PASS self-control: comment stripper removes comments and preserves code tokens\n'
else
  printf 'FAIL self-control: comment stripper corrupted code tokens or kept comment tokens\n' >&2
  fail=1
fi

# Actual source-absence check over client policy sources.
policy_source_roots=(Http/Client Http/Session packages/transport-leanin/TransportLeanin packages/transport-std/TransportStd)
policy_sources=("Http/Protocol.lean")
for root in "${policy_source_roots[@]}"; do
  if [ ! -d "$root" ]; then
    printf 'FAIL client-policy-source-absence: directory %s does not exist\n' "$root" >&2
    fail=1
    continue
  fi
  while IFS= read -r file; do
    policy_sources+=("$file")
  done < <(find "$root" -type f -name '*.lean' | sort)
done

source_absence_fail=0
source_checked=0
for source in "${policy_sources[@]}"; do
  if [ ! -f "$source" ]; then
    printf 'FAIL client-policy-source-absence: %s does not exist\n' "$source" >&2
    source_absence_fail=1
    fail=1
    continue
  fi
  source_checked=$((source_checked + 1))
  stripped="$control_tmp/stripped-$source_checked.lean"
  strip_lean_comments "$source" >"$stripped"
  if detects_hidden_h3_path "$stripped"; then
    printf 'FAIL client-policy-source-absence: %s code contains a hidden Alt-Svc/QUIC/UDP/H3 token\n' "$source" >&2
    grep -niE -- 'alt-svc|altsvc|quic|transportquic|(^|[^A-Za-z0-9_])udp([^A-Za-z0-9_]|$)|"h3"|QuicDriver|Net\.Udp' "$stripped" | head -5 >&2
    source_absence_fail=1
    fail=1
  fi
done
if [ "$source_absence_fail" -eq 0 ]; then
  printf 'PASS client-policy-source-absence: %d client policy sources contain no Alt-Svc/QUIC/UDP/H3 token after comment stripping\n' "$source_checked"
fi

# Required documented client protocol policy facts.
check_literals readme-protocol-policy-facts README.md \
  'TransportQuic' \
  '["h2", "http/1.1"]' \
  '["http/1.1"]' \
  'Http.Protocol.Preference.isAutomatic' \
  'Http.Protocol.Preference.requestsHttp3' \
  'Http.Protocol.automaticAlpn' \
  'Http.Client.DestinationConfig.requestsHttp3'

check_regexes readme-protocol-policy README.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'only explicit opt-in HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'TCP/TLS HTTP/1\.1 and HTTP/2 routes.{0,300}UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

check_literals agents-protocol-policy-facts AGENTS.md \
  'TransportQuic' \
  '["h2", "http/1.1"]' \
  '["http/1.1"]' \
  'Http.Protocol.Preference.isAutomatic' \
  'Http.Protocol.Preference.requestsHttp3' \
  'Http.Protocol.automaticAlpn' \
  'Http.Client.DestinationConfig.requestsHttp3'

check_regexes agents-protocol-policy AGENTS.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'only explicit opt-in HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'TCP/TLS HTTP/1\.1 and HTTP/2 routes.{0,300}UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

check_literals performance-protocol-policy-facts docs/PERFORMANCE.md \
  'TransportQuic' \
  '["h2", "http/1.1"]'

check_regexes performance-protocol-policy docs/PERFORMANCE.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'TCP/TLS HTTP/1\.1 and HTTP/2 routes.{0,300}UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

check_literals leanin-protocol-policy-facts packages/transport-leanin/README.md \
  'TransportQuic' \
  '["h2", "http/1.1"]' \
  '["http/1.1"]' \
  'Http.Protocol.Preference.isAutomatic' \
  'Http.Protocol.Preference.requestsHttp3' \
  'Http.Protocol.automaticAlpn' \
  'Http.Client.DestinationConfig.requestsHttp3'

check_regexes leanin-protocol-policy packages/transport-leanin/README.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'separate standalone.{0,80}explicit opt-in HTTP/3 client over UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

check_literals std-protocol-policy-facts packages/transport-std/README.md \
  'TransportQuic' \
  '["h2", "http/1.1"]' \
  '["http/1.1"]' \
  'Http.Protocol.Preference.isAutomatic' \
  'Http.Protocol.Preference.requestsHttp3' \
  'Http.Protocol.automaticAlpn' \
  'Http.Client.DestinationConfig.requestsHttp3'

check_regexes std-protocol-policy packages/transport-std/README.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'TransportStd.{0,120}no HTTP/3 route' \
  'one-shot.{0,120}TransportStd\.Negotiation\.open.{0,120}TransportStd\.exchange.{0,200}where HTTP/2 over TLS is carried' \
  'TransportStd\.Client.{0,80}HTTP/1\.1-only capabilities.{0,200}\.negotiate.{0,80}plans HTTP/1\.1.{0,80}\["http/1\.1"\]' \
  'cleartext plans HTTP/1\.1 with no ALPN' \
  'explicit .{0,4}\.http2.{0,10}\.http3.{0,80}refused typed before any socket' \
  'openExchange.{0,80}connect.{0,120}reused carrier.{0,120}accept only .{0,10}http/1\.1.{0,80}refuse .{0,10}h2.{0,40}Error\.alpnMismatch' \
  'separate.{0,40}TransportQuic.{0,200}UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

check_literals quic-protocol-policy-facts packages/transport-quic/README.md \
  'TransportQuic' \
  '["h2", "http/1.1"]' \
  '["http/1.1"]' \
  'TlsConfig.alpnProtocols' \
  '#["h3"]' \
  'Error.alpnRefused'

check_regexes quic-protocol-policy packages/transport-quic/README.md \
  'where HTTP/2 over TLS is carried.{0,80}offers.{0,20}\["h2", "http/1\.1"\].{0,60}HTTP/2 with HTTP/1\.1 fallback in one ALPN handshake.{0,160}(route or capability set|capability set).{0,80}\["http/1\.1"\]' \
  '\.negotiate.{0,80}excludes HTTP/3' \
  'never (offers|selects)[^.]{0,80}(HTTP/3|h3)' \
  'explicit opt-in (client-side )?HTTP/3' \
  'only explicit opt-in HTTP/3' \
  'typed.{0,60}\.http3.{0,60}refus' \
  'Alt-Svc.{0,120}UDP/QUIC.{0,120}while HTTP/3 is disabled' \
  'TCP/TLS HTTP/1\.1 and HTTP/2 routes.{0,200}UDP/QUIC' \
  'silent fallback from HTTP/3 to HTTP/2.{0,120}(silent )?upgrade from HTTP/2 to HTTP/3' \
  'ALPN.{0,10}h3'

if [ "$fail" -eq 0 ]; then
  printf 'PASS h3-bench-h3b4: pure-codec H3 bench sources, targets, and microbench structure preserved\n'
fi
exit "$fail"
