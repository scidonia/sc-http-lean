#!/usr/bin/env bash
# Contract: the WebSocket bench driver runs a small two-round measurement
# against a loopback `bench-serving --mode
# h1-carrier-group-pinned-streaming-upgrade` peer and a raw TCP octet
# echo peer, and emits keyed `wsbench-meta`, `wsbench validation`, and
# measured `wsbench upgrade|echo|concurrent|socket|ceiling` lines in declared
# order.
#
# Actor: a caller running bench/contracts/websocket-shape.sh from the
# repository root through the dev shell; the contract invokes
# bench/scripts/run-websocket-bench.sh with --rounds 2 --messages 10
# --upgrades 3 --warmup 2 --out <tmp> (no new option flags, so the driver's
# default connections=4, in_flight=4, workers=4 are pinned), and the driver
# starts the real h1-carrier-group-pinned-streaming-upgrade and ceiling peers
# on loopback; the legacy --mode ws-serve alias is accepted and emits the
# canonical serve-carrier mode label.
# Boundary: the driver's exit status within a bounded wait, its stdout, and
# the --out copy at <out_dir>/websocket.log; nothing inside the server routes,
# the runtime, the codec, the client library, or the harness is reached.
# Outcome: the contract exits 0 iff its parser self-controls pass before any
# executable output is inspected, the driver exits 0 within 600s, the 23
# required meta keys appear exactly once with non-empty values plus the exact
# fixed descriptors (including connections=4, in_flight=4, workers=4, and the
# concurrent_construction descriptor) and caveat wording, the 32 validation
# lines appear in declared arm order before every measured line, the 64
# measured lines appear in exact round and declared arm order with exact key
# tuples and peer/input bindings (concurrent lines bind size, connections=4,
# in_flight=4, messages=40, peer=h1-carrier-group-pinned-streaming-upgrade),
# the wsbench lines of stdout and the
# --out log are byte-identical, and the vocabulary guard finds no restricted
# wording in the captured output.
# Measured figures and host metadata values are deliberately never asserted.
# Run from the repository root.
set -u

rounds=2
messages=10
upgrades=3
warmup=2
connections=4
in_flight=4
workers=4
sizes=(16 64 256 512 65536)
arms=(
  upgrade-pinned upgrade-ordinary
  pinned-16 ordinary-16 pinned-64 ordinary-64 pinned-256 ordinary-256
  pinned-512 ordinary-512 pinned-65536 ordinary-65536
  concurrent-pinned-16 concurrent-ordinary-16
  concurrent-pinned-64 concurrent-ordinary-64
  concurrent-pinned-256 concurrent-ordinary-256
  concurrent-pinned-512 concurrent-ordinary-512
  concurrent-pinned-65536 concurrent-ordinary-65536
  socket-16 socket-64 socket-256 socket-512 socket-65536
  ceiling-16 ceiling-64 ceiling-256 ceiling-512 ceiling-65536
)
meta_keys=(
  timestamp lean_version git_head uname nproc cpu_model governor
  peer ceiling_peer transport_modes sizes arms rounds messages upgrades
  warmup connections in_flight workers concurrent_construction socket_path
  ceiling_construction caveat
)
concurrent_construction='one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection'\''s message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections'

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-websocket-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
trap 'rm -rf "$work_dir"' EXIT

is_rate() {
  [[ $1 =~ ^[0-9]+\.[0-9]{2}$ ]]
}

is_latency() {
  [[ $1 =~ ^([0-9]+ns|[0-9]+\.[0-9]{3}(us|ms|s))$ ]]
}

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

check_meta() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local line body key value known k i
  local meta_total=0 ok=1
  local -A meta_seen=()
  # The patterns are fixed program constants, not expressions of this shell.
  # shellcheck disable=SC2016
  local fixed_keys=(peer ceiling_peer transport_modes sizes arms rounds messages upgrades warmup connections in_flight workers concurrent_construction socket_path ceiling_construction)
  # shellcheck disable=SC2016
  local fixed_lines=(
    "wsbench-meta peer=bench-serving --mode h1-carrier-group-pinned-streaming-upgrade"
    "wsbench-meta ceiling_peer=ws-ceiling-peer raw TCP octet echo on 127.0.0.1"
    "wsbench-meta transport_modes=pinned ordinary"
    "wsbench-meta sizes=${sizes[*]}"
    "wsbench-meta arms=${arms[*]}"
    "wsbench-meta rounds=$rounds"
    "wsbench-meta messages=$messages"
    "wsbench-meta upgrades=$upgrades"
    "wsbench-meta warmup=$warmup"
    "wsbench-meta connections=$connections"
    "wsbench-meta in_flight=$in_flight"
    "wsbench-meta workers=$workers"
    "wsbench-meta concurrent_construction=$concurrent_construction"
    "wsbench-meta socket_path=WebSocketLeanin.Socket.connect + Socket.write + Socket.stream + LeanIn.Net.BufReader pinned"
    "wsbench-meta ceiling_construction=raw TCP octet echo peer on 127.0.0.1; masked client binary frame encoded with Http.WebSocket.encode, written, exact echoed count read, decoded with Http.WebSocket.decodeClient and payload validated; no HTTP upgrade and no WebSocket server route"
  )
  while IFS= read -r line; do
    case "$line" in
    "wsbench-meta "*)
      meta_total=$((meta_total + 1))
      body="${line#wsbench-meta }"
      if [[ $body == *=* ]]; then
        key="${body%%=*}"
        value="${body#*=}"
      else
        key="$body"
        value=""
      fi
      if [ -z "$key" ]; then
        printf 'FAIL meta: %s malformed meta line with empty key: %s\n' "$label" "$line" >&2
        ok=0
        continue
      fi
      meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
      if [ -z "$value" ]; then
        printf 'FAIL meta: %s key %s has an empty value\n' "$label" "$key" >&2
        ok=0
      fi
      known=0
      for k in "${meta_keys[@]}"; do
        if [ "$k" = "$key" ]; then
          known=1
          break
        fi
      done
      if [ "$known" -eq 0 ]; then
        printf 'FAIL meta: %s unknown wsbench-meta key %s\n' "$label" "$key" >&2
        ok=0
      fi
      ;;
    esac
  done <"$log"
  if [ "$meta_total" -ne 23 ]; then
    printf 'FAIL meta: %s %d wsbench-meta lines, expected exactly 23\n' \
      "$label" "$meta_total" >&2
    ok=0
  fi
  for key in "${meta_keys[@]}"; do
    if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta: %s key %s present %s times, expected exactly 1\n' \
        "$label" "$key" "${meta_seen[$key]:-0}" >&2
      ok=0
    fi
  done
  for i in "${!fixed_keys[@]}"; do
    key="${fixed_keys[$i]}"
    if ! grep -Fxq -- "${fixed_lines[$i]}" "$log"; then
      printf 'FAIL meta: %s missing or non-matching settled line for %s\n' \
        "$label" "$key" >&2
      ok=0
    fi
  done
  if [ "$ok" -eq 1 ]; then
    return 0
  fi
  return 1
}

check_caveat() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local expected='wsbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance'
  if ! grep -Fxq -- "$expected" "$log"; then
    printf 'FAIL caveat: %s caveat line does not match the settled wording\n' "$label" >&2
    return 1
  fi
  return 0
}

check_validation() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local line lineno=0 last_val_line=0 first_measured_line=0
  local val_line_count=0 ok=1 i expected arm
  local -a val_arms=()
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local validation_re='^wsbench validation ([a-z0-9-]+)=ok$'
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    case "$line" in
    "wsbench validation "*)
      val_line_count=$((val_line_count + 1))
      last_val_line=$lineno
      if [[ $line =~ $validation_re ]]; then
        val_arms+=("${BASH_REMATCH[1]}")
      else
        printf 'FAIL validation: %s malformed validation line at line %d: %s\n' \
          "$label" "$lineno" "$line" >&2
        ok=0
      fi
      ;;
    "wsbench upgrade "* | "wsbench echo "* | "wsbench concurrent "* | "wsbench socket "* | "wsbench ceiling "*)
      if [ "$first_measured_line" -eq 0 ]; then
        first_measured_line=$lineno
      fi
      ;;
    esac
  done <"$log"
  if [ "$val_line_count" -ne 32 ]; then
    printf 'FAIL validation: %s %d validation lines, expected exactly 32\n' \
      "$label" "$val_line_count" >&2
    ok=0
  fi
  for i in "${!arms[@]}"; do
    expected="${arms[$i]}"
    if [ "$i" -ge "${#val_arms[@]}" ]; then
      printf 'FAIL validation: %s missing validation line for expected arm %s at position %d\n' \
        "$label" "$expected" "$((i + 1))" >&2
      ok=0
    else
      arm="${val_arms[$i]}"
      if [ "$arm" != "$expected" ]; then
        printf 'FAIL validation: %s order mismatch at position %d: got %s, expected %s\n' \
          "$label" "$((i + 1))" "$arm" "$expected" >&2
        ok=0
      fi
    fi
  done
  if [ "${#val_arms[@]}" -gt "${#arms[@]}" ]; then
    printf 'FAIL validation: %s %d validation arms, expected exactly %d declared arms\n' \
      "$label" "${#val_arms[@]}" "${#arms[@]}" >&2
    ok=0
  fi
  if [ "$last_val_line" -eq 0 ]; then
    printf 'FAIL validation: %s placement check found no validation lines\n' "$label" >&2
    ok=0
  elif [ "$first_measured_line" -eq 0 ]; then
    printf 'FAIL validation: %s placement check found no measured lines\n' "$label" >&2
    ok=0
  elif [ "$last_val_line" -ge "$first_measured_line" ]; then
    printf 'FAIL validation: %s placement: last validation line %d is not before first measured line %d\n' \
      "$label" "$last_val_line" "$first_measured_line" >&2
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    return 0
  fi
  return 1
}

report_malformed_measured() {
  # $1 = label, $2 = kind, $3 = line, $4 = line number.
  local label="$1" kind="$2" line="$3" lineno="$4"
  local noted=0 expected_peer="" value=""
  if [[ $line =~ msgs_s=([^[:space:]]+) ]]; then
    value="${BASH_REMATCH[1]}"
    if ! is_rate "$value"; then
      printf 'FAIL measured: %s msgs_s format invalid at line %s: %s\n' \
        "$label" "$lineno" "$value" >&2
      noted=1
    fi
  fi
  if [[ $line =~ p50=([^[:space:]]+) ]]; then
    value="${BASH_REMATCH[1]}"
    if ! is_latency "$value"; then
      printf 'FAIL measured: %s p50 format invalid at line %s: %s\n' \
        "$label" "$lineno" "$value" >&2
      noted=1
    fi
  fi
  if [[ $line =~ p99=([^[:space:]]+) ]]; then
    value="${BASH_REMATCH[1]}"
    if ! is_latency "$value"; then
      printf 'FAIL measured: %s p99 format invalid at line %s: %s\n' \
        "$label" "$lineno" "$value" >&2
      noted=1
    fi
  fi
  if [[ $line =~ load_before=([^[:space:]]+) ]]; then
    value="${BASH_REMATCH[1]}"
    if ! is_number "$value"; then
      printf 'FAIL measured: %s load_before format invalid at line %s: %s\n' \
        "$label" "$lineno" "$value" >&2
      noted=1
    fi
  fi
  if [[ $line =~ load_after=([^[:space:]]+) ]]; then
    value="${BASH_REMATCH[1]}"
    if ! is_number "$value"; then
      printf 'FAIL measured: %s load_after format invalid at line %s: %s\n' \
        "$label" "$lineno" "$value" >&2
      noted=1
    fi
  fi
  case "$kind" in
  echo | concurrent | socket) expected_peer=h1-carrier-group-pinned-streaming-upgrade ;;
  ceiling) expected_peer=raw-echo ;;
  esac
  if [ -n "$expected_peer" ]; then
    if [[ $line =~ peer=([^[:space:]]+) ]]; then
      value="${BASH_REMATCH[1]}"
      if [ "$value" != "$expected_peer" ]; then
        printf 'FAIL measured: %s peer binding mismatch for %s line at line %s: expected peer=%s, got peer=%s\n' \
          "$label" "$kind" "$lineno" "$expected_peer" "$value" >&2
        noted=1
      fi
    fi
  elif [[ $line == *" peer="* ]]; then
    printf 'FAIL measured: %s upgrade line carries unexpected peer field at line %s: %s\n' \
      "$label" "$lineno" "$line" >&2
    noted=1
  fi
  if [ "$noted" -eq 0 ]; then
    printf 'FAIL measured: %s malformed %s line (key tuple/order) at line %s: %s\n' \
      "$label" "$kind" "$lineno" "$line" >&2
  fi
}

check_measured() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local line lineno=0 ok=1 measured_count=0
  local expected_total=$((rounds * ${#arms[@]}))
  local per_upgrade=0 per_echo=0 per_concurrent=0 per_socket=0 per_ceiling=0
  local upgrade_count=0 echo_count=0 concurrent_count=0 socket_count=0 ceiling_count=0
  local kind idx expected_round expected_arm expected_kind a pair
  local parsed_arm parsed_round parsed_size parsed_messages parsed_msgs_s
  local parsed_connections parsed_in_flight
  local parsed_p50 parsed_p99 parsed_load_before parsed_load_after parsed_upgrades
  local arm_size expected_size expected_concurrent_messages r_index=1
  local -A pair_seen=()
  # The patterns are fixed program constants, not expressions of this shell.
  # shellcheck disable=SC2016
  local upgrade_re='^wsbench upgrade arm=(upgrade-pinned|upgrade-ordinary) round=([1-9][0-9]*) upgrades=([0-9]+) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+)$'
  # shellcheck disable=SC2016
  local echo_re='^wsbench echo arm=((pinned|ordinary)-(16|64|256|512|65536)) round=([1-9][0-9]*) size=(16|64|256|512|65536) messages=([0-9]+) msgs_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) peer=h1-carrier-group-pinned-streaming-upgrade$'
  # shellcheck disable=SC2016
  local concurrent_re='^wsbench concurrent arm=(concurrent-(pinned|ordinary)-(16|64|256|512|65536)) round=([1-9][0-9]*) size=(16|64|256|512|65536) connections=([0-9]+) in_flight=([0-9]+) messages=([0-9]+) msgs_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) peer=h1-carrier-group-pinned-streaming-upgrade$'
  # shellcheck disable=SC2016
  local socket_re='^wsbench socket arm=(socket-(16|64|256|512|65536)) round=([1-9][0-9]*) size=(16|64|256|512|65536) messages=([0-9]+) msgs_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) peer=h1-carrier-group-pinned-streaming-upgrade$'
  # shellcheck disable=SC2016
  local ceiling_re='^wsbench ceiling arm=(ceiling-(16|64|256|512|65536)) round=([1-9][0-9]*) size=(16|64|256|512|65536) messages=([0-9]+) msgs_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) peer=raw-echo$'
  for a in "${arms[@]}"; do
    case "$a" in
    upgrade-*) per_upgrade=$((per_upgrade + 1)) ;;
    pinned-* | ordinary-*) per_echo=$((per_echo + 1)) ;;
    concurrent-*) per_concurrent=$((per_concurrent + 1)) ;;
    socket-*) per_socket=$((per_socket + 1)) ;;
    ceiling-*) per_ceiling=$((per_ceiling + 1)) ;;
    esac
  done
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    if [[ $line == "wsbench-meta "* ]]; then
      continue
    fi
    if [[ $line == "wsbench validation "* ]]; then
      continue
    fi
    if [[ $line != wsbench* ]]; then
      continue
    fi
    case "$line" in
    "wsbench upgrade "*) kind=upgrade ;;
    "wsbench echo "*) kind="echo" ;;
    "wsbench concurrent "*) kind=concurrent ;;
    "wsbench socket "*) kind=socket ;;
    "wsbench ceiling "*) kind=ceiling ;;
    *)
      printf 'FAIL measured: %s unexpected wsbench line at line %d: %s\n' \
        "$label" "$lineno" "$line" >&2
      ok=0
      continue
      ;;
    esac
    idx="$measured_count"
    measured_count=$((measured_count + 1))
    case "$kind" in
    upgrade) upgrade_count=$((upgrade_count + 1)) ;;
    echo) echo_count=$((echo_count + 1)) ;;
    concurrent) concurrent_count=$((concurrent_count + 1)) ;;
    socket) socket_count=$((socket_count + 1)) ;;
    ceiling) ceiling_count=$((ceiling_count + 1)) ;;
    esac
    expected_round=""
    expected_arm=""
    expected_kind=""
    if [ "$idx" -lt "$expected_total" ]; then
      expected_round=$((idx / ${#arms[@]} + 1))
      expected_arm="${arms[$((idx % ${#arms[@]}))]}"
      case "$expected_arm" in
      upgrade-*) expected_kind=upgrade ;;
      pinned-* | ordinary-*) expected_kind="echo" ;;
      concurrent-*) expected_kind=concurrent ;;
      socket-*) expected_kind=socket ;;
      ceiling-*) expected_kind=ceiling ;;
      esac
      if [ "$kind" != "$expected_kind" ]; then
        printf 'FAIL measured: %s sequence mismatch at index %d line %d: got kind %s, expected round %s arm %s (%s)\n' \
          "$label" "$idx" "$lineno" "$kind" "$expected_round" "$expected_arm" "$expected_kind" >&2
        ok=0
      fi
    else
      printf 'FAIL measured: %s extra measured line at index %d line %d: %s\n' \
        "$label" "$idx" "$lineno" "$line" >&2
      ok=0
    fi
    parsed_arm=""
    parsed_round=""
    parsed_size=""
    parsed_connections=""
    parsed_in_flight=""
    parsed_messages=""
    parsed_msgs_s=""
    parsed_p50=""
    parsed_p99=""
    parsed_load_before=""
    parsed_load_after=""
    parsed_upgrades=""
    case "$kind" in
    upgrade)
      if [[ $line =~ $upgrade_re ]]; then
        parsed_arm="${BASH_REMATCH[1]}"
        parsed_round="${BASH_REMATCH[2]}"
        parsed_upgrades="${BASH_REMATCH[3]}"
        parsed_p50="${BASH_REMATCH[4]}"
        parsed_p99="${BASH_REMATCH[5]}"
        parsed_load_before="${BASH_REMATCH[6]}"
        parsed_load_after="${BASH_REMATCH[7]}"
      else
        report_malformed_measured "$label" "$kind" "$line" "$lineno"
        ok=0
      fi
      ;;
    echo)
      if [[ $line =~ $echo_re ]]; then
        parsed_arm="${BASH_REMATCH[1]}"
        parsed_round="${BASH_REMATCH[4]}"
        parsed_size="${BASH_REMATCH[5]}"
        parsed_messages="${BASH_REMATCH[6]}"
        parsed_msgs_s="${BASH_REMATCH[7]}"
        parsed_p50="${BASH_REMATCH[8]}"
        parsed_p99="${BASH_REMATCH[9]}"
        parsed_load_before="${BASH_REMATCH[10]}"
        parsed_load_after="${BASH_REMATCH[11]}"
      else
        report_malformed_measured "$label" "$kind" "$line" "$lineno"
        ok=0
      fi
      ;;
    concurrent)
      if [[ $line =~ $concurrent_re ]]; then
        parsed_arm="${BASH_REMATCH[1]}"
        parsed_round="${BASH_REMATCH[4]}"
        parsed_size="${BASH_REMATCH[5]}"
        parsed_connections="${BASH_REMATCH[6]}"
        parsed_in_flight="${BASH_REMATCH[7]}"
        parsed_messages="${BASH_REMATCH[8]}"
        parsed_msgs_s="${BASH_REMATCH[9]}"
        parsed_p50="${BASH_REMATCH[10]}"
        parsed_p99="${BASH_REMATCH[11]}"
        parsed_load_before="${BASH_REMATCH[12]}"
        parsed_load_after="${BASH_REMATCH[13]}"
      else
        report_malformed_measured "$label" "$kind" "$line" "$lineno"
        ok=0
      fi
      ;;
    socket)
      if [[ $line =~ $socket_re ]]; then
        parsed_arm="${BASH_REMATCH[1]}"
        parsed_round="${BASH_REMATCH[3]}"
        parsed_size="${BASH_REMATCH[4]}"
        parsed_messages="${BASH_REMATCH[5]}"
        parsed_msgs_s="${BASH_REMATCH[6]}"
        parsed_p50="${BASH_REMATCH[7]}"
        parsed_p99="${BASH_REMATCH[8]}"
        parsed_load_before="${BASH_REMATCH[9]}"
        parsed_load_after="${BASH_REMATCH[10]}"
      else
        report_malformed_measured "$label" "$kind" "$line" "$lineno"
        ok=0
      fi
      ;;
    ceiling)
      if [[ $line =~ $ceiling_re ]]; then
        parsed_arm="${BASH_REMATCH[1]}"
        parsed_round="${BASH_REMATCH[3]}"
        parsed_size="${BASH_REMATCH[4]}"
        parsed_messages="${BASH_REMATCH[5]}"
        parsed_msgs_s="${BASH_REMATCH[6]}"
        parsed_p50="${BASH_REMATCH[7]}"
        parsed_p99="${BASH_REMATCH[8]}"
        parsed_load_before="${BASH_REMATCH[9]}"
        parsed_load_after="${BASH_REMATCH[10]}"
      else
        report_malformed_measured "$label" "$kind" "$line" "$lineno"
        ok=0
      fi
      ;;
    esac
    if [ -z "$parsed_arm" ]; then
      continue
    fi
    pair="$parsed_round:$parsed_arm"
    pair_seen[$pair]=$((${pair_seen[$pair]:-0} + 1))
    if [ -n "$expected_arm" ]; then
      if [ "$parsed_arm" != "$expected_arm" ]; then
        printf 'FAIL measured: %s sequence mismatch at index %d line %d: got round %s arm %s, expected round %s arm %s\n' \
          "$label" "$idx" "$lineno" "$parsed_round" "$parsed_arm" "$expected_round" "$expected_arm" >&2
        ok=0
      fi
      if [ "$parsed_round" != "$expected_round" ]; then
        printf 'FAIL measured: %s sequence mismatch at index %d line %d: got round %s arm %s, expected round %s arm %s\n' \
          "$label" "$idx" "$lineno" "$parsed_round" "$parsed_arm" "$expected_round" "$expected_arm" >&2
        ok=0
      fi
    fi
    case "$kind" in
    upgrade)
      if [ "$parsed_upgrades" != "$upgrades" ]; then
        printf 'FAIL measured: %s upgrades binding mismatch at line %d: got upgrades=%s, expected upgrades=%s\n' \
          "$label" "$lineno" "$parsed_upgrades" "$upgrades" >&2
        ok=0
      fi
      ;;
    echo | socket | ceiling)
      if [ "$parsed_messages" != "$messages" ]; then
        printf 'FAIL measured: %s messages binding mismatch at line %d: got messages=%s, expected messages=%s\n' \
          "$label" "$lineno" "$parsed_messages" "$messages" >&2
        ok=0
      fi
      arm_size="${parsed_arm##*-}"
      if [ "$parsed_size" != "$arm_size" ]; then
        printf 'FAIL measured: %s size binding mismatch at line %d: arm %s carries size=%s, expected size=%s\n' \
          "$label" "$lineno" "$parsed_arm" "$parsed_size" "$arm_size" >&2
        ok=0
      fi
      if [ -n "$expected_arm" ]; then
        expected_size="${expected_arm##*-}"
        if [ "$parsed_size" != "$expected_size" ]; then
          printf 'FAIL measured: %s size binding mismatch at line %d: got size=%s, expected size=%s for round %s arm %s\n' \
            "$label" "$lineno" "$parsed_size" "$expected_size" "$expected_round" "$expected_arm" >&2
          ok=0
        fi
      fi
      if ! is_rate "$parsed_msgs_s"; then
        printf 'FAIL measured: %s msgs_s format invalid at line %d: %s\n' \
          "$label" "$lineno" "$parsed_msgs_s" >&2
        ok=0
      fi
      ;;
    concurrent)
      expected_concurrent_messages=$((messages * connections))
      if [ "$parsed_connections" != "$connections" ]; then
        printf 'FAIL measured: %s connections binding mismatch at line %d: got connections=%s, expected connections=%s\n' \
          "$label" "$lineno" "$parsed_connections" "$connections" >&2
        ok=0
      fi
      if [ "$parsed_in_flight" != "$in_flight" ]; then
        printf 'FAIL measured: %s in_flight binding mismatch at line %d: got in_flight=%s, expected in_flight=%s\n' \
          "$label" "$lineno" "$parsed_in_flight" "$in_flight" >&2
        ok=0
      fi
      if [ "$parsed_messages" != "$expected_concurrent_messages" ]; then
        printf 'FAIL measured: %s messages binding mismatch at line %d: got messages=%s, expected messages=%s\n' \
          "$label" "$lineno" "$parsed_messages" "$expected_concurrent_messages" >&2
        ok=0
      fi
      arm_size="${parsed_arm##*-}"
      if [ "$parsed_size" != "$arm_size" ]; then
        printf 'FAIL measured: %s size binding mismatch at line %d: arm %s carries size=%s, expected size=%s\n' \
          "$label" "$lineno" "$parsed_arm" "$parsed_size" "$arm_size" >&2
        ok=0
      fi
      if [ -n "$expected_arm" ]; then
        expected_size="${expected_arm##*-}"
        if [ "$parsed_size" != "$expected_size" ]; then
          printf 'FAIL measured: %s size binding mismatch at line %d: got size=%s, expected size=%s for round %s arm %s\n' \
            "$label" "$lineno" "$parsed_size" "$expected_size" "$expected_round" "$expected_arm" >&2
          ok=0
        fi
      fi
      if ! is_rate "$parsed_msgs_s"; then
        printf 'FAIL measured: %s msgs_s format invalid at line %d: %s\n' \
          "$label" "$lineno" "$parsed_msgs_s" >&2
        ok=0
      fi
      ;;
    esac
    if ! is_latency "$parsed_p50"; then
      printf 'FAIL measured: %s p50 format invalid at line %d: %s\n' \
        "$label" "$lineno" "$parsed_p50" >&2
      ok=0
    fi
    if ! is_latency "$parsed_p99"; then
      printf 'FAIL measured: %s p99 format invalid at line %d: %s\n' \
        "$label" "$lineno" "$parsed_p99" >&2
      ok=0
    fi
    if ! is_number "$parsed_load_before"; then
      printf 'FAIL measured: %s load_before format invalid at line %d: %s\n' \
        "$label" "$lineno" "$parsed_load_before" >&2
      ok=0
    fi
    if ! is_number "$parsed_load_after"; then
      printf 'FAIL measured: %s load_after format invalid at line %d: %s\n' \
        "$label" "$lineno" "$parsed_load_after" >&2
      ok=0
    fi
  done <"$log"
  if [ "$measured_count" -ne "$expected_total" ]; then
    printf 'FAIL measured: %s %d measured lines, expected exactly %d (rounds=%s x arms=%d)\n' \
      "$label" "$measured_count" "$expected_total" "$rounds" "${#arms[@]}" >&2
    ok=0
  fi
  if [ "$upgrade_count" -ne $((rounds * per_upgrade)) ]; then
    printf 'FAIL measured: %s %d upgrade lines, expected exactly %d\n' \
      "$label" "$upgrade_count" "$((rounds * per_upgrade))" >&2
    ok=0
  fi
  if [ "$echo_count" -ne $((rounds * per_echo)) ]; then
    printf 'FAIL measured: %s %d echo lines, expected exactly %d\n' \
      "$label" "$echo_count" "$((rounds * per_echo))" >&2
    ok=0
  fi
  if [ "$concurrent_count" -ne $((rounds * per_concurrent)) ]; then
    printf 'FAIL measured: %s %d concurrent lines, expected exactly %d\n' \
      "$label" "$concurrent_count" "$((rounds * per_concurrent))" >&2
    ok=0
  fi
  if [ "$socket_count" -ne $((rounds * per_socket)) ]; then
    printf 'FAIL measured: %s %d socket lines, expected exactly %d\n' \
      "$label" "$socket_count" "$((rounds * per_socket))" >&2
    ok=0
  fi
  if [ "$ceiling_count" -ne $((rounds * per_ceiling)) ]; then
    printf 'FAIL measured: %s %d ceiling lines, expected exactly %d\n' \
      "$label" "$ceiling_count" "$((rounds * per_ceiling))" >&2
    ok=0
  fi
  while [ "$r_index" -le "$rounds" ]; do
    for a in "${arms[@]}"; do
      pair="$r_index:$a"
      if [ "${pair_seen[$pair]:-0}" -ne 1 ]; then
        printf 'FAIL measured: %s (round %s, arm %s) seen %s times, expected exactly 1\n' \
          "$label" "$r_index" "$a" "${pair_seen[$pair]:-0}" >&2
        ok=0
      fi
    done
    r_index=$((r_index + 1))
  done
  if [ "$ok" -eq 1 ]; then
    return 0
  fi
  return 1
}

check_out_log() {
  # $1 = stdout log, $2 = out log, $3 = label, $4 = scratch directory.
  local stdout_log="$1" out_log="$2" label="$3" scratch="$4"
  local stdout_filtered="$scratch/stdout.wsbench" out_filtered="$scratch/out.wsbench"
  local ok=1
  if [ ! -s "$out_log" ]; then
    printf 'FAIL out-file: %s missing or empty out log: %s\n' "$label" "$out_log" >&2
    ok=0
  fi
  grep '^wsbench' "$stdout_log" >"$stdout_filtered" 2>/dev/null || true
  grep '^wsbench' "$out_log" >"$out_filtered" 2>/dev/null || true
  if [ ! -s "$stdout_filtered" ]; then
    printf 'FAIL out-file: %s no wsbench lines in driver stdout\n' "$label" >&2
    ok=0
  fi
  if [ ! -s "$out_filtered" ]; then
    printf 'FAIL out-file: %s no wsbench lines in %s\n' "$label" "$out_log" >&2
    ok=0
  fi
  if ! cmp -s "$stdout_filtered" "$out_filtered"; then
    printf 'FAIL out-file: %s wsbench lines differ between driver stdout and %s\n' \
      "$label" "$out_log" >&2
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    return 0
  fi
  return 1
}

check_vocabulary() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local vocab_re='\b(planner|coder|reviewer|conductor|ledger|journal)\b'
  if grep -qiE -- "$vocab_re" "$log"; then
    printf 'FAIL vocabulary: process vocabulary present in %s\n' "$label" >&2
    return 1
  fi
  return 0
}

write_positive_control() {
  local path="$1"
  local arm round size
  {
    printf 'Build completed successfully (1 jobs).\n'
    printf 'wsbench-meta timestamp=control-time\n'
    printf 'wsbench-meta lean_version=control-lean\n'
    printf 'wsbench-meta git_head=control-head\n'
    printf 'wsbench-meta uname=Linux-control\n'
    printf 'wsbench-meta nproc=1\n'
    printf 'wsbench-meta cpu_model=control-cpu\n'
    printf 'wsbench-meta governor=control\n'
    printf 'wsbench-meta peer=bench-serving --mode h1-carrier-group-pinned-streaming-upgrade\n'
    printf 'wsbench-meta ceiling_peer=ws-ceiling-peer raw TCP octet echo on 127.0.0.1\n'
    printf 'wsbench-meta transport_modes=pinned ordinary\n'
    printf 'wsbench-meta sizes=%s\n' "${sizes[*]}"
    printf 'wsbench-meta arms=%s\n' "${arms[*]}"
    printf 'wsbench-meta rounds=%s\n' "$rounds"
    printf 'wsbench-meta messages=%s\n' "$messages"
    printf 'wsbench-meta upgrades=%s\n' "$upgrades"
    printf 'wsbench-meta warmup=%s\n' "$warmup"
    printf 'wsbench-meta connections=%s\n' "$connections"
    printf 'wsbench-meta in_flight=%s\n' "$in_flight"
    printf 'wsbench-meta workers=%s\n' "$workers"
    printf 'wsbench-meta concurrent_construction=%s\n' "$concurrent_construction"
    printf 'wsbench-meta socket_path=WebSocketLeanin.Socket.connect + Socket.write + Socket.stream + LeanIn.Net.BufReader pinned\n'
    printf 'wsbench-meta ceiling_construction=raw TCP octet echo peer on 127.0.0.1; masked client binary frame encoded with Http.WebSocket.encode, written, exact echoed count read, decoded with Http.WebSocket.decodeClient and payload validated; no HTTP upgrade and no WebSocket server route\n'
    printf 'wsbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'
    for arm in "${arms[@]}"; do
      printf 'wsbench validation %s=ok\n' "$arm"
    done
    round=1
    while [ "$round" -le "$rounds" ]; do
      for arm in "${arms[@]}"; do
        case "$arm" in
        upgrade-pinned | upgrade-ordinary)
          printf 'wsbench upgrade arm=%s round=%s upgrades=%s p50=1.000us p99=2.000us load_before=0.00 load_after=0.00\n' \
            "$arm" "$round" "$upgrades"
          ;;
        pinned-* | ordinary-*)
          size="${arm##*-}"
          printf 'wsbench echo arm=%s round=%s size=%s messages=%s msgs_s=1000.00 p50=1.000us p99=2.000us load_before=0.00 load_after=0.00 peer=h1-carrier-group-pinned-streaming-upgrade\n' \
            "$arm" "$round" "$size" "$messages"
          ;;
        concurrent-*)
          size="${arm##*-}"
          printf 'wsbench concurrent arm=%s round=%s size=%s connections=%s in_flight=%s messages=%s msgs_s=1000.00 p50=1.000us p99=2.000us load_before=0.00 load_after=0.00 peer=h1-carrier-group-pinned-streaming-upgrade\n' \
            "$arm" "$round" "$size" "$connections" "$in_flight" "$((messages * connections))"
          ;;
        socket-*)
          size="${arm##*-}"
          printf 'wsbench socket arm=%s round=%s size=%s messages=%s msgs_s=1000.00 p50=1.000us p99=2.000us load_before=0.00 load_after=0.00 peer=h1-carrier-group-pinned-streaming-upgrade\n' \
            "$arm" "$round" "$size" "$messages"
          ;;
        ceiling-*)
          size="${arm##*-}"
          printf 'wsbench ceiling arm=%s round=%s size=%s messages=%s msgs_s=1000.00 p50=1.000us p99=2.000us load_before=0.00 load_after=0.00 peer=raw-echo\n' \
            "$arm" "$round" "$size" "$messages"
          ;;
        esac
      done
      round=$((round + 1))
    done
  } >"$path"
}

expect_rejection() {
  # $1 = control id, $2 = detector, $3 = log path, $4 = expected token.
  local control_id="$1" detector="$2" log="$3" token="$4"
  local err_file="$work_dir/control-${control_id}.err"
  local rc=0
  case "$detector" in
  meta) check_meta "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  caveat) check_caveat "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  validation) check_validation "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  measured) check_measured "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  vocabulary) check_vocabulary "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  *)
    printf 'FAIL self-control: unknown detector %s for control %s\n' "$detector" "$control_id" >&2
    exit 1
    ;;
  esac
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL self-control: control %s passed detector %s, expected rejection\n' \
      "$control_id" "$detector" >&2
    cat "$err_file" >&2
    exit 1
  fi
  if ! grep -Fq -- "$token" "$err_file"; then
    printf 'FAIL self-control: control %s rejected by %s without expected token %s\n' \
      "$control_id" "$detector" "$token" >&2
    cat "$err_file" >&2
    exit 1
  fi
}

# Phase: parser self-controls, before any executable output is inspected.
controls_dir="$work_dir/controls"
mkdir -p "$controls_dir" || {
  printf 'FAIL setup: could not create the control directory\n' >&2
  exit 1
}
positive="$controls_dir/positive.log"
positive_out="$controls_dir/positive-out.log"
write_positive_control "$positive"
cp "$positive" "$positive_out"

if ! check_meta "$positive" control; then
  printf 'FAIL self-control: positive control rejected by meta detector\n' >&2
  exit 1
fi
if ! check_caveat "$positive" control; then
  printf 'FAIL self-control: positive control rejected by caveat detector\n' >&2
  exit 1
fi
if ! check_validation "$positive" control; then
  printf 'FAIL self-control: positive control rejected by validation detector\n' >&2
  exit 1
fi
if ! check_measured "$positive" control; then
  printf 'FAIL self-control: positive control rejected by measured detector\n' >&2
  exit 1
fi
if ! check_out_log "$positive" "$positive_out" control "$controls_dir"; then
  printf 'FAIL self-control: positive control rejected by out-file detector\n' >&2
  exit 1
fi
if ! check_vocabulary "$positive" control; then
  printf 'FAIL self-control: positive control rejected by vocabulary detector\n' >&2
  exit 1
fi
printf 'PASS self-control: positive control accepted by all detectors\n'

neg="$controls_dir/control-01.log"
sed '/^wsbench-meta git_head=/d' "$positive" >"$neg"
expect_rejection 01 meta "$neg" git_head

neg="$controls_dir/control-02.log"
sed '/^wsbench-meta peer=/p' "$positive" >"$neg"
expect_rejection 02 meta "$neg" peer

neg="$controls_dir/control-03.log"
{
  printf 'wsbench-meta extra=1\n'
  cat "$positive"
} >"$neg"
expect_rejection 03 meta "$neg" extra

neg="$controls_dir/control-04.log"
sed 's/^wsbench-meta caveat=.*$/wsbench-meta caveat=control caveat wording/' "$positive" >"$neg"
expect_rejection 04 caveat "$neg" caveat

neg="$controls_dir/control-05.log"
sed 's/^wsbench-meta sizes=.*$/wsbench-meta sizes=16 64 256 512 1024/' "$positive" >"$neg"
expect_rejection 05 meta "$neg" sizes

neg="$controls_dir/control-06.log"
sed 's/^wsbench-meta arms=upgrade-pinned upgrade-ordinary /wsbench-meta arms=upgrade-ordinary upgrade-pinned /' "$positive" >"$neg"
expect_rejection 06 meta "$neg" arms

neg="$controls_dir/control-07.log"
sed '/^wsbench validation ceiling-65536=ok$/d' "$positive" >"$neg"
expect_rejection 07 validation "$neg" validation

neg="$controls_dir/control-08.log"
awk '
/^wsbench validation upgrade-pinned=ok$/ { print "wsbench validation upgrade-ordinary=ok"; next }
/^wsbench validation upgrade-ordinary=ok$/ { print "wsbench validation upgrade-pinned=ok"; next }
{ print }
' "$positive" >"$neg"
expect_rejection 08 validation "$neg" "expected upgrade-pinned"

neg="$controls_dir/control-09.log"
awk '
/^wsbench validation ceiling-65536=ok$/ { held = $0; next }
{ print }
!inserted && /^wsbench upgrade arm=upgrade-pinned round=1 / { print held; inserted = 1 }
' "$positive" >"$neg"
expect_rejection 09 validation "$neg" placement

neg="$controls_dir/control-10.log"
sed '/^wsbench ceiling arm=ceiling-65536 round=2 /d' "$positive" >"$neg"
expect_rejection 10 measured "$neg" measured

neg="$controls_dir/control-11.log"
awk '
/^wsbench echo arm=pinned-16 round=1 / { sub(/arm=pinned-16/, "arm=ordinary-16"); print; next }
/^wsbench echo arm=ordinary-16 round=1 / { sub(/arm=ordinary-16/, "arm=pinned-16"); print; next }
{ print }
' "$positive" >"$neg"
expect_rejection 11 measured "$neg" "expected round 1 arm pinned-16"

neg="$controls_dir/control-12.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/ peer=h1-carrier-group-pinned-streaming-upgrade$/ peer=raw-echo/' "$positive" >"$neg"
expect_rejection 12 measured "$neg" peer

neg="$controls_dir/control-13.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/load_before=0.00/load_before=unknown/' "$positive" >"$neg"
expect_rejection 13 measured "$neg" load_before

neg="$controls_dir/control-14.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/msgs_s=1000.00/msgs_s=1000.0/' "$positive" >"$neg"
expect_rejection 14 measured "$neg" msgs_s

neg="$controls_dir/control-15.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/p50=1.000us/p50=fast/' "$positive" >"$neg"
expect_rejection 15 measured "$neg" p50

neg="$controls_dir/control-16.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/ size=16 / size=64 /' "$positive" >"$neg"
expect_rejection 16 measured "$neg" size

neg="$controls_dir/control-17.log"
sed '/^wsbench echo arm=pinned-16 round=1 /s/ messages=10 / messages=9 /' "$positive" >"$neg"
expect_rejection 17 measured "$neg" messages

neg="$controls_dir/control-18.log"
sed '/^wsbench upgrade arm=upgrade-pinned round=1 /s/ upgrades=3 / upgrades=2 /' "$positive" >"$neg"
expect_rejection 18 measured "$neg" upgrades

neg="$controls_dir/control-19.log"
{
  cat "$positive"
  printf 'wsbench bogus foo=bar\n'
} >"$neg"
expect_rejection 19 measured "$neg" unexpected

neg="$controls_dir/control-20.log"
{
  cat "$positive"
  printf '# journal note\n'
} >"$neg"
expect_rejection 20 vocabulary "$neg" vocabulary

neg="$controls_dir/control-21.log"
sed '/^wsbench-meta connections=/d' "$positive" >"$neg"
expect_rejection 21 meta "$neg" connections

neg="$controls_dir/control-22.log"
sed 's/^wsbench-meta concurrent_construction=.*$/wsbench-meta concurrent_construction=control wording/' "$positive" >"$neg"
expect_rejection 22 meta "$neg" concurrent_construction

neg="$controls_dir/control-23.log"
sed '/^wsbench concurrent arm=concurrent-pinned-16 round=1 /s/ connections=4 / connections=3 /' "$positive" >"$neg"
expect_rejection 23 measured "$neg" connections

neg="$controls_dir/control-24.log"
sed '/^wsbench concurrent arm=concurrent-pinned-16 round=1 /s/ in_flight=4 / in_flight=3 /' "$positive" >"$neg"
expect_rejection 24 measured "$neg" in_flight

neg="$controls_dir/control-25.log"
awk '
/^wsbench concurrent arm=concurrent-pinned-16 round=1 / { sub(/arm=concurrent-pinned-16/, "arm=concurrent-ordinary-16"); print; next }
/^wsbench concurrent arm=concurrent-ordinary-16 round=1 / { sub(/arm=concurrent-ordinary-16/, "arm=concurrent-pinned-16"); print; next }
{ print }
' "$positive" >"$neg"
expect_rejection 25 measured "$neg" "expected round 1 arm concurrent-pinned-16"

neg="$controls_dir/control-26.log"
sed '/^wsbench concurrent arm=concurrent-pinned-16 round=1 /s/ messages=40 / messages=10 /' "$positive" >"$neg"
expect_rejection 26 measured "$neg" messages

neg="$controls_dir/control-27.log"
sed '/^wsbench concurrent arm=concurrent-pinned-16 round=1 /s/ size=16 / size=64 /' "$positive" >"$neg"
expect_rejection 27 measured "$neg" size

printf 'PASS self-control: 27 negative controls rejected with named diagnostics\n'

# Phase: driver run, bounded and with separate stdout and stderr captures.
driver_log="$work_dir/driver.log"
driver_err="$work_dir/driver.err"
out_dir="$work_dir/out"
driver_rc=0
timeout --kill-after=10s 600s \
  nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh \
  --rounds "$rounds" --messages "$messages" --upgrades "$upgrades" --warmup "$warmup" --out "$out_dir" \
  >"$driver_log" 2>"$driver_err" || driver_rc=$?
if [ "$driver_rc" -ne 0 ]; then
  if [ "$driver_rc" -eq 124 ] || [ "$driver_rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 600s bound (exit %d)\n' "$driver_rc" >&2
  else
    printf 'FAIL driver: exited %d within the 600s bound\n' "$driver_rc" >&2
  fi
  printf -- '--- driver stdout tail ---\n' >&2
  tail -n 40 "$driver_log" >&2 2>/dev/null || true
  printf -- '--- driver stderr tail ---\n' >&2
  tail -n 40 "$driver_err" >&2 2>/dev/null || true
  exit 1
fi
printf 'PASS driver: exit 0 within the 600s bound\n'

# Phase: legacy mode alias maps to canonical emitted serve-carrier label.
legacy_out="$work_dir/legacy-ws-peer.out"
legacy_fifo="$work_dir/legacy-ws-peer.fifo"
legacy_server="$PWD/bench/.lake/build/bin/bench-serving"
legacy_ok=1
if ! mkfifo "$legacy_fifo"; then
  printf 'FAIL legacy-alias: mkfifo failed\n' >&2
  legacy_ok=0
else
"$legacy_server" --mode ws-serve <"$legacy_fifo" >"$legacy_out" 2>&1 &
legacy_pid=$!
exec 3>"$legacy_fifo"
i=0
legacy_port=""
while [ "$i" -lt 1800 ]; do
  kill -0 "$legacy_pid" 2>/dev/null || break
  legacy_port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$legacy_out" | head -n 1)"
  if [ -n "$legacy_port" ]; then
    break
  fi
  i=$((i + 1))
  sleep 0.1
done
legacy_ok=1
if [ -z "$legacy_port" ]; then
  printf 'FAIL legacy-alias: legacy --mode ws-serve printed no PORT line\n' >&2
  exec 3>&- 2>/dev/null
  kill "$legacy_pid" 2>/dev/null
  wait "$legacy_pid" 2>/dev/null
  legacy_ok=0
else
  exec 3>&-
  i=0
  while [ "$i" -lt 1800 ] && kill -0 "$legacy_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$legacy_pid" 2>/dev/null; then
    printf 'FAIL legacy-alias: legacy --mode ws-serve did not exit after stdin EOF\n' >&2
    kill "$legacy_pid" 2>/dev/null
    wait "$legacy_pid" 2>/dev/null
    legacy_ok=0
  else
    wait "$legacy_pid" 2>/dev/null
    legacy_rc=$?
    if [ "$legacy_rc" -ne 0 ]; then
      printf 'FAIL legacy-alias: legacy --mode ws-serve exited %d after stdin EOF\n' "$legacy_rc" >&2
      legacy_ok=0
    elif ! grep -q '^serve-carrier mode=h1-carrier-group-pinned-streaming-upgrade ' "$legacy_out" ||
      grep -q '^serve-carrier mode=ws-serve ' "$legacy_out"; then
      printf 'FAIL legacy-alias: legacy --mode ws-serve did not emit canonical serve-carrier mode=h1-carrier-group-pinned-streaming-upgrade\n' >&2
      legacy_ok=0
    else
      printf 'PASS legacy-alias: legacy --mode ws-serve maps to canonical serve-carrier mode=h1-carrier-group-pinned-streaming-upgrade\n'
    fi
  fi
fi
fi

fail=0
if [ "$legacy_ok" -ne 1 ]; then
  fail=1
fi
meta_ok=1
if ! check_meta "$driver_log" log; then
  meta_ok=0
fi
if ! check_caveat "$driver_log" log; then
  meta_ok=0
fi
if [ "$meta_ok" -eq 1 ]; then
  printf 'PASS meta: 23 required keys once, fixed descriptors and bindings exact, caveat wording exact\n'
else
  fail=1
fi

if check_validation "$driver_log" log; then
  printf 'PASS validation: 32 validation lines in declared arm order before measured lines\n'
else
  fail=1
fi

if check_measured "$driver_log" log; then
  printf 'PASS measured: 64 measured lines in declared round and arm order with shapes and bindings bound\n'
else
  fail=1
fi

if check_out_log "$driver_log" "$out_dir/websocket.log" log "$work_dir"; then
  printf 'PASS out-file: websocket.log non-empty and wsbench lines byte-identical to stdout\n'
else
  fail=1
fi

if check_vocabulary "$driver_log" log; then
  printf 'PASS vocabulary: no process vocabulary present\n'
else
  fail=1
fi

exit "$fail"
