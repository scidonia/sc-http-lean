#!/usr/bin/env bash
# Contract: the bench package's pure-core microbench executables exist as native
# lake targets and each reports ns/op per arm with arms alternating twice per run.
#
# Actor: a developer running the bench package through lake (`lake exe <name>`).
# Boundary: each executable's stdout and exit status as observed from outside
# the package — nothing inside the harness is reached.
# Outcome: each executable exits 0 and prints one line per (arm, pass) of its
# declared arm list — two passes per arm, arms alternating (A B A B for two
# arms; the single arm twice for one-arm executables) — each line matching
# `bench <exe-name> <arm> <pass> ns/op=<n>` with the exe-name and arm tokens
# bound to the invoked executable and its declared arm list. Numeric values are
# deliberately never asserted. Non-matching lines (lake's own build output) are
# ignored by the keyed parser, which is proven against positive and negative
# controls before any executable is inspected. Run from the repository root.
set -u

fail=0

check_line() {
  # $1 = exe name, $2 = candidate line; echoes "<arm> <pass>" on match.
  case "$2" in
  "bench $1 "*)
    rest="${2#bench "$1" }"
    case "$rest" in
    *" ns/op="*) ;;
    *) return 1 ;;
    esac
    arm_pass="${rest%% ns/op=*}"
    value="${rest#* ns/op=}"
    case "$arm_pass" in
    *" "*) ;;
    *) return 1 ;;
    esac
    arm="${arm_pass%% *}"
    pass="${arm_pass#* }"
    case "$arm" in
    "" | *" "*) return 1 ;;
    esac
    case "$pass" in
    "" | *" "*) return 1 ;;
    esac
    case "$value" in
    "" | *[!0-9]*) return 1 ;;
    esac
    printf '%s %s\n' "$arm" "$pass"
    ;;
  *) return 1 ;;
  esac
}

# Affirmative controls for the parser itself.
if [ "$(check_line bench-h2-frame-decode "bench bench-h2-frame-decode decodeHeader pass1 ns/op=380")" != "decodeHeader pass1" ]; then
  printf 'FAIL: parser positive control did not match\n' >&2
  fail=1
fi
if [ -n "$(check_line bench-h2-frame-decode "sc-http: Lean (version 4.35.0)")" ]; then
  printf 'FAIL: parser negative control matched a non-probe line\n' >&2
  fail=1
fi

cd bench || {
  printf 'FAIL: no bench package directory\n' >&2
  exit 1
}

for spec in \
  "bench-h1-head-parse parseRequestHead" \
  "bench-h2-frame-decode decodeHeader decode" \
  "bench-hpack-encode encodeHeaderList encodeHeadersDynamic" \
  "bench-hpack-decode decodeHeaders" \
  "bench-h3-frame-decode decodeHeader decode" \
  "bench-h3-qpack-decode decodeFieldSection decodeDynamicInsert" \
  "bench-h3-qpack-encode encodeFieldSection"; do
  # shellcheck disable=SC2086
  set -- $spec
  exe="$1"
  shift
  if ! out="$(lake build "$exe" && lake exe "$exe")"; then
    printf 'FAIL %s: build or run failed\n' "$exe" >&2
    fail=1
    continue
  fi
  expected=$((2 * $#))
  count=0
  seq=""
  pairs=()
  while IFS= read -r line; do
    if ap="$(check_line "$exe" "$line")"; then
      count=$((count + 1))
      seq="$seq ${ap%% *}"
      pairs+=("$ap")
    fi
  done <<EOF
$out
EOF
  if [ "$count" -ne "$expected" ]; then
    printf 'FAIL %s: %d matching lines, expected %d\n' "$exe" "$count" "$expected" >&2
    fail=1
    continue
  fi
  for tok in "${pairs[@]}"; do
    n=0
    for tok2 in "${pairs[@]}"; do
      if [ "$tok" = "$tok2" ]; then
        n=$((n + 1))
      fi
    done
    if [ "$n" -ne 1 ]; then
      printf 'FAIL %s: duplicate (arm, pass) pair %s\n' "$exe" "$tok" >&2
      fail=1
    fi
  done
  for arm in "$@"; do
    n=0
    arm_passes=()
    for tok in "${pairs[@]}"; do
      if [ "${tok%% *}" = "$arm" ]; then
        n=$((n + 1))
        arm_passes+=("${tok#* }")
      fi
    done
    if [ "$n" -ne 2 ]; then
      printf 'FAIL %s: arm %s printed %d times, expected 2\n' "$exe" "$arm" "$n" >&2
      fail=1
      continue
    fi
    if [ "${arm_passes[0]}" = "${arm_passes[1]}" ]; then
      printf 'FAIL %s: arm %s pass labels not distinct\n' "$exe" "$arm" >&2
      fail=1
    fi
  done
  if [ "$#" -eq 2 ]; then
    read -r s1 s2 s3 s4 <<EOF
$seq
EOF
    if [ "$s1" != "$s3" ] || [ "$s2" != "$s4" ] || [ "$s1" = "$s2" ]; then
      printf 'FAIL %s: arms did not alternate A B A B:%s\n' "$exe" "$seq" >&2
      fail=1
    fi
  fi
  printf 'PASS %s: arms %s order%s\n' "$exe" "$*" "$seq"
done
exit "$fail"
