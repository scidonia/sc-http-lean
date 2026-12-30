#!/usr/bin/env bash
# shellcheck disable=SC2329
#
# Checks the active LeanIn pin declarations, Lake manifests, root/sc_tls preservation state, and
# the absence of the local spawnStarted helper under packages/http-server-leanin.
#
# Usage: bash bench/contracts/leanin-0360-shape.sh [--root <repository-root>]

set -u

TARGET_TAG="v0.36.0"
TARGET_REV="02b5feb520ee03e2a33eef7cb38591c84be6e70a"
OLD_TAG="v0.35.0"
OLD_REV="919801f4aae2acb81992d727fce05d5dc84fe33e"
LEANIN_URL="https://github.com/scidonia/leanin"
# The upstream leanin-quic manifest spells the same repository URL with a `.git` suffix; accept
# that equivalent spelling for the top-level workaround requirement.
leanin_url_ok() {
  [ "$1" = "$LEANIN_URL" ] || [ "$1" = "$LEANIN_URL.git" ]
}
LEANIN_CORE_DIR=".lake/packages/leanin/leanin-core"

SC_TLS_TAG="v0.9.0"
SC_TLS_REV="d6496a88f9a08288b9fb418a40144095175deb86"

expected_leanin_lakefiles=(
  "bench/lakefile.lean"
  "packages/http-otel/check/contracts/lakefile.lean"
  "packages/http-otel/lakefile.lean"
  "packages/http-server-leanin/check/contracts/lakefile.lean"
  "packages/http-server-leanin/lakefile.lean"
  "packages/transport-leanin/lakefile.lean"
  "packages/transport-quic/lakefile.lean"
  "packages/websocket-leanin/lakefile.lean"
  "tests/proxy/lakefile.lean"
  "tests/suite/lakefile.lean"
)

expected_leanin_manifests=(
  "bench/lake-manifest.json"
  "packages/http-otel/check/contracts/lake-manifest.json"
  "packages/http-otel/lake-manifest.json"
  "packages/http-server-leanin/check/contracts/lake-manifest.json"
  "packages/http-server-leanin/lake-manifest.json"
  "packages/transport-leanin/lake-manifest.json"
  "packages/transport-quic/lake-manifest.json"
  "packages/websocket-leanin/lake-manifest.json"
  "tests/proxy/lake-manifest.json"
  "tests/suite/lake-manifest.json"
)

expected_sctls_manifests=(
  "bench/lake-manifest.json"
  "packages/http-otel/check/contracts/lake-manifest.json"
  "packages/http-server-leanin/check/contracts/lake-manifest.json"
  "packages/http-server-leanin/lake-manifest.json"
  "packages/transport-leanin/lake-manifest.json"
  "packages/transport-std/lake-manifest.json"
  "packages/websocket-leanin/lake-manifest.json"
  "packages/websocket-std/lake-manifest.json"
  "tests/interop/h2/lake-manifest.json"
  "tests/interop/mtls/lake-manifest.json"
  "tests/interop/ws/lake-manifest.json"
  "tests/proxy/lake-manifest.json"
  "tests/sse/lake-manifest.json"
  "tests/suite/lake-manifest.json"
)

pass_count=0
fail_count=0

pass() {
  printf 'PASS %s\n' "$1"
  pass_count=$((pass_count + 1))
}

fail() {
  printf 'FAIL %s: %s\n' "$1" "$2"
  fail_count=$((fail_count + 1))
}

setup_fail() {
  printf 'FAIL setup: %s\n' "$1"
  exit 2
}

# Print the repository-relative paths of active files with the given name. Directories that hold
# dependency checkouts, build output, or fixture results are not active declarations.
discover_active() {
  local root="$1" name="$2" rel
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    case "$rel" in
    .git/* | */.git/* | .lake/* | */.lake/* | node_modules/* | */node_modules/* | target/* | */target/*)
      continue
      ;;
    bench/results/*)
      continue
      ;;
    tests/fixtures/* | tests/*/fixtures/* | tests/results/* | tests/*/results/* | \
      tests/outputs/* | tests/*/outputs/* | tests/expected/* | tests/*/expected/* | \
      tests/testdata/* | tests/*/testdata/*)
      continue
      ;;
    esac
    printf '%s\n' "$rel"
  done < <(cd "$root" && find . -type f -name "$name" -print | sed 's|^\./||' | LC_ALL=C sort)
}

active_lakefiles() {
  discover_active "$1" "lakefile.lean"
}

active_manifests() {
  discover_active "$1" "lake-manifest.json"
}

# Print one `<line-number>\t<tag>\t<url>` row per requirement declaration for the given dependency
# name in a lakefile. A declaration without a tag or quoted URL prints `<missing>`.
lakefile_decls() {
  local file="$1" dep_pattern="$2" match lineno content tag url
  grep -nE "^[[:space:]]*require[[:space:]]+($dep_pattern)([[:space:]]|$)" "$file" 2>/dev/null |
    while IFS= read -r match; do
      lineno="${match%%:*}"
      content="${match#*:}"
      tag=$(printf '%s\n' "$content" | sed -n 's/.*@[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1)
      if [ -z "$tag" ]; then
        tag="<missing>"
      fi
      url=$(printf '%s\n' "$content" | sed -n 's/^[^"]*"\([^"]*\)".*/\1/p' | head -n1)
      if [ -z "$url" ]; then
        url="<missing>"
      fi
      printf '%s\t%s\t%s\n' "$lineno" "$tag" "$url"
    done
}

lakefile_leanin_decls() {
  lakefile_decls "$1" 'leanin|«leanin»'
}

lakefile_sctls_decls() {
  lakefile_decls "$1" 'sc_tls|«sc_tls»'
}

# Print structured rows for a lake-manifest.json using python3 only for JSON parsing:
#   TOTAL\t<package-count>
#   LEANIN\t<type>\t<url>\t<rev>\t<inputRev>
#   CORE\t<inherited>\t<dir>
#   PROOFS
#   SCTLS\t<rev>\t<inputRev>
#   ERROR\t<message>
manifest_scan() {
  local file="$1"
  python3 - "$file" <<'PY'
import json
import sys

path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
except Exception as error:
    print("ERROR\t%s" % str(error).replace("\n", " ").replace("\t", " "))
    sys.exit(0)

packages = data.get("packages", []) if isinstance(data, dict) else []
if not isinstance(packages, list):
    packages = []


def text(value):
    if value is None:
        return "<none>"
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value).replace("\n", " ").replace("\t", " ")


print("TOTAL\t%d" % len(packages))
for entry in packages:
    if not isinstance(entry, dict):
        continue
    name = entry.get("name")
    if name == "leanin":
        print("LEANIN\t%s\t%s\t%s\t%s" % (
            text(entry.get("type")),
            text(entry.get("url")),
            text(entry.get("rev")),
            text(entry.get("inputRev"))))
    elif name == "«leanin-core»":
        print("CORE\t%s\t%s" % (
            text(entry.get("inherited")),
            text(entry.get("dir"))))
    elif name == "«leanin-core-proofs»":
        print("PROOFS")
    elif name == "sc_tls":
        print("SCTLS\t%s\t%s" % (
            text(entry.get("rev")),
            text(entry.get("inputRev"))))
PY
}

# Print findings for LeanIn requirements in active lakefiles.
scan_leanin_lakefile_findings() {
  local root="$1" rel lineno tag url
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    while IFS=$'\t' read -r lineno tag url; do
      [ -z "$lineno" ] && continue
      if ! leanin_url_ok "$url"; then
        printf '%s:%s requires leanin at <wrong-url> (expected %s)\n' \
          "$rel" "$lineno" "$TARGET_TAG"
      elif [ "$tag" != "$TARGET_TAG" ]; then
        printf '%s:%s requires leanin at %s (expected %s)\n' \
          "$rel" "$lineno" "$tag" "$TARGET_TAG"
      fi
    done < <(lakefile_leanin_decls "$root/$rel")
  done < <(active_lakefiles "$root")
}

# Print findings for LeanIn pins in active lake-manifest.json files.
scan_leanin_manifest_findings() {
  local root="$1" rel
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    local -a leanin_rows=() core_rows=()
    local proofs_present=0 tag a b c d
    while IFS=$'\t' read -r tag a b c d; do
      [ -z "$tag" ] && continue
      case "$tag" in
      ERROR)
        printf 'manifest-json [%s] is not parseable JSON: %s\n' "$rel" "$a"
        ;;
      LEANIN)
        leanin_rows+=("$a|$b|$c|$d")
        ;;
      CORE)
        core_rows+=("$a|$b")
        ;;
      PROOFS)
        proofs_present=1
        ;;
      esac
    done < <(manifest_scan "$root/$rel")

    local leanin_count=${#leanin_rows[@]}
    if [ "$leanin_count" -gt 1 ]; then
      printf '%s leanin entry count is %s (expected 1)\n' "$rel" "$leanin_count"
    fi

    if [ "$leanin_count" -gt 0 ]; then
      local entry entry_type entry_url entry_rev entry_input
      for entry in "${leanin_rows[@]}"; do
        IFS='|' read -r entry_type entry_url entry_rev entry_input <<<"$entry"
        if [ "$entry_type" != "git" ]; then
          printf '%s leanin type=%s (expected git)\n' "$rel" "$entry_type"
        fi
        if ! leanin_url_ok "$entry_url"; then
          printf '%s leanin URL is %s (expected %s)\n' "$rel" "$entry_url" "$LEANIN_URL"
        fi
        if [ "$entry_rev" != "$TARGET_REV" ] || [ "$entry_input" != "$TARGET_TAG" ]; then
          printf '%s leanin records rev=%s inputRev=%s (expected rev=%s inputRev=%s)\n' \
            "$rel" "$entry_rev" "$entry_input" "$TARGET_REV" "$TARGET_TAG"
        fi
      done

      local core_count=${#core_rows[@]}
      if [ "$core_count" -eq 0 ]; then
        printf '%s «leanin-core» entry is absent (expected inherited=true dir=%s)\n' \
          "$rel" "$LEANIN_CORE_DIR"
      elif [ "$core_count" -gt 1 ]; then
        printf '%s «leanin-core» entry is present %s times (expected inherited=true dir=%s)\n' \
          "$rel" "$core_count" "$LEANIN_CORE_DIR"
      else
        local core_inherited core_dir
        IFS='|' read -r core_inherited core_dir <<<"${core_rows[0]}"
        if [ "$core_inherited" != "true" ] || [ "$core_dir" != "$LEANIN_CORE_DIR" ]; then
          printf '%s «leanin-core» entry is inherited=%s dir=%s (expected inherited=true dir=%s)\n' \
            "$rel" "$core_inherited" "$core_dir" "$LEANIN_CORE_DIR"
        fi
      fi

      if [ "$proofs_present" -eq 1 ]; then
        printf '%s «leanin-core-proofs» entry is present (must be absent)\n' "$rel"
      fi
    fi
  done < <(active_manifests "$root")
}

# Pin findings from both active declaration kinds, shared by the real check and the controls.
scan_pin_findings() {
  local root="$1"
  scan_leanin_lakefile_findings "$root"
  scan_leanin_manifest_findings "$root"
}

active_leanin_lakefiles() {
  local root="$1" rel
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    if [ -n "$(lakefile_leanin_decls "$root/$rel")" ]; then
      printf '%s\n' "$rel"
    fi
  done < <(active_lakefiles "$root")
}

active_leanin_manifests() {
  local root="$1" rel
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    if manifest_scan "$root/$rel" | grep -q '^LEANIN'; then
      printf '%s\n' "$rel"
    fi
  done < <(active_manifests "$root")
}

# Print `<rel>:<line>: <text>` rows for fixed-string occurrences of spawnStarted in the package.
scan_spawn_started() {
  local root="$1" rel match
  if [ ! -d "$root/packages/http-server-leanin" ]; then
    return 0
  fi
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    while IFS= read -r match; do
      [ -z "$match" ] && continue
      printf '%s:%s\n' "$rel" "$match"
    done < <(grep -nF -- 'spawnStarted' "$root/$rel" 2>/dev/null || true)
  done < <(cd "$root" && find packages/http-server-leanin -type d \
    \( -name .git -o -name .lake -o -name node_modules -o -name target -o -name result \) \
    -prune -o -type f -print | LC_ALL=C sort)
}

join_findings() {
  local first=1 item
  for item in "$@"; do
    if [ "$first" -eq 1 ]; then
      printf '%s' "$item"
      first=0
    else
      printf '; %s' "$item"
    fi
  done
}

root=""
while [ $# -gt 0 ]; do
  case "$1" in
  --root)
    [ $# -ge 2 ] || setup_fail "missing value for --root"
    root="$2"
    shift 2
    ;;
  --root=*)
    root="${1#--root=}"
    shift
    ;;
  *)
    setup_fail "unknown argument: $1"
    ;;
  esac
done

if [ -z "$root" ]; then
  script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" ||
    setup_fail "cannot resolve script directory"
  root="$(cd "$script_dir/../.." && pwd)" ||
    setup_fail "cannot resolve repository root"
fi

if [ ! -d "$root" ]; then
  setup_fail "root $root is not a directory"
fi
root="$(cd "$root" && pwd -P)" || setup_fail "cannot resolve root $root"

for tool in python3 grep sed find mktemp sort comm paste rm cat mkdir head dirname; do
  command -v "$tool" >/dev/null 2>&1 || setup_fail "missing required tool: $tool"
done

control_root=""
cleanup() {
  if [ -n "$control_root" ] && [ -d "$control_root" ]; then
    rm -rf "$control_root"
  fi
}
control_root=$(mktemp -d "${TMPDIR:-/tmp}/n247-leanin-0360-shape.XXXXXX") ||
  setup_fail "failed to create temporary directory"
[ -d "$control_root" ] || setup_fail "failed to create temporary directory"
trap cleanup EXIT

# LP1: active LeanIn lakefiles declare the v0.36.0 tag and expected URL, and form the expected set.
lp1_findings=()
while IFS= read -r line; do
  [ -n "$line" ] && lp1_findings+=("$line")
done < <(scan_leanin_lakefile_findings "$root")

lp1_actual=()
while IFS= read -r line; do
  [ -n "$line" ] && lp1_actual+=("$line")
done < <(active_leanin_lakefiles "$root")

expected_lp1_sorted=$(printf '%s\n' "${expected_leanin_lakefiles[@]}" | LC_ALL=C sort)
if [ "${#lp1_actual[@]}" -gt 0 ]; then
  actual_lp1_sorted=$(printf '%s\n' "${lp1_actual[@]}" | LC_ALL=C sort)
else
  actual_lp1_sorted=""
fi
if [ "$actual_lp1_sorted" != "$expected_lp1_sorted" ]; then
  missing=$(comm -23 \
    <(printf '%s\n' "${expected_leanin_lakefiles[@]}" | LC_ALL=C sort) \
    <(if [ "${#lp1_actual[@]}" -gt 0 ]; then printf '%s\n' "${lp1_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  unexpected=$(comm -13 \
    <(printf '%s\n' "${expected_leanin_lakefiles[@]}" | LC_ALL=C sort) \
    <(if [ "${#lp1_actual[@]}" -gt 0 ]; then printf '%s\n' "${lp1_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  lp1_findings+=("active LeanIn lakefile set differs; missing=[$missing] unexpected=[$unexpected]")
fi

if [ "${#lp1_findings[@]}" -eq 0 ]; then
  pass LP1
else
  fail LP1 "$(join_findings "${lp1_findings[@]}")"
fi

# LP2: active LeanIn manifests carry the v0.36.0 rev/inputRev, inherited leanin-core, no
# leanin-core-proofs, and form the expected set.
lp2_findings=()
while IFS= read -r line; do
  [ -n "$line" ] && lp2_findings+=("$line")
done < <(scan_leanin_manifest_findings "$root")

lp2_actual=()
while IFS= read -r line; do
  [ -n "$line" ] && lp2_actual+=("$line")
done < <(active_leanin_manifests "$root")

expected_lp2_sorted=$(printf '%s\n' "${expected_leanin_manifests[@]}" | LC_ALL=C sort)
if [ "${#lp2_actual[@]}" -gt 0 ]; then
  actual_lp2_sorted=$(printf '%s\n' "${lp2_actual[@]}" | LC_ALL=C sort)
else
  actual_lp2_sorted=""
fi
if [ "$actual_lp2_sorted" != "$expected_lp2_sorted" ]; then
  missing=$(comm -23 \
    <(printf '%s\n' "${expected_leanin_manifests[@]}" | LC_ALL=C sort) \
    <(if [ "${#lp2_actual[@]}" -gt 0 ]; then printf '%s\n' "${lp2_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  unexpected=$(comm -13 \
    <(printf '%s\n' "${expected_leanin_manifests[@]}" | LC_ALL=C sort) \
    <(if [ "${#lp2_actual[@]}" -gt 0 ]; then printf '%s\n' "${lp2_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  lp2_findings+=("active LeanIn manifest set differs; missing=[$missing] unexpected=[$unexpected]")
fi

if [ "${#lp2_findings[@]}" -eq 0 ]; then
  pass LP2
else
  fail LP2 "$(join_findings "${lp2_findings[@]}")"
fi

# LP3: root has no LeanIn pin and an empty package list; active sc_tls declarations/manifests stay
# at v0.9.0 across the expected 14 manifests.
lp3_findings=()

if [ -f "$root/lakefile.lean" ]; then
  while IFS=$'\t' read -r lineno tag url; do
    [ -z "$lineno" ] && continue
    lp3_findings+=("root lakefile.lean carries a LeanIn pin: line $lineno requires leanin at $tag (expected none)")
  done < <(lakefile_leanin_decls "$root/lakefile.lean")
else
  lp3_findings+=("root lakefile.lean is not present")
fi

if [ -f "$root/lake-manifest.json" ]; then
  root_total=""
  root_manifest_error=""
  while IFS=$'\t' read -r tag a b c d; do
    [ -z "$tag" ] && continue
    case "$tag" in
    ERROR)
      root_manifest_error="$a"
      ;;
    TOTAL)
      root_total="$a"
      ;;
    LEANIN)
      lp3_findings+=("root lake-manifest.json carries a LeanIn pin: leanin entry")
      ;;
    esac
  done < <(manifest_scan "$root/lake-manifest.json")
  if [ -n "$root_manifest_error" ]; then
    lp3_findings+=("root lake-manifest.json is not parseable JSON: $root_manifest_error")
  elif [ -n "$root_total" ] && [ "$root_total" != "0" ]; then
    lp3_findings+=("root lake-manifest.json carries a LeanIn pin: packages list has $root_total entries (expected empty)")
  fi
else
  lp3_findings+=("root lake-manifest.json is not present")
fi

while IFS= read -r rel; do
  [ -z "$rel" ] && continue
  while IFS=$'\t' read -r lineno tag url; do
    [ -z "$lineno" ] && continue
    if [ "$tag" != "$SC_TLS_TAG" ]; then
      lp3_findings+=("sc_tls $rel:$lineno requires sc_tls at $tag (expected $SC_TLS_TAG)")
    fi
  done < <(lakefile_sctls_decls "$root/$rel")
done < <(active_lakefiles "$root")

sctls_actual=()
while IFS= read -r rel; do
  [ -z "$rel" ] && continue
  has_sctls=0
  while IFS=$'\t' read -r tag a b c d; do
    [ -z "$tag" ] && continue
    case "$tag" in
    ERROR)
      lp3_findings+=("sc_tls manifest $rel is not parseable JSON: $a")
      ;;
    SCTLS)
      has_sctls=1
      if [ "$a" != "$SC_TLS_REV" ] || [ "$b" != "$SC_TLS_TAG" ]; then
        lp3_findings+=("sc_tls manifest $rel records rev=$a inputRev=$b (expected rev=$SC_TLS_REV inputRev=$SC_TLS_TAG)")
      fi
      ;;
    esac
  done < <(manifest_scan "$root/$rel")
  if [ "$has_sctls" -eq 1 ]; then
    sctls_actual+=("$rel")
  fi
done < <(active_manifests "$root")

expected_sctls_sorted=$(printf '%s\n' "${expected_sctls_manifests[@]}" | LC_ALL=C sort)
if [ "${#sctls_actual[@]}" -gt 0 ]; then
  actual_sctls_sorted=$(printf '%s\n' "${sctls_actual[@]}" | LC_ALL=C sort)
else
  actual_sctls_sorted=""
fi
if [ "$actual_sctls_sorted" != "$expected_sctls_sorted" ]; then
  missing=$(comm -23 \
    <(printf '%s\n' "${expected_sctls_manifests[@]}" | LC_ALL=C sort) \
    <(if [ "${#sctls_actual[@]}" -gt 0 ]; then printf '%s\n' "${sctls_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  unexpected=$(comm -13 \
    <(printf '%s\n' "${expected_sctls_manifests[@]}" | LC_ALL=C sort) \
    <(if [ "${#sctls_actual[@]}" -gt 0 ]; then printf '%s\n' "${sctls_actual[@]}" | LC_ALL=C sort; fi) |
    paste -sd, -)
  lp3_findings+=("sc_tls manifest set differs; missing=[$missing] unexpected=[$unexpected]")
fi

if [ "${#lp3_findings[@]}" -eq 0 ]; then
  pass LP3
else
  fail LP3 "$(join_findings "${lp3_findings[@]}")"
fi

# LP4: spawnStarted is absent from every regular file in packages/http-server-leanin.
lp4_findings=()
while IFS= read -r line; do
  [ -n "$line" ] && lp4_findings+=("$line")
done < <(scan_spawn_started "$root")

if [ "${#lp4_findings[@]}" -eq 0 ]; then
  pass LP4
else
  fail LP4 "$(join_findings "${lp4_findings[@]}")"
fi

# Same-run synthetic controls over the same discovery, parsers, and scanner.
mkdir -p "$control_root/ctrl1"
cat >"$control_root/ctrl1/lakefile.lean" <<EOF
require leanin from git "$LEANIN_URL"@"$OLD_TAG"
EOF
cat >"$control_root/ctrl1/lake-manifest.json" <<EOF
{"packages": [
  {"name": "leanin", "type": "git", "url": "$LEANIN_URL", "rev": "$OLD_REV", "inputRev": "$OLD_TAG"},
  {"name": "«leanin-core»", "type": "path", "inherited": true, "dir": "$LEANIN_CORE_DIR"}
]}
EOF
ctrl1_findings=$(scan_pin_findings "$control_root/ctrl1")
if printf '%s\n' "$ctrl1_findings" | grep -qF "lakefile.lean:1 requires leanin at $OLD_TAG" &&
  printf '%s\n' "$ctrl1_findings" | grep -qF "leanin records rev=$OLD_REV inputRev=$OLD_TAG"; then
  pass CTRL1
else
  fail CTRL1 "expected stale active lakefile and manifest findings, got: $ctrl1_findings"
fi

mkdir -p "$control_root/ctrl2/tests/fixtures"
cat >"$control_root/ctrl2/README.md" <<EOF
Historical note: require leanin from git "$LEANIN_URL"@"$OLD_TAG"
EOF
cat >"$control_root/ctrl2/docs.json" <<EOF
{"packages": [{"name": "leanin", "type": "git", "url": "$LEANIN_URL", "rev": "$OLD_REV", "inputRev": "$OLD_TAG"}]}
EOF
cat >"$control_root/ctrl2/lakefile.lean" <<EOF
-- Historical note: require leanin from git "$LEANIN_URL"@"$OLD_TAG"
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"$SC_TLS_TAG"
EOF
cat >"$control_root/ctrl2/tests/fixtures/lakefile.lean" <<EOF
require leanin from git "$LEANIN_URL"@"$OLD_TAG"
EOF
cat >"$control_root/ctrl2/tests/fixtures/lake-manifest.json" <<EOF
{"packages": [{"name": "leanin", "type": "git", "url": "$LEANIN_URL", "rev": "$OLD_REV", "inputRev": "$OLD_TAG"}]}
EOF
ctrl2_findings=$(scan_pin_findings "$control_root/ctrl2")
if [ -z "$ctrl2_findings" ]; then
  pass CTRL2
else
  fail CTRL2 "expected zero findings for historical/unrelated occurrences, got: $ctrl2_findings"
fi

mkdir -p "$control_root/ctrl3"
cat >"$control_root/ctrl3/lakefile.lean" <<EOF
require leanin from git "$LEANIN_URL"@"$TARGET_TAG"
EOF
cat >"$control_root/ctrl3/lake-manifest.json" <<EOF
{"packages": [
  {"name": "leanin", "type": "git", "url": "$LEANIN_URL", "rev": "$TARGET_REV", "inputRev": "$TARGET_TAG"},
  {"name": "«leanin-core»", "type": "path", "inherited": true, "dir": "$LEANIN_CORE_DIR"}
]}
EOF
ctrl3_findings=$(scan_pin_findings "$control_root/ctrl3")
if [ -z "$ctrl3_findings" ]; then
  pass CTRL3
else
  fail CTRL3 "expected zero findings for valid active declarations, got: $ctrl3_findings"
fi

mkdir -p "$control_root/ctrl4-positive/packages/http-server-leanin/HttpServerLeanin"
cat >"$control_root/ctrl4-positive/packages/http-server-leanin/HttpServerLeanin/WebSocket.lean" <<'EOF'
private def spawnStarted (body : Unit) : Unit := body
private def useHelper : Unit := spawnStarted ()
EOF
mkdir -p "$control_root/ctrl4-clean/packages/http-server-leanin/HttpServerLeanin"
cat >"$control_root/ctrl4-clean/packages/http-server-leanin/HttpServerLeanin/WebSocket.lean" <<'EOF'
private def spawnNow (body : Unit) : Unit := body
EOF
ctrl4_positive=$(scan_spawn_started "$control_root/ctrl4-positive")
ctrl4_clean=$(scan_spawn_started "$control_root/ctrl4-clean")
if [ -n "$ctrl4_positive" ] &&
  printf '%s\n' "$ctrl4_positive" |
  grep -qF "packages/http-server-leanin/HttpServerLeanin/WebSocket.lean:1:" &&
  [ -z "$ctrl4_clean" ]; then
  pass CTRL4
else
  fail CTRL4 "expected positive fixture detected and clean fixture accepted, got: positive=[$ctrl4_positive] clean=[$ctrl4_clean]"
fi

printf 'SUMMARY: %d passed, %d failed\n' "$pass_count" "$fail_count"
if [ "$fail_count" -eq 0 ]; then
  printf 'RESULT: PASS\n'
  exit 0
else
  printf 'RESULT: FAIL\n'
  exit 1
fi
