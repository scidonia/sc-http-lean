#!/usr/bin/env bash
#
# Checks the active dependency declarations for the server TLS pin: every active lakefile that
# requires `sc_tls` declares the v0.9.0 tag, the four required lakefiles declare it, and the
# active lake-manifest.json files carrying `sc_tls` form the expected set with the v0.9.0 rev and
# inputRev.
#
# Usage: bash packages/http-server-leanin/check/server-tls-pin-check.sh [--root <repository-root>]

set -u

TARGET_TAG="v0.9.0"
TARGET_REV="d6496a88f9a08288b9fb418a40144095175deb86"
OLD_TAG="v0.8.0"
OLD_REV="766d720d0cc55416b634772b192f807265c2e6c2"

required_lakefiles=(
  "packages/http-server-leanin/lakefile.lean"
  "packages/transport-leanin/lakefile.lean"
  "packages/transport-std/lakefile.lean"
  "packages/websocket-leanin/lakefile.lean"
)

expected_manifests=(
  "bench/lake-manifest.json"
  "packages/http-server-leanin/lake-manifest.json"
  "packages/http-server-leanin/check/contracts/lake-manifest.json"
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

# Print the repository-relative paths of active files with the given name. Directories that hold
# dependency checkouts, build output, or fixture results are not active declarations.
discover_active() {
  local root="$1" name="$2" rel
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    case "$rel" in
      .git/*|*/.git/*|.lake/*|*/.lake/*|node_modules/*|*/node_modules/*|target/*|*/target/*)
        continue
        ;;
      bench/results/*)
        continue
        ;;
      tests/fixtures/*|tests/*/fixtures/*|tests/results/*|tests/*/results/*|\
      tests/outputs/*|tests/*/outputs/*|tests/expected/*|tests/*/expected/*|\
      tests/testdata/*|tests/*/testdata/*)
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

# Print one `<line-number>\t<tag>` row per `require sc_tls ... @"<tag>"` declaration in a lakefile.
# A declaration without a tag prints `<missing>`.
lakefile_require_tags() {
  local file="$1" match lineno content tag
  grep -nE '^[[:space:]]*require[[:space:]]+(sc_tls|«sc_tls»)([[:space:]]|$)' "$file" 2>/dev/null |
    while IFS= read -r match; do
      lineno="${match%%:*}"
      content="${match#*:}"
      tag=$(printf '%s\n' "$content" | sed -n 's/.*@"\([^"]*\)".*/\1/p' | head -n1)
      if [ -z "$tag" ]; then
        tag="<missing>"
      fi
      printf '%s\t%s\n' "$lineno" "$tag"
    done
}

# Print `ABSENT`, `ERROR\t<message>`, or one `FOUND\t<rev>\t<inputRev>` row per `sc_tls` package
# entry in a lake-manifest.json, using python3 only for JSON parsing.
manifest_sc_tls() {
  local file="$1"
  python3 - "$file" <<'PY'
import json
import sys

path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
except Exception as error:
    print("ERROR\t%s" % str(error).replace("\n", " "))
    sys.exit(0)

packages = data.get("packages", []) if isinstance(data, dict) else []
found = False
if isinstance(packages, list):
    for entry in packages:
        if isinstance(entry, dict) and entry.get("name") == "sc_tls":
            found = True
            rev = entry.get("rev")
            input_rev = entry.get("inputRev")
            print("FOUND\t%s\t%s" % (
                "<none>" if rev is None else rev,
                "<none>" if input_rev is None else input_rev))
if not found:
    print("ABSENT")
PY
}

# Scan a root's active declarations for pin findings only. Shared by the real check and the
# same-run controls so both exercise the same discovery and parsing functions.
scan_pin_findings() {
  local root="$1" rel lineno tag status rev input
  while IFS= read -r rel; do
    while IFS=$'\t' read -r lineno tag; do
      [ -z "$lineno" ] && continue
      if [ "$tag" != "$TARGET_TAG" ]; then
        printf 'lakefile-pin %s:%s requires sc_tls at %s (expected %s)\n' \
          "$rel" "$lineno" "$tag" "$TARGET_TAG"
      fi
    done < <(lakefile_require_tags "$root/$rel")
  done < <(active_lakefiles "$root")

  while IFS= read -r rel; do
    while IFS=$'\t' read -r status rev input; do
      case "$status" in
        ABSENT)
          ;;
        ERROR)
          printf 'manifest-json %s is not parseable JSON: %s\n' "$rel" "$rev"
          ;;
        FOUND)
          if [ "$rev" != "$TARGET_REV" ] || [ "$input" != "$TARGET_TAG" ]; then
            printf 'manifest-pin %s records sc_tls rev=%s inputRev=%s (expected rev=%s inputRev=%s)\n' \
              "$rel" "$rev" "$input" "$TARGET_REV" "$TARGET_TAG"
          fi
          ;;
      esac
    done < <(manifest_sc_tls "$root/$rel")
  done < <(active_manifests "$root")
}

root=""
while [ $# -gt 0 ]; do
  case "$1" in
    --root)
      [ $# -ge 2 ] || { printf 'usage: %s [--root <repository-root>]\n' "$0" >&2; exit 2; }
      root="$2"
      shift 2
      ;;
    --root=*)
      root="${1#--root=}"
      shift
      ;;
    *)
      printf 'unknown argument: %s\n' "$1" >&2
      exit 2
      ;;
  esac
done

if [ -z "$root" ]; then
  script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  root="$(cd "$script_dir/../../.." && pwd)"
fi

if [ ! -d "$root" ]; then
  printf 'FAIL root: %s is not a directory\n' "$root"
  exit 2
fi
root="$(cd "$root" && pwd -P)"

control_root=""
cleanup() {
  if [ -n "$control_root" ] && [ -d "$control_root" ]; then
    rm -rf "$control_root"
  fi
}
trap cleanup EXIT

# Rule 1: every active lakefile that requires sc_tls declares v0.9.0.
while IFS= read -r rel; do
  [ -z "$rel" ] && continue
  declared=0
  bad=0
  while IFS=$'\t' read -r lineno tag; do
    [ -z "$lineno" ] && continue
    declared=1
    if [ "$tag" != "$TARGET_TAG" ]; then
      bad=1
      fail "lakefile-pin[$rel]" "line $lineno requires sc_tls at $tag (expected $TARGET_TAG)"
    fi
  done < <(lakefile_require_tags "$root/$rel")
  if [ "$declared" = 1 ] && [ "$bad" = 0 ]; then
    pass "lakefile-pin[$rel]"
  fi
done < <(active_lakefiles "$root")

# Rule 2: the four required lakefiles exist and declare sc_tls at v0.9.0.
for rel in "${required_lakefiles[@]}"; do
  file="$root/$rel"
  if [ ! -f "$file" ]; then
    fail "required-lakefile[$rel]" "file is not present"
    continue
  fi
  declared=0
  bad_tag=""
  while IFS=$'\t' read -r lineno tag; do
    [ -z "$lineno" ] && continue
    declared=1
    if [ "$tag" != "$TARGET_TAG" ]; then
      bad_tag="$tag"
    fi
  done < <(lakefile_require_tags "$file")
  if [ "$declared" = 0 ]; then
    fail "required-lakefile[$rel]" "has no require sc_tls declaration"
  elif [ -n "$bad_tag" ]; then
    fail "required-lakefile[$rel]" "declares sc_tls at $bad_tag (expected $TARGET_TAG)"
  else
    pass "required-lakefile[$rel]"
  fi
done

# Rule 3: every active manifest carrying sc_tls records the v0.9.0 rev/inputRev, and the
# carrying set is exactly the 13 expected manifests.
carrying=()
while IFS= read -r rel; do
  [ -z "$rel" ] && continue
  carrying_here=0
  file_bad=0
  while IFS=$'\t' read -r status rev input; do
    case "$status" in
      ABSENT)
        ;;
      ERROR)
        file_bad=1
        fail "manifest-json[$rel]" "is not parseable JSON: $rev"
        ;;
      FOUND)
        if [ "$carrying_here" = 0 ]; then
          carrying+=("$rel")
          carrying_here=1
        fi
        if [ "$rev" != "$TARGET_REV" ] || [ "$input" != "$TARGET_TAG" ]; then
          file_bad=1
          fail "manifest-pin[$rel]" "records rev=$rev inputRev=$input (expected rev=$TARGET_REV inputRev=$TARGET_TAG)"
        fi
        ;;
    esac
  done < <(manifest_sc_tls "$root/$rel")
  if [ "$carrying_here" = 1 ] && [ "$file_bad" = 0 ]; then
    pass "manifest-pin[$rel]"
  fi
done < <(active_manifests "$root")

actual_set=$(printf '%s\n' "${carrying[@]}" | LC_ALL=C sort)
expected_set=$(printf '%s\n' "${expected_manifests[@]}" | LC_ALL=C sort)
if [ "$actual_set" = "$expected_set" ]; then
  pass "manifest-set"
else
  missing=$(comm -23 \
    <(printf '%s\n' "${expected_manifests[@]}" | LC_ALL=C sort) \
    <(printf '%s\n' "${carrying[@]}" | LC_ALL=C sort) | paste -sd, -)
  extra=$(comm -13 \
    <(printf '%s\n' "${expected_manifests[@]}" | LC_ALL=C sort) \
    <(printf '%s\n' "${carrying[@]}" | LC_ALL=C sort) | paste -sd, -)
  fail "manifest-set" "carrying set differs; missing=[$missing] unexpected=[$extra]"
fi

# Rule 4: same-run synthetic controls over the same discovery and parsing functions.
control_root=$(mktemp -d "${TMPDIR:-/tmp}/n238-server-tls-pin-check.XXXXXX")

mkdir -p "$control_root/positive"
cat >"$control_root/positive/lakefile.lean" <<EOF
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"$OLD_TAG"
EOF
cat >"$control_root/positive/lake-manifest.json" <<EOF
{"packages": [{"name": "sc_tls", "rev": "$OLD_REV", "inputRev": "$OLD_TAG"}]}
EOF
positive_findings=$(scan_pin_findings "$control_root/positive")
if printf '%s\n' "$positive_findings" | grep -q '^lakefile-pin ' &&
    printf '%s\n' "$positive_findings" | grep -q '^manifest-pin '; then
  pass "control-positive"
else
  fail "control-positive" "expected stale active lakefile and manifest findings, got: $positive_findings"
fi

mkdir -p "$control_root/negative"
cat >"$control_root/negative/README.md" <<EOF
Historical note: require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"$OLD_TAG"
EOF
cat >"$control_root/negative/docs.json" <<EOF
{"packages": [{"name": "sc_tls", "rev": "$OLD_REV", "inputRev": "$OLD_TAG"}]}
EOF
cat >"$control_root/negative/lakefile.lean" <<'EOF'
require leanin from git "https://github.com/scidonia/leanin"@"v0.34.0"
EOF
negative_findings=$(scan_pin_findings "$control_root/negative")
if [ -z "$negative_findings" ]; then
  pass "control-negative"
else
  fail "control-negative" "expected zero findings for historical/unrelated occurrences, got: $negative_findings"
fi

mkdir -p "$control_root/valid"
cat >"$control_root/valid/lakefile.lean" <<EOF
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"$TARGET_TAG"
EOF
cat >"$control_root/valid/lake-manifest.json" <<EOF
{"packages": [{"name": "sc_tls", "rev": "$TARGET_REV", "inputRev": "$TARGET_TAG"}]}
EOF
valid_findings=$(scan_pin_findings "$control_root/valid")
if [ -z "$valid_findings" ]; then
  pass "control-valid"
else
  fail "control-valid" "expected zero findings for valid active declarations, got: $valid_findings"
fi

printf 'SUMMARY: %d passed, %d failed\n' "$pass_count" "$fail_count"
if [ "$fail_count" -eq 0 ]; then
  printf 'RESULT: PASS\n'
  exit 0
else
  printf 'RESULT: FAIL\n'
  exit 1
fi
