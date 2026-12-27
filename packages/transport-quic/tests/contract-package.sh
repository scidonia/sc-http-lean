#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$script_dir/../../.." && pwd)"
cd "$root"

pkg="packages/transport-quic"
manifest="$pkg/lake-manifest.json"
fixtures="$pkg/tests/fixtures"
leanin_bundle="$fixtures/leanin-v0.34.2.bundle"
tls_bundle="$fixtures/sc-tls-lean-v0.9.0.bundle"
crypto_bundle="$fixtures/sc-crypto-lean-v0.2.0.bundle"
quic_bundle="$fixtures/leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle"

fail() {
  printf 'FAIL H3PKG1: %s\n' "$*" >&2
  exit 1
}

probe_dir=""
workdir=""

cleanup() {
  if [[ -n $probe_dir ]]; then
    rm -rf "$probe_dir"
  fi
  if [[ -n $workdir ]]; then
    rm -rf "$workdir"
  fi
}
trap cleanup EXIT

for path in \
  "$pkg/lakefile.lean" \
  "$pkg/lean-toolchain" \
  "$pkg/lake-manifest.json" \
  "$pkg/TransportQuic.lean" \
  "$pkg/TransportQuic/Error.lean" \
  "$pkg/TransportQuic/Config.lean" \
  "$pkg/TransportQuic/Client.lean" \
  "$pkg/TransportQuic/Adapter.lean" \
  "$pkg/check/TransportQuicCheckSupport.lean" \
  "$pkg/check/TransportQuicCheck.lean" \
  "$pkg/check/Main.lean" \
  "$pkg/check/TransportQuicCheck/Support.lean" \
  "$pkg/check/TransportQuicCheck/Peer.lean" \
  "$pkg/check/TransportQuicCheck/PeerExt.lean" \
  "$pkg/check/TransportQuicCheck/Contracts.lean" \
  "$pkg/check/TransportQuicCheck/Contracts/Baseline.lean" \
  "$pkg/check/TransportQuicCheck/Contracts/Extended.lean" \
  "$pkg/check/TransportQuicCheck/Contracts/Congestion.lean" \
  "$pkg/tests/check.sh" \
  "$pkg/tests/contract-package.sh" \
  "$pkg/tests/package-contract.md" \
  "$pkg/tests/client-contract.md" \
  "$crypto_bundle" \
  "$tls_bundle" \
  "$leanin_bundle" \
  "$quic_bundle"; do
  [[ -f $path ]] || fail "$path is missing"
done

[[ -n "$(find "$pkg/check/TransportQuicCheck/Contracts" -maxdepth 1 -name '*.lean' -print -quit)" ]] ||
  fail "$pkg/check/TransportQuicCheck/Contracts has no Lean modules"

expected_toolchain="leanprover/lean4:v4.35.0"
cmp -s "$pkg/lean-toolchain" lean-toolchain ||
  fail "packages/transport-quic/lean-toolchain and root lean-toolchain are not byte-identical"
for toolchain_file in "$pkg/lean-toolchain" lean-toolchain; do
  [[ "$(cat "$toolchain_file")" == "$expected_toolchain" ]] ||
    fail "$toolchain_file is '$(cat "$toolchain_file")', expected '$expected_toolchain'"
done

grep -Eq '^[[:space:]]*fixedToolchain[[:space:]]*:=[[:space:]]*true[[:space:]]*$' \
  "$pkg/lakefile.lean" ||
  fail "packages/transport-quic/lakefile.lean does not set fixedToolchain := true"
grep -Eq '^[[:space:]]*precompileImports[[:space:]]*:=[[:space:]]*true[[:space:]]*$' \
  "$pkg/lakefile.lean" ||
  fail "packages/transport-quic/lakefile.lean does not set precompileImports := true"

grep -Fxq 'require http from "../.."' "$pkg/lakefile.lean" ||
  fail 'packages/transport-quic/lakefile.lean does not require http from "../.."'
grep -Fq 'require «quic-driver» from git "https://github.com/scidonia/leanin-quic.git" @ "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8" / "packages/quic-driver"' \
  "$pkg/lakefile.lean" ||
  fail "packages/transport-quic/lakefile.lean does not pin quic-driver at 1dedd4dd56bb7dcdd9072ad612bf157817d77ae8 / packages/quic-driver"
grep -Fq 'require leanin from git "https://github.com/scidonia/leanin.git" @ "v0.34.2"' \
  "$pkg/lakefile.lean" ||
  fail 'packages/transport-quic/lakefile.lean does not require the direct top-level leanin pin at v0.34.2'

grep -Eq '^[[:space:]]*lean_lib TransportQuic([[:space:]]|$)' "$pkg/lakefile.lean" ||
  fail "packages/transport-quic/lakefile.lean does not declare lean_lib TransportQuic"

exe_block="$(awk '
  /^lean_exe «transport-quic-check» where[[:space:]]*$/ { in_block = 1; found = 1; next }
  in_block && /^[^[:space:]]/ { in_block = 0 }
  in_block { print }
  END { if (!found) exit 1 }
' "$pkg/lakefile.lean")" || fail "packages/transport-quic/lakefile.lean has no lean_exe «transport-quic-check» block"

printf '%s\n' "$exe_block" |
  grep -Eq '^[[:space:]]*moreLinkArgs[[:space:]]*:=[[:space:]]*#\["-lssl", "-lcrypto", "-luv"\][[:space:]]*$' ||
  fail 'the lean_exe «transport-quic-check» block does not set moreLinkArgs := #["-lssl", "-lcrypto", "-luv"]'

[[ -s $manifest ]] || fail "packages/transport-quic/lake-manifest.json is empty"
command -v python3 >/dev/null 2>&1 ||
  fail "python3 is required to parse packages/transport-quic/lake-manifest.json"

python3 - "$manifest" <<'PY' || fail "lake-manifest.json does not record the required pins and path packages"
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    data = json.load(handle)

if data.get("name") != "«transport-quic»":
    raise SystemExit(f"manifest name is {data.get('name')!r}, expected '«transport-quic»'")
if data.get("fixedToolchain") is not True:
    raise SystemExit("manifest does not record fixedToolchain: true")

packages = data.get("packages")
if not isinstance(packages, list):
    raise SystemExit("manifest has no top-level packages array")

by_name = {}
for entry in packages:
    if not isinstance(entry, dict):
        raise SystemExit("manifest contains a non-object package entry")
    name = entry.get("name")
    if name in by_name:
        raise SystemExit(f"duplicate package entry for {name!r}")
    by_name[name] = entry

git_expected = {
    "«quic-driver»": {
        "url": "https://github.com/scidonia/leanin-quic.git",
        "subDir": "packages/quic-driver",
        "inputRev": "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8",
        "rev": "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8",
        "inherited": False,
    },
    "leanin": {
        "url": "https://github.com/scidonia/leanin.git",
        "subDir": None,
        "inputRev": "v0.34.2",
        "rev": "10af664b9d93b25d63bb23b7f5d16472c01a5964",
        "inherited": False,
    },
    "tls": {
        "url": "https://github.com/scidonia/sc-tls-lean.git",
        "subDir": None,
        "inputRev": "v0.9.0",
        "rev": "d6496a88f9a08288b9fb418a40144095175deb86",
        "inherited": True,
    },
    "«sc-crypto-ffi»": {
        "url": "https://github.com/scidonia/sc-crypto-lean.git",
        "subDir": "packages/sc-crypto-ffi",
        "inputRev": "v0.2.0",
        "rev": "8541e02454cc9202f4bc681607d2ef726efc6662",
        "inherited": True,
    },
}

for name, expected in git_expected.items():
    entry = by_name.get(name)
    if entry is None:
        raise SystemExit(f"missing git package entry {name!r}")
    if entry.get("type") != "git":
        raise SystemExit(f"{name} is not a git entry: {entry!r}")
    for key, value in expected.items():
        if entry.get(key) != value:
            raise SystemExit(
                f"{name} {key} expected {value!r}, observed {entry.get(key)!r}"
            )

path_expected = {
    "http": {
        "dir": "../..",
        "inherited": False,
        "copy": False,
    },
    "«leanin-core»": {
        "dir": ".lake/packages/leanin/leanin-core",
        "inherited": True,
        "copy": False,
    },
    "«quic-crypto»": {
        "dir": ".lake/packages/quic-driver/packages/quic-driver/../quic-crypto",
        "inherited": True,
        "copy": False,
    },
    "«leanin-quic»": {
        "dir": ".lake/packages/quic-driver/packages/quic-driver/../leanin-quic",
        "inherited": True,
        "copy": False,
    },
    "«quic-tls»": {
        "dir": ".lake/packages/quic-driver/packages/quic-driver/../quic-tls",
        "inherited": True,
        "copy": False,
    },
    "quic": {
        "dir": ".lake/packages/quic-driver/packages/quic-driver/../..",
        "inherited": True,
        "copy": False,
    },
}

expected_names = set(git_expected) | set(path_expected)
observed_names = set(by_name)
unexpected = sorted(observed_names - expected_names)
missing = sorted(expected_names - observed_names)
if unexpected or missing:
    raise SystemExit(
        f"manifest package entries differ: missing {missing!r}, unexpected {unexpected!r}"
    )

for name, expected in path_expected.items():
    entry = by_name.get(name)
    if entry is None:
        raise SystemExit(f"missing path package entry {name!r}")
    if entry.get("type") != "path":
        raise SystemExit(f"{name} is not a path entry: {entry!r}")
    for key, value in expected.items():
        if entry.get(key) != value:
            raise SystemExit(
                f"{name} {key} expected {value!r}, observed {entry.get(key)!r}"
            )
PY

for bundle in "$crypto_bundle" "$tls_bundle" "$leanin_bundle" "$quic_bundle"; do
  [[ -s $bundle ]] || fail "fixture bundle $bundle is missing or empty"
done

workdir="$(mktemp -d)"
tree="$workdir/tree"
bare_crypto="$workdir/sc-crypto-lean.git"
bare_tls="$workdir/sc-tls-lean.git"
bare_leanin="$workdir/leanin.git"
bare_quic="$workdir/leanin-quic.git"

prepare_tagged_bare() {
  local bare="$1"
  local bundle="$2"
  local tag="$3"
  local pinned="$4"
  git init --bare "$bare" >/dev/null 2>&1 ||
    fail "could not create temporary bare repository $bare"
  git -C "$bare" bundle verify "$bundle" >/dev/null 2>&1 ||
    fail "git bundle verify failed for $bundle"
  local heads
  heads="$(git -C "$bare" bundle list-heads "$bundle")" ||
    fail "git bundle list-heads failed for $bundle"
  printf '%s\n' "$heads" | grep -Eq " refs/tags/${tag}$" ||
    fail "bundle $bundle does not list refs/tags/${tag}"
  git -C "$bare" fetch "$bundle" "refs/tags/${tag}:refs/tags/${tag}" >/dev/null 2>&1 ||
    fail "could not fetch refs/tags/${tag} from $bundle into $bare"
  git -C "$bare" update-ref refs/heads/main "$pinned" ||
    fail "could not set refs/heads/main to $pinned in $bare"
  git -C "$bare" symbolic-ref HEAD refs/heads/main ||
    fail "could not point HEAD at refs/heads/main in $bare"
  local tag_commit
  tag_commit="$(git -C "$bare" rev-parse "refs/tags/${tag}^{commit}")" ||
    fail "could not peel refs/tags/${tag} in $bare"
  [[ $tag_commit == "$pinned" ]] ||
    fail "bundle $bundle tag ${tag} peels to $tag_commit, expected $pinned"
  local main_rev
  main_rev="$(git -C "$bare" rev-parse refs/heads/main)" ||
    fail "could not read refs/heads/main in $bare"
  [[ $main_rev == "$pinned" ]] ||
    fail "temporary bare repository $bare refs/heads/main is $main_rev, expected $pinned"
}

prepare_quic_bare() {
  local bare="$1"
  local bundle="$2"
  local pinned="$3"
  git init --bare "$bare" >/dev/null 2>&1 ||
    fail "could not create temporary bare repository $bare"
  git -C "$bare" bundle verify "$bundle" >/dev/null 2>&1 ||
    fail "git bundle verify failed for $bundle"
  local heads
  heads="$(git -C "$bare" bundle list-heads "$bundle")" ||
    fail "git bundle list-heads failed for $bundle"
  printf '%s\n' "$heads" | grep -Eq "^${pinned} HEAD$" ||
    fail "bundle $bundle does not list ${pinned} as HEAD"
  git -C "$bare" fetch "$bundle" "HEAD:refs/heads/main" >/dev/null 2>&1 ||
    fail "could not fetch HEAD from $bundle into $bare"
  git -C "$bare" update-ref refs/heads/main "$pinned" ||
    fail "could not set refs/heads/main to $pinned in $bare"
  git -C "$bare" symbolic-ref HEAD refs/heads/main ||
    fail "could not point HEAD at refs/heads/main in $bare"
  local main_rev
  main_rev="$(git -C "$bare" rev-parse refs/heads/main)" ||
    fail "could not read refs/heads/main in $bare"
  [[ $main_rev == "$pinned" ]] ||
    fail "temporary bare repository $bare refs/heads/main is $main_rev, expected $pinned"
  local tree_dir
  for tree_dir in packages/quic-driver packages/quic-crypto packages/leanin-quic packages/quic-tls; do
    git -C "$bare" cat-file -e "refs/heads/main:${tree_dir}/lakefile.lean" 2>/dev/null ||
      fail "bundle $bundle tree does not contain ${tree_dir}/lakefile.lean"
  done
}

prepare_tagged_bare "$bare_crypto" "$root/$crypto_bundle" "v0.2.0" \
  "8541e02454cc9202f4bc681607d2ef726efc6662"
prepare_tagged_bare "$bare_tls" "$root/$tls_bundle" "v0.9.0" \
  "d6496a88f9a08288b9fb418a40144095175deb86"
prepare_tagged_bare "$bare_leanin" "$root/$leanin_bundle" "v0.34.2" \
  "10af664b9d93b25d63bb23b7f5d16472c01a5964"
prepare_quic_bare "$bare_quic" "$root/$quic_bundle" \
  "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8"
git -C "$bare_leanin" ls-tree -d --name-only "refs/tags/v0.34.2^{tree}" |
  grep -Fxq 'leanin-core' ||
  fail "bundle $leanin_bundle tree does not contain the leanin-core package directory"
git -C "$bare_leanin" cat-file -e "refs/tags/v0.34.2:leanin-core/lakefile.lean" 2>/dev/null ||
  fail "bundle $leanin_bundle tree does not contain leanin-core/lakefile.lean"

mkdir -p "$tree" || fail "could not create temporary repository copy"
(cd "$root" && tar --exclude='.git' --exclude='.lake' -cf - .) | tar -xf - -C "$tree" ||
  fail "could not copy the repository into the temporary directory"
diff -qr --exclude=.git --exclude=.lake "$root" "$tree" >/dev/null 2>&1 ||
  fail "temporary repository copy differs from the repository files"
for bundle in "$crypto_bundle" "$tls_bundle" "$leanin_bundle" "$quic_bundle"; do
  cmp -s "$root/$bundle" "$tree/$bundle" ||
    fail "temporary repository copy does not contain an identical $(basename "$bundle")"
done
cmp -s "$root/$pkg/tests/contract-package.sh" "$tree/$pkg/tests/contract-package.sh" ||
  fail "temporary repository copy does not contain an identical contract-package.sh"
probe_git="$workdir/find-probe-git"
probe_lake="$workdir/find-probe-lake"
mkdir -p "$probe_git/.git" "$probe_lake/.lake"
[[ -n "$(find "$probe_git" \( -name .git -o -name .lake \) -print -quit)" ]] ||
  fail "control failed: find expression did not report .git in a temporary probe directory"
[[ -n "$(find "$probe_lake" \( -name .git -o -name .lake \) -print -quit)" ]] ||
  fail "control failed: find expression did not report .lake in a temporary probe directory"
[[ -z "$(find "$tree" \( -name .git -o -name .lake \) -print -quit)" ]] ||
  fail "temporary repository copy contains a .git or .lake path"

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

control_urls=(
  "https://github.com/scidonia/sc-crypto-lean.git"
  "https://github.com/scidonia/sc-tls-lean.git"
  "https://github.com/scidonia/leanin.git"
  "https://github.com/scidonia/leanin-quic.git"
)
control_revs=(
  "8541e02454cc9202f4bc681607d2ef726efc6662"
  "d6496a88f9a08288b9fb418a40144095175deb86"
  "10af664b9d93b25d63bb23b7f5d16472c01a5964"
  "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8"
)
for index in 0 1 2 3; do
  url="${control_urls[$index]}"
  rev="${control_revs[$index]}"
  set +e
  positive_output="$("${rewrite_git_env[@]}" git ls-remote "$url" refs/heads/main 2>&1)"
  positive_status=$?
  set -e
  if [[ $positive_status -ne 0 ]]; then
    printf '%s\n' "$positive_output" >&2
    fail "file:// rewrite control failed to resolve $url (exit $positive_status)"
  fi
  printf '%s\n' "$positive_output" |
    grep -Eq "^${rev}[[:space:]]+refs/heads/main$" ||
    fail "file:// rewrite control did not resolve $url refs/heads/main to $rev"
done

set +e
negative_output="$(env GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_ALLOW_PROTOCOL=file GIT_TERMINAL_PROMPT=0 git ls-remote https://example.invalid/transport-quic.git refs/heads/main 2>&1)"
negative_status=$?
set -e
if [[ $negative_status -eq 0 ]]; then
  printf '%s\n' "$negative_output" >&2
  fail "GIT_ALLOW_PROTOCOL=file did not refuse an https git ls-remote without the rewrite"
fi

build_cmd='cd packages/transport-quic && lake build && bash tests/check.sh'
if printf '%s\n' "$build_cmd" |
  grep -Eq '(^|[^[:alnum:]_])lake[[:space:]]+update([^[:alnum:]_]|$)'; then
  fail "offline package build command must not invoke lake update"
fi
manifest_before="$workdir/manifest.before"
cp "$tree/$manifest" "$manifest_before" ||
  fail "could not snapshot the temporary copy's manifest before the build"
set +e
build_output="$(cd "$tree" && "${rewrite_git_env[@]}" nix develop --offline "path:$tree" -c bash -c "$build_cmd" 2>&1)"
build_status=$?
set -e
if [[ $build_status -ne 0 ]]; then
  printf '%s\n' "$build_output" >&2
  fail "package lake build or check failed in the fresh copy (exit $build_status)"
fi

printf '%s\n' "$build_output" | grep -E '^ok   ' >/dev/null ||
  fail "transport-quic-check output has no passing group line"
printf '%s\n' "$build_output" | grep -E '^all checks passed \(' >/dev/null ||
  fail "transport-quic-check output has no 'all checks passed (' line"

compiled_revs=""
while IFS= read -r gitdir; do
  repo_dir="$(dirname "$gitdir")"
  if rev="$(git -C "$repo_dir" rev-parse HEAD 2>/dev/null)"; then
    compiled_revs="${compiled_revs}${rev}"$'\n'
  fi
done < <(find "$tree/$pkg/.lake/packages" -maxdepth 5 -name .git -print 2>/dev/null)

for dep_spec in \
  "quic-driver:1dedd4dd56bb7dcdd9072ad612bf157817d77ae8" \
  "sc-crypto-ffi:8541e02454cc9202f4bc681607d2ef726efc6662" \
  "leanin:10af664b9d93b25d63bb23b7f5d16472c01a5964" \
  "tls:d6496a88f9a08288b9fb418a40144095175deb86"; do
  dep_name="${dep_spec%%:*}"
  dep_pin="${dep_spec#*:}"
  printf '%s' "$compiled_revs" | grep -Fxq "$dep_pin" ||
    fail "fresh temporary copy did not materialize $dep_name at $dep_pin under packages/transport-quic/.lake/packages"
done

[[ -n "$(find "$tree/$pkg/.lake/packages" -maxdepth 5 -path '*/leanin-core/lakefile.lean' -print -quit)" ]] ||
  fail "fresh temporary copy did not materialize leanin-core with a lakefile.lean"
[[ -n "$(find "$tree/$pkg/.lake/packages" -maxdepth 7 -path '*/QuicDriver/Loop.lean' -print -quit)" ]] ||
  fail "fresh temporary copy did not materialize the pinned quic-driver source"
cmp -s "$manifest_before" "$tree/$manifest" ||
  fail "fresh offline build modified packages/transport-quic/lake-manifest.json"

echo "ok   H3PKG1: package files, toolchain, lakefile requires, manifest pins, OpenSSL link, offline bundle provisioning, and build/check boundary verified"
