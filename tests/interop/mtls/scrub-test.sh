#!/usr/bin/env bash
#
# Failure-path checks for harness credential removal.
#
# The harness normally removes the whole per-run directory. When a failed cleanup must keep that
# directory for its diagnostic logs, it removes every private key file first; if a key cannot be
# removed, it removes the whole directory instead so no private material survives a retained root.
# These checks drive the real cleanup in child processes with an injected `rm`, kept in a test
# scratch directory, that records every removal attempt and fails selected ones. They assert the
# child status, the recorded attempts, the root-only diagnostics and the retained state. No server
# is started and no certificate is generated.

set -u -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
# shellcheck source=tests/interop/harness.sh
source "$REPO/tests/interop/harness.sh"

FAILURES=0
SENTINEL='SCRUB-TEST-PRIVATE-MATERIAL'
SCRATCH=
RETAINED_ROOTS=()

pass() {
  printf 'PASS: %s\n' "$*"
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  FAILURES=$((FAILURES + 1))
}

# Remove the retained scenario roots. A scenario root is retained only long enough to inspect the
# cleanup outcome, and its private key file is test data written by this script.
remove_test_roots() {
  local dir
  if [[ -n $SCRATCH && -d $SCRATCH ]]; then
    command rm -rf "$SCRATCH"
  fi
  for dir in "${RETAINED_ROOTS[@]}"; do
    if [[ -n $dir && -d $dir ]]; then
      command rm -rf "$dir"
    fi
  done
}
trap remove_test_roots EXIT

assert_contains() {
  local file=$1 text=$2 label=$3
  if grep -Fq -- "$text" "$file"; then
    pass "$label"
  else
    fail "$label: $file does not contain '$text'"
  fi
}

assert_not_contains() {
  local file=$1 text=$2 label=$3
  if grep -Fq -- "$text" "$file"; then
    fail "$label: $file contains '$text'"
  else
    pass "$label"
  fi
}

assert_file() {
  local file=$1 label=$2
  if [[ -f $file ]]; then
    pass "$label"
  else
    fail "$label: $file does not exist"
  fi
}

assert_absent() {
  local path=$1 label=$2
  if [[ ! -e $path ]]; then
    pass "$label"
  else
    fail "$label: $path still exists"
  fi
}

# The absence assertions above use `[[ ! -e $path ]]`, which also passes when the root never
# existed. Every cleanup scenario that asserts a root is gone first checks that the same `-e` test
# sees that root: directly in this process, or recorded by the scenario child before cleanup.
assert_root_present() {
  local root=$1 label=$2
  if [[ -e $root ]]; then
    pass "$label"
  else
    fail "$label: $root does not exist before cleanup"
  fi
}

# Record the retained root path only when the scenario child's `-e` test sees it, so the parent can
# assert that the later absence check is not vacuous.
record_root_present() {
  local root=$1 file=$2
  if [[ -e $root ]]; then
    printf '%s\n' "$root" >"$file"
  fi
}

assert_root_recorded() {
  local file=$1 root=$2 label=$3 seen=
  if [[ -f $file ]]; then
    seen=$(<"$file")
  fi
  if [[ $seen == "$root" ]]; then
    pass "$label"
  else
    fail "$label: the root-absence detector did not see $root before cleanup"
  fi
}

assert_count() {
  local file=$1 text=$2 expected=$3 label=$4 actual
  actual=$(grep -Fc -- "$text" "$file" 2>/dev/null)
  actual=${actual:-0}
  if [[ $actual == "$expected" ]]; then
    pass "$label"
  else
    fail "$label: expected $expected occurrences of '$text', got $actual"
  fi
}

assert_no_key_below() {
  local root=$1 label=$2 count
  count=$(find "$root" -type f -name '*.key' -print 2>/dev/null | wc -l)
  if ((count == 0)); then
    pass "$label"
  else
    fail "$label: $count private key file(s) remain below $root"
  fi
}

# The two leak detectors below are both `grep -Fq`, the same detector the absence assertions use.
# Each absence assertion is preceded by a positive control that feeds the detector a file holding
# the same text, so a detector that matches nothing cannot pass the absence check forever.
check_leak_detectors() {
  local sentinel_file=$1 key_path_file=$2
  {
    printf 'harness: cleanup diagnostic control\n'
    printf '%s\n' "$SENTINEL"
  } >"$sentinel_file"
  printf 'harness: could not remove 1 private key file(s) below /tmp/control-root/certs/control.key\n' \
    >"$key_path_file"
  assert_contains "$sentinel_file" "$SENTINEL" \
    'the private-content detector matches the sentinel when a diagnostic carries it'
  assert_contains "$key_path_file" 'control.key' \
    'the key-path detector matches a path when a diagnostic carries it'
}

SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/interop-scrub-test.XXXXXX") ||
  { printf 'FAIL: cannot create the test scratch directory\n' >&2; exit 1; }
OBS="$SCRATCH/observation"
mkdir -p "$OBS"

# Normal cleanup: no registered process, so the exit path removes the directory and every key.
harness_init >/dev/null || { fail 'normal cleanup: harness_init failed'; exit 1; }
normal_root=$HARNESS_ROOT
printf '%s\n' "$SENTINEL" >"$normal_root/certs/normal.key"
printf 'diagnostic\n' >"$normal_root/logs/normal.log"
assert_root_present "$normal_root" 'the normal per-run directory exists before cleanup'
if harness_cleanup; then
  pass 'normal cleanup reported success'
else
  fail 'normal cleanup reported failure'
fi
if [[ ! -e $normal_root ]]; then
  pass 'normal cleanup removed the per-run directory and its private key'
else
  fail "normal cleanup left $normal_root behind"
  RETAINED_ROOTS+=("$normal_root")
fi
HARNESS_ROOT=

# A surviving process keeps the directory for its logs, and working removal leaves no key behind.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/retained.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/retained.log"
  harness_register 1 simulated-process
  harness_stop() { return 1; }
  status=0
  harness_cleanup 2>"$OBS/retained.err" || status=$?
  printf '%s\n' "$status" >"$OBS/retained.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/retained.root"
  exit 0
); then
  retained_status=$(<"$OBS/retained.status")
  retained_root=$(<"$OBS/retained.root")
  RETAINED_ROOTS+=("$retained_root")
  if [[ $retained_status != 0 ]]; then
    pass 'successful scrub of a retained root still fails cleanup for the surviving process'
  else
    fail 'a surviving process did not make cleanup fail'
  fi
  assert_file "$retained_root/logs/retained.log" 'the retained root keeps its diagnostic log'
  assert_no_key_below "$retained_root" 'the retained root keeps no private key file'
  assert_contains "$OBS/retained.err" \
    "removed 1 private key file(s) below $retained_root" \
    'cleanup reports the removed key count against the retained root'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/retained.err" "$SENTINEL" \
    'the successful-scrub diagnostics carry no private key content'
  assert_not_contains "$OBS/retained.err" 'retained.key' \
    'the successful-scrub diagnostics name the root rather than the key path'
else
  fail 'the retained-root scenario did not run'
fi

# A scrub that cannot remove a key falls back to removing the whole directory, so the root is gone
# while the failure is reported. The injected `rm` records both attempts and delegates root removal
# to the real command.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/fallback.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/fallback.log"
  record_root_present "$HARNESS_ROOT" "$OBS/fallback.present"
  harness_register 1 simulated-process
  harness_stop() { return 1; }
  rm() {
    printf '%s\n' "$*" >>"$OBS/fallback.rm"
    case "$*" in
      *.key*) return 1 ;;
      *-rf*) command rm "$@" ;;
      *) command rm "$@" ;;
    esac
  }
  status=0
  harness_cleanup 2>"$OBS/fallback.err" || status=$?
  printf '%s\n' "$status" >"$OBS/fallback.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/fallback.root"
  exit 0
); then
  fallback_status=$(<"$OBS/fallback.status")
  fallback_root=$(<"$OBS/fallback.root")
  if [[ $fallback_status != 0 ]]; then
    pass 'a failed scrub makes cleanup fail'
  else
    fail 'a failed scrub did not make cleanup fail'
  fi
  assert_contains "$OBS/fallback.rm" "-f -- $fallback_root/certs/fallback.key" \
    'cleanup attempted the failing key removal'
  assert_contains "$OBS/fallback.rm" "-rf $fallback_root" \
    'cleanup attempted to remove the per-run directory after the scrub failed'
  assert_root_recorded "$OBS/fallback.present" "$fallback_root" \
    'the per-run directory exists before the fallback cleanup'
  assert_absent "$fallback_root" 'a failed scrub still leaves no retained per-run directory'
  assert_contains "$OBS/fallback.err" \
    "could not remove 1 private key file(s) below $fallback_root" \
    'a failed scrub is reported with the per-run root'
  assert_contains "$OBS/fallback.err" \
    "cleanup removed $fallback_root because its private key material could not be removed" \
    'cleanup reports the fallback removal with the per-run root'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/fallback.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/fallback.err" 'fallback.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the failed-scrub fallback scenario did not run'
fi

# The same scrub failure with root removal also failing: both attempts are recorded, the failure is
# reported against the per-run root, and the root, its logs and its unremoved key stay in the test
# scratch directory until this script removes it.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/undelivered.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/undelivered.log"
  harness_register 1 simulated-process
  harness_stop() { return 1; }
  rm() {
    printf '%s\n' "$*" >>"$OBS/undelivered.rm"
    case "$*" in
      *.key*) return 1 ;;
      *-rf*) return 1 ;;
      *) command rm "$@" ;;
    esac
  }
  status=0
  harness_cleanup 2>"$OBS/undelivered.err" || status=$?
  printf '%s\n' "$status" >"$OBS/undelivered.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/undelivered.root"
  exit 0
); then
  undelivered_status=$(<"$OBS/undelivered.status")
  undelivered_root=$(<"$OBS/undelivered.root")
  RETAINED_ROOTS+=("$undelivered_root")
  if [[ $undelivered_status != 0 ]]; then
    pass 'a failed scrub with failed directory removal makes cleanup fail'
  else
    fail 'a failed scrub with failed directory removal did not make cleanup fail'
  fi
  assert_contains "$OBS/undelivered.rm" "-f -- $undelivered_root/certs/undelivered.key" \
    'cleanup attempted the failing key removal'
  assert_contains "$OBS/undelivered.rm" "-rf $undelivered_root" \
    'cleanup attempted the per-run directory removal after the scrub failed'
  assert_contains "$OBS/undelivered.err" \
    "could not remove 1 private key file(s) below $undelivered_root" \
    'the failed scrub is reported with the per-run root'
  assert_contains "$OBS/undelivered.err" \
    "cleanup kept $undelivered_root because a registered process is still running and its private key material could not be removed" \
    'cleanup reports the surviving process and the unremoved key against the per-run root'
  assert_file "$undelivered_root/logs/undelivered.log" \
    'a failed directory removal still keeps the diagnostic log'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/undelivered.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/undelivered.err" 'undelivered.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the failed-removal scenario did not run'
fi

# A failed directory removal without a surviving process: the initial removal fails, the scrub
# fails, and the retry after the scrub fails too. Both root-removal attempts and the key attempt
# are recorded, and every failure is reported against the per-run root.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/ordinary.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/ordinary.log"
  rm() {
    printf '%s\n' "$*" >>"$OBS/ordinary.rm"
    return 1
  }
  status=0
  harness_cleanup 2>"$OBS/ordinary.err" || status=$?
  printf '%s\n' "$status" >"$OBS/ordinary.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/ordinary.root"
  exit 0
); then
  ordinary_status=$(<"$OBS/ordinary.status")
  ordinary_root=$(<"$OBS/ordinary.root")
  RETAINED_ROOTS+=("$ordinary_root")
  if [[ $ordinary_status != 0 ]]; then
    pass 'a failed directory removal makes cleanup fail'
  else
    fail 'a failed directory removal did not make cleanup fail'
  fi
  assert_count "$OBS/ordinary.rm" "-rf $ordinary_root" 2 \
    'cleanup attempted the per-run directory removal before and after the failed scrub'
  assert_contains "$OBS/ordinary.rm" "-f -- $ordinary_root/certs/ordinary.key" \
    'cleanup attempted the scrub after the directory removal failed'
  assert_contains "$OBS/ordinary.err" \
    "could not remove 1 private key file(s) below $ordinary_root" \
    'the failed scrub is reported with the per-run root'
  assert_contains "$OBS/ordinary.err" \
    "could not remove the per-run directory $ordinary_root or its private key material" \
    'cleanup aggregates the failed directory removals and the failed scrub against the per-run root'
  assert_file "$ordinary_root/logs/ordinary.log" \
    'a failed directory removal still keeps the diagnostic log'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/ordinary.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/ordinary.err" 'ordinary.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the ordinary failed-removal scenario did not run'
fi

# The same no-process sequence with a transient initial removal failure: the initial `rm -rf`
# fails, the scrub fails, and the retry after the scrub succeeds. Both root-removal attempts and
# the key attempt are recorded, and the success is reported against the per-run root.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/retry.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/retry.log"
  record_root_present "$HARNESS_ROOT" "$OBS/retry.present"
  root_removals=0
  rm() {
    printf '%s\n' "$*" >>"$OBS/retry.rm"
    case "$*" in
      *.key*) return 1 ;;
      *-rf*)
        root_removals=$((root_removals + 1))
        if ((root_removals == 1)); then
          return 1
        fi
        record_root_present "$HARNESS_ROOT" "$OBS/retry.after-initial"
        command rm "$@" ;;
      *) command rm "$@" ;;
    esac
  }
  status=0
  harness_cleanup 2>"$OBS/retry.err" || status=$?
  printf '%s\n' "$status" >"$OBS/retry.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/retry.root"
  exit 0
); then
  retry_status=$(<"$OBS/retry.status")
  retry_root=$(<"$OBS/retry.root")
  assert_root_recorded "$OBS/retry.after-initial" "$retry_root" \
    'the initial removal failure leaves the per-run directory before the retry'
  if [[ $retry_status != 0 ]]; then
    pass 'the transient removal failure still makes cleanup fail'
  else
    fail 'the transient removal failure did not make cleanup fail'
  fi
  assert_count "$OBS/retry.rm" "-rf $retry_root" 2 \
    'cleanup retried the per-run directory removal after the failed scrub'
  assert_contains "$OBS/retry.rm" "-f -- $retry_root/certs/retry.key" \
    'cleanup attempted the failing key removal'
  assert_root_recorded "$OBS/retry.present" "$retry_root" \
    'the per-run directory exists before the retry cleanup'
  assert_absent "$retry_root" 'the retried directory removal leaves no retained root'
  assert_contains "$OBS/retry.err" \
    "could not remove 1 private key file(s) below $retry_root" \
    'the failed scrub is reported with the per-run root'
  assert_contains "$OBS/retry.err" \
    "cleanup removed $retry_root after its private key material could not be removed" \
    'the successful retry is reported against the per-run root'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/retry.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/retry.err" 'retry.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the retried-removal scenario did not run'
fi

# A no-process cleanup whose initial directory removal fails and whose scrub succeeds: the key is
# removed, the retry after the scrub removes the root, and the initial failure still makes cleanup
# fail with a root-only report.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/scrub-ok.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/scrub-ok.log"
  record_root_present "$HARNESS_ROOT" "$OBS/scrub-ok.present"
  root_removals=0
  rm() {
    printf '%s\n' "$*" >>"$OBS/scrub-ok.rm"
    case "$*" in
      *.key*) command rm "$@" ;;
      *-rf*)
        root_removals=$((root_removals + 1))
        if ((root_removals == 1)); then
          return 1
        fi
        record_root_present "$HARNESS_ROOT" "$OBS/scrub-ok.after-initial"
        command rm "$@" ;;
      *) command rm "$@" ;;
    esac
  }
  status=0
  harness_cleanup 2>"$OBS/scrub-ok.err" || status=$?
  printf '%s\n' "$status" >"$OBS/scrub-ok.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/scrub-ok.root"
  exit 0
); then
  scrub_ok_status=$(<"$OBS/scrub-ok.status")
  scrub_ok_root=$(<"$OBS/scrub-ok.root")
  assert_root_recorded "$OBS/scrub-ok.after-initial" "$scrub_ok_root" \
    'the initial removal failure leaves the per-run directory before the retry'
  if [[ $scrub_ok_status != 0 ]]; then
    pass 'an initial removal failure still makes cleanup fail when the scrub and retry succeed'
  else
    fail 'an initial removal failure with a successful scrub and retry did not make cleanup fail'
  fi
  assert_count "$OBS/scrub-ok.rm" "-rf $scrub_ok_root" 2 \
    'cleanup retried the per-run directory removal after a successful scrub'
  assert_contains "$OBS/scrub-ok.rm" "-f -- $scrub_ok_root/certs/scrub-ok.key" \
    'cleanup attempted the successful key removal'
  assert_root_recorded "$OBS/scrub-ok.present" "$scrub_ok_root" \
    'the per-run directory exists before the scrub-ok cleanup'
  assert_absent "$scrub_ok_root" 'the successful post-scrub retry leaves no retained root'
  assert_contains "$OBS/scrub-ok.err" \
    "removed 1 private key file(s) below $scrub_ok_root" \
    'the successful scrub is reported with the per-run root'
  assert_contains "$OBS/scrub-ok.err" \
    "cleanup removed $scrub_ok_root after its initial directory removal failed" \
    'the successful post-scrub retry is reported against the per-run root'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/scrub-ok.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/scrub-ok.err" 'scrub-ok.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the successful post-scrub retry scenario did not run'
fi

# The same sequence with the post-scrub retry also failing: the key is removed, the root and its
# log stay in the test scratch directory, and the failure is reported against the per-run root.
if (
  harness_init >/dev/null || exit 1
  printf '%s\n' "$SENTINEL" >"$HARNESS_ROOT/certs/scrub-kept.key"
  printf 'diagnostic\n' >"$HARNESS_ROOT/logs/scrub-kept.log"
  rm() {
    printf '%s\n' "$*" >>"$OBS/scrub-kept.rm"
    case "$*" in
      *.key*) command rm "$@" ;;
      *) return 1 ;;
    esac
  }
  status=0
  harness_cleanup 2>"$OBS/scrub-kept.err" || status=$?
  printf '%s\n' "$status" >"$OBS/scrub-kept.status"
  printf '%s\n' "$HARNESS_ROOT" >"$OBS/scrub-kept.root"
  exit 0
); then
  scrub_kept_status=$(<"$OBS/scrub-kept.status")
  scrub_kept_root=$(<"$OBS/scrub-kept.root")
  RETAINED_ROOTS+=("$scrub_kept_root")
  if [[ $scrub_kept_status != 0 ]]; then
    pass 'a failed post-scrub retry with a successful scrub makes cleanup fail'
  else
    fail 'a failed post-scrub retry with a successful scrub did not make cleanup fail'
  fi
  assert_count "$OBS/scrub-kept.rm" "-rf $scrub_kept_root" 2 \
    'cleanup attempted the per-run directory removal before and after the successful scrub'
  assert_contains "$OBS/scrub-kept.rm" "-f -- $scrub_kept_root/certs/scrub-kept.key" \
    'cleanup attempted the successful key removal'
  assert_no_key_below "$scrub_kept_root" 'the retained root keeps no private key file'
  assert_file "$scrub_kept_root/logs/scrub-kept.log" \
    'the failed post-scrub retry still keeps the diagnostic log'
  assert_contains "$OBS/scrub-kept.err" \
    "removed 1 private key file(s) below $scrub_kept_root" \
    'the successful scrub is reported with the per-run root'
  assert_contains "$OBS/scrub-kept.err" \
    "cleanup could not remove the per-run directory $scrub_kept_root after its initial removal failed" \
    'the failed post-scrub retry is reported against the per-run root'
  check_leak_detectors "$OBS/leak.control" "$OBS/key-path.control"
  assert_not_contains "$OBS/scrub-kept.err" "$SENTINEL" \
    'the cleanup diagnostics carry no private key content'
  assert_not_contains "$OBS/scrub-kept.err" 'scrub-kept.key' \
    'the cleanup diagnostics name the root rather than the key path'
else
  fail 'the retained post-scrub retry scenario did not run'
fi

if ((FAILURES > 0)); then
  printf 'FAIL: harness credential removal (%s failed assertions)\n' "$FAILURES" >&2
  exit 1
fi
printf 'PASS: harness credential removal\n'
