#!/usr/bin/env bash
# Contract: the serving matrix driver reports a failed bench-serving build or a
# missing bench-serving binary as a FAIL diagnostic on stderr and exits nonzero,
# keeping build output and matrix summary lines off stdout.
#
# Actor: a caller running the matrix driver from a temporary project root inside
# one active dev shell, with stub cargo, git, and lake on PATH and a pre-created
# executable hyper anchor binary.
# Boundary: the driver's process exit status, stdout, and stderr. Nothing inside
# lake, cargo, the Lean build, or the server runtime is reached.
# Outcome: for a stub lake whose build invocation prints `stub-lake-build-output`
# and exits 1, the driver exits nonzero, keeps the marker and every matrix-meta
# or matrix line off stdout, and writes both the marker and the exact line
# `FAIL bench-serving build exited 1` on stderr. For a stub lake that exits 0
# without creating bench-serving, the driver exits nonzero, emits no matrix-meta
# or matrix line on stdout, and writes the exact line
# `FAIL bench-serving binary missing at <root>/bench/.lake/build/bin/bench-serving after build`
# on stderr, binding the path to the temporary root.
# Run from the repository root.
set -u

fail=0
marker="stub-lake-build-output"
work="$(mktemp -d "${TMPDIR:-/tmp}/bench-build-failure.XXXXXX")"
trap 'rm -rf "$work"' EXIT

matrix_line_re='^matrix(-meta)?( |$)'
has_matrix_line() {
  grep -Eq "$matrix_line_re" "$1"
}

run_detector_control() {
  local ctl="$work/detector-control"
  local detector_fail=0 sample
  mkdir -p "$ctl" || {
    printf 'FAIL detector: could not prepare sample directory %s\n' "$ctl" >&2
    exit 2
  }

  printf '%s\n' 'matrix-meta rounds=2' >"$ctl/positive-matrix-meta" || {
    printf 'FAIL detector: could not write positive sample positive-matrix-meta\n' >&2
    exit 2
  }
  printf '%s\n' 'matrix 1 h1-carrier-group-pinned-streaming url_port=8080 req_s=1.0 p50=1ms p99=2ms' >"$ctl/positive-matrix" || {
    printf 'FAIL detector: could not write positive sample positive-matrix\n' >&2
    exit 2
  }
  printf '%s\n' 'matrix-carrier 1 h1-carrier-group-pinned-streaming carrier=h2' >"$ctl/negative-matrix-carrier" || {
    printf 'FAIL detector: could not write negative sample negative-matrix-carrier\n' >&2
    exit 2
  }
  printf '%s\n' ' matrix-meta leading space' >"$ctl/negative-leading-space" || {
    printf 'FAIL detector: could not write negative sample negative-leading-space\n' >&2
    exit 2
  }
  printf '%s\n' 'PASS matrix shape' >"$ctl/negative-pass-matrix" || {
    printf 'FAIL detector: could not write negative sample negative-pass-matrix\n' >&2
    exit 2
  }

  for sample in positive-matrix-meta positive-matrix; do
    if ! has_matrix_line "$ctl/$sample"; then
      printf 'FAIL detector: shared matrix-line detector did not match positive sample %s\n' "$sample" >&2
      detector_fail=1
    fi
  done
  for sample in negative-matrix-carrier negative-leading-space negative-pass-matrix; do
    if has_matrix_line "$ctl/$sample"; then
      printf 'FAIL detector: shared matrix-line detector matched negative sample %s\n' "$sample" >&2
      detector_fail=1
    fi
  done

  if [ "$detector_fail" -ne 0 ]; then
    exit 1
  fi
  printf 'PASS detector: matrix-line detector matches matrix-meta and matrix samples and rejects carrier, indented, and PASS samples\n'
}

run_detector_control

prepare_root() {
  # $1 = temporary project root
  local root="$1"
  mkdir -p "$root/bench/scripts" "$root/bench/anchor-hyper/target/release" || return 1
  cp bench/scripts/run-serving-matrix.sh "$root/bench/scripts/run-serving-matrix.sh" || return 1
  cp bench/lakefile.lean "$root/bench/lakefile.lean" || return 1
  cp bench/ServeBench.lean "$root/bench/ServeBench.lean" || return 1
  cp bench/anchor-hyper/Cargo.lock "$root/bench/anchor-hyper/Cargo.lock" || return 1
  printf '#!/usr/bin/env bash\nexit 0\n' >"$root/bench/anchor-hyper/target/release/anchor-hyper" || return 1
  chmod +x "$root/bench/anchor-hyper/target/release/anchor-hyper" || return 1
}

prepare_stub_bin() {
  # $1 = stub-bin directory, $2 = lake behavior: fail-build | no-binary
  local dir="$1" lake_behavior="$2"
  mkdir -p "$dir" || return 1
  cat >"$dir/cargo" <<'EOF' || return 1
#!/usr/bin/env bash
if [ "${1:-}" = "--version" ]; then
  printf 'cargo 1.0.0-stub\n'
  exit 0
fi
exit 0
EOF
  cat >"$dir/git" <<'EOF' || return 1
#!/usr/bin/env bash
if [ "${1:-}" = "rev-parse" ] && [ "${2:-}" = "--short" ]; then
  printf 'c0ffee1\n'
  exit 0
fi
exit 0
EOF
  if [ "$lake_behavior" = "fail-build" ]; then
    cat >"$dir/lake" <<'EOF' || return 1
#!/usr/bin/env bash
printf 'stub-lake-build-output\n'
exit 1
EOF
  else
    cat >"$dir/lake" <<'EOF' || return 1
#!/usr/bin/env bash
exit 0
EOF
  fi
  chmod +x "$dir/cargo" "$dir/git" "$dir/lake" || return 1
}

run_phase() {
  # $1 = phase tag, $2 = lake behavior
  local tag="$1" lake_behavior="$2"
  local root="$work/$tag" stub="$work/$tag-stub-bin"
  local out="$work/$tag.out" err="$work/$tag.err"
  local rc=0 phase_fail=0 expected=""

  prepare_root "$root" || {
    printf 'FAIL %s: could not prepare temporary project root %s\n' "$tag" "$root" >&2
    exit 2
  }
  prepare_stub_bin "$stub" "$lake_behavior" || {
    printf 'FAIL %s: could not prepare stub tools in %s\n' "$tag" "$stub" >&2
    exit 2
  }

  (cd "$root" && PATH="$stub:$PATH" bash bench/scripts/run-serving-matrix.sh \
    --rounds 2 --nrequests 1 --out "$root/out") >"$out" 2>"$err" || rc=$?

  if [ "$rc" -eq 0 ]; then
    printf 'FAIL %s: driver exited 0, expected nonzero\n' "$tag" >&2
    phase_fail=1
  fi

  if grep -Fq "$marker" "$out"; then
    printf 'FAIL %s: stub build marker appeared on driver stdout\n' "$tag" >&2
    phase_fail=1
  fi
  if has_matrix_line "$out"; then
    printf 'FAIL %s: matrix-meta or matrix line appeared on driver stdout\n' "$tag" >&2
    phase_fail=1
  fi

  if [ "$lake_behavior" = "fail-build" ]; then
    if ! grep -Fxq 'FAIL bench-serving build exited 1' "$err"; then
      printf 'FAIL build-failure: stderr lacks the exact line: FAIL bench-serving build exited 1\n' >&2
      phase_fail=1
    fi
    if ! grep -Fq "$marker" "$err"; then
      printf 'FAIL build-failure: stderr lacks the stub build marker\n' >&2
      phase_fail=1
    fi
    if [ "$phase_fail" -eq 0 ]; then
      printf 'PASS build-failure: failed build exits nonzero, marker only on stderr with the exact FAIL line, stdout clean\n'
    fi
  else
    expected="FAIL bench-serving binary missing at $root/bench/.lake/build/bin/bench-serving after build"
    if ! grep -Fxq "$expected" "$err"; then
      printf 'FAIL missing-binary: stderr lacks the exact line: %s\n' "$expected" >&2
      phase_fail=1
    fi
    if [ "$phase_fail" -eq 0 ]; then
      printf 'PASS missing-binary: missing binary exits nonzero with the exact FAIL line binding the root, stdout clean\n'
    fi
  fi

  if [ "$phase_fail" -ne 0 ]; then
    fail=1
  fi
}

run_phase build-failure fail-build
run_phase missing-binary no-binary

exit "$fail"
