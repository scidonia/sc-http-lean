#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the H1 verification fixture drives old-shape workloads and gated
# callgrind workloads over loopback, the h1-compat executable serves a keep-alive
# route with clean stdin-EOF shutdown and argument refusals, and the callgrind
# summarizer and driver enforce their reported shape, bindings, relations, gate,
# and refusals.
#
# Actor: a developer running the contract from the repository root through the
# dev shell; the contract checks the bytes of bench/scripts/H1-VERIFICATION.md,
# builds the two bench binaries once, starts the fixture drivers and their
# loopback server processes, runs the direct h1-compat health check and a
# gated-client check against a generated minimal loopback ordering peer, and
# writes synthetic raw-callgrind profiles plus a delegating callgrind_control
# wrapper in a temporary directory.
# Boundary: process boundaries and the recorded H1 verification document bytes —
# its headings, required facts, recorded rows, and historical-preservation
# wording — alongside stdout, stderr, and exit status of the fixture drivers,
# bench-h1-compat, the Node clients, and the Python summarizer; temporary output
# files; loopback TCP sockets on 127.0.0.1. Nothing inside the routes, clients'
# parsers, or the runtime is reached.
# Outcome: the H1 verification document exists, carries the required headings
# in order, section-scoped construction, host, command, recorded-row tables
# with row-local ratio unit/construction cells and numeric ratio relation
# checks, ratio unit and construction definitions, limits, and cadence facts,
# preserves the
# historical baseline and old LeanIn reference
# sections, and contains no forbidden process vocabulary, local paths, or escape
# artifacts; the tiny old-shape run exits 0 and prints exactly the 15 bound
# oldshape-meta keys and 18 oldshape rows in arm/workload/connections order with
# positive requests, zero errors, elapsed/req_s relations, and non-empty per-point
# captures; invalid driver inputs exit nonzero with their diagnostics; h1-compat
# announces one PORT, completes 150 sequential keep-alive requests (past the
# default 100-message limit), exits 0 on stdin EOF, and refuses bad arguments;
# the generated ordering peer observes 5 served requests with no PEER_EOF while
# the gated client's stdin is open and the client is alive at DONE, then PEER_EOF
# only after stdin EOF releases the clean exit 0; the summarizer
# accepts a synthetic summary:0 profile with matching totals: and refuses
# malformed or inconsistent profiles with empty stdout; the callgrind driver
# refuses missing host tools with exit 2 before any build or run; and, when host
# tools are present, both arms run 200 gated sequential requests through the
# delegating callgrind_control wrapper and report bound cg-meta keys, nine ordered
# monotonic cg-event boundary lines, wrapper on/off timestamps relative to those
# events, one DONE capture, one PORT capture, and complete related cg summary
# rows. The fixture behavior phases deliberately never assert observed benchmark
# figures; the document-shape phase asserts recorded documentation facts only.
# Run from the repository root.
set -u

fail=0
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-h1-verification-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}

# ---------------------------------------------------------------------------
# Phase 1b: recorded H1 verification document shape.
# ---------------------------------------------------------------------------
doc="bench/scripts/H1-VERIFICATION.md"
if [ ! -f "$doc" ]; then
  printf 'FAIL doc-shape: %s does not exist\n' "$doc" >&2
  fail=$((fail + 1))
else
  doc_clean="$tmp_dir/h1-verification-clean.md"
  cp -- "$doc" "$doc_clean"
  guard_doc_vocab() {
    grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b' "$1"
  }
  guard_doc_local_home_path() {
    grep -qF -- '/home/maren' "$1"
  }
  guard_doc_dag_v023_path() {
    grep -qF -- 'dag-v023' "$1"
  }
  guard_doc_scratch_path() {
    grep -qF -- 'scratch/' "$1"
  }
  guard_doc_escape_artifacts() {
    grep -qF -e '\u2014' -e '\u2192' "$1"
  }
  guard_doc_callgrind_separator_row() {
    printf '%s\n' "$1" | grep -qE '^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){8}\|$'
  }
  check_doc_absence_control() {
    local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
    if ! "$detector" "$dirty"; then
      printf 'FAIL doc-self-control: %s detector did not reject dirty text\n' "$name" >&2
      ok=0
    fi
    if "$detector" "$clean"; then
      printf 'FAIL doc-self-control: %s detector rejected clean text\n' "$name" >&2
      ok=0
    fi
    if [ "$ok" -eq 0 ]; then
      fail=$((fail + 1))
      return 0
    fi
    printf 'PASS doc-self-control: %s detector rejects dirty and accepts clean\n' "$name"
  }

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-vocab.md"
  printf '\nplanner\n' >>"$tmp_dir/h1-doc-dirty-vocab.md"
  check_doc_absence_control forbidden-vocabulary guard_doc_vocab "$tmp_dir/h1-doc-dirty-vocab.md" "$doc_clean"

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-home.md"
  printf '\n/home/maren/example\n' >>"$tmp_dir/h1-doc-dirty-home.md"
  check_doc_absence_control local-machine-path guard_doc_local_home_path "$tmp_dir/h1-doc-dirty-home.md" "$doc_clean"

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-dag.md"
  printf '\ndag-v023\n' >>"$tmp_dir/h1-doc-dirty-dag.md"
  check_doc_absence_control dag-v023-path guard_doc_dag_v023_path "$tmp_dir/h1-doc-dirty-dag.md" "$doc_clean"

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-scratch.md"
  printf '\nscratch/example\n' >>"$tmp_dir/h1-doc-dirty-scratch.md"
  check_doc_absence_control scratch-path guard_doc_scratch_path "$tmp_dir/h1-doc-dirty-scratch.md" "$doc_clean"

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-u2014.md"
  printf '%s\n' '\u2014' >>"$tmp_dir/h1-doc-dirty-u2014.md"
  check_doc_absence_control escape-artifact-u2014 guard_doc_escape_artifacts "$tmp_dir/h1-doc-dirty-u2014.md" "$doc_clean"

  cp -- "$doc_clean" "$tmp_dir/h1-doc-dirty-u2192.md"
  printf '%s\n' '\u2192' >>"$tmp_dir/h1-doc-dirty-u2192.md"
  check_doc_absence_control escape-artifact-u2192 guard_doc_escape_artifacts "$tmp_dir/h1-doc-dirty-u2192.md" "$doc_clean"

  callgrind_sep_ok=1
  if ! guard_doc_callgrind_separator_row '| --- | --- | --- | --- | --- | --- | --- | --- | --- |'; then
    printf 'FAIL doc-self-control: callgrind-separator detector rejected nine-cell delimiter\n' >&2
    callgrind_sep_ok=0
  fi
  if guard_doc_callgrind_separator_row '| --- | --- | --- | --- | --- | --- | --- | --- |'; then
    printf 'FAIL doc-self-control: callgrind-separator detector accepted eight-cell delimiter\n' >&2
    callgrind_sep_ok=0
  fi
  if guard_doc_callgrind_separator_row '| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | unit | unit |'; then
    printf 'FAIL doc-self-control: callgrind-separator detector accepted non-delimiter pipe row\n' >&2
    callgrind_sep_ok=0
  fi
  if [ "$callgrind_sep_ok" -eq 1 ]; then
    printf 'PASS doc-self-control: callgrind-separator detector accepts nine-cell delimiter and rejects malformed rows\n'
  else
    printf 'FAIL doc-self-control: callgrind-separator detector accepts nine-cell delimiter and rejects malformed rows\n' >&2
    fail=$((fail + 1))
  fi

  doc_group_fail=0
  doc_headings=(
    '# H1 verification fixture'
    '## Construction'
    '## Exact repo-root commands'
    '## Output grammar'
    '## Callgrind gate and instrumentation window'
    '## Recorded workstation development-loop baseline'
    '## Recorded workstation development-loop final verification (LeanIn v0.26.0)'
    '## Historical old LeanIn reference'
    '## Attribution'
    '## Limits'
  )
  doc_prev_line=0
  for doc_heading in "${doc_headings[@]}"; do
    doc_count="$(grep -cxF -- "$doc_heading" "$doc" || true)"
    if [ "${doc_count:-0}" -ne 1 ]; then
      printf 'FAIL doc-shape-headings: heading appears %s times, expected exactly 1: %s\n' "${doc_count:-0}" "$doc_heading" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      continue
    fi
    doc_line_no="$(grep -nxF -- "$doc_heading" "$doc" | cut -d: -f1 | head -n 1)"
    if [ "$doc_line_no" -le "$doc_prev_line" ]; then
      printf 'FAIL doc-shape-headings: heading out of order: %s\n' "$doc_heading" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    doc_prev_line="$doc_line_no"
  done
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-headings: H1 verification headings present once in order\n'
  fi

  doc_trim_cell() {
    local s="$1"
    s="${s#"${s%%[![:space:]]*}"}"
    s="${s%"${s##*[![:space:]]}"}"
    printf '%s' "$s"
  }

  doc_intro_text="$(awk '/^## Construction$/ {exit} {print}' "$doc")"
  doc_intro_flat="$(printf '%s\n' "$doc_intro_text" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_baseline_heading='## Recorded workstation development-loop baseline'
  doc_baseline_section="$(awk -v h="$doc_baseline_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_old_leanin_heading='## Historical old LeanIn reference'
  doc_old_leanin_section="$(awk -v h="$doc_old_leanin_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_old_leanin_flat="$(printf '%s\n' "$doc_old_leanin_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_limits_section="$(awk '/^## Limits$/ {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_limits_flat="$(printf '%s\n' "$doc_limits_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_group_fail=0
  require_doc_intro_fact() {
    if ! printf '%s' "$doc_intro_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-historical: missing header %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_baseline_fact() {
    if ! printf '%s\n' "$doc_baseline_section" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-historical: missing baseline %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_old_leanin_fact() {
    if ! printf '%s' "$doc_old_leanin_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-historical: missing old LeanIn reference %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_limits_fact() {
    if ! printf '%s' "$doc_limits_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-historical: missing limits %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_intro_fact final-section-pointer 'Recorded workstation development-loop final verification (LeanIn v0.26.0)'
  require_doc_intro_fact final-rerun-wording 'final re-run'
  require_doc_intro_fact baselines-remain-history 'history'
  require_doc_intro_fact current-leanin-pin 'The current LeanIn pin is `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`.'
  require_doc_intro_fact historical-leanin-final-rerun 'historical LeanIn `v0.26.0` final re-run at commit `8e75510b78165c89c7d1f1207c4e1de42dc093f8`'
  require_doc_intro_fact leanin-pin-preserved '8e75510b78165c89c7d1f1207c4e1de42dc093f8'
  require_doc_baseline_fact baseline-timestamp 'oldshape-meta timestamp=2026-12-18T15:31:21Z'
  require_doc_baseline_fact baseline-h1-shared-row 'cg Ir total=49834517 requests=200 ir_per_req=249172.6'
  require_doc_baseline_fact baseline-h1-compat-row 'cg Ir total=47317231 requests=200 ir_per_req=236586.2'
  require_doc_old_leanin_fact old-leanin-compat-reference 'row above is 236586.2 Ir/req and `h1-shared` is 249172.6 Ir/req on this host.'
  require_doc_old_leanin_fact old-leanin-commit 'obtain LeanIn at commit `554e3b0`'
  require_doc_old_leanin_fact old-leanin-figures 'about 238.6k Ir/req versus 48.4k Ir/req'
  require_doc_limits_fact limits-final-section-pointer 'Recorded workstation development-loop final verification (LeanIn v0.26.0)'
  require_doc_limits_fact limits-performance-doc 'docs/PERFORMANCE.md'
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-historical: historical baseline, old LeanIn reference, header wording, and limits pointers present\n'
  fi

  h1_matched_annotation_file() {
    local path="$1" flat bad=0
    flat="$(awk '/^## Construction$/ {exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
    if [[ $flat != *"Historical \`node-h1\` single-process rows in this document and in \`docs/PERFORMANCE.md\` compare a single-process Node anchor against Lean and other server rows with different request-processing worker/thread counts"* ]]; then
      printf 'FAIL doc-shape-matched: annotation missing node-h1 unmatched-thread comparison wording near the top\n' >&2
      bad=1
    fi
    if [[ $flat != *"those unmatched-thread comparisons are diagnostic-only and are never headline or acceptance evidence."* ]]; then
      printf 'FAIL doc-shape-matched: annotation missing diagnostic-only and never-headline/acceptance wording near the top\n' >&2
      bad=1
    fi
    if [[ $flat != *"The dated **Recorded workstation development-loop matched-worker serving matrix (2026-12-21)** section in \`docs/PERFORMANCE.md\` records the matched-worker profile at 1/2/4/8 workers and supersedes them for equal-thread comparisons."* ]]; then
      printf 'FAIL doc-shape-matched: annotation missing dated PERFORMANCE matched-section pointer and 1/2/4/8 workers wording near the top\n' >&2
      bad=1
    fi
    if [[ $flat != *"Every historical heading, row, command, and annotation in this document remains preserved as recorded."* ]]; then
      printf 'FAIL doc-shape-matched: annotation missing historical preservation wording near the top\n' >&2
      bad=1
    fi
    return "$bad"
  }
  h1_matched_clean="$tmp_dir/h1-matched-annotation-clean.md"
  h1_matched_dirty="$tmp_dir/h1-matched-annotation-dirty.md"
  cat >"$h1_matched_clean" <<'EOF'
# H1 verification fixture

Historical `node-h1` single-process rows in this document and in `docs/PERFORMANCE.md` compare a
single-process Node anchor against Lean and other server rows with different request-processing
worker/thread counts; those unmatched-thread comparisons are diagnostic-only and are never headline
or acceptance evidence. The dated **Recorded workstation development-loop matched-worker serving
matrix (2026-12-21)** section in `docs/PERFORMANCE.md` records the matched-worker profile at 1/2/4/8
workers and supersedes them for equal-thread comparisons. Every historical heading, row, command,
and annotation in this document remains preserved as recorded.

## Construction

Construction fixture.
EOF
  sed 's/those unmatched-thread comparisons are diagnostic-only/H1-MATCHED-MISSING/' \
    "$h1_matched_clean" >"$h1_matched_dirty"
  doc_group_fail=0
  if ! h1_matched_annotation_file "$h1_matched_clean"; then
    printf 'FAIL doc-self-control: matched annotation detector rejected clean fixture\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if h1_matched_annotation_file "$h1_matched_dirty" >/dev/null 2>&1; then
    printf 'FAIL doc-self-control: matched annotation detector accepted dirty fixture\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-self-control: matched annotation detector accepts clean fixture and rejects dirty fixture\n'
  fi
  doc_group_fail=0
  if ! h1_matched_annotation_file "$doc"; then
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-matched: top diagnostic-only annotation points to the dated PERFORMANCE matched-worker section and 1/2/4/8 workers\n'
  fi

  doc_construction_heading='## Construction'
  doc_construction_section="$(awk -v h="$doc_construction_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_construction_flat="$(printf '%s\n' "$doc_construction_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_exact_heading='## Exact repo-root commands'
  doc_exact_section="$(awk -v h="$doc_exact_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_exact_flat="$(printf '%s\n' "$doc_exact_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_grammar_heading='## Output grammar'
  doc_grammar_section="$(awk -v h="$doc_grammar_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_grammar_flat="$(printf '%s\n' "$doc_grammar_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_group_fail=0
  require_doc_construction_fact() {
    if ! printf '%s' "$doc_construction_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-current: missing %s in Construction\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_exact_fact() {
    if ! printf '%s' "$doc_exact_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-current: missing %s in Exact repo-root commands\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_grammar_fact() {
    if ! printf '%s' "$doc_grammar_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-current: missing %s in Output grammar\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_document_fact() {
    if ! grep -qF -- "$2" "$doc"; then
      printf 'FAIL doc-shape-current: missing %s in document\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_construction_fact canonical-arm 'h1-single-pinned-buffered'
  require_doc_construction_fact canonical-route 'serveH1SinglePinnedBuffered'
  require_doc_construction_fact canonical-handler 'BufferedHandler'
  require_doc_construction_fact h1-compat-kept 'h1-compat'
  require_doc_construction_fact h1-compat-not-matrix 'not a matrix route cell'
  require_doc_construction_fact canonical-callgrind '--arm h1-single-pinned-buffered'
  require_doc_construction_fact legacy-alias-policy-deprecated 'deprecated'
  require_doc_construction_fact legacy-alias-policy-legacy 'legacy'
  require_doc_construction_fact legacy-alias-policy-input 'input alias'
  require_doc_exact_fact callgrind-canonical-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered'
  require_doc_exact_fact callgrind-compat-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
  require_doc_grammar_fact emitted-canonical-arm 'oldshape arm=<h1-single-pinned-buffered|h1-compat|node-h1> workload='
  require_doc_document_fact history-heading 'Historical benchmark naming'
  require_doc_document_fact route-matrix-pointer 'packages/http-server-leanin/README.md'
  require_doc_document_fact historical-old-row '| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |'
  require_doc_document_fact historical-old-meta 'oldshape-meta arms=h1-shared,h1-compat,node-h1'
  require_doc_baseline_fact baseline-old-command 'run-h1-old-shape.sh'
  require_doc_baseline_fact baseline-old-callgrind-command 'run-h1-callgrind.sh --arm h1-shared'
  require_doc_document_fact old-to-canonical-mapping 'h1-shared'
  require_doc_document_fact old-to-canonical-target 'h1-single-pinned-buffered'
  require_doc_document_fact old-to-canonical-route 'serveH1SinglePinnedBuffered'
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-current: canonical current arm/route/command prose, historical annotations, and old-row anchors present\n'
  fi

  doc_final_heading='## Recorded workstation development-loop final verification (LeanIn v0.26.0)'
  doc_final_section="$(awk -v h="$doc_final_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
  doc_final_flat="$(printf '%s\n' "$doc_final_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  doc_group_fail=0
  require_doc_final_fact() {
    if ! printf '%s' "$doc_final_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-final: missing %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_final_match() {
    if ! printf '%s' "$doc_final_flat" | grep -qE -- "$2"; then
      printf 'FAIL doc-shape-final: missing %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  require_doc_final_fact measured-code-state '5d6443d6fc0a3c42b9068834e38724ac36b1b2d4'
  require_doc_final_fact before-tree 'b6baef65a4f5a303dd19420b19807642d16de4d3'
  require_doc_final_fact leanin-v023-commit '60324d8bd10a4fc0bfa0fd84263dd098b84b6a16'
  require_doc_final_fact leanin-v026-commit '8e75510b78165c89c7d1f1207c4e1de42dc093f8'
  require_doc_final_fact sctls-v070-commit 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
  require_doc_final_fact leanin-v023 'v0.23.0'
  require_doc_final_fact leanin-v026 'v0.26.0'
  require_doc_final_fact sctls-v070 'v0.7.0'
  require_doc_final_fact host-guanyin 'guanyin'
  require_doc_final_fact host-kernel 'Linux 6.18.68'
  require_doc_final_fact host-nproc 'nproc=32'
  require_doc_final_fact host-cpu 'AMD Ryzen 9 7950X3D 16-Core Processor'
  require_doc_final_fact host-governor 'governor=performance'
  require_doc_final_fact lean-version 'Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
  require_doc_final_fact node-version 'node_version=v24.21.0'
  require_doc_final_fact valgrind-version 'valgrind_version=valgrind-3.27.1'
  require_doc_final_fact server-core 'server_cpu=2'
  require_doc_final_fact client-core 'client_cpu=3'
  require_doc_final_fact pinning 'pinning=taskset -c 2 server; taskset -c 3 client (disjoint)'
  require_doc_final_fact requests 'requests=200'
  require_doc_final_fact request-path 'path=/bench'
  require_doc_final_fact profile-shared 'bench/results/h1-callgrind/callgrind.h1-shared.out'
  require_doc_final_fact profile-compat 'bench/results/h1-callgrind/callgrind.h1-compat.out'
  require_doc_final_fact instrumentation 'callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)'
  require_doc_final_fact caveat 'these are workstation development-loop baselines; values are recorded, never asserted'
  require_doc_final_fact timestamp-before-shared '2026-12-19T07:23:24Z'
  require_doc_final_fact timestamp-before-compat '2026-12-19T07:23:32Z'
  require_doc_final_fact timestamp-after-shared '2026-12-19T07:23:39Z'
  require_doc_final_fact timestamp-after-compat '2026-12-19T07:23:46Z'
  require_doc_final_match load-before-oldshape '4\.45[[:space:]]+3\.59[[:space:]]+2\.84'
  require_doc_final_match load-after-oldshape '3\.71[[:space:]]+3\.54[[:space:]]+2\.93'
  require_doc_final_match load-before-quartet '3\.50[[:space:]]+3\.50[[:space:]]+2\.92'
  require_doc_final_match load-mid-quartet '3\.08[[:space:]]+3\.40[[:space:]]+2\.90'
  require_doc_final_match load-after-quartet '2\.62[[:space:]]+3\.29[[:space:]]+2\.87'
  require_doc_final_fact load-provenance 'outside the driver'
  require_doc_final_fact cmd-build-final "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
  require_doc_final_fact cmd-oldshape 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh'
  require_doc_final_fact cmd-callgrind-shared 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
  require_doc_final_fact cmd-callgrind-compat 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
  require_doc_final_fact cmd-before-tree 'TREE_BEFORE'
  require_doc_final_fact cmd-before-archive 'git archive b6baef65a4f5a303dd19420b19807642d16de4d3'
  require_doc_final_fact cmd-before-mkdir 'mkdir -p "$TREE_BEFORE/bench/.lake/packages"'
  require_doc_final_fact cmd-before-copy 'cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"'
  require_doc_final_fact cmd-before-leanin-checkout 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16'
  require_doc_final_fact cmd-before-sctls-checkout 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
  require_doc_final_fact cmd-before-build "nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
  require_doc_final_fact cmd-before-callgrind-shared 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
  require_doc_final_fact cmd-before-callgrind-compat 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
  require_doc_final_match delta-shared-ir '-7,?072,?443 Ir \(-34\.2%\)'
  require_doc_final_match delta-shared-irreq '-35,?362\.2 Ir/req \(-34\.2%\)'
  require_doc_final_match delta-shared-calls '-40,?679 (allocation calls|alloc calls) \(-26\.4%\)'
  require_doc_final_match delta-shared-alloc-ir '-648,?233 (allocation|alloc) Ir \(-25\.8%, -3,?241\.2 Ir/req\)'
  require_doc_final_match delta-compat-ir '-11,?062,?636 Ir \(-34\.9%\)'
  require_doc_final_match delta-compat-irreq '-55,?313\.2 Ir/req \(-34\.9%\)'
  require_doc_final_match delta-compat-calls '-86,?326 (allocation calls|alloc calls) \(-29\.2%\)'
  require_doc_final_match delta-compat-alloc-ir '-1,?366,?998 (allocation|alloc) Ir \(-29\.7%, -6,?835\.0 Ir/req\)'
  require_doc_final_fact limits-single-loopback 'single loopback'
  require_doc_final_fact limits-200-sequential '200 sequential'
  require_doc_final_fact limits-one-pair 'one before/after pair'
  require_doc_final_fact limits-shared-host 'shared host'
  require_doc_final_fact limits-never-asserted 'never asserted'
  require_doc_final_match limits-remeasure '[Rr]e-measure'
  require_doc_final_fact limits-h1-serving-path 'H1 serving path'
  require_doc_final_fact limits-reference-instance 'reference-instance'
  require_doc_final_match limits-replaces 'replaces these (baselines|workstation)'
  require_doc_final_fact limits-no-causal 'no timing or causal attribution'
  require_doc_final_fact body-200-byte '200-byte'
  require_doc_final_fact loopback 'loopback'

  validate_doc_final_oldshape_meta() {
    local section="$1" group="$2"
    local -a keys=(
      timestamp uname lean_version node_version nproc cpu_model governor server_cpu
      client_cpu pinning duration_ms arms workloads connections caveat
    )
    local -A expected=(
      [timestamp]='2026-12-19T07:20:55Z'
      [uname]='Linux 6.18.68'
      [lean_version]='Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
      [node_version]='v24.21.0'
      [nproc]='32'
      [cpu_model]='AMD Ryzen 9 7950X3D 16-Core Processor'
      [governor]='performance'
      [server_cpu]='2'
      [client_cpu]='3'
      [pinning]='taskset -c 2 server; taskset -c 3 client (disjoint)'
      [duration_ms]='5000'
      [arms]='h1-shared,h1-compat,node-h1'
      [workloads]='d1,p16,churn'
      [connections]='1,8,32'
      [caveat]='these are workstation development-loop baselines; values are recorded, never asserted'
    )
    local -A seen=()
    local line key value rest index=0 ok=0
    while IFS= read -r line; do
      [ -z "$line" ] && continue
      if [[ $line != "oldshape-meta "* || $line != *=* ]]; then
        printf 'FAIL %s: malformed oldshape-meta line: %s\n' "$group" "$line" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
        continue
      fi
      rest="${line#oldshape-meta }"
      key="${rest%%=*}"
      value="${rest#*=}"
      if [ "$index" -ge "${#keys[@]}" ] || [ "$key" != "${keys[$index]}" ]; then
        printf 'FAIL %s: oldshape-meta key %s out of expected order at position %d\n' "$group" "$key" "$((index + 1))" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
      fi
      index=$((index + 1))
      if [ -z "${expected[$key]+x}" ]; then
        printf 'FAIL %s: unexpected oldshape-meta key %s\n' "$group" "$key" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
        continue
      fi
      if [ -n "${seen[$key]+x}" ]; then
        printf 'FAIL %s: duplicate oldshape-meta key %s\n' "$group" "$key" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
        continue
      fi
      seen[$key]=1
      if [ "$value" != "${expected[$key]}" ]; then
        printf 'FAIL %s: oldshape-meta %s=%s, expected %s\n' "$group" "$key" "$value" "${expected[$key]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
      fi
    done <<<"$(printf '%s\n' "$section" | grep '^oldshape-meta ' || true)"
    if [ "$index" -ne "${#keys[@]}" ]; then
      printf 'FAIL %s: oldshape-meta emitted %d lines, expected %d\n' "$group" "$index" "${#keys[@]}" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      ok=1
    fi
    for key in "${keys[@]}"; do
      if [ -z "${seen[$key]+x}" ]; then
        printf 'FAIL %s: missing oldshape-meta key %s\n' "$group" "$key" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
      fi
    done
    [ "$ok" -eq 0 ]
  }

  validate_doc_final_cg_meta() {
    local section="$1" group="$2"
    local -a blocks=()
    local current="" line
    while IFS= read -r line; do
      case "$line" in
      "cg-meta "*)
        current+="$line"$'\n'
        ;;
      *)
        if [ -n "$current" ]; then
          blocks+=("$current")
          current=""
        fi
        ;;
      esac
    done <<<"$(printf '%s\n' "$section")"
    if [ -n "$current" ]; then
      blocks+=("$current")
    fi
    if [ "${#blocks[@]}" -ne 4 ]; then
      printf 'FAIL %s: found %d cg-meta blocks, expected 4\n' "$group" "${#blocks[@]}" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      return 1
    fi
    local -a keys=(
      timestamp arm server_bin requests path server_cpu client_cpu pinning
      valgrind_version lean_version node_version uname nproc cpu_model governor
      profile instrumentation caveat
    )
    local -a timestamps=(
      2026-12-19T07:23:24Z 2026-12-19T07:23:32Z
      2026-12-19T07:23:39Z 2026-12-19T07:23:46Z
    )
    local -a arms=(h1-shared h1-compat h1-shared h1-compat)
    local -a server_bins=(
      bench/.lake/build/bin/bench-serving bench/.lake/build/bin/bench-h1-compat
      bench/.lake/build/bin/bench-serving bench/.lake/build/bin/bench-h1-compat
    )
    local -a profiles=(
      bench/results/h1-callgrind/callgrind.h1-shared.out
      bench/results/h1-callgrind/callgrind.h1-compat.out
      bench/results/h1-callgrind/callgrind.h1-shared.out
      bench/results/h1-callgrind/callgrind.h1-compat.out
    )
    local -A constant=(
      [requests]='200'
      [path]='/bench'
      [server_cpu]='2'
      [client_cpu]='3'
      [pinning]='taskset -c 2 server; taskset -c 3 client (disjoint)'
      [valgrind_version]='valgrind-3.27.1'
      [lean_version]='Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
      [node_version]='v24.21.0'
      [uname]='Linux 6.18.68'
      [nproc]='32'
      [cpu_model]='AMD Ryzen 9 7950X3D 16-Core Processor'
      [governor]='performance'
      [instrumentation]='callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)'
      [caveat]='these are workstation development-loop baselines; values are recorded, never asserted'
    )
    local ok=0 idx pos key value rest expected
    for ((idx = 0; idx < 4; idx++)); do
      local -a blines=()
      while IFS= read -r line; do
        [ -n "$line" ] && blines+=("$line")
      done <<<"${blocks[$idx]}"
      if [ "${#blines[@]}" -ne "${#keys[@]}" ]; then
        printf 'FAIL %s: cg-meta block %d has %d lines, expected %d\n' "$group" "$((idx + 1))" "${#blines[@]}" "${#keys[@]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ok=1
      fi
      for ((pos = 0; pos < ${#blines[@]} && pos < ${#keys[@]}; pos++)); do
        line="${blines[$pos]}"
        if [[ $line != "cg-meta "* || $line != *=* ]]; then
          printf 'FAIL %s: malformed cg-meta line in block %d: %s\n' "$group" "$((idx + 1))" "$line" >&2
          fail=$((fail + 1))
          doc_group_fail=1
          ok=1
          continue
        fi
        rest="${line#cg-meta }"
        key="${rest%%=*}"
        value="${rest#*=}"
        if [ "$key" != "${keys[$pos]}" ]; then
          printf 'FAIL %s: cg-meta block %d key %s out of expected order at position %d\n' "$group" "$((idx + 1))" "$key" "$((pos + 1))" >&2
          fail=$((fail + 1))
          doc_group_fail=1
          ok=1
        fi
        case "$key" in
        timestamp) expected="${timestamps[$idx]}" ;;
        arm) expected="${arms[$idx]}" ;;
        server_bin) expected="${server_bins[$idx]}" ;;
        profile) expected="${profiles[$idx]}" ;;
        *) expected="${constant[$key]:-}" ;;
        esac
        if [ -z "$expected" ]; then
          printf 'FAIL %s: unexpected cg-meta key %s in block %d\n' "$group" "$key" "$((idx + 1))" >&2
          fail=$((fail + 1))
          doc_group_fail=1
          ok=1
        elif [ "$value" != "$expected" ]; then
          printf 'FAIL %s: cg-meta block %d %s=%s, expected %s\n' "$group" "$((idx + 1))" "$key" "$value" "$expected" >&2
          fail=$((fail + 1))
          doc_group_fail=1
          ok=1
        fi
      done
    done
    [ "$ok" -eq 0 ]
  }

  validate_doc_final_oldshape_rows() {
    local section="$1" group="$2"
    local header='| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |'
    local header_count
    header_count="$(printf '%s\n' "$section" | grep -cxF -- "$header" || true)"
    if [ "${header_count:-0}" -ne 1 ]; then
      printf 'FAIL %s: old-shape table header appears %s times, expected exactly 1\n' "$group" "${header_count:-0}" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      return 1
    fi
    local table
    table="$(printf '%s\n' "$section" | awk -v hdr="$header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
    local -a rows=()
    local line
    while IFS= read -r line; do
      [ -n "$line" ] && rows+=("$line")
    done <<<"$table"
    if [ "${#rows[@]}" -lt 2 ]; then
      printf 'FAIL %s: old-shape table body missing after header\n' "$group" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      return 1
    fi
    if ! printf '%s\n' "${rows[0]}" | grep -qE '^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){6}\|$'; then
      printf 'FAIL %s: malformed old-shape table separator row\n' "$group" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    local data_count=$((${#rows[@]} - 1))
    if [ "$data_count" -ne 27 ]; then
      printf 'FAIL %s: old-shape table has %d data rows, expected 27\n' "$group" "$data_count" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    local -a expected_rows=()
    while IFS= read -r line; do
      [ -n "$line" ] && expected_rows+=("$line")
    done <<'OLD_ROWS'
h1-shared|d1|1|216820|5000.0|43364.20
h1-shared|d1|8|491484|5002.9|98240.43
h1-shared|d1|32|538195|5001.9|107598.05
h1-shared|p16|1|417282|5000.4|83450.34
h1-shared|p16|8|613927|5002.3|122727.73
h1-shared|p16|32|653227|5014.3|130273.00
h1-shared|churn|1|53807|5000.1|10761.14
h1-shared|churn|8|87103|5000.4|17419.23
h1-shared|churn|32|94067|5000.9|18810.18
h1-compat|d1|1|146912|5000.2|29380.94
h1-compat|d1|8|287726|5001.1|57532.65
h1-compat|d1|32|329664|5003.5|65886.72
h1-compat|p16|1|221278|5002.1|44236.76
h1-compat|p16|8|338738|5005.9|67667.14
h1-compat|p16|32|366734|5016.2|73109.55
h1-compat|churn|1|483|5009.5|96.42
h1-compat|churn|8|3784|5008.0|755.60
h1-compat|churn|32|12422|5009.6|2479.62
node-h1|d1|1|244917|5000.0|48983.85
node-h1|d1|8|459326|5002.9|91812.28
node-h1|d1|32|465998|5005.2|93103.58
node-h1|p16|1|576925|5000.8|115367.31
node-h1|p16|8|571257|5004.7|114144.55
node-h1|p16|32|573343|5012.0|114393.99
node-h1|churn|1|60830|5000.2|12165.62
node-h1|churn|8|86334|5000.4|17265.39
node-h1|churn|32|91986|5000.8|18394.23
OLD_ROWS
    local i row cleaned joined cell j ratio_cell requests_val elapsed_val req_s_val
    for ((i = 0; i < data_count; i++)); do
      row="${rows[$((i + 1))]}"
      cleaned="${row#|}"
      cleaned="${cleaned%|}"
      local -a cells=()
      IFS='|' read -r -a cells <<<"$cleaned"
      if [ "${#cells[@]}" -ne 7 ]; then
        printf 'FAIL %s: old-shape row %d has %d cells, expected 7\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        continue
      fi
      joined=""
      for j in 0 1 2 3 4 5; do
        cell="$(doc_trim_cell "${cells[$j]}")"
        if [ "$j" -eq 0 ]; then
          joined="$cell"
        else
          joined="$joined|$cell"
        fi
      done
      if [ "$i" -ge "${#expected_rows[@]}" ]; then
        printf 'FAIL %s: extra old-shape row %d: %s\n' "$group" "$((i + 1))" "$joined" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      elif [ "$joined" != "${expected_rows[$i]}" ]; then
        printf 'FAIL %s: old-shape row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_rows[$i]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      ratio_cell="$(doc_trim_cell "${cells[6]}")"
      if [ "$ratio_cell" != 'req/s = requests * 1000 / elapsed_ms' ]; then
        printf 'FAIL %s: old-shape row %d ratio unit/construction cell is %s, expected req/s = requests * 1000 / elapsed_ms\n' "$group" "$((i + 1))" "$ratio_cell" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      requests_val="$(doc_trim_cell "${cells[3]}")"
      elapsed_val="$(doc_trim_cell "${cells[4]}")"
      req_s_val="$(doc_trim_cell "${cells[5]}")"
      if [[ $requests_val =~ ^[0-9]+$ && $elapsed_val =~ ^[0-9]+(\.[0-9]+)?$ && $req_s_val =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
        if ! awk -v req_s="$req_s_val" -v requests="$requests_val" -v elapsed_ms="$elapsed_val" 'BEGIN { if (requests == 0 || elapsed_ms <= 0.05) exit 1; lo = requests * 1000 / (elapsed_ms + 0.05) - 0.0051; hi = requests * 1000 / (elapsed_ms - 0.05) + 0.0051; exit (req_s >= lo && req_s <= hi ? 0 : 1) }'; then
          printf 'FAIL %s: old-shape row %d req_s %s outside rounding-aware interval [requests * 1000 / (elapsed_ms + 0.05) - 0.0051, requests * 1000 / (elapsed_ms - 0.05) + 0.0051] (requests=%s elapsed_ms=%s)\n' "$group" "$((i + 1))" "$req_s_val" "$requests_val" "$elapsed_val" >&2
          fail=$((fail + 1))
          doc_group_fail=1
        fi
      else
        printf 'FAIL %s: old-shape row %d ratio fields not numeric (requests=%s elapsed_ms=%s req_s=%s)\n' "$group" "$((i + 1))" "$requests_val" "$elapsed_val" "$req_s_val" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
    done
    return 0
  }

  validate_doc_final_callgrind_summary() {
    local section="$1" group="$2"
    local header='| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'
    local header_count
    header_count="$(printf '%s\n' "$section" | grep -cxF -- "$header" || true)"
    if [ "${header_count:-0}" -ne 1 ]; then
      printf 'FAIL %s: callgrind summary table header appears %s times, expected exactly 1\n' "$group" "${header_count:-0}" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      return 1
    fi
    local table
    table="$(printf '%s\n' "$section" | awk -v hdr="$header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
    local -a rows=()
    local line
    while IFS= read -r line; do
      [ -n "$line" ] && rows+=("$line")
    done <<<"$table"
    if [ "${#rows[@]}" -lt 2 ]; then
      printf 'FAIL %s: callgrind summary table body missing after header\n' "$group" >&2
      fail=$((fail + 1))
      doc_group_fail=1
      return 1
    fi
    if ! guard_doc_callgrind_separator_row "${rows[0]}"; then
      printf 'FAIL %s: malformed callgrind summary table separator row: %s\n' "$group" "${rows[0]}" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    local data_count=$((${#rows[@]} - 1))
    if [ "$data_count" -ne 4 ]; then
      printf 'FAIL %s: callgrind summary table has %d data rows, expected 4\n' "$group" "$data_count" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    local -a expected_rows=(
      'h1-shared|before|20697607|103488.0|153824|2510036|12550.2'
      'h1-shared|after|13625164|68125.8|113145|1861803|9309.0'
      'h1-compat|before|31682898|158414.5|296088|4603695|23018.5'
      'h1-compat|after|20620262|103101.3|209762|3236697|16183.5'
    )
    local i row cleaned arm side side_kind version joined num j ir_total ir_req alloc_ir alloc_req ir_ratio_cell alloc_ratio_cell
    for ((i = 0; i < data_count; i++)); do
      row="${rows[$((i + 1))]}"
      cleaned="${row#|}"
      cleaned="${cleaned%|}"
      local -a cells=()
      IFS='|' read -r -a cells <<<"$cleaned"
      if [ "${#cells[@]}" -ne 9 ]; then
        printf 'FAIL %s: callgrind summary row %d has %d cells, expected 9\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        continue
      fi
      arm="$(doc_trim_cell "${cells[0]}")"
      arm="$(printf '%s' "$arm" | tr -d '`')"
      side="$(doc_trim_cell "${cells[1]}")"
      side="$(printf '%s' "$side" | tr -d '`')"
      if [ "$i" -ge "${#expected_rows[@]}" ]; then
        printf 'FAIL %s: extra callgrind summary row %d: %s %s\n' "$group" "$((i + 1))" "$arm" "$side" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        continue
      fi
      IFS='|' read -r expected_arm side_kind _ <<<"${expected_rows[$i]}"
      if [ "$arm" != "$expected_arm" ]; then
        printf 'FAIL %s: callgrind summary row %d arm %s, expected %s\n' "$group" "$((i + 1))" "$arm" "$expected_arm" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      if [ "$side_kind" = "before" ]; then
        version='v0.23.0'
      else
        version='v0.26.0'
      fi
      case "$side" in
      *"$side_kind"*"$version"*) ;;
      *)
        printf 'FAIL %s: callgrind summary row %d side %s, expected %s %s\n' "$group" "$((i + 1))" "$side" "$side_kind" "$version" >&2
        fail=$((fail + 1))
        doc_group_fail=1
        ;;
      esac
      joined="$arm|$side_kind"
      for j in 2 3 4 5 6; do
        num="$(doc_trim_cell "${cells[$j]}")"
        num="${num//,/}"
        joined="$joined|$num"
      done
      if [ "$joined" != "${expected_rows[$i]}" ]; then
        printf 'FAIL %s: callgrind summary row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_rows[$i]}" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      ir_ratio_cell="$(doc_trim_cell "${cells[7]}")"
      if [ "$ir_ratio_cell" != 'Ir/request = Ir total / 200' ]; then
        printf 'FAIL %s: callgrind summary row %d Ir/req unit/construction cell is %s, expected Ir/request = Ir total / 200\n' "$group" "$((i + 1))" "$ir_ratio_cell" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      alloc_ratio_cell="$(doc_trim_cell "${cells[8]}")"
      if [ "$alloc_ratio_cell" != 'alloc Ir/request = alloc Ir / 200' ]; then
        printf 'FAIL %s: callgrind summary row %d alloc Ir/req unit/construction cell is %s, expected alloc Ir/request = alloc Ir / 200\n' "$group" "$((i + 1))" "$alloc_ratio_cell" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
      ir_total="$(doc_trim_cell "${cells[2]}")"
      ir_total="${ir_total//,/}"
      ir_req="$(doc_trim_cell "${cells[3]}")"
      ir_req="${ir_req//,/}"
      alloc_ir="$(doc_trim_cell "${cells[5]}")"
      alloc_ir="${alloc_ir//,/}"
      alloc_req="$(doc_trim_cell "${cells[6]}")"
      alloc_req="${alloc_req//,/}"
      if [[ $ir_total =~ ^[0-9]+$ && $ir_req =~ ^[0-9]+(\.[0-9]+)?$ && $alloc_ir =~ ^[0-9]+$ && $alloc_req =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
        if ! awk -v ir_req="$ir_req" -v ir_total="$ir_total" 'BEGIN { diff = ir_req - ir_total / 200; if (diff < 0) diff = -diff; exit (ir_total > 0 && diff <= 0.051 ? 0 : 1) }'; then
          printf 'FAIL %s: callgrind summary row %d Ir/req %s violates abs(Ir/req - Ir total / 200) <= 0.051 (Ir total=%s)\n' "$group" "$((i + 1))" "$ir_req" "$ir_total" >&2
          fail=$((fail + 1))
          doc_group_fail=1
        fi
        if ! awk -v alloc_req="$alloc_req" -v alloc_ir="$alloc_ir" 'BEGIN { diff = alloc_req - alloc_ir / 200; if (diff < 0) diff = -diff; exit (alloc_ir > 0 && diff <= 0.051 ? 0 : 1) }'; then
          printf 'FAIL %s: callgrind summary row %d alloc Ir/req %s violates abs(alloc Ir/req - alloc Ir / 200) <= 0.051 (alloc Ir=%s)\n' "$group" "$((i + 1))" "$alloc_req" "$alloc_ir" >&2
          fail=$((fail + 1))
          doc_group_fail=1
        fi
      else
        printf 'FAIL %s: callgrind summary row %d ratio fields not numeric (Ir total=%s Ir/req=%s alloc Ir=%s alloc Ir/req=%s)\n' "$group" "$((i + 1))" "$ir_total" "$ir_req" "$alloc_ir" "$alloc_req" >&2
        fail=$((fail + 1))
        doc_group_fail=1
      fi
    done
    return 0
  }

  validate_doc_final_oldshape_meta "$doc_final_section" "doc-shape-final" || true
  validate_doc_final_cg_meta "$doc_final_section" "doc-shape-final" || true
  validate_doc_final_oldshape_rows "$doc_final_section" "doc-shape-final" || true
  validate_doc_final_callgrind_summary "$doc_final_section" "doc-shape-final" || true
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-final: final verification section commands, host facts, metadata, rows, summary, and limits present\n'
  fi

  doc_group_fail=0
  require_doc_final_ratio() {
    if ! printf '%s' "$doc_final_flat" | grep -qF -- "$2"; then
      printf 'FAIL doc-shape-final-ratios: missing %s\n' "$1" >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  }
  doc_final_ratio_s1='`req_s` is requests per second, computed as completed requests multiplied by 1000 divided by elapsed milliseconds: `requests * 1000 / elapsed_ms`, as `bench/scripts/h1-old-shape-client.mjs` computes from its measured `completed` count and `elapsedMs`. The table prints `elapsed_ms` to one decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.'
  doc_final_ratio_s2='`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is allocation instructions per request: allocation `Ir` divided by `requests`. Each recorded callgrind run used `requests=200`, and `bench/scripts/h1-callgrind-summarize.py` reports both ratios to one decimal place, so every row'"'"'s `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its `alloc Ir / 200`.'
  require_doc_final_ratio doc-oldshape-req-s-definition "$doc_final_ratio_s1"
  require_doc_final_ratio doc-callgrind-ratios-definition "$doc_final_ratio_s2"
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-shape-final-ratios: old-shape req_s and callgrind Ir/req/alloc Ir/req definitions present\n'
  fi

  doc_group_fail=0
  if guard_doc_vocab "$doc"; then
    printf 'FAIL doc-guards: forbidden process or plan vocabulary\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if guard_doc_local_home_path "$doc"; then
    printf 'FAIL doc-guards: machine-local /home/maren path\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if guard_doc_dag_v023_path "$doc"; then
    printf 'FAIL doc-guards: workflow dag-v023 path\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if guard_doc_scratch_path "$doc"; then
    printf 'FAIL doc-guards: scratch path\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if guard_doc_escape_artifacts "$doc"; then
    printf 'FAIL doc-guards: escape artifact in document\n' >&2
    fail=$((fail + 1))
    doc_group_fail=1
  fi
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-guards: no forbidden vocabulary, local paths, or escape artifacts\n'
  fi

  # H1P owner-lane adoption section in docs/PERFORMANCE.md, with clean/dirty
  # self-controls for the required-fact detector.
  perf_doc='docs/PERFORMANCE.md'
  h1p_heading='## Recorded H1P owner-lane adoption (LeanIn v0.30.0)'
  h1p_perf_section() {
    awk -v h="$h1p_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
  }
  h1p_perf_check() {
    local path="$1" flat bad=0 needle
    if [ "$(grep -cxF -- "$h1p_heading" "$path" || true)" -ne 1 ]; then
      printf 'FAIL doc-h1p: recorded H1P owner-lane adoption heading missing or duplicated\n' >&2
      bad=1
    fi
    flat="$(h1p_perf_section "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
    if [ -z "$flat" ]; then
      printf 'FAIL doc-h1p: recorded H1P owner-lane adoption section missing or empty\n' >&2
      return 1
    fi
    while IFS= read -r needle; do
      [ -z "$needle" ] && continue
      if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
        printf 'FAIL doc-h1p: missing required H1P fact: %s\n' "$needle" >&2
        bad=1
      fi
    done <<'H1P_PERF_FACTS'
Approved acceptance criterion (revision 11): the owner-lane eager/ready fast path is lock-free
Sequential empty-buffer keep-alive fallback remains documented residual `#319`
Final state `412 PASS / 0 FAIL`; base `408 PASS / 4 FAIL`
Adverse rows disclosed: pipelined group streaming Ir `+6.3%` and alloc `+11.5%`; pipelined single streaming Ir `+6.4%` and alloc `+11.6%`; dispatch inline pipelined throughput `-22.9%`
dispatch mailbox selection is deferred baseline (`#298`/`#302`/`#316`), not claimed lock-free or faster
h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1
Pipelined external Node client (`N=10000` one-write batches, 3 rounds
H1P_PERF_FACTS
    return "$bad"
  }
  doc_group_fail=0
  if [ ! -f "$perf_doc" ]; then
    printf 'FAIL doc-h1p: missing %s\n' "$perf_doc" >&2
    fail=$((fail + 1))
    doc_group_fail=1
  else
    h1p_perf_clean="$tmp_dir/h1p-perf-clean.md"
    h1p_perf_dirty="$tmp_dir/h1p-perf-dirty.md"
    {
      printf '%s\n' "$h1p_heading"
      h1p_perf_section "$perf_doc"
    } >"$h1p_perf_clean"
    sed 's/Final state `412 PASS \/ 0 FAIL`/Final state MALFORMED/' "$h1p_perf_clean" >"$h1p_perf_dirty"
    if ! h1p_perf_check "$h1p_perf_clean"; then
      printf 'FAIL doc-self-control: H1P section detector rejected clean fixture\n' >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    if h1p_perf_check "$h1p_perf_dirty" >/dev/null 2>&1; then
      printf 'FAIL doc-self-control: H1P section detector accepted dirty fixture\n' >&2
      fail=$((fail + 1))
      doc_group_fail=1
    fi
    if [ "$doc_group_fail" -eq 0 ]; then
      printf 'PASS doc-self-control: H1P section detector accepts clean fixture and rejects dirty fixture\n'
    fi
    if ! h1p_perf_check "$perf_doc"; then
      fail=$((fail + 1))
      doc_group_fail=1
    fi
  fi
  if [ "$doc_group_fail" -eq 0 ]; then
    printf 'PASS doc-h1p: PERFORMANCE H1P owner-lane adoption section carries criterion, residual, adverse, contract, mailbox-deferred, and paired-parameter facts\n'
  fi
fi

server_pid=""
server_fifo=""
server_fd_open=0
client_pid=""
client_fifo=""
client_fd_open=0
ordering_pid=""

cleanup_children() {
  if [ "$client_fd_open" -eq 1 ]; then
    { exec 9>&-; } 2>/dev/null || true
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    { exec 8>&-; } 2>/dev/null || true
    server_fd_open=0
  fi
  if [ -n "$client_pid" ]; then
    if kill -0 "$client_pid" 2>/dev/null; then
      kill "$client_pid" 2>/dev/null || true
    fi
    wait "$client_pid" 2>/dev/null || true
    client_pid=""
  fi
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  if [ -n "$ordering_pid" ]; then
    if kill -0 "$ordering_pid" 2>/dev/null; then
      kill "$ordering_pid" 2>/dev/null || true
    fi
    wait "$ordering_pid" 2>/dev/null || true
    ordering_pid=""
  fi
  if [ -n "$client_fifo" ]; then
    rm -f "$client_fifo"
    client_fifo=""
  fi
  if [ -n "$server_fifo" ]; then
    rm -f "$server_fifo"
    server_fifo=""
  fi
}

cleanup() {
  cleanup_children
  rm -rf "$tmp_dir"
}

trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

pass_if_phase_clean() {
  local before="$1" label="$2"
  if [ "$fail" -eq "$before" ]; then
    printf 'PASS %s\n' "$label"
  fi
}

run_captured() {
  # $1 = capture log, $2 = timeout seconds, remaining args = command.
  local log="$1" seconds="$2"
  shift 2
  run_rc=0
  timeout --kill-after=10s "${seconds}s" "$@" >"$log" 2>&1 || run_rc=$?
}

wait_for_port() {
  # $1 = capture file, $2 = pid (empty allowed), $3 = timeout seconds.
  local capture="$1" pid="$2" seconds="$3"
  local i=0 max=$((seconds * 10)) port count
  while [ "$i" -lt "$max" ]; do
    port="$(sed -n 's/^PORT \([0-9][0-9]*\)$/\1/p' "$capture" | head -n 1)"
    if [ -n "$port" ]; then
      count="$(grep -c '^PORT ' "$capture" 2>/dev/null || true)"
      if [ "$count" -ne 1 ]; then
        printf 'server announced %s PORT lines, expected exactly one\n' "$count" >&2
        return 1
      fi
      if ! port_line "PORT $port" >/dev/null; then
        return 1
      fi
      printf '%s\n' "$port"
      return 0
    fi
    if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

wait_for_line() {
  # $1 = file, $2 = regex, $3 = pid (empty allowed), $4 = timeout seconds.
  local file="$1" re="$2" pid="$3" seconds="$4"
  local i=0 max=$((seconds * 10))
  while [ "$i" -lt "$max" ]; do
    if grep -q -- "$re" "$file" 2>/dev/null; then
      return 0
    fi
    if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
      if grep -q -- "$re" "$file" 2>/dev/null; then
        return 0
      fi
      return 1
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

wait_exit_seconds() {
  # $1 = pid, $2 = timeout seconds.
  local pid="$1" seconds="$2"
  local i=0 max=$((seconds * 10))
  while [ "$i" -lt "$max" ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$pid" 2>/dev/null; then
    return 1
  fi
  return 0
}

# ---------------------------------------------------------------------------
# Parser helpers. Positive and negative controls run below before any
# executable is inspected.
# ---------------------------------------------------------------------------

meta_key() {
  # $1 = prefix, $2 = line; echoes the key when the line is prefix key=value.
  local prefix="$1" line="$2"
  local re="^${prefix} ([a-z][a-z0-9_]*)=(.+)$"
  if [[ $line =~ $re ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  else
    return 1
  fi
}

oldshape_fields() {
  # $1 = candidate oldshape table row; echoes 7 fields.
  local line="$1"
  local re='^oldshape arm=(h1-single-pinned-buffered|h1-compat|node-h1) workload=(d1|p16|churn) connections=([1-9][0-9]*) requests=([1-9][0-9]*) elapsed_ms=([0-9]+\.[0-9]) req_s=([0-9]+\.[0-9]{2}) errors=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s %s %s %s %s\n' \
      "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}" \
      "${BASH_REMATCH[4]}" "${BASH_REMATCH[5]}" "${BASH_REMATCH[6]}" \
      "${BASH_REMATCH[7]}"
  else
    return 1
  fi
}

client_row_fields() {
  # $1 = candidate client row; echoes 6 fields.
  local line="$1"
  local re='^client workload=(d1|p16|churn) connections=([1-9][0-9]*) requests=([1-9][0-9]*) elapsed_ms=([0-9]+\.[0-9]) req_s=([0-9]+\.[0-9]{2}) errors=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s %s %s %s\n' \
      "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}" \
      "${BASH_REMATCH[4]}" "${BASH_REMATCH[5]}" "${BASH_REMATCH[6]}"
  else
    return 1
  fi
}

done_fields() {
  # $1 = candidate DONE row; echoes 3 fields.
  local line="$1"
  local re='^DONE requests=([1-9][0-9]*) completed=([0-9]+) errors=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

port_line() {
  # $1 = candidate PORT line; echoes the port number.
  local line="$1"
  local re='^PORT ([1-9][0-9]{0,4})$'
  if [[ $line =~ $re ]]; then
    local port=$((10#${BASH_REMATCH[1]}))
    if [ "$port" -ge 1 ] && [ "$port" -le 65535 ]; then
      printf '%s\n' "$port"
      return 0
    fi
  fi
  return 1
}

cg_ir_fields() {
  local line="$1"
  local re='^cg Ir total=([0-9]+) requests=([1-9][0-9]*) ir_per_req=([0-9]+\.[0-9])$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

cg_category_fields() {
  local line="$1"
  local re='^cg category (http|runtime|alloc|system|other) ir=([0-9]+) share_pct=([0-9]+\.[0-9])$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

cg_alloc_fields() {
  local line="$1"
  local re='^cg alloc calls=([0-9]+) ir=([0-9]+) ir_per_req=([0-9]+\.[0-9])$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

cg_alloc_symbol_fields() {
  local line="$1"
  local re='^cg alloc-symbol symbol=([^[:space:]]+) calls=([0-9]+) ir=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

cg_call_fields() {
  local line="$1"
  local re='^cg call total_calls=([0-9]+) edges=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
  else
    return 1
  fi
}

cg_call_symbol_fields() {
  local line="$1"
  local re='^cg call-symbol symbol=([^[:space:]]+) calls=([0-9]+) ir=([0-9]+)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

cg_event_fields() {
  local line="$1"
  local re='^cg-event seq=([1-9][0-9]*) name=(ready|instrument_on|go|done_validated|instrument_off|client_stdin_closed|client_exit|server_stdin_closed|server_exit) ts_ns=([1-9][0-9]*)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

wrapper_log_fields() {
  local line="$1"
  local re='^ts_ns=([1-9][0-9]*) -i (on|off) ([1-9][0-9]*)$'
  if [[ $line =~ $re ]]; then
    printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
  else
    return 1
  fi
}

valid_rate_2dp() {
  # $1 = requests, $2 = elapsed_ms, $3 = req_s. The client prints elapsed_ms
  # rounded to one decimal and req_s rounded to two decimals from the unrounded
  # elapsed time, so bind req_s to the interval implied by both printed precisions.
  LC_ALL=C awk -v req="$1" -v el="$2" -v rate="$3" 'BEGIN {
    if (req <= 0 || el <= 0 || rate <= 0) exit 1
    low = req * 1000.0 / (el + 0.05)
    upper_el = el - 0.05
    high = upper_el > 0 ? req * 1000.0 / upper_el : 1e300
    if (rate < low - 0.0051 || rate > high + 0.0051) exit 1
    exit 0
  }'
}

valid_rate_1dp() {
  # $1 = numerator, $2 = denominator, $3 = printed rate; within one-decimal rounding.
  LC_ALL=C awk -v num="$1" -v den="$2" -v rate="$3" 'BEGIN {
    if (den <= 0 || num < 0 || rate < 0) exit 1
    expected = num / den
    diff = rate - expected
    if (diff < 0) diff = -diff
    exit !(diff <= 0.0500001)
  }'
}

valid_share_pct() {
  # $1 = category Ir, $2 = total Ir, $3 = printed share_pct; within one-decimal rounding.
  LC_ALL=C awk -v ir="$1" -v total="$2" -v pct="$3" 'BEGIN {
    if (total <= 0 || ir < 0 || pct < 0) exit 1
    expected = ir * 100.0 / total
    diff = pct - expected
    if (diff < 0) diff = -diff
    exit !(diff <= 0.0500001)
  }'
}

valid_oldshape_row() {
  local fields arm workload conn requests elapsed reqs errors
  fields="$(oldshape_fields "$1")" || return 1
  read -r arm workload conn requests elapsed reqs errors <<<"$fields"
  [ "$errors" -eq 0 ] || return 1
  valid_rate_2dp "$requests" "$elapsed" "$reqs"
}

valid_client_row() {
  local fields workload conn requests elapsed reqs errors
  fields="$(client_row_fields "$1")" || return 1
  read -r workload conn requests elapsed reqs errors <<<"$fields"
  [ "$errors" -eq 0 ] || return 1
  valid_rate_2dp "$requests" "$elapsed" "$reqs"
}

valid_done_row() {
  local fields requests completed errors
  fields="$(done_fields "$1")" || return 1
  read -r requests completed errors <<<"$fields"
  [ "$errors" -eq 0 ] && [ "$completed" -eq "$requests" ]
}

valid_cg_ir_line() {
  local fields total requests rate
  fields="$(cg_ir_fields "$1")" || return 1
  read -r total requests rate <<<"$fields"
  valid_rate_1dp "$total" "$requests" "$rate"
}

category_sum_ok() {
  local total="$1"
  shift
  LC_ALL=C awk -v total="$total" 'BEGIN {
    sum = 0
    for (i = 1; i < ARGC; i++) sum += ARGV[i]
    exit !(sum == total)
  }' "$@"
}

shares_sum_ok() {
  LC_ALL=C awk 'BEGIN {
    sum = 0
    for (i = 1; i < ARGC; i++) sum += ARGV[i]
    diff = sum - 100.0
    if (diff < 0) diff = -diff
    exit !(diff <= 0.5)
  }' "$@"
}

peer_log_state() {
  # $1 = peer log path; echoes "<reqs> <eofs> <valid>" where valid=1 means the
  # log consists only of PEER_REQ 1..n in order and optional PEER_EOF records.
  local log="$1" line reqs=0 eofs=0 valid=1
  if [ -f "$log" ]; then
    while IFS= read -r line; do
      case "$line" in
      "")
        continue
        ;;
      "PEER_REQ "*)
        reqs=$((reqs + 1))
        if [ "$line" != "PEER_REQ $reqs" ] || [ "$eofs" -ne 0 ]; then
          valid=0
        fi
        ;;
      "PEER_EOF")
        eofs=$((eofs + 1))
        ;;
      *)
        valid=0
        ;;
      esac
    done <"$log"
  fi
  printf '%s %s %s\n' "$reqs" "$eofs" "$valid"
}

check_ordering_peer_open() {
  local state reqs eofs valid
  state="$(peer_log_state "$1")"
  read -r reqs eofs valid <<<"$state"
  if [ "$valid" -ne 1 ]; then
    printf 'FAIL compat-gated-ordering: malformed ordering peer log before stdin close\n' >&2
    return 1
  fi
  if [ "$reqs" -ne 5 ]; then
    printf 'FAIL compat-gated-ordering: ordering peer logged %s PEER_REQ rows before stdin close, expected exactly 5\n' "$reqs" >&2
    return 1
  fi
  if [ "$eofs" -ne 0 ]; then
    printf 'FAIL compat-gated-ordering: ordering peer logged PEER_EOF before client stdin was closed\n' >&2
    return 1
  fi
  return 0
}

symbol_order_violation() {
  # $1 = file of "calls ir symbol" lines; echoes violation text or nothing.
  local file="$1"
  LC_ALL=C awk '
    NF != 3 { print "row does not have three fields"; bad = 1; next }
    {
      calls = $1; ir = $2; sym = $3
      if (calls !~ /^[0-9]+$/ || ir !~ /^[0-9]+$/) {
        print "non-numeric calls or ir"
        bad = 1
        next
      }
      if (seen) {
        if (prev_calls < calls + 0) {
          print "calls not descending"
          bad = 1
        } else if (prev_calls == calls + 0 && prev_ir < ir + 0) {
          print "ir not descending"
          bad = 1
        } else if (prev_calls == calls + 0 && prev_ir == ir + 0 && prev_sym > sym) {
          print "symbol not ascending"
          bad = 1
        }
      }
      prev_calls = calls + 0
      prev_ir = ir + 0
      prev_sym = sym
      seen = 1
    }
  ' "$file"
}

# ---------------------------------------------------------------------------
# Phase 1: parser positive/negative controls before executable inspection.
# ---------------------------------------------------------------------------

parser_before=$fail

if [ "$(meta_key oldshape-meta "oldshape-meta timestamp=2026-12-18T00:00:00Z")" != "timestamp" ]; then
  printf 'FAIL parser: meta_key positive control failed on oldshape-meta\n' >&2
  fail=$((fail + 1))
fi
if [ "$(meta_key cg-meta "cg-meta instrumentation=callgrind_control -i on --instr-atstart=no")" != "instrumentation" ]; then
  printf 'FAIL parser: meta_key positive control failed on value containing equals\n' >&2
  fail=$((fail + 1))
fi
if meta_key oldshape-meta "oldshape-meta timestamp=" >/dev/null 2>&1; then
  printf 'FAIL parser: meta_key negative control accepted an empty value\n' >&2
  fail=$((fail + 1))
fi
if meta_key oldshape-meta "oldshape-meta timestamp" >/dev/null 2>&1; then
  printf 'FAIL parser: meta_key negative control accepted a line without equals\n' >&2
  fail=$((fail + 1))
fi
if meta_key oldshape-meta "oldshape-meta Server-Cpu=2" >/dev/null 2>&1; then
  printf 'FAIL parser: meta_key negative control accepted an invalid key\n' >&2
  fail=$((fail + 1))
fi
if meta_key oldshape-meta "cg-meta arm=h1-shared" >/dev/null 2>&1; then
  printf 'FAIL parser: meta_key negative control accepted the wrong prefix\n' >&2
  fail=$((fail + 1))
fi

if [ "$(oldshape_fields "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0")" != "h1-single-pinned-buffered d1 2 100 250.0 400.00 0" ]; then
  printf 'FAIL parser: oldshape_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if oldshape_fields "oldshape workload=d1 arm=h1-single-pinned-buffered connections=2 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0" >/dev/null 2>&1; then
  printf 'FAIL parser: oldshape_fields negative control accepted swapped fields\n' >&2
  fail=$((fail + 1))
fi
if oldshape_fields "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=0 elapsed_ms=250.0 req_s=400.00 errors=0" >/dev/null 2>&1; then
  printf 'FAIL parser: oldshape_fields negative control accepted zero requests\n' >&2
  fail=$((fail + 1))
fi
if oldshape_fields "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0 extra" >/dev/null 2>&1; then
  printf 'FAIL parser: oldshape_fields negative control accepted an extra field\n' >&2
  fail=$((fail + 1))
fi
if ! valid_oldshape_row "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0"; then
  printf 'FAIL parser: valid_oldshape_row positive control rejected a valid row\n' >&2
  fail=$((fail + 1))
fi
if valid_oldshape_row "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=250.0 req_s=400.50 errors=0"; then
  printf 'FAIL parser: valid_oldshape_row negative control accepted a broken req_s relation\n' >&2
  fail=$((fail + 1))
fi
if valid_oldshape_row "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=250.0 req_s=400.00 errors=1"; then
  printf 'FAIL parser: valid_oldshape_row negative control accepted errors=1\n' >&2
  fail=$((fail + 1))
fi
if valid_oldshape_row "oldshape arm=h1-single-pinned-buffered workload=d1 connections=2 requests=100 elapsed_ms=0.0 req_s=400.00 errors=0"; then
  printf 'FAIL parser: valid_oldshape_row negative control accepted zero elapsed_ms\n' >&2
  fail=$((fail + 1))
fi

if [ "$(client_row_fields "client workload=p16 connections=8 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0")" != "p16 8 100 250.0 400.00 0" ]; then
  printf 'FAIL parser: client_row_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if ! valid_client_row "client workload=p16 connections=8 requests=100 elapsed_ms=250.0 req_s=400.00 errors=0"; then
  printf 'FAIL parser: valid_client_row positive control rejected a valid row\n' >&2
  fail=$((fail + 1))
fi
if valid_client_row "client workload=p16 connections=8 requests=100 elapsed_ms=250.0 req_s=400.00 errors=1"; then
  printf 'FAIL parser: valid_client_row negative control accepted errors=1\n' >&2
  fail=$((fail + 1))
fi
if client_row_fields "client workload=p16 connections=8 requests=100 elapsed_ms=250.0 req_s=400.0 errors=0" >/dev/null 2>&1; then
  printf 'FAIL parser: client_row_fields negative control accepted a one-decimal req_s\n' >&2
  fail=$((fail + 1))
fi
if valid_client_row "client workload=p16 connections=8 requests=100 elapsed_ms=250.0 req_s=401.00 errors=0"; then
  printf 'FAIL parser: valid_client_row negative control accepted a broken req_s relation\n' >&2
  fail=$((fail + 1))
fi

if [ "$(done_fields "DONE requests=150 completed=150 errors=0")" != "150 150 0" ]; then
  printf 'FAIL parser: done_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if ! valid_done_row "DONE requests=150 completed=150 errors=0"; then
  printf 'FAIL parser: valid_done_row positive control rejected a valid row\n' >&2
  fail=$((fail + 1))
fi
if valid_done_row "DONE requests=150 completed=149 errors=0"; then
  printf 'FAIL parser: valid_done_row negative control accepted a completed mismatch\n' >&2
  fail=$((fail + 1))
fi
if valid_done_row "DONE requests=150 completed=150 errors=1"; then
  printf 'FAIL parser: valid_done_row negative control accepted errors=1\n' >&2
  fail=$((fail + 1))
fi
if done_fields "DONE requests=150 completed=150" >/dev/null 2>&1; then
  printf 'FAIL parser: done_fields negative control accepted a missing errors field\n' >&2
  fail=$((fail + 1))
fi

if [ "$(port_line "PORT 41234")" != "41234" ]; then
  printf 'FAIL parser: port_line positive control failed\n' >&2
  fail=$((fail + 1))
fi
if port_line "PORT 0" >/dev/null 2>&1; then
  printf 'FAIL parser: port_line negative control accepted port 0\n' >&2
  fail=$((fail + 1))
fi
if port_line "PORT 70000" >/dev/null 2>&1; then
  printf 'FAIL parser: port_line negative control accepted port 70000\n' >&2
  fail=$((fail + 1))
fi
if port_line "PORT 12345 extra" >/dev/null 2>&1; then
  printf 'FAIL parser: port_line negative control accepted extra text\n' >&2
  fail=$((fail + 1))
fi

if [ "$(cg_ir_fields "cg Ir total=2000 requests=200 ir_per_req=10.0")" != "2000 200 10.0" ]; then
  printf 'FAIL parser: cg_ir_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if ! valid_cg_ir_line "cg Ir total=2000 requests=200 ir_per_req=10.0"; then
  printf 'FAIL parser: valid_cg_ir_line positive control rejected a valid row\n' >&2
  fail=$((fail + 1))
fi
if valid_cg_ir_line "cg Ir total=2000 requests=200 ir_per_req=11.0"; then
  printf 'FAIL parser: valid_cg_ir_line negative control accepted a broken ir_per_req relation\n' >&2
  fail=$((fail + 1))
fi
if cg_ir_fields "cg Ir total=2000 requests=200 ir_per_req=10.00" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_ir_fields negative control accepted two decimal places\n' >&2
  fail=$((fail + 1))
fi
if cg_ir_fields "cg Ir total=2000 requests=0 ir_per_req=0.0" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_ir_fields negative control accepted zero requests\n' >&2
  fail=$((fail + 1))
fi

if [ "$(cg_category_fields "cg category http ir=1000 share_pct=50.0")" != "http 1000 50.0" ]; then
  printf 'FAIL parser: cg_category_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_category_fields "cg category heap ir=1 share_pct=1.0" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_category_fields negative control accepted an unknown category\n' >&2
  fail=$((fail + 1))
fi
if cg_category_fields "cg category http ir=1000 share_pct=50.00" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_category_fields negative control accepted two decimal places\n' >&2
  fail=$((fail + 1))
fi
if ! valid_share_pct 1000 2000 50.0 || valid_share_pct 1000 2000 51.0; then
  printf 'FAIL parser: valid_share_pct control failed\n' >&2
  fail=$((fail + 1))
fi
if ! category_sum_ok 2000 1000 400 300 200 100 || category_sum_ok 2000 1000 400 300 200 99; then
  printf 'FAIL parser: category_sum_ok control failed\n' >&2
  fail=$((fail + 1))
fi
if ! shares_sum_ok 50.0 20.0 15.0 10.0 5.0 || shares_sum_ok 50.0 20.0 15.0 10.0 4.0; then
  printf 'FAIL parser: shares_sum_ok control failed\n' >&2
  fail=$((fail + 1))
fi

if [ "$(cg_alloc_fields "cg alloc calls=9 ir=300 ir_per_req=1.5")" != "9 300 1.5" ]; then
  printf 'FAIL parser: cg_alloc_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_alloc_fields "cg alloc calls=9 ir=300" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_alloc_fields negative control accepted a missing ir_per_req\n' >&2
  fail=$((fail + 1))
fi
if ! valid_rate_1dp 300 200 1.5 || valid_rate_1dp 300 200 2.0; then
  printf 'FAIL parser: valid_rate_1dp control failed\n' >&2
  fail=$((fail + 1))
fi
if [ "$(cg_alloc_symbol_fields "cg alloc-symbol symbol=lean_alloc_small calls=7 ir=300")" != "lean_alloc_small 7 300" ]; then
  printf 'FAIL parser: cg_alloc_symbol_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_alloc_symbol_fields "cg alloc-symbol symbol=foo bar calls=7 ir=300" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_alloc_symbol_fields negative control accepted a space in a symbol\n' >&2
  fail=$((fail + 1))
fi
if cg_alloc_symbol_fields "cg alloc-symbol symbol=foo calls=7" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_alloc_symbol_fields negative control accepted a missing ir\n' >&2
  fail=$((fail + 1))
fi

if [ "$(cg_call_fields "cg call total_calls=14 edges=5")" != "14 5" ]; then
  printf 'FAIL parser: cg_call_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_call_fields "cg call total_calls=14" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_call_fields negative control accepted a missing edges\n' >&2
  fail=$((fail + 1))
fi
if [ "$(cg_call_symbol_fields "cg call-symbol symbol=Http.Serve.handle calls=1 ir=1000")" != "Http.Serve.handle 1 1000" ]; then
  printf 'FAIL parser: cg_call_symbol_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_call_symbol_fields "cg call-symbol symbol=Http.Serve.handle calls=1" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_call_symbol_fields negative control accepted a missing ir\n' >&2
  fail=$((fail + 1))
fi

if [ "$(cg_event_fields "cg-event seq=4 name=done_validated ts_ns=1234567890")" != "4 done_validated 1234567890" ]; then
  printf 'FAIL parser: cg_event_fields positive control failed\n' >&2
  fail=$((fail + 1))
fi
if cg_event_fields "cg-event seq=0 name=ready ts_ns=1" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_event_fields negative control accepted seq=0\n' >&2
  fail=$((fail + 1))
fi
if cg_event_fields "cg-event seq=1 name=bogus ts_ns=1" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_event_fields negative control accepted an unknown event name\n' >&2
  fail=$((fail + 1))
fi
if cg_event_fields "cg-event seq=1 name=ready ts_ns=0" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_event_fields negative control accepted zero ts_ns\n' >&2
  fail=$((fail + 1))
fi
if cg_event_fields "cg-event seq=1 name=ready" >/dev/null 2>&1; then
  printf 'FAIL parser: cg_event_fields negative control accepted a missing ts_ns\n' >&2
  fail=$((fail + 1))
fi

if [ "$(wrapper_log_fields "ts_ns=123456 -i on 7890")" != "123456 on 7890" ]; then
  printf 'FAIL parser: wrapper_log_fields positive control failed for -i on\n' >&2
  fail=$((fail + 1))
fi
if [ "$(wrapper_log_fields "ts_ns=123457 -i off 7890")" != "123457 off 7890" ]; then
  printf 'FAIL parser: wrapper_log_fields positive control failed for -i off\n' >&2
  fail=$((fail + 1))
fi
if wrapper_log_fields "ts_ns=0 -i on 7890" >/dev/null 2>&1; then
  printf 'FAIL parser: wrapper_log_fields negative control accepted zero ts_ns\n' >&2
  fail=$((fail + 1))
fi
if wrapper_log_fields "ts_ns=123 -i toggle 7890" >/dev/null 2>&1; then
  printf 'FAIL parser: wrapper_log_fields negative control accepted an unknown action\n' >&2
  fail=$((fail + 1))
fi
if wrapper_log_fields "ts_ns=123 -i on" >/dev/null 2>&1; then
  printf 'FAIL parser: wrapper_log_fields negative control accepted a missing pid\n' >&2
  fail=$((fail + 1))
fi

peer_open_log="$tmp_dir/peer-open.log"
peer_after_log="$tmp_dir/peer-after.log"
peer_bad_log="$tmp_dir/peer-bad.log"
: >"$peer_open_log"
for i in 1 2 3 4 5; do
  printf 'PEER_REQ %s\n' "$i" >>"$peer_open_log"
done
cp "$peer_open_log" "$peer_after_log"
printf 'PEER_EOF\n' >>"$peer_after_log"
printf '%s\n' 'PEER_REQ 2' >"$peer_bad_log"
if [ "$(peer_log_state "$peer_open_log")" != "5 0 1" ]; then
  printf 'FAIL parser: peer_log_state positive control did not report five requests and no EOF\n' >&2
  fail=$((fail + 1))
fi
if [ "$(peer_log_state "$peer_after_log")" != "5 1 1" ]; then
  printf 'FAIL parser: peer_log_state positive control did not report the trailing PEER_EOF\n' >&2
  fail=$((fail + 1))
fi
if [ "$(peer_log_state "$peer_bad_log")" != "1 0 0" ]; then
  printf 'FAIL parser: peer_log_state negative control accepted out-of-sequence PEER_REQ lines\n' >&2
  fail=$((fail + 1))
fi

sort_pos="$tmp_dir/sort-positive.txt"
sort_neg_calls="$tmp_dir/sort-neg-calls.txt"
sort_neg_ir="$tmp_dir/sort-neg-ir.txt"
sort_neg_sym="$tmp_dir/sort-neg-sym.txt"
printf '%s\n' '7 300 lean_alloc_small' '7 300 malloc' '7 200 malloc2' '5 10 x' >"$sort_pos"
printf '%s\n' '5 10 a' '7 20 b' >"$sort_neg_calls"
printf '%s\n' '7 10 a' '7 20 b' >"$sort_neg_ir"
printf '%s\n' '7 10 b' '7 10 a' >"$sort_neg_sym"
if [ -n "$(symbol_order_violation "$sort_pos")" ]; then
  printf 'FAIL parser: symbol_order_violation positive control flagged a sorted list\n' >&2
  fail=$((fail + 1))
fi
for neg in calls ir sym; do
  neg_file_var="sort_neg_$neg"
  if [ -z "$(symbol_order_violation "${!neg_file_var}")" ]; then
    printf 'FAIL parser: symbol_order_violation negative control accepted an unsorted list (%s)\n' "$neg" >&2
    fail=$((fail + 1))
  fi
done

pass_if_phase_clean "$parser_before" "parser: meta, row, client, DONE, PORT, cg summary, cg-event, wrapper, peer-log, relation, and symbol-order controls passed"

# ---------------------------------------------------------------------------
# Build once.
# ---------------------------------------------------------------------------

if [ ! -f bench/lakefile.lean ] || [ ! -f bench/ServeBench.lean ] ||
  [ ! -f bench/scripts/run-h1-old-shape.sh ]; then
  printf 'FAIL setup: run from the repository root (bench/lakefile.lean not found under %s)\n' "$PWD" >&2
  exit 1
fi

build_log="$tmp_dir/build.log"
run_captured "$build_log" 600 nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
if [ "$run_rc" -ne 0 ]; then
  printf 'FAIL build: lake build bench-serving bench-h1-compat exited %d within the 600s bound\n' "$run_rc" >&2
  tail -n 40 "$build_log" >&2 || true
  exit 1
fi
printf 'PASS build: bench-serving and bench-h1-compat built once (exit 0 within 600s)\n'

host_nproc=""
if command -v nproc >/dev/null 2>&1; then
  host_nproc="$(nproc 2>/dev/null || true)"
fi

# ---------------------------------------------------------------------------
# Phase 2: tiny honest old-shape invocation and its refusal controls.
# ---------------------------------------------------------------------------

oldshape_log="$tmp_dir/oldshape.log"
run_captured "$oldshape_log" 300 nix develop "path:$PWD" -c bash \
  bench/scripts/run-h1-old-shape.sh \
  --arms h1-single-pinned-buffered,h1-compat,node-h1 --workloads d1,p16,churn \
  --connections 1,2 --duration-ms 250 --server-cpu 2 --client-cpu 3 \
  --out "$tmp_dir/oldshape" --no-build

declare -A meta_count=()
declare -A meta_val=()

collect_meta() {
  local prefix="$1" log="$2" line key
  meta_count=()
  meta_val=()
  while IFS= read -r line; do
    case "$line" in
    "$prefix "*)
      if ! key="$(meta_key "$prefix" "$line")"; then
        printf 'FAIL meta %s: malformed line: %s\n' "$prefix" "$line" >&2
        fail=$((fail + 1))
        continue
      fi
      meta_count[$key]=$((${meta_count[$key]:-0} + 1))
      meta_val[$key]="${line#*=}"
      ;;
    esac
  done <"$log"
}

check_meta_exact() {
  local label="$1" expected_keys="$2" key
  local -A expected_set=()
  for key in $expected_keys; do
    expected_set[$key]=1
  done
  if [ "${#meta_count[@]}" -gt 0 ]; then
    for key in "${!meta_count[@]}"; do
      if [ -z "${expected_set[$key]+x}" ]; then
        printf 'FAIL meta %s: unexpected key %s\n' "$label" "$key" >&2
        fail=$((fail + 1))
      fi
      if [ "${meta_count[$key]}" -ne 1 ]; then
        printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
          "$label" "$key" "${meta_count[$key]}" >&2
        fail=$((fail + 1))
      fi
    done
  fi
  for key in $expected_keys; do
    if [ "${meta_count[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
        "$label" "$key" "${meta_count[$key]:-0}" >&2
      fail=$((fail + 1))
    fi
  done
}

require_meta_value() {
  local label="$1" key="$2" expected="$3"
  if [ "${meta_val[$key]:-}" != "$expected" ]; then
    printf 'FAIL meta %s: %s=%s, expected %s\n' \
      "$label" "$key" "${meta_val[$key]:-<missing>}" "$expected" >&2
    fail=$((fail + 1))
  fi
}

if [ "$run_rc" -ne 0 ]; then
  printf 'FAIL oldshape-run: driver exited %d within the 300s bound\n' "$run_rc" >&2
  tail -n 40 "$oldshape_log" >&2 || true
  fail=$((fail + 1))
else
  printf 'PASS oldshape-run: exit 0 within the 300s bound\n'

  # Meta keys.
  meta_before=$fail
  oldshape_meta_keys="timestamp uname lean_version node_version nproc cpu_model governor server_cpu client_cpu pinning duration_ms arms workloads connections caveat"
  collect_meta oldshape-meta "$oldshape_log"
  check_meta_exact oldshape-meta "$oldshape_meta_keys"
  require_meta_value oldshape-meta arms "h1-single-pinned-buffered,h1-compat,node-h1"
  require_meta_value oldshape-meta workloads "d1,p16,churn"
  require_meta_value oldshape-meta connections "1,2"
  require_meta_value oldshape-meta duration_ms "250"
  require_meta_value oldshape-meta server_cpu "2"
  require_meta_value oldshape-meta client_cpu "3"
  require_meta_value oldshape-meta pinning "taskset -c 2 server; taskset -c 3 client (disjoint)"
  if ! [[ ${meta_val[nproc]:-} =~ ^[1-9][0-9]*$ ]]; then
    printf 'FAIL meta oldshape-meta: nproc=%s is not a positive integer\n' "${meta_val[nproc]:-<missing>}" >&2
    fail=$((fail + 1))
  elif [ -n "$host_nproc" ] && [[ $host_nproc =~ ^[1-9][0-9]*$ ]] &&
    [ "${meta_val[nproc]}" != "$host_nproc" ]; then
    printf 'FAIL meta oldshape-meta: nproc=%s does not match host nproc %s\n' \
      "${meta_val[nproc]}" "$host_nproc" >&2
    fail=$((fail + 1))
  fi
  case "${meta_val[caveat]:-}" in
  *"workstation development-loop baselines"*"never asserted"*) ;;
  *)
    printf 'FAIL meta oldshape-meta: caveat does not carry the workstation-baseline and never-asserted statements\n' >&2
    fail=$((fail + 1))
    ;;
  esac
  pass_if_phase_clean "$meta_before" "oldshape-meta: 15 keys present exactly once and bound to the requested inputs"

  # Rows: shape, order, bindings, numeric relations.
  rows_before=$fail
  arms_list=(h1-single-pinned-buffered h1-compat node-h1)
  workloads_list=(d1 p16 churn)
  conns_list=(1 2)
  declare -A row_requests=()
  declare -A row_elapsed=()
  declare -A row_req_s=()
  row_count=0
  lineno=0
  first_row_lineno=0
  last_meta_lineno=0
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    case "$line" in
    "oldshape-meta "*)
      last_meta_lineno=$lineno
      ;;
    "oldshape "*)
      [ "$first_row_lineno" -eq 0 ] && first_row_lineno=$lineno
      idx=$row_count
      row_count=$((row_count + 1))
      if [ "$idx" -ge 18 ]; then
        printf 'FAIL oldshape-rows: extra oldshape row: %s\n' "$line" >&2
        fail=$((fail + 1))
        continue
      fi
      arm_i=$((idx / 6))
      rem=$((idx % 6))
      wl_i=$((rem / 2))
      conn_i=$((rem % 2))
      exp_arm="${arms_list[$arm_i]}"
      exp_workload="${workloads_list[$wl_i]}"
      exp_conn="${conns_list[$conn_i]}"
      if ! fields="$(oldshape_fields "$line")"; then
        printf 'FAIL oldshape-rows: malformed row at position %d: %s\n' "$((idx + 1))" "$line" >&2
        fail=$((fail + 1))
        continue
      fi
      read -r r_arm r_workload r_conn r_requests r_elapsed r_req_s r_errors <<<"$fields"
      if [ "$r_errors" -ne 0 ]; then
        printf 'FAIL oldshape-rows: row %d reports errors=%s\n' "$((idx + 1))" "$r_errors" >&2
        fail=$((fail + 1))
      fi
      if ! valid_rate_2dp "$r_requests" "$r_elapsed" "$r_req_s"; then
        printf 'FAIL oldshape-rows: row %d req_s=%s does not match requests=%s elapsed_ms=%s within rounding\n' \
          "$((idx + 1))" "$r_req_s" "$r_requests" "$r_elapsed" >&2
        fail=$((fail + 1))
      fi
      if [ "$r_arm" != "$exp_arm" ] || [ "$r_workload" != "$exp_workload" ] ||
        [ "$r_conn" != "$exp_conn" ]; then
        printf 'FAIL oldshape-rows: row %d is arm=%s workload=%s connections=%s, expected arm=%s workload=%s connections=%s\n' \
          "$((idx + 1))" "$r_arm" "$r_workload" "$r_conn" \
          "$exp_arm" "$exp_workload" "$exp_conn" >&2
        fail=$((fail + 1))
      fi
      point_id="${exp_arm}-${exp_workload}-c${exp_conn}"
      row_requests[$point_id]="$r_requests"
      row_elapsed[$point_id]="$r_elapsed"
      row_req_s[$point_id]="$r_req_s"
      ;;
    esac
  done <"$oldshape_log"
  if [ "$row_count" -ne 18 ]; then
    printf 'FAIL oldshape-rows: %d oldshape rows, expected exactly 18\n' "$row_count" >&2
    fail=$((fail + 1))
  fi
  if [ "$first_row_lineno" -ne 0 ] && [ "$last_meta_lineno" -ne 0 ] &&
    [ "$first_row_lineno" -lt "$last_meta_lineno" ]; then
    printf 'FAIL oldshape-rows: oldshape rows begin before all oldshape-meta lines are printed\n' >&2
    fail=$((fail + 1))
  fi
  pass_if_phase_clean "$rows_before" "oldshape-rows: 18 rows in arm/workload/connections order with positive counts, zero errors, bound values and req_s relations"

  # Per-point captures.
  caps_before=$fail
  for arm in "${arms_list[@]}"; do
    for workload in "${workloads_list[@]}"; do
      for conn in "${conns_list[@]}"; do
        point_id="${arm}-${workload}-c${conn}"
        server_cap="$tmp_dir/oldshape/${point_id}.server.txt"
        client_cap="$tmp_dir/oldshape/${point_id}.client.txt"
        if [ ! -s "$server_cap" ]; then
          printf 'FAIL oldshape-captures: missing or empty server capture %s\n' "$point_id.server.txt" >&2
          fail=$((fail + 1))
        else
          port_count="$(grep -c '^PORT ' "$server_cap" 2>/dev/null || true)"
          if [ "$port_count" -ne 1 ]; then
            printf 'FAIL oldshape-captures: %s has %s PORT lines, expected exactly one\n' \
              "$point_id.server.txt" "$port_count" >&2
            fail=$((fail + 1))
          else
            port_line_value="$(grep '^PORT ' "$server_cap" | head -n 1)"
            if ! port_line "$port_line_value" >/dev/null; then
              printf 'FAIL oldshape-captures: %s has an invalid PORT line %s\n' \
                "$point_id.server.txt" "$port_line_value" >&2
              fail=$((fail + 1))
            fi
          fi
        fi
        if [ ! -s "$client_cap" ]; then
          printf 'FAIL oldshape-captures: missing or empty client capture %s\n' "$point_id.client.txt" >&2
          fail=$((fail + 1))
        else
          client_count="$(grep -c '^client ' "$client_cap" 2>/dev/null || true)"
          if [ "$client_count" -ne 1 ]; then
            printf 'FAIL oldshape-captures: %s has %s client rows, expected exactly one\n' \
              "$point_id.client.txt" "$client_count" >&2
            fail=$((fail + 1))
          else
            client_line="$(grep '^client ' "$client_cap" | head -n 1)"
            if ! c_fields="$(client_row_fields "$client_line")"; then
              printf 'FAIL oldshape-captures: %s client row has an unexpected shape: %s\n' \
                "$point_id.client.txt" "$client_line" >&2
              fail=$((fail + 1))
            else
              read -r c_workload c_conn c_requests c_elapsed c_req_s c_errors <<<"$c_fields"
              if [ "$c_errors" -ne 0 ] || ! valid_rate_2dp "$c_requests" "$c_elapsed" "$c_req_s"; then
                printf 'FAIL oldshape-captures: %s client row has errors or broken req_s relation: %s\n' \
                  "$point_id.client.txt" "$client_line" >&2
                fail=$((fail + 1))
              fi
              if [ "$c_workload" != "$workload" ] || [ "$c_conn" != "$conn" ]; then
                printf 'FAIL oldshape-captures: %s client row binds workload=%s connections=%s, expected %s and %s\n' \
                  "$point_id.client.txt" "$c_workload" "$c_conn" "$workload" "$conn" >&2
                fail=$((fail + 1))
              fi
              if [ -z "${row_requests[$point_id]:-}" ]; then
                printf 'FAIL oldshape-captures: no emitted table row for point %s\n' "$point_id" >&2
                fail=$((fail + 1))
              else
                if [ "${row_requests[$point_id]}" != "$c_requests" ] ||
                  [ "${row_elapsed[$point_id]}" != "$c_elapsed" ] ||
                  [ "${row_req_s[$point_id]}" != "$c_req_s" ]; then
                  printf 'FAIL oldshape-captures: %s client numbers (%s/%s/%s) do not match the emitted row (%s/%s/%s)\n' \
                    "$point_id.client.txt" "$c_requests" "$c_elapsed" "$c_req_s" \
                    "${row_requests[$point_id]}" "${row_elapsed[$point_id]}" "${row_req_s[$point_id]}" >&2
                  fail=$((fail + 1))
                fi
              fi
            fi
          fi
        fi
      done
    done
  done
  pass_if_phase_clean "$caps_before" "oldshape-captures: 18 points have non-empty server/client captures, one PORT, one bound client row matching the table"
fi

legacy_before=$fail
legacy_log="$tmp_dir/oldshape-legacy.log"
run_captured "$legacy_log" 120 nix develop "path:$PWD" -c bash \
  bench/scripts/run-h1-old-shape.sh \
  --arms h1-shared --workloads d1 --connections 1 --duration-ms 100 \
  --server-cpu 2 --client-cpu 3 --out "$tmp_dir/oldshape-legacy" --no-build
if [ "$run_rc" -ne 0 ]; then
  printf 'FAIL oldshape-legacy-alias: driver exited %d within the 120s bound\n' "$run_rc" >&2
  tail -n 40 "$legacy_log" >&2 || true
  fail=$((fail + 1))
elif ! grep -qF 'oldshape-meta arms=h1-single-pinned-buffered' "$legacy_log"; then
  printf 'FAIL oldshape-legacy-alias: legacy --arms h1-shared did not emit canonical meta arm\n' >&2
  tail -n 40 "$legacy_log" >&2 || true
  fail=$((fail + 1))
elif ! grep -qE '^oldshape arm=h1-single-pinned-buffered workload=d1 connections=1 requests=[1-9][0-9]* elapsed_ms=[1-9][0-9]*\.[0-9] req_s=[0-9]+\.[0-9]{2} errors=0$' "$legacy_log"; then
  printf 'FAIL oldshape-legacy-alias: legacy --arms h1-shared did not emit a canonical bound row\n' >&2
  tail -n 40 "$legacy_log" >&2 || true
  fail=$((fail + 1))
else
  pass_if_phase_clean "$legacy_before" "oldshape-legacy-alias: --arms h1-shared accepted as an input alias and emits canonical h1-single-pinned-buffered"
fi

oldshape_refusal() {
  # $1 = label, $2 = expected diagnostic substring, remaining args = script args.
  local label="$1" expected="$2"
  shift 2
  local log="$tmp_dir/oldshape-refusal-$label.log"
  run_captured "$log" 60 nix develop "path:$PWD" -c bash \
    bench/scripts/run-h1-old-shape.sh "$@"
  if [ "$run_rc" -eq 0 ]; then
    printf 'FAIL oldshape-refusal-%s: exited 0, expected a nonzero refusal\n' "$label" >&2
    fail=$((fail + 1))
    return
  fi
  if [ "$run_rc" -eq 124 ] || [ "$run_rc" -eq 137 ]; then
    printf 'FAIL oldshape-refusal-%s: timed out within the 60s bound\n' "$label" >&2
    fail=$((fail + 1))
    return
  fi
  if ! grep -Fq -- "$expected" "$log"; then
    printf 'FAIL oldshape-refusal-%s: missing diagnostic %s\n' "$label" "$expected" >&2
    tail -n 20 "$log" >&2 || true
    fail=$((fail + 1))
    return
  fi
  printf 'PASS oldshape-refusal-%s: exit %d with the expected diagnostic\n' "$label" "$run_rc"
}

oldshape_refusal arm "FAIL --arms unknown arm 'bogus'" \
  --no-build --arms bogus --out "$tmp_dir/neg-arm"
oldshape_refusal workload "FAIL --workloads unknown workload 'bogus'" \
  --no-build --workloads bogus --out "$tmp_dir/neg-workload"
oldshape_refusal connections "FAIL --connections expects positive integers, got '0'" \
  --no-build --connections 0 --out "$tmp_dir/neg-connections"
oldshape_refusal duration "FAIL --duration-ms must be at least 1, got 0" \
  --no-build --duration-ms 0 --out "$tmp_dir/neg-duration"
oldshape_refusal cpus "FAIL --server-cpu and --client-cpu must be distinct, both 2" \
  --no-build --server-cpu 2 --client-cpu 2 --out "$tmp_dir/neg-cpus"
oldshape_refusal missing-bin "FAIL missing bench-serving binary at /nonexistent/bench-serving" \
  --no-build --arms h1-single-pinned-buffered --server-bin /nonexistent/bench-serving --out "$tmp_dir/neg-missing"

# ---------------------------------------------------------------------------
# Phase 3: bench-h1-compat CLI, direct health, keep-alive cap, clean EOF exit,
# and the gated sequential-client ordering check.
# ---------------------------------------------------------------------------

compat_bin="bench/.lake/build/bin/bench-h1-compat"

compat_cli_before=$fail
help_rc=0
timeout --kill-after=5s 30s "$compat_bin" --help \
  >"$tmp_dir/compat-help.out" 2>"$tmp_dir/compat-help.err" || help_rc=$?
if [ "$help_rc" -ne 0 ]; then
  printf 'FAIL compat-cli: --help exited %d\n' "$help_rc" >&2
  fail=$((fail + 1))
else
  help_stdout="$(cat "$tmp_dir/compat-help.out")"
  if [ "$help_stdout" != "usage: bench-h1-compat" ]; then
    printf 'FAIL compat-cli: --help stdout is %s, expected usage: bench-h1-compat\n' \
      "$help_stdout" >&2
    fail=$((fail + 1))
  fi
fi
bogus_rc=0
timeout --kill-after=5s 30s "$compat_bin" --bogus \
  >"$tmp_dir/compat-bogus.out" 2>"$tmp_dir/compat-bogus.err" || bogus_rc=$?
if [ "$bogus_rc" -eq 0 ]; then
  printf 'FAIL compat-cli: --bogus exited 0, expected nonzero\n' >&2
  fail=$((fail + 1))
elif [ "$bogus_rc" -eq 124 ] || [ "$bogus_rc" -eq 137 ]; then
  printf 'FAIL compat-cli: --bogus timed out within 30s\n' >&2
  fail=$((fail + 1))
elif ! grep -Fq 'usage: bench-h1-compat' "$tmp_dir/compat-bogus.err"; then
  printf 'FAIL compat-cli: --bogus stderr does not contain usage: bench-h1-compat\n' >&2
  fail=$((fail + 1))
fi
pass_if_phase_clean "$compat_cli_before" "compat-cli: --help exits 0 with usage; --bogus exits nonzero with usage on stderr"

compat_running=0
health_bad=1
compat_server_out="$tmp_dir/compat.server.txt"
server_fifo="$tmp_dir/compat.fifo"
mkfifo "$server_fifo" || {
  printf 'FAIL compat-health: could not create server FIFO\n' >&2
  fail=$((fail + 1))
}
"$compat_bin" <"$server_fifo" >"$compat_server_out" 2>&1 &
server_pid=$!
exec 8>"$server_fifo"
server_fd_open=1

port_rc=0
port="$(wait_for_port "$compat_server_out" "$server_pid" 30)" || port_rc=$?
if [ "$port_rc" -ne 0 ] || [ -z "$port" ]; then
  printf 'FAIL compat-health: no single PORT line announced within 30s\n' >&2
  tail -n 20 "$compat_server_out" >&2 || true
  fail=$((fail + 1))
else
  compat_running=1
  health_bad=0

  # Direct health: 150 sequential keep-alive requests (past the 100-message default cap).
  health_rc=0
  timeout --kill-after=5s 60s node bench/scripts/h1-sequential-client.mjs \
    --port "$port" --requests 150 --path / \
    >"$tmp_dir/compat-health.txt" 2>&1 || health_rc=$?
  if [ "$health_rc" -ne 0 ]; then
    printf 'FAIL compat-health: 150-request client exited %d within 60s\n' "$health_rc" >&2
    tail -n 20 "$tmp_dir/compat-health.txt" >&2 || true
    fail=$((fail + 1))
    health_bad=1
  else
    health_done_count="$(grep -c '^DONE ' "$tmp_dir/compat-health.txt" 2>/dev/null || true)"
    if [ "$health_done_count" -ne 1 ]; then
      printf 'FAIL compat-health: client capture has %s DONE rows, expected exactly one\n' \
        "$health_done_count" >&2
      fail=$((fail + 1))
      health_bad=1
    else
      health_done="$(grep '^DONE ' "$tmp_dir/compat-health.txt" | head -n 1)"
      if [ "$health_done" != "DONE requests=150 completed=150 errors=0" ] ||
        ! valid_done_row "$health_done"; then
        printf 'FAIL compat-health: DONE row is %s, expected DONE requests=150 completed=150 errors=0\n' \
          "$health_done" >&2
        fail=$((fail + 1))
        health_bad=1
      fi
    fi
  fi

  # Server clean exit after stdin EOF.
  if [ "$server_fd_open" -eq 1 ]; then
    { exec 8>&-; } 2>/dev/null || true
    server_fd_open=0
  fi
  if ! wait_exit_seconds "$server_pid" 30; then
    printf 'FAIL compat-health: server did not exit within 30s after stdin EOF\n' >&2
    fail=$((fail + 1))
    health_bad=1
  else
    compat_server_rc=0
    wait "$server_pid" || compat_server_rc=$?
    server_pid=""
    if [ "$compat_server_rc" -ne 0 ]; then
      printf 'FAIL compat-health: server exited %s after stdin EOF, expected 0\n' \
        "$compat_server_rc" >&2
      tail -n 20 "$compat_server_out" >&2 || true
      fail=$((fail + 1))
      health_bad=1
    fi
  fi
fi

if [ "$compat_running" -eq 1 ] && [ "$health_bad" -eq 0 ]; then
  printf 'PASS compat-health: one PORT announced, 150 sequential keep-alive requests completed, clean stdin-EOF exit 0\n'
fi
cleanup_children

# ---------------------------------------------------------------------------
# Phase 3b: gated sequential-client ordering check against a generated minimal
# loopback ordering peer. The peer serves five fixed 200-byte keep-alive
# responses, logs PEER_REQ <n> for each served request, and logs PEER_EOF only
# when the client socket closes/EOF is observed.
# ---------------------------------------------------------------------------

ordering_before=$fail
ordering_script="$tmp_dir/ordering-peer.mjs"
ordering_log="$tmp_dir/ordering-peer.log"
ordering_out="$tmp_dir/ordering-peer.stdout"
cat >"$ordering_script" <<'EOF'
import fs from "node:fs";
import net from "node:net";

const logPath = process.argv[2];
if (!logPath) {
  process.stderr.write("ordering-peer: missing log path\n");
  process.exit(2);
}
const baseBody = "sc-http-lean bench-serving fixed 200-byte response body ";
const body = Buffer.from(baseBody + "x".repeat(200 - baseBody.length), "latin1");
if (body.length !== 200) {
  process.stderr.write("ordering-peer: fixed body is not 200 bytes\n");
  process.exit(2);
}
const log = (line) => fs.appendFileSync(logPath, `${line}\n`);
let served = 0;
const server = net.createServer((socket) => {
  let buffer = Buffer.alloc(0);
  let eofLogged = false;
  socket.on("data", (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    for (;;) {
      const headEnd = buffer.indexOf("\r\n\r\n");
      if (headEnd === -1) break;
      buffer = buffer.subarray(headEnd + 4);
      served += 1;
      log(`PEER_REQ ${served}`);
      if (served <= 5) {
        const head = Buffer.from(
          "HTTP/1.1 200 OK\r\nContent-Length: 200\r\n\r\n",
          "latin1",
        );
        socket.write(Buffer.concat([head, body]));
      }
    }
  });
  const markEof = () => {
    if (!eofLogged) {
      eofLogged = true;
      log("PEER_EOF");
    }
  };
  socket.on("end", markEof);
  socket.on("close", markEof);
  socket.on("error", () => {});
});
server.listen(0, "127.0.0.1", () => {
  const address = server.address();
  fs.writeSync(1, `PORT ${address.port}\n`);
});
EOF
: >"$ordering_log"
node "$ordering_script" "$ordering_log" >"$ordering_out" 2>&1 &
ordering_pid=$!

order_port_rc=0
order_port="$(wait_for_port "$ordering_out" "$ordering_pid" 30)" || order_port_rc=$?
if [ "$order_port_rc" -ne 0 ] || [ -z "$order_port" ]; then
  printf 'FAIL compat-gated-ordering: ordering peer did not announce exactly one PORT within 30s\n' >&2
  tail -n 20 "$ordering_out" >&2 || true
  fail=$((fail + 1))
else
  gate_client_out="$tmp_dir/compat-gated.client.txt"
  client_fifo="$tmp_dir/compat-gated.fifo"
  mkfifo "$client_fifo" || {
    printf 'FAIL compat-gated-ordering: could not create client FIFO\n' >&2
    fail=$((fail + 1))
    client_fifo=""
  }
  if [ -n "$client_fifo" ]; then
    node bench/scripts/h1-sequential-client.mjs --port "$order_port" --requests 5 --path / --gate-stdin \
      <"$client_fifo" >"$gate_client_out" 2>&1 &
    client_pid=$!
    exec 9>"$client_fifo"
    client_fd_open=1

    ready_rc=0
    wait_for_line "$gate_client_out" '^READY$' "$client_pid" 30 || ready_rc=$?
    if [ "$ready_rc" -ne 0 ]; then
      printf 'FAIL compat-gated-ordering: READY not observed within 30s\n' >&2
      tail -n 20 "$gate_client_out" >&2 || true
      fail=$((fail + 1))
    else
      ready_count="$(grep -c '^READY$' "$gate_client_out" 2>/dev/null || true)"
      if [ "$ready_count" -ne 1 ]; then
        printf 'FAIL compat-gated-ordering: %s READY rows, expected exactly one\n' "$ready_count" >&2
        fail=$((fail + 1))
      fi
      printf 'GO\n' >&9
      done_rc=0
      wait_for_line "$gate_client_out" '^DONE ' "$client_pid" 30 || done_rc=$?
      if [ "$done_rc" -ne 0 ]; then
        printf 'FAIL compat-gated-ordering: DONE not observed within 30s while stdin FIFO was open\n' >&2
        tail -n 20 "$gate_client_out" >&2 || true
        fail=$((fail + 1))
      else
        gate_done_count="$(grep -c '^DONE ' "$gate_client_out" 2>/dev/null || true)"
        gate_done="$(grep '^DONE ' "$gate_client_out" | head -n 1)"
        if [ "$gate_done_count" -ne 1 ]; then
          printf 'FAIL compat-gated-ordering: %s DONE rows, expected exactly one\n' "$gate_done_count" >&2
          fail=$((fail + 1))
        fi
        if [ "$gate_done" != "DONE requests=5 completed=5 errors=0" ] ||
          ! valid_done_row "$gate_done"; then
          printf 'FAIL compat-gated-ordering: DONE row is %s, expected DONE requests=5 completed=5 errors=0\n' \
            "$gate_done" >&2
          fail=$((fail + 1))
        fi
        if ! check_ordering_peer_open "$ordering_log"; then
          fail=$((fail + 1))
        fi
        sleep 0.3
        if ! kill -0 "$client_pid" 2>/dev/null; then
          printf 'FAIL compat-gated-ordering: client exited after DONE while its stdin FIFO was still open (must wait for stdin EOF before closing)\n' >&2
          fail=$((fail + 1))
        fi
        if ! check_ordering_peer_open "$ordering_log"; then
          fail=$((fail + 1))
        fi
      fi
    fi
    # Close client stdin (EOF) and require a clean bounded exit with one DONE.
    if [ "$client_fd_open" -eq 1 ]; then
      { exec 9>&-; } 2>/dev/null || true
      client_fd_open=0
    fi
    if [ -n "$client_pid" ]; then
      if ! wait_exit_seconds "$client_pid" 30; then
        printf 'FAIL compat-gated-ordering: client did not exit within 30s after stdin EOF\n' >&2
        fail=$((fail + 1))
      else
        gate_client_rc=0
        wait "$client_pid" || gate_client_rc=$?
        client_pid=""
        if [ "$gate_client_rc" -ne 0 ]; then
          printf 'FAIL compat-gated-ordering: client exited %d after stdin EOF, expected 0\n' \
            "$gate_client_rc" >&2
          fail=$((fail + 1))
        fi
      fi
    fi
    final_done_count="$(grep -c '^DONE ' "$gate_client_out" 2>/dev/null || true)"
    if [ "$final_done_count" -ne 1 ]; then
      printf 'FAIL compat-gated-ordering: capture has %s DONE rows after exit, expected exactly one\n' \
        "$final_done_count" >&2
      fail=$((fail + 1))
    fi
    if ! wait_for_line "$ordering_log" '^PEER_EOF$' "" 10; then
      printf 'FAIL compat-gated-ordering: ordering peer logged no PEER_EOF within 10s after client stdin close\n' >&2
      fail=$((fail + 1))
    fi
    final_peer_state="$(peer_log_state "$ordering_log")"
    read -r final_peer_reqs final_peer_eofs final_peer_valid <<<"$final_peer_state"
    if [ "$final_peer_valid" -ne 1 ] || [ "$final_peer_reqs" -ne 5 ] ||
      [ "$final_peer_eofs" -ne 1 ]; then
      printf 'FAIL compat-gated-ordering: peer log after close has reqs=%s eofs=%s valid=%s, expected five PEER_REQ rows followed by one PEER_EOF\n' \
        "$final_peer_reqs" "$final_peer_eofs" "$final_peer_valid" >&2
      fail=$((fail + 1))
    fi
    if [ -n "$client_pid" ]; then
      if [ "$client_fd_open" -eq 1 ]; then
        { exec 9>&-; } 2>/dev/null || true
        client_fd_open=0
      fi
      if kill -0 "$client_pid" 2>/dev/null; then
        kill "$client_pid" 2>/dev/null || true
      fi
      wait "$client_pid" 2>/dev/null || true
      client_pid=""
    fi
    rm -f "$client_fifo"
    client_fifo=""
  fi
fi
if [ -n "$ordering_pid" ]; then
  if kill -0 "$ordering_pid" 2>/dev/null; then
    kill "$ordering_pid" 2>/dev/null || true
  fi
  wait "$ordering_pid" 2>/dev/null || true
  ordering_pid=""
fi
pass_if_phase_clean "$ordering_before" "compat-gated-ordering: ordering peer served 5 requests with no PEER_EOF while stdin stayed open, DONE seen while client alive, then EOF-gated exit 0 and PEER_EOF only after close"

# ---------------------------------------------------------------------------
# Phase 4: callgrind summarizer positive and negative controls.
# ---------------------------------------------------------------------------

positive_profile="$tmp_dir/positive.prof"
cat >"$positive_profile" <<'EOF'
positions: instr
events: Ir
summary: 0
fl=(1) /fake/alloc.c
fn=(3) lean_alloc_small
0 300
cfn=(4) malloc
calls=2 0
0 20
fl=(2) /fake/alloc.c
fn=(4) malloc
0 0
fl=(3) /fake/runtime.lean
fn=(2) LeanIn.Runtime.step
0 400
fl=(4) /fake/http.lean
fn=(1) Http.Serve.handle
0 1000
cfn=(3)
calls=7 0
0 700
cfn=(2)
calls=3 0
0 30
fl=(5) /fake/libuv.c
fn=(5) uv__io_poll
0 200
cfn=(1)
calls=1 0
0 10
fl=(6) /fake/other.c
fn=(6) l_other_fn
0 100
cfn=(2)
calls=1 0
0 10
totals: 2000
EOF

expected_positive="$tmp_dir/positive.expected"
cat >"$expected_positive" <<'EOF'
cg Ir total=2000 requests=200 ir_per_req=10.0
cg category http ir=1000 share_pct=50.0
cg category runtime ir=400 share_pct=20.0
cg category alloc ir=300 share_pct=15.0
cg category system ir=200 share_pct=10.0
cg category other ir=100 share_pct=5.0
cg alloc calls=9 ir=300 ir_per_req=1.5
cg alloc-symbol symbol=lean_alloc_small calls=7 ir=300
cg alloc-symbol symbol=malloc calls=2 ir=0
cg call total_calls=14 edges=5
cg call-symbol symbol=lean_alloc_small calls=7 ir=300
cg call-symbol symbol=LeanIn.Runtime.step calls=4 ir=400
cg call-symbol symbol=malloc calls=2 ir=0
cg call-symbol symbol=Http.Serve.handle calls=1 ir=1000
cg call-symbol symbol=uv__io_poll calls=0 ir=200
cg call-symbol symbol=l_other_fn calls=0 ir=100
EOF

positive_before=$fail
positive_rc=0
python3 bench/scripts/h1-callgrind-summarize.py --profile "$positive_profile" --requests 200 \
  >"$tmp_dir/positive.out" 2>"$tmp_dir/positive.err" || positive_rc=$?
if [ "$positive_rc" -ne 0 ]; then
  printf 'FAIL summarizer-positive: exited %d, expected 0\n' "$positive_rc" >&2
  tail -n 20 "$tmp_dir/positive.err" >&2 || true
  fail=$((fail + 1))
else
  if ! cmp -s "$expected_positive" "$tmp_dir/positive.out"; then
    printf 'FAIL summarizer-positive: output does not match the synthetic profile shape\n' >&2
    diff -u "$expected_positive" "$tmp_dir/positive.out" >&2 || true
    fail=$((fail + 1))
  fi
  if [ -s "$tmp_dir/positive.err" ]; then
    printf 'FAIL summarizer-positive: unexpected stderr output\n' >&2
    tail -n 20 "$tmp_dir/positive.err" >&2 || true
    fail=$((fail + 1))
  fi
fi
pass_if_phase_clean "$positive_before" "summarizer-positive: summary:0 with matching totals: emits the complete related summary shape"

run_summary_negative() {
  # $1 = label, $2 = profile path, $3 = expected stderr substring.
  local label="$1" profile="$2" expected="$3"
  local out="$tmp_dir/negative-$label.out"
  local err="$tmp_dir/negative-$label.err"
  local rc=0
  python3 bench/scripts/h1-callgrind-summarize.py --profile "$profile" --requests 200 \
    >"$out" 2>"$err" || rc=$?
  if [ "$rc" -ne 1 ]; then
    printf 'FAIL summarizer-negative-%s: exited %d, expected 1\n' "$label" "$rc" >&2
    fail=$((fail + 1))
    return
  fi
  if [ -s "$out" ]; then
    printf 'FAIL summarizer-negative-%s: wrote stdout on refusal\n' "$label" >&2
    fail=$((fail + 1))
    return
  fi
  if ! grep -Fq 'FAIL h1-callgrind-summarize:' "$err"; then
    printf 'FAIL summarizer-negative-%s: stderr does not carry the refusal prefix\n' "$label" >&2
    tail -n 5 "$err" >&2 || true
    fail=$((fail + 1))
    return
  fi
  if ! grep -Fq -- "$expected" "$err"; then
    printf 'FAIL summarizer-negative-%s: stderr does not contain %s\n' "$label" "$expected" >&2
    tail -n 5 "$err" >&2 || true
    fail=$((fail + 1))
    return
  fi
  printf 'PASS summarizer-negative-%s: refused with exit 1 and empty stdout\n' "$label"
}

neg_before=$fail
sed 's/^totals: 2000$/totals: 1999/' "$positive_profile" >"$tmp_dir/neg-totals.prof"
grep -q '^summary: 0$' "$tmp_dir/neg-totals.prof" || {
  printf 'FAIL summarizer-negative-totals: fixture lost summary:0\n' >&2
  fail=$((fail + 1))
}
grep -q '^totals: 1999$' "$tmp_dir/neg-totals.prof" || {
  printf 'FAIL summarizer-negative-totals: fixture totals mutation missing\n' >&2
  fail=$((fail + 1))
}
run_summary_negative totals "$tmp_dir/neg-totals.prof" "does not match parsed self Ir total"

printf '%s\n' 'summary: 0' 'fn=(1) Test' >"$tmp_dir/neg-missing-events.prof"
run_summary_negative missing-events "$tmp_dir/neg-missing-events.prof" "profile has no events: line containing Ir"

cat >"$tmp_dir/neg-no-ir-event.prof" <<'EOF'
positions: instr
events: Dr
summary: 0
fn=(1) Foo
0 100
EOF
run_summary_negative no-ir-event "$tmp_dir/neg-no-ir-event.prof" "events: line does not contain Ir"

cat >"$tmp_dir/neg-no-functions.prof" <<'EOF'
positions: instr
events: Ir
summary: 0
EOF
run_summary_negative no-functions "$tmp_dir/neg-no-functions.prof" "profile contains no fn= function sections"

cat >"$tmp_dir/neg-zero-total.prof" <<'EOF'
positions: instr
events: Ir
fn=(1) Foo
0 0
EOF
run_summary_negative zero-total "$tmp_dir/neg-zero-total.prof" "profile has non-positive self Ir total"

cat >"$tmp_dir/neg-malformed.prof" <<'EOF'
positions: instr
events: Ir
summary: 0
fn=(1) Foo
0 nope
EOF
run_summary_negative malformed "$tmp_dir/neg-malformed.prof" "malformed event count"

pass_if_phase_clean "$neg_before" "summarizer-negatives: totals mismatch, missing events, events without Ir, no functions, zero total, and malformed cost line refused"

# ---------------------------------------------------------------------------
# Phase 5: callgrind gate and option refusal controls.
# ---------------------------------------------------------------------------

gate_before=$fail

run_captured "$tmp_dir/gate-no-valgrind.log" 60 nix develop "path:$PWD" -c bash \
  bench/scripts/run-h1-callgrind.sh --valgrind /nonexistent/valgrind --no-build \
  --out "$tmp_dir/gate-no-valgrind"
if [ "$run_rc" -ne 2 ]; then
  printf 'FAIL callgrind-gate-no-valgrind: exited %d, expected 2\n' "$run_rc" >&2
  tail -n 20 "$tmp_dir/gate-no-valgrind.log" >&2 || true
  fail=$((fail + 1))
elif ! grep -Fq 'FAIL callgrind-tooling-unavailable: valgrind not found (/nonexistent/valgrind)' \
  "$tmp_dir/gate-no-valgrind.log"; then
  printf 'FAIL callgrind-gate-no-valgrind: diagnostic does not name the missing valgrind tool\n' >&2
  tail -n 20 "$tmp_dir/gate-no-valgrind.log" >&2 || true
  fail=$((fail + 1))
elif [ -e "$tmp_dir/gate-no-valgrind" ]; then
  printf 'FAIL callgrind-gate-no-valgrind: created an output directory before the gate refusal\n' >&2
  fail=$((fail + 1))
else
  printf 'PASS callgrind-gate-no-valgrind: exit 2 with FAIL callgrind-tooling-unavailable before build/run\n'
fi

# Exercise the callgrind_control gate independently of whether the host has
# valgrind: the driver only resolves the valgrind tool before reaching this check.
valgrind_stand_in="$(command -v true)"
run_captured "$tmp_dir/gate-no-control.log" 60 nix develop "path:$PWD" -c bash \
  bench/scripts/run-h1-callgrind.sh --valgrind "$valgrind_stand_in" \
  --callgrind-control /nonexistent/callgrind_control \
  --no-build --out "$tmp_dir/gate-no-control"
if [ "$run_rc" -ne 2 ]; then
  printf 'FAIL callgrind-gate-no-control: exited %d, expected 2\n' "$run_rc" >&2
  tail -n 20 "$tmp_dir/gate-no-control.log" >&2 || true
  fail=$((fail + 1))
elif ! grep -Fq 'FAIL callgrind-tooling-unavailable: callgrind_control not found (/nonexistent/callgrind_control)' \
  "$tmp_dir/gate-no-control.log"; then
  printf 'FAIL callgrind-gate-no-control: diagnostic does not name the missing callgrind_control tool\n' >&2
  tail -n 20 "$tmp_dir/gate-no-control.log" >&2 || true
  fail=$((fail + 1))
elif [ -e "$tmp_dir/gate-no-control" ]; then
  printf 'FAIL callgrind-gate-no-control: created an output directory before the gate refusal\n' >&2
  fail=$((fail + 1))
else
  printf 'PASS callgrind-gate-no-control: exit 2 with FAIL callgrind-tooling-unavailable before build/run\n'
fi

run_captured "$tmp_dir/gate-bad-arm.log" 60 nix develop "path:$PWD" -c bash \
  bench/scripts/run-h1-callgrind.sh --arm bogus --no-build --out "$tmp_dir/gate-bad-arm"
if [ "$run_rc" -eq 0 ] || [ "$run_rc" -eq 124 ] || [ "$run_rc" -eq 137 ]; then
  printf 'FAIL callgrind-gate-bad-arm: exited %d, expected a quick nonzero option refusal\n' \
    "$run_rc" >&2
  tail -n 20 "$tmp_dir/gate-bad-arm.log" >&2 || true
  fail=$((fail + 1))
elif ! grep -Fqx -- "FAIL --arm expects h1-single-pinned-buffered or h1-compat, got 'bogus'" "$tmp_dir/gate-bad-arm.log" ||
  ! grep -Fq 'usage: bash bench/scripts/run-h1-callgrind.sh' "$tmp_dir/gate-bad-arm.log"; then
  printf 'FAIL callgrind-gate-bad-arm: missing usage or arm refusal diagnostic\n' >&2
  tail -n 20 "$tmp_dir/gate-bad-arm.log" >&2 || true
  fail=$((fail + 1))
elif grep -Fq 'FAIL callgrind-tooling-unavailable:' "$tmp_dir/gate-bad-arm.log"; then
  printf 'FAIL callgrind-gate-bad-arm: tool gate ran before the arm refusal\n' >&2
  fail=$((fail + 1))
elif [ -e "$tmp_dir/gate-bad-arm" ]; then
  printf 'FAIL callgrind-gate-bad-arm: created an output directory before the option refusal\n' >&2
  fail=$((fail + 1))
else
  printf 'PASS callgrind-gate-bad-arm: nonzero usage refusal before the tool gate\n'
fi

for arm_spec in \
  'h1-single-pinned-buffered:canonical' \
  'h1-shared:legacy'; do
  arm_token="${arm_spec%%:*}"
  arm_label="${arm_spec#*:}"
  arm_gate_log="$tmp_dir/gate-arm-$arm_label.log"
  run_captured "$arm_gate_log" 60 nix develop "path:$PWD" -c bash \
    bench/scripts/run-h1-callgrind.sh --arm "$arm_token" \
    --valgrind /nonexistent/valgrind --no-build --out "$tmp_dir/gate-arm-$arm_label"
  if [ "$run_rc" -ne 2 ]; then
    printf 'FAIL callgrind-arm-gate-%s: exited %d, expected 2\n' "$arm_label" "$run_rc" >&2
    tail -n 20 "$arm_gate_log" >&2 || true
    fail=$((fail + 1))
  elif grep -Fq 'FAIL --arm expects' "$arm_gate_log"; then
    printf 'FAIL callgrind-arm-gate-%s: arm %s was refused before the tool gate\n' "$arm_label" "$arm_token" >&2
    tail -n 20 "$arm_gate_log" >&2 || true
    fail=$((fail + 1))
  elif ! grep -Fq 'FAIL callgrind-tooling-unavailable: valgrind not found (/nonexistent/valgrind)' "$arm_gate_log"; then
    printf 'FAIL callgrind-arm-gate-%s: missing tool-gate refusal for arm %s\n' "$arm_label" "$arm_token" >&2
    tail -n 20 "$arm_gate_log" >&2 || true
    fail=$((fail + 1))
  elif [ -e "$tmp_dir/gate-arm-$arm_label" ]; then
    printf 'FAIL callgrind-arm-gate-%s: created an output directory before the gate refusal\n' "$arm_label" >&2
    fail=$((fail + 1))
  else
    printf 'PASS callgrind-arm-gate-%s: arm %s accepted past option validation and refused at the tool gate\n' "$arm_label" "$arm_token"
  fi
done

pass_if_phase_clean "$gate_before" "callgrind-gate-controls: missing valgrind and callgrind_control exit 2 before build/run; unknown arm refused first; canonical and legacy arms reach the tool gate"

# ---------------------------------------------------------------------------
# Phase 6: actual gated callgrind recipe when host tools are present, or the
# documented gate-refusal branch when any required tool is absent.
# ---------------------------------------------------------------------------

missing_tools=""
for tool in valgrind callgrind_control taskset node python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    missing_tools="${missing_tools:+$missing_tools }$tool"
  fi
done

if [ -n "$missing_tools" ]; then
  recipe_before=$fail
  run_captured "$tmp_dir/callgrind-gated.log" 60 nix develop "path:$PWD" -c bash \
    bench/scripts/run-h1-callgrind.sh --valgrind /nonexistent/valgrind --no-build \
    --out "$tmp_dir/callgrind-gated"
  if [ "$run_rc" -ne 2 ] ||
    ! grep -Fq 'FAIL callgrind-tooling-unavailable:' "$tmp_dir/callgrind-gated.log"; then
    printf 'FAIL callgrind-recipe-gated: missing host tool(s) %s; gate refusal not observed (exit %d)\n' \
      "$missing_tools" "$run_rc" >&2
    tail -n 20 "$tmp_dir/callgrind-gated.log" >&2 || true
    fail=$((fail + 1))
  else
    printf 'PASS callgrind-recipe-gated: host tool(s) absent (%s); documented exit-2 gate refusal asserted\n' \
      "$missing_tools"
  fi
  pass_if_phase_clean "$recipe_before" "callgrind-recipe: documented gate branch"
else
  real_callgrind_control="$(command -v callgrind_control)"
  wrapper_script="$tmp_dir/callgrind_control.wrapper.py"
  wrapper_log="$tmp_dir/callgrind_control.wrapper.log"
  cat >"$wrapper_script" <<EOF
#!/usr/bin/env python3
import os
import sys
import time

LOG_PATH = "$wrapper_log"
REAL = "$real_callgrind_control"
args = sys.argv[1:]
ts_ns = time.monotonic_ns()
with open(LOG_PATH, "a", encoding="utf-8") as handle:
    handle.write("ts_ns=%d %s\\n" % (ts_ns, " ".join(args)))
    handle.flush()
os.execv(REAL, [REAL] + args)
EOF
  chmod +x "$wrapper_script"
  for arm in h1-single-pinned-buffered h1-compat; do
    if [ "$arm" = "h1-single-pinned-buffered" ]; then
      cg_out="$tmp_dir/cg-shared"
      expected_server_bin="bench/.lake/build/bin/bench-serving"
    else
      cg_out="$tmp_dir/cg-compat"
      expected_server_bin="bench/.lake/build/bin/bench-h1-compat"
    fi
    : >"$wrapper_log"
    cg_log="$tmp_dir/callgrind-$arm.log"
    run_captured "$cg_log" 240 nix develop "path:$PWD" -c bash \
      bench/scripts/run-h1-callgrind.sh --arm "$arm" --requests 200 --path /bench \
      --server-cpu 2 --client-cpu 3 --out "$cg_out" --no-build \
      --callgrind-control "$wrapper_script"
    if [ "$run_rc" -ne 0 ]; then
      printf 'FAIL callgrind-recipe-%s: driver exited %d within the 240s bound\n' \
        "$arm" "$run_rc" >&2
      tail -n 40 "$cg_log" >&2 || true
      fail=$((fail + 1))
      continue
    fi

    cg_phase_before=$fail
    cg_meta_keys="timestamp arm server_bin requests path server_cpu client_cpu pinning valgrind_version lean_version node_version uname nproc cpu_model governor profile instrumentation caveat"
    collect_meta cg-meta "$cg_log"
    check_meta_exact "cg-meta-$arm" "$cg_meta_keys"
    require_meta_value "cg-meta-$arm" arm "$arm"
    require_meta_value "cg-meta-$arm" requests "200"
    require_meta_value "cg-meta-$arm" path "/bench"
    require_meta_value "cg-meta-$arm" server_cpu "2"
    require_meta_value "cg-meta-$arm" client_cpu "3"
    require_meta_value "cg-meta-$arm" pinning "taskset -c 2 server; taskset -c 3 client (disjoint)"
    require_meta_value "cg-meta-$arm" server_bin "$expected_server_bin"
    require_meta_value "cg-meta-$arm" profile "$cg_out/callgrind.$arm.out"
    if ! [[ ${meta_val[nproc]:-} =~ ^[1-9][0-9]*$ ]]; then
      printf 'FAIL callgrind-meta-%s: nproc=%s is not a positive integer\n' \
        "$arm" "${meta_val[nproc]:-<missing>}" >&2
      fail=$((fail + 1))
    elif [ -n "$host_nproc" ] && [[ $host_nproc =~ ^[1-9][0-9]*$ ]] &&
      [ "${meta_val[nproc]}" != "$host_nproc" ]; then
      printf 'FAIL callgrind-meta-%s: nproc=%s does not match host nproc %s\n' \
        "$arm" "${meta_val[nproc]}" "$host_nproc" >&2
      fail=$((fail + 1))
    fi
    cg_profile="${meta_val[profile]:-}"
    if [ -z "$cg_profile" ] || [ ! -s "$cg_profile" ]; then
      printf 'FAIL callgrind-meta-%s: profile file is missing or empty at %s\n' \
        "$arm" "${cg_profile:-<missing>}" >&2
      fail=$((fail + 1))
    fi
    instr="${meta_val[instrumentation]:-}"
    case "$instr" in
    *"callgrind_control -i on before GO"*) ;;
    *)
      printf 'FAIL callgrind-meta-%s: instrumentation does not state the -i on before GO window\n' "$arm" >&2
      fail=$((fail + 1))
      ;;
    esac
    case "$instr" in
    *"-i off after DONE"*) ;;
    *)
      printf 'FAIL callgrind-meta-%s: instrumentation does not state the -i off after DONE window\n' "$arm" >&2
      fail=$((fail + 1))
      ;;
    esac
    case "$instr" in
    *"--instr-atstart=no"*) ;;
    *)
      printf 'FAIL callgrind-meta-%s: instrumentation does not state --instr-atstart=no\n' "$arm" >&2
      fail=$((fail + 1))
      ;;
    esac
    case "$instr" in
    *"connection setup and shutdown excluded"*) ;;
    *)
      printf 'FAIL callgrind-meta-%s: instrumentation does not state connection setup and shutdown excluded\n' "$arm" >&2
      fail=$((fail + 1))
      ;;
    esac
    case "${meta_val[caveat]:-}" in
    *"workstation development-loop baselines"*"never asserted"*) ;;
    *)
      printf 'FAIL callgrind-meta-%s: caveat does not carry the workstation-baseline and never-asserted statements\n' "$arm" >&2
      fail=$((fail + 1))
      ;;
    esac

    # Captures.
    cg_client_cap="$cg_out/callgrind.$arm.client.txt"
    cg_server_cap="$cg_out/callgrind.$arm.server.txt"
    if [ ! -s "$cg_client_cap" ]; then
      printf 'FAIL callgrind-recipe-%s: missing or empty client capture\n' "$arm" >&2
      fail=$((fail + 1))
    else
      cap_done_count="$(grep -c '^DONE ' "$cg_client_cap" 2>/dev/null || true)"
      if [ "$cap_done_count" -ne 1 ]; then
        printf 'FAIL callgrind-recipe-%s: client capture has %s DONE rows, expected exactly one\n' \
          "$arm" "$cap_done_count" >&2
        fail=$((fail + 1))
      else
        cap_done="$(grep '^DONE ' "$cg_client_cap" | head -n 1)"
        if [ "$cap_done" != "DONE requests=200 completed=200 errors=0" ] ||
          ! valid_done_row "$cap_done"; then
          printf 'FAIL callgrind-recipe-%s: client capture DONE row is %s\n' "$arm" "$cap_done" >&2
          fail=$((fail + 1))
        fi
      fi
    fi
    if [ ! -s "$cg_server_cap" ]; then
      printf 'FAIL callgrind-recipe-%s: missing or empty server capture\n' "$arm" >&2
      fail=$((fail + 1))
    else
      cap_port_count="$(grep -c '^PORT ' "$cg_server_cap" 2>/dev/null || true)"
      if [ "$cap_port_count" -ne 1 ]; then
        printf 'FAIL callgrind-recipe-%s: server capture has %s PORT lines, expected exactly one\n' \
          "$arm" "$cap_port_count" >&2
        fail=$((fail + 1))
      else
        cap_port_line="$(grep '^PORT ' "$cg_server_cap" | head -n 1)"
        if ! port_line "$cap_port_line" >/dev/null; then
          printf 'FAIL callgrind-recipe-%s: server capture has an invalid PORT line %s\n' \
            "$arm" "$cap_port_line" >&2
          fail=$((fail + 1))
        fi
      fi
    fi

    # Observed boundary events (cg-event) and wrapper instrumentation window.
    cg_events_file="$tmp_dir/cg-events-$arm.txt"
    grep '^cg-event ' "$cg_log" >"$cg_events_file" 2>/dev/null || true
    cg_event_lines=()
    mapfile -t cg_event_lines <"$cg_events_file"
    event_n=${#cg_event_lines[@]}
    declare -A event_ts=()
    expected_event_names=(ready instrument_on go done_validated instrument_off client_stdin_closed client_exit server_stdin_closed server_exit)
    if [ "$event_n" -ne 9 ]; then
      printf 'FAIL callgrind-events-%s: %d cg-event rows, expected exactly 9\n' "$arm" "$event_n" >&2
      fail=$((fail + 1))
    fi
    event_parse_count=$event_n
    if [ "$event_parse_count" -gt 9 ]; then
      event_parse_count=9
    fi
    prev_event_ts=""
    for ((i = 0; i < event_parse_count; i++)); do
      e_line="${cg_event_lines[$i]}"
      if ! e_fields="$(cg_event_fields "$e_line")"; then
        printf 'FAIL callgrind-events-%s: malformed cg-event row: %s\n' "$arm" "$e_line" >&2
        fail=$((fail + 1))
        continue
      fi
      read -r e_seq e_name e_ts <<<"$e_fields"
      expected_seq=$((i + 1))
      expected_name="${expected_event_names[$i]}"
      if [ "$e_seq" -ne "$expected_seq" ] || [ "$e_name" != "$expected_name" ]; then
        printf 'FAIL callgrind-events-%s: row %d is seq=%s name=%s, expected seq=%s name=%s\n' \
          "$arm" "$expected_seq" "$e_seq" "$e_name" "$expected_seq" "$expected_name" >&2
        fail=$((fail + 1))
      fi
      if [ -n "$prev_event_ts" ] && [ "$e_ts" -lt "$prev_event_ts" ]; then
        printf 'FAIL callgrind-events-%s: ts_ns decreases at seq=%s (%s < %s)\n' \
          "$arm" "$e_seq" "$e_ts" "$prev_event_ts" >&2
        fail=$((fail + 1))
      fi
      prev_event_ts="$e_ts"
      event_ts[$e_name]="$e_ts"
    done

    wrapper_lines_file="$tmp_dir/cg-wrapper-$arm.txt"
    cp "$wrapper_log" "$wrapper_lines_file" 2>/dev/null || : >"$wrapper_lines_file"
    wrapper_lines=()
    mapfile -t wrapper_lines <"$wrapper_lines_file"
    wrapper_n=${#wrapper_lines[@]}
    on_ts=""
    on_pid=""
    off_ts=""
    off_pid=""
    if [ "$wrapper_n" -ne 2 ]; then
      printf 'FAIL callgrind-wrapper-%s: wrapper log has %d rows, expected exactly two (-i on then -i off)\n' \
        "$arm" "$wrapper_n" >&2
      fail=$((fail + 1))
    fi
    if [ "$wrapper_n" -ge 1 ]; then
      if ! w_fields="$(wrapper_log_fields "${wrapper_lines[0]}")"; then
        printf 'FAIL callgrind-wrapper-%s: malformed wrapper row 1: %s\n' \
          "$arm" "${wrapper_lines[0]}" >&2
        fail=$((fail + 1))
      else
        read -r on_ts on_action on_pid <<<"$w_fields"
        if [ "$on_action" != "on" ]; then
          printf 'FAIL callgrind-wrapper-%s: wrapper row 1 is -i %s, expected -i on\n' \
            "$arm" "$on_action" >&2
          fail=$((fail + 1))
        fi
      fi
    fi
    if [ "$wrapper_n" -ge 2 ]; then
      if ! w_fields="$(wrapper_log_fields "${wrapper_lines[1]}")"; then
        printf 'FAIL callgrind-wrapper-%s: malformed wrapper row 2: %s\n' \
          "$arm" "${wrapper_lines[1]}" >&2
        fail=$((fail + 1))
      else
        read -r off_ts off_action off_pid <<<"$w_fields"
        if [ "$off_action" != "off" ]; then
          printf 'FAIL callgrind-wrapper-%s: wrapper row 2 is -i %s, expected -i off\n' \
            "$arm" "$off_action" >&2
          fail=$((fail + 1))
        fi
      fi
    fi
    if [ -n "$on_pid" ] && [ -n "$off_pid" ] && [ "$on_pid" -ne "$off_pid" ]; then
      printf 'FAIL callgrind-wrapper-%s: wrapper on pid %s and off pid %s differ, expected the same server pid\n' \
        "$arm" "$on_pid" "$off_pid" >&2
      fail=$((fail + 1))
    fi

    ready_ts="${event_ts[ready]:-}"
    instrument_on_ts="${event_ts[instrument_on]:-}"
    done_validated_ts="${event_ts[done_validated]:-}"
    instrument_off_ts="${event_ts[instrument_off]:-}"
    if [ -z "$on_ts" ] || [ -z "$ready_ts" ] || [ -z "$instrument_on_ts" ]; then
      printf 'FAIL callgrind-window-%s: cannot assert wrapper -i on interval because on timestamp or cg-event ready/instrument_on timestamp is missing\n' \
        "$arm" >&2
      fail=$((fail + 1))
    elif [ "$ready_ts" -gt "$on_ts" ] || [ "$on_ts" -gt "$instrument_on_ts" ]; then
      printf 'FAIL callgrind-window-%s: wrapper -i on ts_ns=%s is outside [ready=%s, instrument_on=%s]\n' \
        "$arm" "$on_ts" "$ready_ts" "$instrument_on_ts" >&2
      fail=$((fail + 1))
    fi
    if [ -z "$off_ts" ] || [ -z "$done_validated_ts" ] || [ -z "$instrument_off_ts" ]; then
      printf 'FAIL callgrind-window-%s: cannot assert wrapper -i off interval because off timestamp or cg-event done_validated/instrument_off timestamp is missing\n' \
        "$arm" >&2
      fail=$((fail + 1))
    elif [ "$done_validated_ts" -gt "$off_ts" ] || [ "$off_ts" -gt "$instrument_off_ts" ]; then
      printf 'FAIL callgrind-window-%s: wrapper -i off ts_ns=%s is outside [done_validated=%s, instrument_off=%s]\n' \
        "$arm" "$off_ts" "$done_validated_ts" "$instrument_off_ts" >&2
      fail=$((fail + 1))
    fi
    if [ "$event_n" -eq 9 ]; then
      chain_ok=1
      chain_prev=""
      for chain_name in instrument_off client_stdin_closed client_exit server_stdin_closed server_exit; do
        chain_ts="${event_ts[$chain_name]:-}"
        if [ -z "$chain_ts" ]; then
          chain_ok=0
          break
        fi
        if [ -n "$chain_prev" ] && [ "$chain_ts" -lt "$chain_prev" ]; then
          chain_ok=0
        fi
        chain_prev="$chain_ts"
      done
      if [ "$chain_ok" -ne 1 ]; then
        printf 'FAIL callgrind-window-%s: cg-event chain instrument_off -> client_stdin_closed -> client_exit -> server_stdin_closed -> server_exit is missing or not nondecreasing\n' \
          "$arm" >&2
        fail=$((fail + 1))
      fi
    fi

    # Summary block: shape, order, bindings, and relations.
    cg_summary_file="$tmp_dir/summary-$arm.txt"
    grep '^cg ' "$cg_log" >"$cg_summary_file" 2>/dev/null || true
    mapfile -t cg_lines <"$cg_summary_file"
    cg_n=${#cg_lines[@]}
    ir_total=""
    cg_alloc_calls=""
    cg_alloc_ir=""
    cg_total_calls=""
    cg_edges=""
    if [ "$cg_n" -lt 9 ]; then
      printf 'FAIL callgrind-summary-%s: %d cg rows, expected the full summary block\n' \
        "$arm" "$cg_n" >&2
      fail=$((fail + 1))
    else
      line="${cg_lines[0]}"
      if ! fields="$(cg_ir_fields "$line")"; then
        printf 'FAIL callgrind-summary-%s: malformed cg Ir row: %s\n' "$arm" "$line" >&2
        fail=$((fail + 1))
      else
        read -r ir_total cg_requests cg_ir_per_req <<<"$fields"
        if [ "$cg_requests" -ne 200 ]; then
          printf 'FAIL callgrind-summary-%s: cg Ir requests=%s, expected 200\n' \
            "$arm" "$cg_requests" >&2
          fail=$((fail + 1))
        fi
        if [ "$ir_total" -le 0 ]; then
          printf 'FAIL callgrind-summary-%s: cg Ir total=%s, expected positive\n' \
            "$arm" "$ir_total" >&2
          fail=$((fail + 1))
        fi
        if ! valid_rate_1dp "$ir_total" "$cg_requests" "$cg_ir_per_req"; then
          printf 'FAIL callgrind-summary-%s: ir_per_req=%s does not match total=%s/requests=%s\n' \
            "$arm" "$cg_ir_per_req" "$ir_total" "$cg_requests" >&2
          fail=$((fail + 1))
        fi
      fi

      cat_names=(http runtime alloc system other)
      cat_ir_sum=0
      shares=()
      for i in 0 1 2 3 4; do
        line="${cg_lines[$((1 + i))]}"
        if ! fields="$(cg_category_fields "$line")"; then
          printf 'FAIL callgrind-summary-%s: malformed category row at slot %d: %s\n' \
            "$arm" "$((i + 1))" "$line" >&2
          fail=$((fail + 1))
          continue
        fi
        read -r cname cir cshare <<<"$fields"
        if [ "$cname" != "${cat_names[$i]}" ]; then
          printf 'FAIL callgrind-summary-%s: category slot %d is %s, expected %s\n' \
            "$arm" "$((i + 1))" "$cname" "${cat_names[$i]}" >&2
          fail=$((fail + 1))
        fi
        cat_ir_sum=$((cat_ir_sum + cir))
        shares+=("$cshare")
        if [ -n "$ir_total" ] && [ "$ir_total" -gt 0 ]; then
          if ! valid_share_pct "$cir" "$ir_total" "$cshare"; then
            printf 'FAIL callgrind-summary-%s: %s share_pct=%s does not match ir=%s/total=%s\n' \
              "$arm" "$cname" "$cshare" "$cir" "$ir_total" >&2
            fail=$((fail + 1))
          fi
        fi
      done
      if [ -n "$ir_total" ] && [ "$cat_ir_sum" -ne "$ir_total" ]; then
        printf 'FAIL callgrind-summary-%s: category Ir sum %s does not equal total %s\n' \
          "$arm" "$cat_ir_sum" "$ir_total" >&2
        fail=$((fail + 1))
      fi
      if [ "${#shares[@]}" -eq 5 ] && ! shares_sum_ok "${shares[@]}"; then
        printf 'FAIL callgrind-summary-%s: category share_pct sum is not approximately 100\n' "$arm" >&2
        fail=$((fail + 1))
      fi

      line="${cg_lines[6]}"
      if ! fields="$(cg_alloc_fields "$line")"; then
        printf 'FAIL callgrind-summary-%s: malformed cg alloc row: %s\n' "$arm" "$line" >&2
        fail=$((fail + 1))
      else
        read -r cg_alloc_calls cg_alloc_ir cg_alloc_ipr <<<"$fields"
        if ! valid_rate_1dp "$cg_alloc_ir" 200 "$cg_alloc_ipr"; then
          printf 'FAIL callgrind-summary-%s: alloc ir_per_req=%s does not match ir=%s/requests=200\n' \
            "$arm" "$cg_alloc_ipr" "$cg_alloc_ir" >&2
          fail=$((fail + 1))
        fi
        if [ -n "$ir_total" ] && [ "$cg_alloc_ir" -gt "$ir_total" ]; then
          printf 'FAIL callgrind-summary-%s: alloc ir=%s exceeds total=%s\n' \
            "$arm" "$cg_alloc_ir" "$ir_total" >&2
          fail=$((fail + 1))
        fi
      fi

      alloc_rows_file="$tmp_dir/alloc-symbols-$arm.txt"
      : >"$alloc_rows_file"
      alloc_row_count=0
      idx=7
      while [ "$idx" -lt "$cg_n" ]; do
        line="${cg_lines[$idx]}"
        case "$line" in
        "cg alloc-symbol "*) ;;
        *) break ;;
        esac
        if ! fields="$(cg_alloc_symbol_fields "$line")"; then
          printf 'FAIL callgrind-summary-%s: malformed cg alloc-symbol row: %s\n' \
            "$arm" "$line" >&2
          fail=$((fail + 1))
        else
          read -r sym c_sym_calls c_sym_ir <<<"$fields"
          alloc_row_count=$((alloc_row_count + 1))
          if [ "$alloc_row_count" -gt 10 ]; then
            printf 'FAIL callgrind-summary-%s: more than 10 alloc-symbol rows\n' "$arm" >&2
            fail=$((fail + 1))
          fi
          printf '%s %s %s\n' "$c_sym_calls" "$c_sym_ir" "$sym" >>"$alloc_rows_file"
          if [ -n "$cg_alloc_ir" ] && [ "$c_sym_ir" -gt "$cg_alloc_ir" ]; then
            printf 'FAIL callgrind-summary-%s: alloc-symbol %s ir=%s exceeds alloc ir=%s\n' \
              "$arm" "$sym" "$c_sym_ir" "$cg_alloc_ir" >&2
            fail=$((fail + 1))
          fi
          if [ -n "$cg_alloc_calls" ] && [ "$c_sym_calls" -gt "$cg_alloc_calls" ]; then
            printf 'FAIL callgrind-summary-%s: alloc-symbol %s calls=%s exceeds alloc calls=%s\n' \
              "$arm" "$sym" "$c_sym_calls" "$cg_alloc_calls" >&2
            fail=$((fail + 1))
          fi
        fi
        idx=$((idx + 1))
      done
      if [ -s "$alloc_rows_file" ]; then
        violation="$(symbol_order_violation "$alloc_rows_file")"
        if [ -n "$violation" ]; then
          printf 'FAIL callgrind-summary-%s: alloc-symbol rows are not sorted (%s)\n' \
            "$arm" "$violation" >&2
          fail=$((fail + 1))
        fi
      fi

      if [ "$idx" -ge "$cg_n" ]; then
        printf 'FAIL callgrind-summary-%s: missing cg call row\n' "$arm" >&2
        fail=$((fail + 1))
      else
        line="${cg_lines[$idx]}"
        if ! fields="$(cg_call_fields "$line")"; then
          printf 'FAIL callgrind-summary-%s: malformed cg call row: %s\n' "$arm" "$line" >&2
          fail=$((fail + 1))
        else
          read -r cg_total_calls cg_edges <<<"$fields"
          if [ "$cg_total_calls" -le 0 ] || [ "$cg_edges" -le 0 ]; then
            printf 'FAIL callgrind-summary-%s: cg call total_calls=%s edges=%s, expected positive values\n' \
              "$arm" "$cg_total_calls" "$cg_edges" >&2
            fail=$((fail + 1))
          fi
          if [ -n "$cg_alloc_calls" ] && [ "$cg_alloc_calls" -gt "$cg_total_calls" ]; then
            printf 'FAIL callgrind-summary-%s: alloc calls=%s exceed total_calls=%s\n' \
              "$arm" "$cg_alloc_calls" "$cg_total_calls" >&2
            fail=$((fail + 1))
          fi
        fi
        idx=$((idx + 1))
        call_rows_file="$tmp_dir/call-symbols-$arm.txt"
        : >"$call_rows_file"
        call_row_count=0
        while [ "$idx" -lt "$cg_n" ]; do
          line="${cg_lines[$idx]}"
          if ! fields="$(cg_call_symbol_fields "$line")"; then
            printf 'FAIL callgrind-summary-%s: malformed or unexpected cg row: %s\n' \
              "$arm" "$line" >&2
            fail=$((fail + 1))
          else
            read -r sym c_sym_calls c_sym_ir <<<"$fields"
            call_row_count=$((call_row_count + 1))
            if [ "$call_row_count" -gt 10 ]; then
              printf 'FAIL callgrind-summary-%s: more than 10 call-symbol rows\n' "$arm" >&2
              fail=$((fail + 1))
            fi
            printf '%s %s %s\n' "$c_sym_calls" "$c_sym_ir" "$sym" >>"$call_rows_file"
            if [ -n "$ir_total" ] && [ "$c_sym_ir" -gt "$ir_total" ]; then
              printf 'FAIL callgrind-summary-%s: call-symbol %s ir=%s exceeds total=%s\n' \
                "$arm" "$sym" "$c_sym_ir" "$ir_total" >&2
              fail=$((fail + 1))
            fi
            if [ -n "$cg_total_calls" ] && [ "$c_sym_calls" -gt "$cg_total_calls" ]; then
              printf 'FAIL callgrind-summary-%s: call-symbol %s calls=%s exceeds total_calls=%s\n' \
                "$arm" "$sym" "$c_sym_calls" "$cg_total_calls" >&2
              fail=$((fail + 1))
            fi
          fi
          idx=$((idx + 1))
        done
        if [ "$call_row_count" -lt 1 ] || [ "$call_row_count" -gt 10 ]; then
          printf 'FAIL callgrind-summary-%s: %d call-symbol rows, expected 1..10\n' \
            "$arm" "$call_row_count" >&2
          fail=$((fail + 1))
        fi
        if [ -s "$call_rows_file" ]; then
          violation="$(symbol_order_violation "$call_rows_file")"
          if [ -n "$violation" ]; then
            printf 'FAIL callgrind-summary-%s: call-symbol rows are not sorted (%s)\n' \
              "$arm" "$violation" >&2
            fail=$((fail + 1))
          fi
        fi
      fi
    fi

    pass_if_phase_clean "$cg_phase_before" "callgrind-recipe-$arm: exit 0, 18 bound cg-meta keys, client/server captures, cg Ir/category/alloc/call shape and relations"
  done
fi

exit "$fail"
