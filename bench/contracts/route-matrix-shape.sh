#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the reader-facing route matrix, glossary, count conventions,
# old-to-new mapping, compatibility policy, LeanIn upstream mapping, and
# historical-row annotation policy are present across the server, repository,
# and benchmark documents.
#
# Actor: a reader of README.md, AGENTS.md, the package READMEs,
# docs/PERFORMANCE.md, and bench/scripts/H1-VERIFICATION.md.
# Boundary: the documents' bytes — headings, glossary definitions, route and
# handler tables, mapping tables, compatibility policy, annotations, and
# absence guards. Nothing else is reached.
# Outcome: packages/http-server-leanin/README.md carries the canonical route
# matrix, glossary, count conventions, dispatch-separated note, handler/type
# table, old-to-new mapping tables, compatibility/deprecation policy, LeanIn
# upstream primitive/semantics mapping including the package servePinned versus
# Runtime.servePinned distinction, the upstream-issue decision, and the
# historical-row annotation policy; README.md, AGENTS.md, docs/PERFORMANCE.md,
# and bench/scripts/H1-VERIFICATION.md carry the pointers and facts; the
# transport READMEs carry the updated client-facade mode vocabulary or no
# matching benchmark passage; and every checked document is free of forbidden
# process vocabulary, local paths, escape artifacts, and follow-on item names.
# Run from the repository root.
set -u

fail=0
package_readme='packages/http-server-leanin/README.md'
root_readme='README.md'
agents='AGENTS.md'
performance='docs/PERFORMANCE.md'
h1_verification='bench/scripts/H1-VERIFICATION.md'
transport_leanin='packages/transport-leanin/README.md'
transport_std='packages/transport-std/README.md'

for doc_file in \
  "$package_readme" "$root_readme" "$agents" "$performance" "$h1_verification" \
  "$transport_leanin" "$transport_std"; do
  if [ ! -f "$doc_file" ]; then
    printf 'FAIL setup: %s does not exist\n' "$doc_file" >&2
    exit 1
  fi
done

# --- Absence detectors and their same-run controls ---
control_tmp="$(mktemp -d)"
cleanup_control_tmp() {
  rm -rf -- "$control_tmp"
}
trap cleanup_control_tmp EXIT
control_clean="$control_tmp/clean.md"
cp -- "$package_readme" "$control_clean"
control_fail=0

guard_process_vocab() {
  local path="$1"
  sed 's/(#232 S2)/(#232)/g' "$path" |
    grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'
}
guard_plan_vocab() {
  local path="$1"
  # The upstream LeanIn issue label "(#232 S2)" and the telemetry contract row prefixes
  # "CP-S1"/"CP-S2" are repository facts, not plan ids.
  sed -E 's/\(#232 S2\)/(#232)/g; s/CP-S[12](-[A-Za-z0-9-]+)?/CP/g' "$path" |
    grep -qE '\b(W13|S1|S2|S3b|S3|S4)\b'
}
guard_local_home_path() {
  grep -qF -- '/home/maren' "$1"
}
guard_dag_v023_path() {
  grep -qF -- 'dag-v023' "$1"
}
guard_scratch_path() {
  grep -qF -- 'scratch/' "$1"
}
guard_escape_artifacts() {
  grep -qF -e '\u2014' -e '\u2192' "$1"
}
guard_follow_on_item_names() {
  grep -qE '\bB[345]\b|#19[234]' "$1"
}
guard_transport_std_bench() {
  grep -qE 'bench-serving|--mode (h1|h2)-|h1-shared|h2-serve|h2-shared|h2-inline' "$1"
}

check_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
  if ! "$detector" "$dirty"; then
    printf 'FAIL self-control: %s detector did not reject dirty text\n' "$name" >&2
    ok=0
  fi
  if "$detector" "$clean"; then
    printf 'FAIL self-control: %s detector rejected clean text\n' "$name" >&2
    ok=0
  fi
  if [ "$ok" -eq 0 ]; then
    control_fail=1
    return 0
  fi
  printf 'PASS self-control: %s detector rejects dirty and accepts clean\n' "$name"
}

cp -- "$control_clean" "$control_tmp/dirty-process-vocab.md"
printf '\nplanner\n' >>"$control_tmp/dirty-process-vocab.md"
check_absence_control process-vocabulary guard_process_vocab "$control_tmp/dirty-process-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-plan-vocab.md"
printf '\nW13\n' >>"$control_tmp/dirty-plan-vocab.md"
check_absence_control plan-vocabulary guard_plan_vocab "$control_tmp/dirty-plan-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-local-path.md"
printf '\n/home/maren/example\n' >>"$control_tmp/dirty-local-path.md"
check_absence_control local-machine-path guard_local_home_path "$control_tmp/dirty-local-path.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-dag-v023.md"
printf '\ndag-v023\n' >>"$control_tmp/dirty-dag-v023.md"
check_absence_control dag-v023-path guard_dag_v023_path "$control_tmp/dirty-dag-v023.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-scratch.md"
printf '\nscratch/example\n' >>"$control_tmp/dirty-scratch.md"
check_absence_control scratch-path guard_scratch_path "$control_tmp/dirty-scratch.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-u2014.md"
printf '%s\n' '\u2014' >>"$control_tmp/dirty-u2014.md"
check_absence_control escape-artifact-u2014 guard_escape_artifacts "$control_tmp/dirty-u2014.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-u2192.md"
printf '%s\n' '\u2192' >>"$control_tmp/dirty-u2192.md"
check_absence_control escape-artifact-u2192 guard_escape_artifacts "$control_tmp/dirty-u2192.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-item.md"
printf '\nB3\n' >>"$control_tmp/dirty-follow-on-item.md"
check_absence_control follow-on-item-name guard_follow_on_item_names "$control_tmp/dirty-follow-on-item.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-issue.md"
printf '\n#193\n' >>"$control_tmp/dirty-follow-on-issue.md"
check_absence_control follow-on-issue-ref guard_follow_on_item_names "$control_tmp/dirty-follow-on-issue.md" "$control_clean"

printf 'TransportStd README has no benchmark passage.\n' >"$control_tmp/clean-transport-std.md"
printf 'bench-serving --mode h1-shared\n' >"$control_tmp/dirty-transport-std.md"
check_absence_control transport-std-bench-passage guard_transport_std_bench \
  "$control_tmp/dirty-transport-std.md" "$control_tmp/clean-transport-std.md"

if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: absence detector control failed\n' >&2
  exit 1
fi

require_file_fact() {
  local file="$1" group="$2" name="$3" text="$4"
  if ! grep -qF -- "$text" "$file"; then
    printf 'FAIL %s: missing %s in %s (%s)\n' "$group" "$name" "$file" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_file_match() {
  local file="$1" group="$2" name="$3" regex="$4"
  if ! grep -qE -- "$regex" "$file"; then
    printf 'FAIL %s: missing %s in %s (pattern %s)\n' "$group" "$name" "$file" "$regex" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_file_line() {
  local file="$1" group="$2" name="$3" line="$4"
  if ! grep -Fqx -- "$line" "$file"; then
    printf 'FAIL %s: missing exact line %s in %s (%s)\n' "$group" "$name" "$file" "$line" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line() {
  local file="$1" group="$2" name="$3" first="$4" second="$5"
  if ! awk -v a="$first" -v b="$second" 'index($0, a) && index($0, b) {found=1; exit} END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s and %s)\n' "$group" "$name" "$file" "$first" "$second" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line3() {
  local file="$1" group="$2" name="$3" first="$4" second="$5" third="$6"
  if ! awk -v a="$first" -v b="$second" -v c="$third" 'index($0, a) && index($0, b) && index($0, c) {found=1; exit} END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s, %s and %s)\n' "$group" "$name" "$file" "$first" "$second" "$third" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line_ident() {
  local file="$1" group="$2" name="$3" ident="$4" token="$5"
  if ! awk -v a="$ident" -v b="$token" '
    {
      line = $0
      if (index(line, b) == 0) next
      start = 1
      len = length(a)
      while (start <= length(line)) {
        p = index(substr(line, start), a)
        if (p == 0) break
        pos = start + p - 1
        before = (pos == 1) ? "" : substr(line, pos - 1, 1)
        after = substr(line, pos + len, 1)
        if (before !~ /[A-Za-z0-9_]/ && after !~ /[A-Za-z0-9_]/) {found=1; exit}
        start = pos + 1
      }
    }
    END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s and %s)\n' "$group" "$name" "$file" "$ident" "$token" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

# --- Markdown table parser and table-cell assertions ---
table_dir="$control_tmp/tables"
mkdir -p "$table_dir"

md_table_extract() {
  # $1 = file, $2 = header labels joined by `|`, $3 = output TSV.
  # Splits header/separator/rows on pipes outside inline code, maps columns by
  # header cell label, normalizes whitespace, and emits rows in label order.
  local file="$1" labels="$2" out="$3"
  awk -v labels="$labels" '
    function trim_norm(s) {
      gsub(/^[ \t\r]+|[ \t\r]+$/, "", s)
      gsub(/[ \t\r]+/, " ", s)
      return s
    }
    function split_md_row(line, cells,   i, ch, cur, in_code, n) {
      n = 0; cur = ""; in_code = 0
      for (i = 1; i <= length(line); i++) {
        ch = substr(line, i, 1)
        if (ch == "`") { in_code = !in_code; cur = cur ch; continue }
        if (ch == "|" && !in_code) { n++; cells[n] = trim_norm(cur); cur = ""; continue }
        cur = cur ch
      }
      n++; cells[n] = trim_norm(cur)
      if (n > 0 && cells[1] == "") { for (i = 1; i < n; i++) cells[i] = cells[i + 1]; n-- }
      if (n > 0 && cells[n] == "") n--
      return n
    }
    BEGIN {
      nlab = split(labels, lab, "|")
      for (i = 1; i <= nlab; i++) lab[i] = trim_norm(lab[i])
      state = 0; found = 0
    }
    {
      line = $0
      if (state == 0) {
        if (line !~ /^\|/) next
        n = split_md_row(line, c)
        if (n != nlab) next
        ok = 1
        for (i = 1; i <= nlab; i++) {
          hits = 0
          for (j = 1; j <= n; j++) {
            if (trim_norm(c[j]) == lab[i]) { colmap[i] = j; hits++ }
          }
          if (hits != 1) ok = 0
        }
        if (ok) state = 1
        next
      }
      if (state == 1) {
        if (line !~ /^\|/) { state = 0; next }
        n = split_md_row(line, c)
        if (n != nlab) { state = 0; next }
        sep = 1
        for (i = 1; i <= n; i++) if (c[i] !~ /^:?-+:?$/) sep = 0
        if (!sep) { state = 0; next }
        state = 2; found = 1
        next
      }
      if (state == 2) {
        if (line !~ /^\|/) { state = 3; next }
        n = split_md_row(line, c)
        out = ""
        for (i = 1; i <= nlab; i++) {
          v = (colmap[i] <= n) ? c[colmap[i]] : ""
          out = (i == 1) ? v : out "\t" v
        }
        print out
      }
    }
    END { exit(found ? 0 : 1) }
  ' "$file" >"$out"
}

cell_scalar() {
  local s="$1"
  if [ "${#s}" -ge 2 ] && [ "${s:0:1}" = '`' ] && [ "${s: -1}" = '`' ]; then
    local inner="${s:1:${#s}-2}"
    if [[ $inner != *'`'* ]]; then
      s="$inner"
    fi
  fi
  printf '%s' "$s"
}

table_find_unique_row() {
  local tsv="$1" col="$2" value="$3"
  awk -F'\t' -v col="$col" -v val="$value" '
    function scalar(s) {
      gsub(/^[ \t]+|[ \t]+$/, "", s)
      if (s ~ /^`[^`]*`$/) s = substr(s, 2, length(s) - 2)
      return s
    }
    scalar($col) == val { count++; line = $0 }
    END { if (count == 1) { print line; exit 0 } exit 1 }
  ' "$tsv"
}

table_row_cell() {
  local tsv="$1" key_col="$2" key_val="$3" val_col="$4" row
  row="$(table_find_unique_row "$tsv" "$key_col" "$key_val")" || return 1
  printf '%s' "$row" | awk -F'\t' -v c="$val_col" '{print $c}'
}

cell_has_ident() {
  awk -v hay="$1" -v needle="$2" 'BEGIN {
    if (needle == "") exit 1
    n = length(needle)
    start = 1
    while (start <= length(hay)) {
      p = index(substr(hay, start), needle)
      if (p == 0) exit 1
      pos = start + p - 1
      before = (pos == 1) ? "" : substr(hay, pos - 1, 1)
      after = substr(hay, pos + n, 1)
      if (before !~ /[A-Za-z0-9_.-]/ && after !~ /[A-Za-z0-9_.-]/) exit 0
      start = pos + 1
    }
    exit 1
  }'
}

table_col_unique_ok() {
  local tsv="$1" col="$2"
  awk -F'\t' -v col="$col" '
    function scalar(s) {
      gsub(/^[ \t]+|[ \t]+$/, "", s)
      if (s ~ /^`[^`]*`$/) s = substr(s, 2, length(s) - 2)
      return s
    }
    { v = scalar($col); if (v == "" || v in seen) bad = 1; seen[v] = 1 }
    END { exit(bad ? 1 : 0) }
  ' "$tsv"
}

table_relation_ok() {
  local tsv="$1" key_col="$2" key_val="$3" val_col="$4" val_val="$5" cell
  cell="$(table_row_cell "$tsv" "$key_col" "$key_val" "$val_col")" || return 1
  [ "$(cell_scalar "$cell")" = "$val_val" ]
}

table_cell_ident_ok() {
  local tsv="$1" key_col="$2" key_val="$3" val_col="$4" token="$5" cell
  cell="$(table_row_cell "$tsv" "$key_col" "$key_val" "$val_col")" || return 1
  cell_has_ident "$cell" "$token"
}

table_cell_text_ok() {
  local tsv="$1" key_col="$2" key_val="$3" val_col="$4" text="$5" cell
  cell="$(table_row_cell "$tsv" "$key_col" "$key_val" "$val_col")" || return 1
  [[ $cell == *"$text"* ]]
}

table_axes_ok() {
  local tsv="$1" key_val="$2" expected="$3" cell i seg e
  cell="$(table_row_cell "$tsv" 1 "$key_val" 2)" || return 1
  local -a segs=() exp=()
  IFS='/' read -r -a segs <<<"$cell"
  read -r -a exp <<<"$expected"
  [ "${#exp[@]}" -eq 4 ] || return 1
  [ "${#segs[@]}" -ge 4 ] || return 1
  for ((i = 0; i < 4; i++)); do
    seg="${segs[$i]}"
    seg="${seg#"${seg%%[![:space:]]*}"}"
    seg="${seg%"${seg##*[![:space:]]}"}"
    while [[ $seg == *'  '* ]]; do seg="${seg//  / }"; done
    if [ "$i" -lt 3 ]; then
      [ "$(cell_scalar "$seg")" = "${exp[$i]}" ] || return 1
    else
      e="${exp[$i]}"
      [[ $seg == "$e" || $seg == "$e "* || $seg == "$e+"* ]] || return 1
    fi
  done
  return 0
}

require_table_cell_equals() {
  local tsv="$1" group="$2" name="$3" key_col="$4" key_val="$5" val_col="$6" val_val="$7"
  if ! table_relation_ok "$tsv" "$key_col" "$key_val" "$val_col" "$val_val"; then
    printf 'FAIL %s: table cell relation %s in %s (col %s = %s requires col %s = %s)\n' \
      "$group" "$name" "$tsv" "$key_col" "$key_val" "$val_col" "$val_val" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

require_table_cell_ident() {
  local tsv="$1" group="$2" name="$3" key_col="$4" key_val="$5" val_col="$6" token="$7"
  if ! table_cell_ident_ok "$tsv" "$key_col" "$key_val" "$val_col" "$token"; then
    printf 'FAIL %s: table cell ident %s in %s (col %s = %s requires token %s in col %s)\n' \
      "$group" "$name" "$tsv" "$key_col" "$key_val" "$token" "$val_col" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

require_table_cell_text() {
  local tsv="$1" group="$2" name="$3" key_col="$4" key_val="$5" val_col="$6" text="$7"
  if ! table_cell_text_ok "$tsv" "$key_col" "$key_val" "$val_col" "$text"; then
    printf 'FAIL %s: table cell text %s in %s (col %s = %s requires %s in col %s)\n' \
      "$group" "$name" "$tsv" "$key_col" "$key_val" "$text" "$val_col" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

require_table_axes() {
  local tsv="$1" group="$2" name="$3" key_val="$4" expected="$5"
  if ! table_axes_ok "$tsv" "$key_val" "$expected"; then
    printf 'FAIL %s: table axes %s in %s (row %s requires ordered axes %s)\n' \
      "$group" "$name" "$tsv" "$key_val" "$expected" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

require_table_col_unique() {
  local tsv="$1" group="$2" name="$3" col="$4"
  if ! table_col_unique_ok "$tsv" "$col"; then
    printf 'FAIL %s: table column %s not unique or nonempty in %s (%s)\n' \
      "$group" "$col" "$tsv" "$name" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

# --- Same-run Markdown table parser controls ---
parser_control_fail=0
pc_fail=0
expect_parser_control() {
  local desc="$1" expectation="$2" status="$3"
  if [ "$expectation" = pass ]; then
    if [ "$status" -ne 0 ]; then
      printf 'FAIL self-control: %s expected pass but failed\n' "$desc" >&2
      pc_fail=1
    fi
  else
    if [ "$status" -eq 0 ]; then
      printf 'FAIL self-control: %s expected rejection but passed\n' "$desc" >&2
      pc_fail=1
    fi
  fi
}

# Route-matrix table class: clean, swapped canonical/old cells, wrong axis order,
# and an old alias moved out of the old-name cell.
pc_fail=0
cat >"$table_dir/routes-clean.md" <<'EOF'
| Canonical route | Axes (protocol / topology / placement / contract) | Count / acceptor convention | Old name (alias) |
| --- | --- | --- | --- |
| `HttpServerLeanin.serveH1SinglePinnedStreaming` | h1 / single / pinned / streaming | 1 acceptor on the caller-owned `CarrierLoop` + worker `0` on that same loop; n = 1 | `HttpServerLeanin.serveSinglePinnedStreaming` |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` | h1 / carrier-group / pinned / streaming | p workers = p carriers = p acceptors; one acceptor on each worker/carrier | `HttpServerLeanin.serve` |
EOF
if md_table_extract "$table_dir/routes-clean.md" \
  'Canonical route|Axes (protocol / topology / placement / contract)|Count / acceptor convention|Old name (alias)' \
  "$table_dir/routes-clean.tsv"; then
  table_relation_ok "$table_dir/routes-clean.tsv" 1 \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 4 'HttpServerLeanin.serveSinglePinnedStreaming'
  expect_parser_control route-matrix-clean-relation pass "$?"
  table_axes_ok "$table_dir/routes-clean.tsv" \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 'h1 single pinned streaming'
  expect_parser_control route-matrix-clean-axes pass "$?"
  table_cell_text_ok "$table_dir/routes-clean.tsv" 1 \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 3 '1 acceptor on the caller-owned `CarrierLoop`'
  expect_parser_control route-matrix-clean-count pass "$?"
else
  printf 'FAIL self-control: route-matrix clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/routes-swapped.md" <<'EOF'
| Canonical route | Axes (protocol / topology / placement / contract) | Count / acceptor convention | Old name (alias) |
| --- | --- | --- | --- |
| `HttpServerLeanin.serveSinglePinnedStreaming` | h1 / single / pinned / streaming | 1 acceptor on the caller-owned `CarrierLoop` + worker `0` on that same loop; n = 1 | `HttpServerLeanin.serveH1SinglePinnedStreaming` |
EOF
if md_table_extract "$table_dir/routes-swapped.md" \
  'Canonical route|Axes (protocol / topology / placement / contract)|Count / acceptor convention|Old name (alias)' \
  "$table_dir/routes-swapped.tsv"; then
  table_relation_ok "$table_dir/routes-swapped.tsv" 1 \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 4 'HttpServerLeanin.serveSinglePinnedStreaming'
  expect_parser_control route-matrix-swapped-cells fail "$?"
else
  printf 'FAIL self-control: route-matrix swapped fixture did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/routes-axis-order.md" <<'EOF'
| Canonical route | Axes (protocol / topology / placement / contract) | Count / acceptor convention | Old name (alias) |
| --- | --- | --- | --- |
| `HttpServerLeanin.serveH1SinglePinnedStreaming` | h1 / pinned / single / streaming | 1 acceptor on the caller-owned `CarrierLoop` + worker `0` on that same loop; n = 1 | `HttpServerLeanin.serveSinglePinnedStreaming` |
EOF
if md_table_extract "$table_dir/routes-axis-order.md" \
  'Canonical route|Axes (protocol / topology / placement / contract)|Count / acceptor convention|Old name (alias)' \
  "$table_dir/routes-axis-order.tsv"; then
  table_axes_ok "$table_dir/routes-axis-order.tsv" \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 'h1 single pinned streaming'
  expect_parser_control route-matrix-wrong-axis-order fail "$?"
else
  printf 'FAIL self-control: route-matrix axis-order fixture did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/routes-old-cell.md" <<'EOF'
| Canonical route | Axes (protocol / topology / placement / contract) | Count / acceptor convention | Old name (alias) |
| --- | --- | --- | --- |
| `HttpServerLeanin.serveH1SinglePinnedStreaming` | h1 / single / pinned / streaming | old alias `HttpServerLeanin.serveSinglePinnedStreaming` | `HttpServerLeanin.serveWrongName` |
EOF
if md_table_extract "$table_dir/routes-old-cell.md" \
  'Canonical route|Axes (protocol / topology / placement / contract)|Count / acceptor convention|Old name (alias)' \
  "$table_dir/routes-old-cell.tsv"; then
  table_relation_ok "$table_dir/routes-old-cell.tsv" 1 \
    'HttpServerLeanin.serveH1SinglePinnedStreaming' 4 'HttpServerLeanin.serveSinglePinnedStreaming'
  expect_parser_control route-matrix-wrong-old-cell fail "$?"
else
  printf 'FAIL self-control: route-matrix old-cell fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: route-matrix table parser accepts clean rows and rejects swapped, wrong-order, and wrong-cell mutations\n'
else
  parser_control_fail=1
fi

# Handler/type table class.
pc_fail=0
cat >"$table_dir/handlers-clean.md" <<'EOF'
| Handler / contract type | Old name (alias) | Notes |
| --- | --- | --- |
| `BufferedHandler` | `SharedHandler` | buffered handler alias |
| `ReadControls` | `PinnedReadControls` | optional controls |
EOF
if md_table_extract "$table_dir/handlers-clean.md" \
  'Handler / contract type|Old name (alias)|Notes' "$table_dir/handlers-clean.tsv"; then
  table_relation_ok "$table_dir/handlers-clean.tsv" 1 'BufferedHandler' 2 'SharedHandler'
  expect_parser_control handler-table-clean pass "$?"
else
  printf 'FAIL self-control: handler clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/handlers-swapped.md" <<'EOF'
| Handler / contract type | Old name (alias) | Notes |
| --- | --- | --- |
| `SharedHandler` | `BufferedHandler` | swapped cells |
EOF
if md_table_extract "$table_dir/handlers-swapped.md" \
  'Handler / contract type|Old name (alias)|Notes' "$table_dir/handlers-swapped.tsv"; then
  table_relation_ok "$table_dir/handlers-swapped.tsv" 1 'BufferedHandler' 2 'SharedHandler'
  expect_parser_control handler-table-swapped-cells fail "$?"
else
  printf 'FAIL self-control: handler swapped fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: handler/type table parser accepts clean rows and rejects swapped cells\n'
else
  parser_control_fail=1
fi

# Serving-mode table class.
pc_fail=0
cat >"$table_dir/modes-clean.md" <<'EOF'
| Legacy token (deprecated input alias) | Canonical token | Route driven |
| --- | --- | --- |
| `h1-shared` | `h1-single-pinned-buffered` | `serveH1SinglePinnedBuffered` |
EOF
if md_table_extract "$table_dir/modes-clean.md" \
  'Legacy token (deprecated input alias)|Canonical token|Route driven' "$table_dir/modes-clean.tsv"; then
  table_relation_ok "$table_dir/modes-clean.tsv" 1 'h1-shared' 2 'h1-single-pinned-buffered'
  expect_parser_control mode-table-clean-relation pass "$?"
  table_cell_ident_ok "$table_dir/modes-clean.tsv" 1 'h1-shared' 3 'serveH1SinglePinnedBuffered'
  expect_parser_control mode-table-clean-route pass "$?"
else
  printf 'FAIL self-control: mode clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/modes-swapped.md" <<'EOF'
| Legacy token (deprecated input alias) | Canonical token | Route driven |
| --- | --- | --- |
| `h1-single-pinned-buffered` | `h1-shared` | `serveH1SinglePinnedBuffered` |
EOF
if md_table_extract "$table_dir/modes-swapped.md" \
  'Legacy token (deprecated input alias)|Canonical token|Route driven' "$table_dir/modes-swapped.tsv"; then
  table_relation_ok "$table_dir/modes-swapped.tsv" 1 'h1-shared' 2 'h1-single-pinned-buffered'
  expect_parser_control mode-table-swapped-cells fail "$?"
else
  printf 'FAIL self-control: mode swapped fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: serving-mode table parser accepts clean rows and rejects swapped cells\n'
else
  parser_control_fail=1
fi

# Serving-matrix-arm table class.
pc_fail=0
cat >"$table_dir/matrix-arms-clean.md" <<'EOF'
| Legacy arm | Canonical arm |
| --- | --- |
| `h1-shared` | `h1-single-pinned-buffered` |
| `h1-serve` | `h1-carrier-group-pinned-streaming` |
EOF
if md_table_extract "$table_dir/matrix-arms-clean.md" \
  'Legacy arm|Canonical arm' "$table_dir/matrix-arms-clean.tsv"; then
  table_relation_ok "$table_dir/matrix-arms-clean.tsv" 1 'h1-shared' 2 'h1-single-pinned-buffered'
  expect_parser_control matrix-arm-table-clean pass "$?"
else
  printf 'FAIL self-control: matrix-arm clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/matrix-arms-swapped.md" <<'EOF'
| Legacy arm | Canonical arm |
| --- | --- |
| `h1-single-pinned-buffered` | `h1-shared` |
EOF
if md_table_extract "$table_dir/matrix-arms-swapped.md" \
  'Legacy arm|Canonical arm' "$table_dir/matrix-arms-swapped.tsv"; then
  table_relation_ok "$table_dir/matrix-arms-swapped.tsv" 1 'h1-shared' 2 'h1-single-pinned-buffered'
  expect_parser_control matrix-arm-table-swapped-cells fail "$?"
else
  printf 'FAIL self-control: matrix-arm swapped fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: serving-matrix-arm table parser accepts clean rows and rejects swapped cells\n'
else
  parser_control_fail=1
fi

# Focused-scaling-arm table class.
pc_fail=0
cat >"$table_dir/focused-arms-clean.md" <<'EOF'
| Legacy arm pattern | Canonical arm pattern | Route / axes |
| --- | --- | --- |
| `h1-shared-1/2/4/8` | `h1-carrier-group-queued-buffered-1/2/4/8` | `serveH1CarrierGroupQueuedBuffered` (`h1` carrier-group queued buffered; n workers = carriers = acceptors) |
EOF
if md_table_extract "$table_dir/focused-arms-clean.md" \
  'Legacy arm pattern|Canonical arm pattern|Route / axes' "$table_dir/focused-arms-clean.tsv"; then
  table_relation_ok "$table_dir/focused-arms-clean.tsv" 1 \
    'h1-shared-1/2/4/8' 2 'h1-carrier-group-queued-buffered-1/2/4/8'
  expect_parser_control focused-arm-table-clean-relation pass "$?"
  table_cell_ident_ok "$table_dir/focused-arms-clean.tsv" 1 \
    'h1-shared-1/2/4/8' 3 'serveH1CarrierGroupQueuedBuffered'
  expect_parser_control focused-arm-table-clean-route pass "$?"
else
  printf 'FAIL self-control: focused-arm clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/focused-arms-swapped.md" <<'EOF'
| Legacy arm pattern | Canonical arm pattern | Route / axes |
| --- | --- | --- |
| `h1-carrier-group-queued-buffered-1/2/4/8` | `h1-shared-1/2/4/8` | `serveH1CarrierGroupQueuedBuffered` |
EOF
if md_table_extract "$table_dir/focused-arms-swapped.md" \
  'Legacy arm pattern|Canonical arm pattern|Route / axes' "$table_dir/focused-arms-swapped.tsv"; then
  table_relation_ok "$table_dir/focused-arms-swapped.tsv" 1 \
    'h1-shared-1/2/4/8' 2 'h1-carrier-group-queued-buffered-1/2/4/8'
  expect_parser_control focused-arm-table-swapped-cells fail "$?"
else
  printf 'FAIL self-control: focused-arm swapped fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: focused-scaling-arm table parser accepts clean rows and rejects swapped cells\n'
else
  parser_control_fail=1
fi

# Focused-driver table class.
pc_fail=0
cat >"$table_dir/drivers-clean.md" <<'EOF'
| Driver | Canonical tokens / policy |
| --- | --- |
| `run-paired-serving.sh` | default mode `h1-carrier-group-pinned-dispatch-mailbox`; legacy and canonical modes accepted |
| `run-websocket-bench.sh` | mode `h1-carrier-group-pinned-streaming-upgrade`; legacy `ws-serve` accepted as input alias |
EOF
if md_table_extract "$table_dir/drivers-clean.md" \
  'Driver|Canonical tokens / policy' "$table_dir/drivers-clean.tsv"; then
  table_cell_ident_ok "$table_dir/drivers-clean.tsv" 1 \
    'run-paired-serving.sh' 2 'h1-carrier-group-pinned-dispatch-mailbox'
  expect_parser_control driver-table-clean-ident pass "$?"
  table_cell_text_ok "$table_dir/drivers-clean.tsv" 1 'run-paired-serving.sh' 2 'default mode'
  expect_parser_control driver-table-clean-text pass "$?"
else
  printf 'FAIL self-control: driver clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/drivers-swapped.md" <<'EOF'
| Driver | Canonical tokens / policy |
| --- | --- |
| default mode `h1-carrier-group-pinned-dispatch-mailbox`; legacy and canonical modes accepted | `run-paired-serving.sh` |
EOF
if md_table_extract "$table_dir/drivers-swapped.md" \
  'Driver|Canonical tokens / policy' "$table_dir/drivers-swapped.tsv"; then
  table_cell_ident_ok "$table_dir/drivers-swapped.tsv" 1 \
    'run-paired-serving.sh' 2 'h1-carrier-group-pinned-dispatch-mailbox'
  expect_parser_control driver-table-swapped-cells fail "$?"
else
  printf 'FAIL self-control: driver swapped fixture did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/drivers-misplaced.md" <<'EOF'
| Driver | Canonical tokens / policy |
| --- | --- |
| `run-paired-serving.sh` | legacy and canonical modes accepted |
| `run-websocket-bench.sh` | token `h1-carrier-group-pinned-dispatch-mailbox` belongs elsewhere; legacy `ws-serve` accepted as input alias |
EOF
if md_table_extract "$table_dir/drivers-misplaced.md" \
  'Driver|Canonical tokens / policy' "$table_dir/drivers-misplaced.tsv"; then
  table_cell_ident_ok "$table_dir/drivers-misplaced.tsv" 1 \
    'run-paired-serving.sh' 2 'h1-carrier-group-pinned-dispatch-mailbox'
  expect_parser_control driver-table-misplaced-token fail "$?"
else
  printf 'FAIL self-control: driver misplaced fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: focused-driver table parser accepts clean rows and rejects swapped or misplaced tokens\n'
else
  parser_control_fail=1
fi

# LeanIn mapping table class.
pc_fail=0
cat >"$table_dir/leanin-clean.md" <<'EOF'
| Package route | LeanIn upstream primitive / semantics |
| --- | --- |
| `serveH1SinglePinnedStreaming` | `Runtime.servePinned` caller-owned single pinned route |
| `serveH1SinglePinnedBuffered` | `Runtime.serveSingleOwner` single-owner direct route |
EOF
if md_table_extract "$table_dir/leanin-clean.md" \
  'Package route|LeanIn upstream primitive / semantics' "$table_dir/leanin-clean.tsv"; then
  table_cell_ident_ok "$table_dir/leanin-clean.tsv" 1 \
    'serveH1SinglePinnedStreaming' 2 'Runtime.servePinned'
  expect_parser_control leanin-table-clean-route pass "$?"
  table_cell_ident_ok "$table_dir/leanin-clean.tsv" 1 \
    'serveH1SinglePinnedBuffered' 2 'Runtime.serveSingleOwner'
  expect_parser_control leanin-table-clean-single-owner pass "$?"
else
  printf 'FAIL self-control: LeanIn clean table did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/leanin-misplaced.md" <<'EOF'
Prose mention of Runtime.servePinned outside the table.

| Package route | LeanIn upstream primitive / semantics |
| --- | --- |
| `serveH1SinglePinnedStreaming` | `Runtime.serveSingleOwner` single-owner direct route |
| `serveH1SinglePinnedBuffered` | `Runtime.servePinned` caller-owned single pinned route |
EOF
if md_table_extract "$table_dir/leanin-misplaced.md" \
  'Package route|LeanIn upstream primitive / semantics' "$table_dir/leanin-misplaced.tsv"; then
  table_cell_ident_ok "$table_dir/leanin-misplaced.tsv" 1 \
    'serveH1SinglePinnedStreaming' 2 'Runtime.servePinned'
  expect_parser_control leanin-table-misplaced-row fail "$?"
else
  printf 'FAIL self-control: LeanIn misplaced fixture did not parse\n' >&2
  pc_fail=1
fi
cat >"$table_dir/leanin-wrong-cell.md" <<'EOF'
| Package route | LeanIn upstream primitive / semantics |
| --- | --- |
| `serveH1SinglePinnedStreaming` `Runtime.servePinned` | `Runtime.serveSingleOwner` single-owner direct route |
EOF
if md_table_extract "$table_dir/leanin-wrong-cell.md" \
  'Package route|LeanIn upstream primitive / semantics' "$table_dir/leanin-wrong-cell.tsv"; then
  table_cell_ident_ok "$table_dir/leanin-wrong-cell.tsv" 1 \
    'serveH1SinglePinnedStreaming' 2 'Runtime.servePinned'
  expect_parser_control leanin-table-wrong-cell fail "$?"
else
  printf 'FAIL self-control: LeanIn wrong-cell fixture did not parse\n' >&2
  pc_fail=1
fi
if [ "$pc_fail" -eq 0 ]; then
  printf 'PASS self-control: LeanIn mapping table parser accepts clean rows and rejects misplaced primitives across rows, cells, and prose\n'
else
  parser_control_fail=1
fi

if [ "$parser_control_fail" -ne 0 ]; then
  printf 'FAIL self-control: Markdown table parser controls failed\n' >&2
  exit 1
fi

# --- Route-matrix glossary and count conventions (package README) ---
group_fail=0
require_file_fact "$package_readme" matrix-glossary glossary-heading 'Route-matrix glossary'
require_file_fact "$package_readme" matrix-glossary protocol-axis 'protocol'
require_file_fact "$package_readme" matrix-glossary protocol-h1 '`h1`'
require_file_fact "$package_readme" matrix-glossary protocol-h2 '`h2`'
require_file_fact "$package_readme" matrix-glossary topology-axis 'topology'
require_file_fact "$package_readme" matrix-glossary topology-single '`single`'
require_file_fact "$package_readme" matrix-glossary topology-carrier-group '`carrier-group`'
require_file_fact "$package_readme" matrix-glossary placement-axis 'placement'
require_file_fact "$package_readme" matrix-glossary placement-pinned '`pinned`'
require_file_fact "$package_readme" matrix-glossary placement-queued '`queued`'
require_file_fact "$package_readme" matrix-glossary placement-queued-rehome 'rehomes the accepted connection body to a'
require_file_fact "$package_readme" matrix-glossary placement-queued-target 'chosen target carrier'"'"'s owner lane'
require_file_fact "$package_readme" matrix-glossary handler-contract-axis 'handler contract'
require_file_fact "$package_readme" matrix-glossary handler-streaming '`streaming`'
require_file_fact "$package_readme" matrix-glossary handler-buffered '`buffered`'
require_file_fact "$package_readme" matrix-glossary dispatch-separate 'dispatch is separate'
require_file_fact "$package_readme" matrix-glossary count-term 'count convention'
require_file_fact "$package_readme" matrix-glossary acceptor-term 'acceptor'
require_file_fact "$package_readme" matrix-glossary worker-term 'worker'
require_file_fact "$package_readme" matrix-glossary carrier-term 'carrier'
require_file_fact "$package_readme" matrix-glossary single-owner 'single-owner'
require_file_fact "$package_readme" matrix-glossary direct-view 'direct-view'
require_file_fact "$package_readme" matrix-glossary group-bound-listener 'group-bound listener'
require_file_fact "$package_readme" matrix-glossary blocking-pool 'blocking pool'
require_file_fact "$package_readme" matrix-glossary carrier-group-count 'workers = carriers = acceptors'
require_file_fact "$package_readme" matrix-glossary carrier-group-one-per-worker 'one acceptor on each worker/carrier'
require_file_fact "$package_readme" matrix-glossary carrier-group-p-one 'p = 1'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-acceptor '1 acceptor on the caller-owned `CarrierLoop`'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-worker 'worker `0` on that same loop'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-n 'n = 1'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-no-group 'no carrier group and no queued pool'
require_file_fact "$package_readme" matrix-glossary single-pinned-buffered '1 acceptor and 1 worker'
require_file_fact "$package_readme" matrix-glossary single-pinned-buffered-server-context '`ServerContext`'
require_file_fact "$package_readme" matrix-glossary single-queued-dedicated '1 dedicated acceptor'
require_file_fact "$package_readme" matrix-glossary single-queued-not-pool 'not one of the pool workers'
require_file_fact "$package_readme" matrix-glossary single-queued-pool-workers 'queued pool workers'
require_file_fact "$package_readme" matrix-glossary single-queued-indices '0..n-1'
require_file_fact "$package_readme" matrix-glossary compat-caller-bound 'caller-bound listener'
require_file_fact "$package_readme" matrix-glossary compat-worker-zero 'worker `0`'
require_file_fact "$package_readme" matrix-glossary dispatch-count 'p workers = carriers = acceptors'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-glossary: glossary definitions and count conventions present\n'
fi

# --- Canonical route matrix table (package README) ---
group_fail=0
require_file_match "$package_readme" matrix-routes grammar 'serve<Protocol><Topology><Placement><HandlerContract>'
require_file_fact "$package_readme" matrix-routes canonical-route-header 'Canonical route'
require_file_fact "$package_readme" matrix-routes axes-header 'Axes'
require_same_line "$package_readme" matrix-routes table-header 'Canonical route' 'Axes'
require_file_fact "$package_readme" matrix-routes count-header 'Count'
require_same_line "$package_readme" matrix-routes count-acceptor-header 'Count' 'acceptor'
require_file_fact "$package_readme" matrix-routes old-name-header 'Old name'
require_file_fact "$package_readme" matrix-routes helper-not-route 'not a matrix route'
require_file_fact "$package_readme" matrix-routes low-level-helper 'low-level'
require_file_fact "$package_readme" matrix-routes dispatch-adjacent 'dispatch-adjacent'

route_matrix_pairs=(
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreaming|HttpServerLeanin.serve'
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade|HttpServerLeanin.serveUpgrade'
  'HttpServerLeanin.serveH1CarrierGroupPinnedBuffered|HttpServerLeanin.servePinnedBufferedGroup'
  'HttpServerLeanin.serveH1CarrierGroupQueuedBuffered|HttpServerLeanin.serveSharedGroup'
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatch|HttpServerLeanin.serveDispatched'
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport|HttpServerLeanin.serveDispatchedWithReport'
  'HttpServerLeanin.serveH1SinglePinnedBuffered|HttpServerLeanin.serveShared'
  'HttpServerLeanin.serveH1SinglePinnedStreaming|HttpServerLeanin.serveSinglePinnedStreaming'
  'HttpServerLeanin.serveH1SingleQueuedBuffered|HttpServerLeanin.serveSingleQueuedBuffered'
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreaming|HttpServerLeanin.serveH2'
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline|HttpServerLeanin.serveH2Inline'
  'HttpServerLeanin.serveH2SinglePinnedStreaming|HttpServerLeanin.serveH2Shared'
  'HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming|HttpServerLeanin.StdHandler.serve'
  'HttpServerLeanin.Compat.serveH1SinglePinnedBuffered|HttpServerLeanin.Compat.serve'
  'HttpServerLeanin.serveGroupCarriersPinned|HttpServerLeanin.servePinned'
)
route_table="$table_dir/routes.tsv"
if ! md_table_extract "$package_readme" \
  'Canonical route|Axes (protocol / topology / placement / contract)|Count / acceptor convention|Old name (alias)' \
  "$route_table"; then
  printf 'FAIL matrix-routes: route matrix table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$route_table" matrix-routes route-canonical-unique 1
  require_table_col_unique "$route_table" matrix-routes route-old-unique 4
  for pair in "${route_matrix_pairs[@]}"; do
    canonical="${pair%%|*}"
    old="${pair#*|}"
    require_file_fact "$package_readme" matrix-routes "route-${canonical##*.}" "$canonical"
    require_table_cell_equals "$route_table" matrix-routes "route-row-${canonical##*.}" 1 "$canonical" 4 "$old"
  done
  route_axes=(
    'serveH1CarrierGroupPinnedStreaming|h1 carrier-group pinned streaming'
    'serveH1CarrierGroupPinnedStreamingUpgrade|h1 carrier-group pinned streaming'
    'serveH1CarrierGroupPinnedBuffered|h1 carrier-group pinned buffered'
    'serveH1CarrierGroupQueuedBuffered|h1 carrier-group queued buffered'
    'serveH1CarrierGroupPinnedDispatch|h1 carrier-group pinned dispatch-selected'
    'serveH1CarrierGroupPinnedDispatchWithReport|h1 carrier-group pinned dispatch-selected'
    'serveH1SinglePinnedBuffered|h1 single pinned buffered'
    'serveH1SinglePinnedStreaming|h1 single pinned streaming'
    'serveH1SingleQueuedBuffered|h1 single queued buffered'
    'serveH2CarrierGroupPinnedStreaming|h2 carrier-group pinned streaming'
    'serveH2CarrierGroupPinnedStreamingInline|h2 carrier-group pinned streaming'
    'serveH2SinglePinnedStreaming|h2 single pinned streaming'
    'StdHandler.serveH1SinglePinnedStreaming|h1 single pinned streaming'
    'Compat.serveH1SinglePinnedBuffered|h1 single pinned buffered'
  )
  for spec in "${route_axes[@]}"; do
    route="${spec%%|*}"
    axes="${spec#*|}"
    case "$route" in
    StdHandler.*) canonical="HttpServerLeanin.$route" ;;
    Compat.*) canonical="HttpServerLeanin.$route" ;;
    *) canonical="HttpServerLeanin.$route" ;;
    esac
    require_table_axes "$route_table" matrix-routes "axes-order-$route" "$canonical" "$axes"
  done
  route_count_specs=(
    'HttpServerLeanin.serveH1CarrierGroupPinnedStreaming|p workers = p carriers = p acceptors|one acceptor on each worker/carrier'
    'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade|same p workers = carriers = acceptors'
    'HttpServerLeanin.serveH1CarrierGroupPinnedBuffered|same p workers = carriers = acceptors'
    'HttpServerLeanin.serveH1CarrierGroupQueuedBuffered|same p workers = carriers = acceptors'
    'HttpServerLeanin.serveH1CarrierGroupPinnedDispatch|dispatch-adjacent|p workers = carriers = acceptors|DispatchBody.live|mailbox buffered request body'
    'HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport|dispatch-adjacent|same p|DispatchReport'
    'HttpServerLeanin.serveH1SinglePinnedBuffered|1 acceptor and 1 worker|worker `0`|ServerContext'
    'HttpServerLeanin.serveH1SinglePinnedStreaming|1 acceptor on the caller-owned `CarrierLoop`|worker `0`|n = 1'
    'HttpServerLeanin.serveH1SingleQueuedBuffered|1 dedicated acceptor|n queued pool workers|not one of the pool workers|indices 0..n-1'
    'HttpServerLeanin.serveH2CarrierGroupPinnedStreaming|p workers = carriers = acceptors|`H2Options.dispatch`|default `.mailbox`'
    'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline|p workers = carriers = acceptors|fixed `.inline` dispatch|`H2InlineOptions`'
    'HttpServerLeanin.serveH2SinglePinnedStreaming|1 acceptor on the caller-owned loop|worker `0`|n = 1|fixed `.inline` dispatch|`H2InlineOptions`'
    'HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming|1 acceptor on the caller-bound listener|worker `0`'
    'HttpServerLeanin.Compat.serveH1SinglePinnedBuffered|1 acceptor on the caller-bound listener|worker `0`'
    'HttpServerLeanin.serveGroupCarriersPinned|wraps `LeanIn.Runtime.serveGroupCarriers`|ReadControls'
  )
  for spec in "${route_count_specs[@]}"; do
    IFS='|' read -r -a parts <<<"$spec"
    route="${parts[0]}"
    for ((i = 1; i < ${#parts[@]}; i++)); do
      require_table_cell_text "$route_table" matrix-routes "count-$route-${parts[$i]}" \
        1 "$route" 3 "${parts[$i]}"
    done
  done
  require_table_cell_text "$route_table" matrix-routes helper-not-route-cell \
    1 'HttpServerLeanin.serveGroupCarriersPinned' 2 'not a matrix route'
  require_table_cell_text "$route_table" matrix-routes helper-low-level-cell \
    1 'HttpServerLeanin.serveGroupCarriersPinned' 2 'low-level'
fi
require_file_fact "$package_readme" matrix-routes handover-variant 'handover'
require_file_fact "$package_readme" matrix-routes dispatch-report-variant '`DispatchReport`'
require_file_fact "$package_readme" matrix-routes h2-default-dispatch '`H2Options.dispatch`'
require_file_fact "$package_readme" matrix-routes h2-default-mailbox 'default `.mailbox`'
require_file_fact "$package_readme" matrix-routes h2-inline-options '`H2InlineOptions`'
require_file_fact "$package_readme" matrix-routes h2-trailer-siblings 'they add no canonical route-table'
require_file_fact "$package_readme" matrix-routes h2-trailer-arms 'benchmark arms, or changes to the 20/26/17 arm counts'
require_file_fact "$package_readme" matrix-routes sink-sibling-count 'fourteen canonical serving routes plus six streaming-response-sink sibling entry points (five IP plus the Unix-domain H1 sibling `serveH1SinglePinnedStreamingSinkUnix`) and three trailer-aware H2 sibling entry points'
require_file_fact "$package_readme" matrix-routes sink-sibling-intro 'The six streaming-response-sink sibling entry points are'
for sink_route in \
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink' \
  'HttpServerLeanin.serveH1SinglePinnedStreamingSink' \
  'HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink' \
  'HttpServerLeanin.serveH2SinglePinnedStreamingSink'; do
  require_file_fact "$package_readme" matrix-routes "sink-route-$sink_route" "$sink_route"
done
require_file_fact "$package_readme" matrix-routes sink-no-arm 'reuse the five corresponding route-matrix cells (the Unix-domain H1 sibling reuses the h1/single/pinned/streaming cell); they add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts'
require_file_fact "$package_readme" matrix-routes sink-semantics 'commit/flush the streaming head before the producer'
require_file_fact "$package_readme" matrix-routes sink-no-pool 'capacity-1 `StreamJob` paths with no blocking-pool pinning per idle/gated stream'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-routes: canonical route matrix rows and aliases present\n'
fi

# --- Unix-domain route, admission, and Linux-only contract facts ---
group_fail=0
for fact in \
  'HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix' \
  'HttpServerLeanin.Admission.ConnectionFacts' \
  'HttpServerLeanin.Admission.peerCredentialsError' \
  '`path : ByteArray`' \
  '`peerCredentials : LeanIn.Net.Unix.PeerCredentials`' \
  'Unix peer credentials are unsupported on this host' \
  'Unix peer credentials are unavailable: {cause}' \
  'connectionContext? = some factory' \
  'connectionContext? = none' \
  'onConnectionFailure' \
  'exact bound path `ByteArray`' \
  'no IP address or port is queried or fabricated' \
  '`ServerTelemetry` carries no address or port fields' \
  'zero response bytes, no head or request parse' \
  'no request or limit lifecycle' \
  'reported once to the required `onConnectionFailure`' \
  '`.error (.failed callbackError)` after drain' \
  'credentialReader?' \
  'no abstract-namespace sockets' \
  'no TLS, HTTP/2 or WebSocket' \
  'http-server-leanin-unix-streaming-sink-contract' \
  'rows `R1`–`R11`' \
  '324 assertions across rows R1–R11' \
  'no wall-clock or elapsed-time assertion' \
  'Linux-only' \
  'non-default Lake target' \
  'not built or run by a plain default `lake build`' \
  'not part of the repository default gate' \
  'does not run on non-Linux' \
  'filesystem Unix-domain' \
  'no second accept loop'; do
  require_file_fact "$package_readme" matrix-unix "server-$fact" "$fact"
done
require_file_fact "$package_readme" matrix-unix server-unix-command \
  'nix develop "path:$PWD" -c bash -c '"'"'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'"'"''
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-unix: Unix-domain route, admission, fail-closed, no-address, and Linux-only contract facts present\n'
fi

# --- Dispatch-adjacent table and handler/contract type table (package README) ---
group_fail=0
for fact in \
  'Dispatch-adjacent' \
  '`DispatchSelection`' \
  '`DispatchOptions`' \
  '`DispatchRequest`' \
  '`DispatchBody`' \
  '`DispatchHandler`' \
  '`MailboxHandler`' \
  '`RequestMailbox`' \
  '`DispatchReport`' \
  '`Mailbox`' \
  '`DispatchBody.live`' \
  '`BufferedRequest.body : ByteArray`' \
  'streamed response' \
  '`Dispatch.*`' \
  '`H2Options.dispatch`' \
  '`serveH2CarrierGroupPinnedStreaming`' \
  '`serveH2CarrierGroupPinnedStreamingInline`' \
  '`serveH2SinglePinnedStreaming`'; do
  require_file_fact "$package_readme" matrix-dispatch "dispatch-$fact" "$fact"
done
require_file_fact "$package_readme" matrix-dispatch inline-streaming '`.inline`'
require_file_fact "$package_readme" matrix-dispatch mailbox-buffered '`.mailbox`'
require_file_fact "$package_readme" matrix-dispatch handler-table 'Handler'
require_file_fact "$package_readme" matrix-dispatch buffered-vs-core '`Http.Server.BufferedHandler`'
require_file_fact "$package_readme" matrix-dispatch buffered-package '`HttpServerLeanin.BufferedHandler`'
require_file_fact "$package_readme" matrix-dispatch distinct-note 'distinct'
handler_type_pairs=(
  'BufferedHandler|SharedHandler'
  'PinnedStreamingHandler|PinnedHandler'
  'PinnedStreamingUpgradeHandler|PinnedUpgradeHandler'
  'H2StreamingHandler|H2Handler'
  'ReadControls|PinnedReadControls'
)
handler_table="$table_dir/handlers.tsv"
if ! md_table_extract "$package_readme" \
  'Handler / contract type|Old name (alias)|Notes' "$handler_table"; then
  printf 'FAIL matrix-dispatch: handler/contract type table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$handler_table" matrix-dispatch handler-canonical-unique 1
  require_table_col_unique "$handler_table" matrix-dispatch handler-old-unique 2
  for pair in "${handler_type_pairs[@]}"; do
    canonical="${pair%%|*}"
    old="${pair#*|}"
    require_table_cell_equals "$handler_table" matrix-dispatch \
      "handler-row-$canonical" 1 "$canonical" 2 "$old"
  done
fi
for unchanged_type in \
  '`RequestLimits`' \
  '`PinnedRequest`' \
  '`PinnedBodyReader`' \
  '`PinnedHandover`' \
  '`PinnedHandlerResult`' \
  '`UpgradeChannel`' \
  '`HandoverRefusal`' \
  '`H2Failure`' \
  '`H2Request`' \
  '`H2BodyReader`' \
  '`H2BodyRead`' \
  '`H2WorkItem`' \
  '`h2InlineResponseBufferLimit`' \
  '`ServerContext`' \
  '`ClientPool`'; do
  require_file_fact "$package_readme" matrix-dispatch "unchanged-$unchanged_type" "$unchanged_type"
done
for new_h2_fact in \
  'H2Response' \
  'H2TrailerStreamingHandler' \
  'serveH2CarrierGroupPinnedStreamingTrailers' \
  'serveH2CarrierGroupPinnedStreamingInlineTrailers' \
  'serveH2SinglePinnedStreamingTrailers' \
  'Http.H2.Server.Event.responseTrailers' \
  'Http.H2.Server.encodeResponseTrailers' \
  'Http.H2.Server.maxResponsePendingBytes' \
  'Http.H2.Server.State.responsePendingBytes' \
  'Http.H2.Server.State.responseCredit' \
  'serveH2SharedPoolWidth'; do
  require_file_fact "$package_readme" matrix-dispatch "new-h2-$new_h2_fact" "$new_h2_fact"
done
require_file_fact "$package_readme" matrix-dispatch h2-uniform-framing 'uniform non-final DATA plus one empty final DATA `END_STREAM` framing'
for new_sink_fact in \
  'Http.Server.StreamingResponseHead' \
  'Http.Server.ResponseSinkStatus' \
  'ResponseSink' \
  'PinnedResponsePlan' \
  'ResponsePlan' \
  'PinnedResponsePlanHandler' \
  'PinnedStreamingRequest' \
  'PinnedStreamingBodyReader' \
  'PinnedBodyRead' \
  'H2ResponseSink' \
  'H2ResponsePlan' \
  'H2ResponsePlanResult' \
  'H2ResponsePlanHandler'; do
  require_file_fact "$package_readme" matrix-dispatch "new-sink-$new_sink_fact" "$new_sink_fact"
done
require_file_fact "$package_readme" matrix-dispatch sink-opaque 'opaque H1 sink token with `ready`/`write`/`end`/`waitClosed`/`status` operations; no public constructor, field, or eliminator'
require_file_fact "$package_readme" matrix-dispatch sink-h2-opaque 'opaque H2 sink token with EAsync `ready`/`write`/`end`/`waitClosed`/`status` operations; no public constructor, field, or eliminator'
require_file_fact "$package_readme" matrix-dispatch sink-no-pool 'capacity-1 `StreamJob` paths with no blocking-pool pinning per idle/gated stream'
require_file_fact "$package_readme" matrix-dispatch sink-finite-parity 'keep `.finite` eager/attested fast paths and existing routes unchanged'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-dispatch: dispatch-adjacent and handler/contract type facts present\n'
fi

# --- Old-to-new benchmark vocabulary and focused-driver mapping (package README) ---
group_fail=0
mode_pairs=(
  'h1-serve|h1-carrier-group-pinned-streaming'
  'h1-shared|h1-single-pinned-buffered'
  'h1-shared-group|h1-carrier-group-queued-buffered'
  'h1-pinned-buffered|h1-carrier-group-pinned-buffered'
  'h1-single-pinned|h1-single-pinned-streaming'
  'h1-single-queued|h1-single-queued-buffered'
  'h1-dispatched-1|h1-carrier-group-pinned-dispatch-inline-1'
  'h1-dispatched-n|h1-carrier-group-pinned-dispatch-inline-4'
  'h1-dispatched-mailbox|h1-carrier-group-pinned-dispatch-mailbox'
  'h2-serve|h2-carrier-group-pinned-streaming'
  'h2-inline|h2-carrier-group-pinned-streaming-dispatch-inline'
  'h2-shared|h2-carrier-group-pinned-streaming-inline'
  'ws-serve|h1-carrier-group-pinned-streaming-upgrade'
)
mode_table="$table_dir/modes.tsv"
if ! md_table_extract "$package_readme" \
  'Legacy token (deprecated input alias)|Canonical token|Route driven' "$mode_table"; then
  printf 'FAIL matrix-mapping: serving-mode table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$mode_table" matrix-mapping mode-old-unique 1
  require_table_col_unique "$mode_table" matrix-mapping mode-canonical-unique 2
  for pair in "${mode_pairs[@]}"; do
    old="${pair%%|*}"
    canonical="${pair#*|}"
    require_table_cell_equals "$mode_table" matrix-mapping \
      "mode-row-$old" 1 "$old" 2 "$canonical"
  done
  require_table_cell_ident "$mode_table" matrix-mapping disambiguation-mode-route \
    1 'h1-shared' 3 'serveH1SinglePinnedBuffered'
fi
focused_pairs=(
  'h1-carrier-group-queued-buffered|serveH1CarrierGroupQueuedBuffered'
  'h1-carrier-group-pinned-buffered|serveH1CarrierGroupPinnedBuffered'
  'h1-single-queued-buffered|serveH1SingleQueuedBuffered'
  'h1-single-pinned-streaming|serveH1SinglePinnedStreaming'
  'h2-carrier-group-pinned-streaming-inline|serveH2CarrierGroupPinnedStreamingInline'
)
for pair in "${focused_pairs[@]}"; do
  canonical_arm="${pair%%|*}"
  route="${pair#*|}"
  require_file_fact "$package_readme" matrix-mapping "focused-arm-$canonical_arm" "$canonical_arm"
  require_file_fact "$package_readme" matrix-mapping "focused-route-$route" "$route"
done
for arm_token in \
  'h1-carrier-group-pinned-streaming' \
  'h1-single-pinned-buffered' \
  'h1-carrier-group-pinned-buffered' \
  'h1-carrier-group-queued-buffered' \
  'h1-single-pinned-streaming' \
  'h1-single-queued-buffered' \
  'h1-carrier-group-pinned-dispatch-inline-1' \
  'h1-carrier-group-pinned-dispatch-inline-4' \
  'h1-carrier-group-pinned-dispatch-mailbox' \
  'h2-carrier-group-pinned-streaming' \
  'h2-carrier-group-pinned-streaming-m1' \
  'h2-carrier-group-pinned-streaming-4' \
  'h2-carrier-group-pinned-streaming-dispatch-inline' \
  'h2-carrier-group-pinned-streaming-dispatch-inline-m1' \
  'h2-carrier-group-pinned-streaming-dispatch-inline-4' \
  'h2-carrier-group-pinned-streaming-inline' \
  'h2-carrier-group-pinned-streaming-inline-m1' \
  'h2-carrier-group-pinned-streaming-inline-4' \
  'h1-carrier-group-pinned-streaming-upgrade' \
  'h1-carrier-group-queued-buffered-1' \
  'h1-carrier-group-queued-buffered-2' \
  'h1-carrier-group-queued-buffered-4' \
  'h1-carrier-group-queued-buffered-8' \
  'h1-carrier-group-pinned-buffered-1' \
  'h1-single-queued-buffered-1' \
  'h1-single-pinned-streaming-1' \
  'h2-carrier-group-pinned-streaming-inline-1'; do
  require_file_fact "$package_readme" matrix-mapping "arm-$arm_token" "$arm_token"
done
matrix_arm_table="$table_dir/matrix-arms.tsv"
if ! md_table_extract "$package_readme" \
  'Legacy arm|Canonical arm' "$matrix_arm_table"; then
  printf 'FAIL matrix-mapping: serving-matrix-arm table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$matrix_arm_table" matrix-mapping matrix-arm-old-unique 1
  require_table_col_unique "$matrix_arm_table" matrix-mapping matrix-arm-canonical-unique 2
  matrix_arm_pairs=(
    'h1-serve|h1-carrier-group-pinned-streaming'
    'h1-shared|h1-single-pinned-buffered'
    'h1-dispatched-1|h1-carrier-group-pinned-dispatch-inline-1'
    'h1-dispatched-n|h1-carrier-group-pinned-dispatch-inline-4'
    'h1-dispatched-mailbox|h1-carrier-group-pinned-dispatch-mailbox'
    'h2-serve|h2-carrier-group-pinned-streaming'
    'h2-serve-m1|h2-carrier-group-pinned-streaming-m1'
    'h2-serve-4|h2-carrier-group-pinned-streaming-4'
    'h2-inline|h2-carrier-group-pinned-streaming-dispatch-inline'
    'h2-inline-m1|h2-carrier-group-pinned-streaming-dispatch-inline-m1'
    'h2-inline-4|h2-carrier-group-pinned-streaming-dispatch-inline-4'
    'h2-shared|h2-carrier-group-pinned-streaming-inline'
    'h2-shared-m1|h2-carrier-group-pinned-streaming-inline-m1'
    'h2-shared-4|h2-carrier-group-pinned-streaming-inline-4'
  )
  for pair in "${matrix_arm_pairs[@]}"; do
    old="${pair%%|*}"
    canonical="${pair#*|}"
    require_table_cell_equals "$matrix_arm_table" matrix-mapping \
      "matrix-arm-row-$old" 1 "$old" 2 "$canonical"
  done
  for token in node-h1 hyper-h1 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1; do
    require_table_cell_ident "$matrix_arm_table" matrix-mapping \
      "anchor-arm-$token" 2 'unchanged anchor arms' 1 "$token"
  done
fi
focused_arm_table="$table_dir/focused-arms.tsv"
if ! md_table_extract "$package_readme" \
  'Legacy arm pattern|Canonical arm pattern|Route / axes' "$focused_arm_table"; then
  printf 'FAIL matrix-mapping: focused-scaling-arm table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$focused_arm_table" matrix-mapping focused-arm-old-unique 1
  require_table_col_unique "$focused_arm_table" matrix-mapping focused-arm-canonical-unique 2
  focused_arm_pairs=(
    'h1-shared-1/2/4/8|h1-carrier-group-queued-buffered-1/2/4/8|serveH1CarrierGroupQueuedBuffered'
    'h1-pinned-buffered-1/2/4/8|h1-carrier-group-pinned-buffered-1/2/4/8|serveH1CarrierGroupPinnedBuffered'
    'h1-single-queued-1/2/4/8|h1-single-queued-buffered-1/2/4/8|serveH1SingleQueuedBuffered'
    'h1-single-pinned-1|h1-single-pinned-streaming-1|serveH1SinglePinnedStreaming'
    'h2-shared-1/2/4/8|h2-carrier-group-pinned-streaming-inline-1/2/4/8|serveH2CarrierGroupPinnedStreamingInline'
  )
  for spec in "${focused_arm_pairs[@]}"; do
    IFS='|' read -r old canonical route <<<"$spec"
    require_table_cell_equals "$focused_arm_table" matrix-mapping \
      "focused-arm-row-$old" 1 "$old" 2 "$canonical"
    require_table_cell_ident "$focused_arm_table" matrix-mapping \
      "focused-arm-route-$old" 1 "$old" 3 "$route"
  done
fi
driver_table="$table_dir/drivers.tsv"
if ! md_table_extract "$package_readme" \
  'Driver|Canonical tokens / policy' "$driver_table"; then
  printf 'FAIL matrix-mapping: focused-driver table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$driver_table" matrix-mapping driver-cell-unique 1
  for token in h1-single-pinned-buffered h1-compat node-h1 h1-shared; do
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-h1-old-shape-$token" 1 'run-h1-old-shape.sh' 2 "$token"
  done
  require_table_cell_text "$driver_table" matrix-mapping driver-h1-old-shape-compat-cell \
    1 'run-h1-old-shape.sh' 2 'not a matrix route cell'
  require_table_cell_text "$driver_table" matrix-mapping driver-h1-old-shape-legacy-policy \
    1 'run-h1-old-shape.sh' 2 'input alias'
  for token in h1-single-pinned-buffered h1-compat h1-shared; do
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-h1-callgrind-$token" 1 'run-h1-callgrind.sh' 2 "$token"
  done
  for token in h2-carrier-group-pinned-streaming-inline h2-carrier-group-pinned-streaming-dispatch-inline; do
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-h2-callgrind-$token" 1 'run-h2-callgrind.sh' 2 "$token"
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-paired-h2-$token" 1 'run-paired-h2-serving.sh' 2 "$token"
  done
  require_table_cell_text "$driver_table" matrix-mapping driver-h2-callgrind-legacy-policy \
    1 'run-h2-callgrind.sh' 2 'legacy aliases accepted'
  require_table_cell_text "$driver_table" matrix-mapping driver-paired-h2-legacy-policy \
    1 'run-paired-h2-serving.sh' 2 'legacy aliases accepted'
  require_table_cell_text "$driver_table" matrix-mapping driver-paired-serving-default-label \
    1 'run-paired-serving.sh' 2 'default mode'
  require_table_cell_ident "$driver_table" matrix-mapping driver-paired-serving-default \
    1 'run-paired-serving.sh' 2 'h1-carrier-group-pinned-dispatch-mailbox'
  require_table_cell_text "$driver_table" matrix-mapping driver-paired-serving-policy \
    1 'run-paired-serving.sh' 2 'legacy and canonical modes accepted'
  require_table_cell_ident "$driver_table" matrix-mapping driver-paired-h2-serve-4-mode \
    1 'run-paired-h2-serve-4.sh' 2 'h2-carrier-group-pinned-streaming'
  require_table_cell_text "$driver_table" matrix-mapping driver-paired-h2-serve-4-legacy-policy \
    1 'run-paired-h2-serve-4.sh' 2 'legacy accepted'
  require_table_cell_text "$driver_table" matrix-mapping driver-peer-scripts-policy \
    1 '`run-cpu-split.sh`, `run-stage-decomposition.sh`, `run-metered-diagnostics.sh`, `run-paired-dispatcher.sh`' \
    2 'canonical peer mode tokens'
  require_table_cell_text "$driver_table" matrix-mapping driver-peer-scripts-legacy-policy \
    1 '`run-cpu-split.sh`, `run-stage-decomposition.sh`, `run-metered-diagnostics.sh`, `run-paired-dispatcher.sh`' \
    2 'legacy accepted'
  for token in h1-carrier-group-pinned-streaming-upgrade ws-serve; do
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-websocket-$token" 1 'run-websocket-bench.sh' 2 "$token"
  done
  require_table_cell_text "$driver_table" matrix-mapping driver-websocket-legacy-policy \
    1 'run-websocket-bench.sh' 2 'legacy'
  for token in h2-carrier-group-pinned-streaming h1-single-pinned-buffered; do
    require_table_cell_ident "$driver_table" matrix-mapping \
      "driver-client-facade-$token" 1 'client-facade-bench.sh' 2 "$token"
  done
  require_table_cell_text "$driver_table" matrix-mapping driver-client-facade-legacy-policy \
    1 'client-facade-bench.sh' 2 'legacy accepted'
  require_table_cell_text "$driver_table" matrix-mapping driver-client-perf-out-of-scope \
    1 '`run-client-perf.sh` and `client-perf-*.lean`' 2 'out of scope'
fi
require_file_fact "$package_readme" matrix-mapping h1-old-shape-driver 'run-h1-old-shape.sh'
require_file_fact "$package_readme" matrix-mapping h1-compat-driver 'not a matrix route cell'
require_file_fact "$package_readme" matrix-mapping h1-callgrind-driver 'run-h1-callgrind.sh'
require_file_fact "$package_readme" matrix-mapping h2-callgrind-driver 'run-h2-callgrind.sh'
require_file_fact "$package_readme" matrix-mapping paired-h2-driver 'run-paired-h2-serving.sh'
require_file_fact "$package_readme" matrix-mapping paired-serving-driver 'run-paired-serving.sh'
require_file_fact "$package_readme" matrix-mapping paired-serving-default 'h1-carrier-group-pinned-dispatch-mailbox'
require_file_fact "$package_readme" matrix-mapping websocket-driver 'run-websocket-bench.sh'
require_file_fact "$package_readme" matrix-mapping client-facade-driver 'client-facade-bench.sh'
require_file_fact "$package_readme" matrix-mapping client-perf-out-of-scope 'out of scope'
require_same_line "$package_readme" matrix-mapping legacy-alias-policy 'deprecated' 'input alias'
require_same_line "$package_readme" matrix-mapping legacy-alias-policy-canonical 'canonical' 'emit'
require_file_fact "$package_readme" matrix-mapping legacy-alias-legacy 'legacy'
require_file_fact "$package_readme" matrix-mapping filenames-stable 'Script, contract and executable filenames stay unchanged'
require_file_fact "$package_readme" matrix-mapping anchor-arms 'node-h1'
require_file_fact "$package_readme" matrix-mapping anchor-hyper 'hyper-h1'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-mapping: benchmark vocabulary and focused-driver mapping present\n'
fi

# --- Matched-worker serving-matrix profile and server controls (package README) ---
group_fail=0
matched_profile_heading='### Matched-worker serving-matrix profile (26 arms)'
matched_controls_heading='### Serving-matrix server controls and row metadata'
focused_scaling_heading='### Focused scaling arms (17 arms)'
for heading in "$matched_profile_heading" "$matched_controls_heading"; do
  heading_count="$(grep -cxF -- "$heading" "$package_readme" || true)"
  if [ "${heading_count:-0}" -ne 1 ]; then
    printf 'FAIL matrix-matched: heading appears %s times in %s, expected exactly 1: %s\n' \
      "${heading_count:-0}" "$package_readme" "$heading" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
done
matched_profile_line="$(grep -nxF -- "$matched_profile_heading" "$package_readme" | cut -d: -f1 | head -n 1)"
matched_controls_line="$(grep -nxF -- "$matched_controls_heading" "$package_readme" | cut -d: -f1 | head -n 1)"
focused_scaling_line="$(grep -nxF -- "$focused_scaling_heading" "$package_readme" | cut -d: -f1 | head -n 1)"
if [ -z "$matched_profile_line" ] || [ -z "$matched_controls_line" ] || [ -z "$focused_scaling_line" ]; then
  printf 'FAIL matrix-matched: required matched/server-controls/focused-scaling headings missing for line order\n' >&2
  fail=$((fail + 1))
  group_fail=1
elif ! { [ "$matched_profile_line" -lt "$matched_controls_line" ] && [ "$matched_controls_line" -lt "$focused_scaling_line" ]; }; then
  printf 'FAIL matrix-matched: heading order invalid (matched profile %s, server controls %s, focused scaling %s)\n' \
    "$matched_profile_line" "$matched_controls_line" "$focused_scaling_line" >&2
  fail=$((fail + 1))
  group_fail=1
fi
pkg_subsection() {
  awk -v h="$2" '$0 == h {on=1; next} on && /^#/ {exit} on' "$1"
}
require_matched_profile_fact() {
  local name="$1" text="$2"
  if ! printf '%s' "$matched_profile_flat" | grep -qF -- "$text"; then
    printf 'FAIL matrix-matched: missing %s in matched-worker profile section (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
matched_profile_section="$(pkg_subsection "$package_readme" "$matched_profile_heading")"
matched_profile_flat="$(printf '%s\n' "$matched_profile_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if [ -z "$matched_profile_flat" ]; then
  printf 'FAIL matrix-matched: matched-worker profile section missing or empty\n' >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_matched_profile_fact driver '`bench/scripts/run-serving-matrix.sh`'
  require_matched_profile_fact profiles '`--profile default|matched`'
  require_matched_profile_fact default-profile '`default` is the historical 20-arm profile above'
  require_matched_profile_fact matched-profile '`matched` declares the 26 matched-worker arms below in order'
  require_matched_profile_fact matched-axis 'Node cluster, hyper single and explicit-multi, and Lean carrier-group workers at 1/2/4/8 for HTTP/1.1 and HTTP/2 under one fixed h2load construction'
  require_matched_profile_fact construction 'one fresh server process per (arm, round)'
  require_matched_profile_fact h2load 'h2load `-n <nrequests> -c 4` with `--h1` for H1 and `-p h2c -m 8` for H2'
  require_matched_profile_fact warmup 'one discard 1000-request warmup on `h1-carrier-group-pinned-streaming`'
  require_matched_profile_fact cpu-budget "worker-count matching pairs the server's request-processing worker/thread count, not a CPU budget"
  require_matched_profile_fact diagnostic-rule 'unmatched-thread comparisons are diagnostic-only, never headline or acceptance evidence'
fi
matched_arms_table="$table_dir/matched-arms.tsv"
if ! md_table_extract "$package_readme" \
  'Canonical matched arm|Protocol|Server runtime / worker control' "$matched_arms_table"; then
  printf 'FAIL matrix-matched: matched-worker arm table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$matched_arms_table" matrix-matched matched-arm-unique 1
  matched_row_count="$(wc -l <"$matched_arms_table" | tr -d ' ')"
  if [ "$matched_row_count" -ne 26 ]; then
    printf 'FAIL matrix-matched: matched arm table has %s rows, expected exactly 26\n' "$matched_row_count" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  matched_arm_specs=(
    'node-h1-cluster-1|h1|node|1'
    'node-h1-cluster-2|h1|node|2'
    'node-h1-cluster-4|h1|node|4'
    'node-h1-cluster-8|h1|node|8'
    'hyper-h1-single|h1|hyper-single|1'
    'hyper-h1-multi-1|h1|hyper-multi|1'
    'hyper-h1-multi-2|h1|hyper-multi|2'
    'hyper-h1-multi-4|h1|hyper-multi|4'
    'hyper-h1-multi-8|h1|hyper-multi|8'
    'h1-carrier-group-queued-buffered-w1|h1|lean-h1|1'
    'h1-carrier-group-queued-buffered-w2|h1|lean-h1|2'
    'h1-carrier-group-queued-buffered-w4|h1|lean-h1|4'
    'h1-carrier-group-queued-buffered-w8|h1|lean-h1|8'
    'node-h2-cluster-1|h2|node|1'
    'node-h2-cluster-2|h2|node|2'
    'node-h2-cluster-4|h2|node|4'
    'node-h2-cluster-8|h2|node|8'
    'hyper-h2-single|h2|hyper-single|1'
    'hyper-h2-multi-1|h2|hyper-multi|1'
    'hyper-h2-multi-2|h2|hyper-multi|2'
    'hyper-h2-multi-4|h2|hyper-multi|4'
    'hyper-h2-multi-8|h2|hyper-multi|8'
    'h2-carrier-group-pinned-streaming-inline-w1|h2|lean-h2|1'
    'h2-carrier-group-pinned-streaming-inline-w2|h2|lean-h2|2'
    'h2-carrier-group-pinned-streaming-inline-w4|h2|lean-h2|4'
    'h2-carrier-group-pinned-streaming-inline-w8|h2|lean-h2|8'
  )
  matched_index=0
  for spec in "${matched_arm_specs[@]}"; do
    IFS='|' read -r arm proto kind n <<<"$spec"
    matched_index=$((matched_index + 1))
    actual_arm="$(sed -n "${matched_index}p" "$matched_arms_table" | awk -F'\t' '{print $1}')"
    actual_arm="$(cell_scalar "$actual_arm")"
    if [ "$actual_arm" != "$arm" ]; then
      printf 'FAIL matrix-matched: matched table row %s arm is %s, expected %s\n' "$matched_index" "$actual_arm" "$arm" >&2
      fail=$((fail + 1))
      group_fail=1
    fi
    require_table_cell_equals "$matched_arms_table" matrix-matched "matched-protocol-$arm" 1 "$arm" 2 "$proto"
    case "$kind" in
    node)
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-node-$arm" 1 "$arm" 3 "Node cluster, $n worker"
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-node-control-$arm" 1 "$arm" 3 "\`--execution cluster --workers $n\`"
      ;;
    hyper-single)
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-single-$arm" 1 "$arm" 3 'hyper current-thread runtime'
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-single-control-$arm" 1 "$arm" 3 '`--runtime single`'
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-single-workers-$arm" 1 "$arm" 3 'workers=1'
      ;;
    hyper-multi)
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-multi-$arm" 1 "$arm" 3 'hyper explicit multi-thread Tokio'
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-multi-control-$arm" 1 "$arm" 3 "\`--runtime multi --tokio-workers $n\`"
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-hyper-multi-workers-$arm" 1 "$arm" 3 "$n worker thread"
      ;;
    lean-h1)
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-lean-h1-$arm" 1 "$arm" 3 'Lean carrier-group queued buffered'
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-lean-h1-control-$arm" 1 "$arm" 3 "\`--workers $n\`"
      ;;
    lean-h2)
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-lean-h2-$arm" 1 "$arm" 3 'Lean carrier-group pinned streaming inline'
      require_table_cell_text "$matched_arms_table" matrix-matched "matched-lean-h2-control-$arm" 1 "$arm" 3 "\`--workers $n\`"
      ;;
    esac
  done
fi
matched_controls_section="$(pkg_subsection "$package_readme" "$matched_controls_heading")"
matched_controls_flat="$(printf '%s\n' "$matched_controls_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_matched_controls_fact() {
  local name="$1" text="$2"
  if ! printf '%s' "$matched_controls_flat" | grep -qF -- "$text"; then
    printf 'FAIL matrix-matched: missing %s in server-controls section (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
if [ -z "$matched_controls_flat" ]; then
  printf 'FAIL matrix-matched: server-controls section missing or empty\n' >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_matched_controls_fact driver '`bench/scripts/run-serving-matrix.sh`'
  require_matched_controls_fact profiles '`--profile default|matched`'
  require_matched_controls_fact options '`--rounds N`, `--nrequests N`, `--out DIR`, and `--skip-arm NAME`'
  require_matched_controls_fact defaults '`default` is the 20-arm profile above and `matched` is the 26-arm profile above.'
  require_matched_controls_fact lean-workers 'Every worker-aware mode honors `--workers N` (default 1)'
  require_matched_controls_fact pinned-streaming-workers '`h1-carrier-group-pinned-streaming` honors `--workers N` (default 1) and emits N `serve-carrier` rows'
  require_matched_controls_fact pinned-streaming-no-connection 'it emits no `serve-connection` rows because its route has no `onAccepted?` observer'
  require_matched_controls_fact lean-matched-routes 'Matched Lean H1 uses `h1-carrier-group-queued-buffered` and matched Lean H2 uses `h2-carrier-group-pinned-streaming-inline`'
  require_matched_controls_fact lean-connections 'both emit sorted `serve-connection` rows and one `serve-connection-total` row'
  require_matched_controls_fact lean-server-attestation 'Every HTTP serving mode emits one truthful `serve-server mode=<canonical mode> runtime=leanin workers=<actual> declared_workers=<declared>` row after `PORT <n>` and before serving.'
  require_matched_controls_fact node-anchor '`node bench/anchor-node/server.mjs --proto h1|h2` keeps the single-process anchor (`--execution single --workers 1`, the default)'
  require_matched_controls_fact node-cluster '`--execution cluster --workers N`, which forks N Node cluster worker processes sharing one announced loopback listener'
  require_matched_controls_fact node-single-metadata 'serve-server runtime=single workers=1 declared_workers=1'
  require_matched_controls_fact node-cluster-metadata 'serve-server runtime=cluster workers=N declared_workers=N'
  require_matched_controls_fact node-refusal 'invalid worker or execution combinations refuse with usage text and no `PORT`'
  require_matched_controls_fact hyper-controls '`anchor-hyper` server role accepts `--runtime single|multi` and `--tokio-workers N` (positive; `--tokio-workers` requires explicit `--runtime multi`)'
  require_matched_controls_fact hyper-single-metadata '`--runtime single` builds the current-thread runtime and reports `serve-server runtime=single workers=1 declared_workers=1`'
  require_matched_controls_fact hyper-multi-metadata '`--runtime multi --tokio-workers N` builds explicit multi-thread Tokio with N worker threads and reports `serve-server runtime=multi workers=N declared_workers=N`'
  require_matched_controls_fact hyper-auto-metadata 'default unsized multi-thread runtime reports `serve-server runtime=multi workers=<available_parallelism> declared_workers=auto`'
  require_matched_controls_fact hyper-refusal 'Invalid combinations refuse with usage text and no `PORT`.'
  require_matched_controls_fact driver-validation 'fails on a missing, duplicate, or mismatched row'
  require_matched_controls_fact meta-profile '`matrix-meta profile=<default|matched>`'
  require_matched_controls_fact meta-server-workers 'keyed `server_workers`'
  require_matched_controls_fact meta-construction '`construction`'
  require_matched_controls_fact matrix-server-row '`matrix-server round=<r> arm=<arm> runtime=<token> workers=<N> declared_workers=<N|auto>` row immediately before each `matrix round=<r> arm=<arm> url_port=<port> workers=<N> runtime=<token> req_s=<number> p50=<latency> p99=<latency> max=<latency>` row'
  require_matched_controls_fact matrix-max 'where `max` is the h2load maximum request latency'
  require_matched_controls_fact matrix-carrier 'sorted `matrix-carrier` rows beside each measured Lean arm'
  require_matched_controls_fact matrix-connections '`matrix-connection` rows with one `matrix-connection-total` row forwarding Lean accepted-loop connection distribution for observer arms (every matched Lean arm; anchors emit none)'
  require_matched_controls_fact docs-pointer 'recorded rows and diagnostic-only unmatched-thread rule live in `docs/PERFORMANCE.md` under **Recorded workstation development-loop matched-worker serving matrix (2026-12-21)**'
  require_matched_controls_fact external-raw 'raw outputs are kept outside the tracked repository'
  require_matched_controls_fact never-measured 'measured values are never asserted'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-matched: matched-worker profile heading, 26-arm table/order, definition/diagnostic rule, and server-controls section present\n'
fi

group_fail=0
if grep -qF -- 'bench fixes' "$package_readme"; then
  printf 'FAIL matrix-matched: stale bench-fixes worker wording remains in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
fi
if [ -f "$mode_table" ]; then
  mode_row_cell="$(table_row_cell "$mode_table" 1 'h1-serve' 3)" || mode_row_cell=''
  for needle in 'serveH1CarrierGroupPinnedStreaming' '--workers n' 'default 1' 'n workers = n carriers = n acceptors'; do
    if ! [[ $mode_row_cell == *"$needle"* ]]; then
      printf 'FAIL matrix-matched: h1-serve mode row missing worker behavior %s (cell: %s)\n' "$needle" "$mode_row_cell" >&2
      fail=$((fail + 1))
      group_fail=1
    fi
  done
  if [[ $mode_row_cell == *'p = 1'* || $mode_row_cell == *'bench fixes'* ]]; then
    printf 'FAIL matrix-matched: h1-serve mode row still carries stale p = 1 / bench fixes wording\n' >&2
    fail=$((fail + 1))
    group_fail=1
  fi
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-matched-stale: stale bench-fixes p = 1 cell absent and h1-serve worker behavior corrected\n'
fi

group_fail=0
root_readme_flat="$(tr '\n' ' ' <"$root_readme" | tr -s '[:space:]' ' ')"
require_root_matched_fact() {
  local name="$1" text="$2"
  if ! printf '%s' "$root_readme_flat" | grep -qF -- "$text"; then
    printf 'FAIL docs-matched-pointer: missing %s in %s (%s)\n' "$name" "$root_readme" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_root_matched_fact driver 'bench/scripts/run-serving-matrix.sh'
require_root_matched_fact profiles '`--profile default` (the historical twenty-arm matrix) and a `--profile matched` (26 matched-worker arms'
require_root_matched_fact matched-axis 'Node cluster workers, hyper single/explicit-multi runtimes, and Lean carrier-group workers at 1/2/4/8 for HTTP/1.1 and HTTP/2 under one fixed h2load construction'
require_root_matched_fact anchors 'Node `--execution cluster --workers N`, hyper `--runtime single|multi --tokio-workers N`'
require_root_matched_fact serve-server 'emit `serve-server` metadata that the driver validates'
require_root_matched_fact docs-pointer 'Construction, the matched-worker definition, the recorded 26-arm table, and the diagnostic-only unmatched-thread rule are in `docs/PERFORMANCE.md` under **Recorded workstation development-loop matched-worker serving matrix (2026-12-21)**'
require_root_matched_fact external-raw 'raw outputs stay outside the tracked repository and measured values are never asserted'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-matched-pointer: root README carries matched-profile pointer, controls, PERFORMANCE section pointer, diagnostic rule, and raw/never-asserted wording\n'
fi

# --- Compatibility/deprecation policy, LeanIn mapping, annotation policy ---
group_fail=0
for fact in \
  '@[deprecated' \
  'same namespace' \
  'supported for this release' \
  'later major-version cleanup' \
  'tests/suite' \
  'bench/H1Decompose.lean' \
  'warnings are acceptable' \
  'telescope'; do
  require_file_fact "$package_readme" matrix-compat "compat-$fact" "$fact"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-compat: compatibility and deprecation policy present\n'
fi

group_fail=0
for fact in \
  'Runtime.serveGroupCarriers' \
  'serveGroupCarriersWithReport' \
  'startCarriersFromOnExit' \
  'Conn.rehome' \
  'Spawn.spawnOn' \
  'Conn.setDelivery' \
  'Runtime.serveSingleOwner' \
  'Runtime.servePinned' \
  'serveUntilStopped' \
  'startCarriersFrom' \
  'spawnShared' \
  'Conn.serveBody' \
  'LeanIn/Http' \
  'v0.10.1' \
  'v0.34.0' \
  '`serveGroupCarriersPinned`' \
  'no LeanIn upstream rename issue is warranted' \
  'LeanIn.Http' \
  'runtime names unchanged'; do
  require_file_fact "$package_readme" matrix-leanin "leanin-$fact" "$fact"
done
require_same_line_ident "$package_readme" matrix-leanin package-serve-pinned-distinction 'servePinned' 'Runtime.servePinned'
require_same_line_ident "$package_readme" matrix-leanin old-helper-wrapped 'servePinned' 'Runtime.serveGroupCarriers'
require_same_line "$package_readme" matrix-leanin canonical-helper-wrapped 'serveGroupCarriersPinned' 'Runtime.serveGroupCarriers'
leanin_table="$table_dir/leanin.tsv"
if ! md_table_extract "$package_readme" \
  'Package route|LeanIn upstream primitive / semantics' "$leanin_table"; then
  printf 'FAIL matrix-leanin: LeanIn mapping table header not found in %s\n' "$package_readme" >&2
  fail=$((fail + 1))
  group_fail=1
else
  require_table_col_unique "$leanin_table" matrix-leanin leanin-route-unique 1
  leanin_route_pairs=(
    'serveH1SinglePinnedBuffered|Runtime.serveSingleOwner'
    'serveH1SinglePinnedStreaming|Runtime.servePinned'
    'serveH2SinglePinnedStreaming|Runtime.servePinned'
    'serveH1CarrierGroupPinnedStreaming|Runtime.serveGroupCarriers'
    'serveH1CarrierGroupPinnedStreamingUpgrade|Runtime.serveGroupCarriers'
    'serveH1CarrierGroupPinnedBuffered|Runtime.serveGroupCarriers'
    'serveH1CarrierGroupPinnedDispatch|Runtime.serveGroupCarriersWithReport'
    'serveH1CarrierGroupPinnedDispatchWithReport|serveGroupCarriersWithReport'
    'serveH2CarrierGroupPinnedStreaming|Runtime.serveGroupCarriers'
    'serveH2CarrierGroupPinnedStreamingInline|Runtime.serveGroupCarriers'
    'serveH1CarrierGroupQueuedBuffered|Conn.rehome'
    'StdHandler|Runtime.serveUntilStopped'
    'Compat|Runtime.serveUntilStopped'
  )
  for pair in "${leanin_route_pairs[@]}"; do
    route="${pair%%|*}"
    primitive="${pair#*|}"
    require_table_cell_ident "$leanin_table" matrix-leanin \
      "leanin-map-$route" 1 "$route" 2 "$primitive"
  done
  for h1q_extra in 'Spawn.spawnOn' 'Conn.setDelivery' 'Io.directViewPlan'; do
    require_table_cell_ident "$leanin_table" matrix-leanin \
      "leanin-map-serveH1CarrierGroupQueuedBuffered-$h1q_extra" 1 'serveH1CarrierGroupQueuedBuffered' 2 "$h1q_extra"
  done
  queued_single_route='serveH1SingleQueuedBuffered'
  for primitive in 'Listener.bind' 'startCarriersFrom' 'Conn.rehome' 'Spawn.spawnOn'; do
    require_table_cell_ident "$leanin_table" matrix-leanin \
      "leanin-map-$queued_single_route-$primitive" 1 "$queued_single_route" 2 "$primitive"
  done
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-leanin: LeanIn upstream primitive mapping and issue decision present\n'
fi

group_fail=0
for fact in \
  'Historical benchmark naming' \
  'historical records' \
  'do not rewrite' \
  'host metadata' \
  'section headings' \
  'command lines' \
  'accepted legacy input' \
  'current/prospective' \
  'canonical tokens and canonical route names'; do
  require_file_fact "$package_readme" matrix-history "policy-$fact" "$fact"
done
require_file_fact "$package_readme" matrix-history performance-doc 'docs/PERFORMANCE.md'
require_file_fact "$package_readme" matrix-h1q rehome-placement '`queued-carrier-rehome-placement`'
require_file_fact "$package_readme" matrix-h1q direct-slot '`hits=0 fallbacks=0`'
require_file_fact "$package_readme" matrix-h1q shared-group-count '242 PASS across rows'
require_file_fact "$package_readme" matrix-h1q rehome-spawn '`Conn.rehome`'
require_file_fact "$package_readme" matrix-h1q spawn-on '`Spawn.spawnOn`'
require_file_fact "$package_readme" matrix-history h1-doc 'bench/scripts/H1-VERIFICATION.md'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-history: historical-row annotation policy present\n'
fi

# --- Document inventory pointers and cross-document facts ---
group_fail=0
require_file_fact "$root_readme" docs-new-names glossary-pointer 'Route-matrix glossary'
require_file_fact "$root_readme" docs-new-names package-pointer 'packages/http-server-leanin/README.md'
for route in \
  'serveH1CarrierGroupPinnedStreaming' \
  'serveH1CarrierGroupPinnedStreamingUpgrade' \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1CarrierGroupPinnedDispatch' \
  'serveH1CarrierGroupPinnedDispatchWithReport' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming' \
  'serveH1CarrierGroupPinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSinkUnix' \
  'serveH2CarrierGroupPinnedStreamingSink' \
  'serveH2CarrierGroupPinnedStreamingInlineSink' \
  'serveH2SinglePinnedStreamingSink'; do
  require_file_fact "$root_readme" docs-new-names "root-route-$route" "$route"
done
for fact in \
  'http-server-leanin-proxy-streaming-sink-contract' \
  '1316 assertions across PS1–PS10' \
  'http-server-leanin-unix-streaming-sink-contract' \
  '324 assertions across rows R1–R11' \
  'transport-leanin-unix-carrier-contract' \
  'rows UNIX1–UNIX10' \
  'Admission.ConnectionFacts' \
  'Admission.peerCredentialsError' \
  'onConnectionFailure' \
  'no IP address or port is' \
  'queried or fabricated' \
  'ServerTelemetry` carries no address/port fields' \
  'FixedAuthority' \
  'fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points)' \
  '25 named serving entry points in total'; do
  require_file_fact "$root_readme" docs-new-names "root-sink-$fact" "$fact"
done
for fact in \
  'H2Response' \
  'H2TrailerStreamingHandler' \
  'serveH2CarrierGroupPinnedStreamingTrailers' \
  'serveH2CarrierGroupPinnedStreamingInlineTrailers' \
  'serveH2SinglePinnedStreamingTrailers' \
  'maxResponsePendingBytes' \
  'responsePendingBytes' \
  'responseCredit' \
  'encodeResponseTrailers' \
  'serveH2SharedPoolWidth' \
  'compiled reader child'; do
  require_file_fact "$root_readme" docs-new-names "root-h2-$fact" "$fact"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-new-names: root README route names and glossary pointer present\n'
fi

group_fail=0
require_file_fact "$agents" docs-agents glossary-pointer 'Route-matrix glossary'
require_file_fact "$agents" docs-agents package-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$agents" docs-agents history-policy 'Historical benchmark naming'
agents_behavior="$(awk '$0 == "## Behavior" {on=1; next} on && /^## / {exit} on' "$agents")"
agents_checks="$(awk '$0 == "## Checks" {on=1; next} on && /^## / {exit} on' "$agents")"
require_agents_behavior_fact() {
  local name="$1" text="$2"
  if ! printf '%s\n' "$agents_behavior" | grep -qF -- "$text"; then
    printf 'FAIL docs-agents: missing %s in Behavior (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_agents_checks_fact() {
  local name="$1" text="$2"
  if ! printf '%s\n' "$agents_checks" | grep -qF -- "$text"; then
    printf 'FAIL docs-agents: missing %s in Checks (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
for route in \
  'serveH1CarrierGroupPinnedStreaming' \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming' \
  'serveH1CarrierGroupPinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSinkUnix' \
  'serveH2CarrierGroupPinnedStreamingSink' \
  'serveH2CarrierGroupPinnedStreamingInlineSink' \
  'serveH2SinglePinnedStreamingSink'; do
  require_agents_behavior_fact "agents-behavior-route-$route" "$route"
done
for fact in \
  'Admission.ConnectionFacts' \
  'Admission.peerCredentialsError' \
  'connectionContext?' \
  'onConnectionFailure' \
  'credentialReader?' \
  'Unix peer credentials are unsupported on this host' \
  'Unix peer credentials are unavailable: {cause}' \
  'fails closed: zero response bytes, no head or request parse' \
  'no request or limit lifecycle' \
  '`.error (.failed callbackError)` after drain' \
  'no IP address or port' \
  '`ServerTelemetry` carries no address or port fields' \
  'http-server-leanin-unix-streaming-sink-contract' \
  'rows R1–R11 with 324 assertions' \
  'non-default' \
  'not part of the default build or gate' \
  'no abstract namespace' \
  'no TLS, HTTP/2 or WebSocket over' \
  'FixedAuthority' \
  'FixedAuthority.of?' \
  'FixedAuthority.hostHeader' \
  'Unix.carrier' \
  'Unix.sessionTransport' \
  'sendBounded?' \
  'exchangeOverTransport' \
  'unsupportedScheme' \
  'invalidUrl' \
  'invalidHost' \
  'transport-leanin-unix-carrier-contract' \
  'rows UNIX1–UNIX10' \
  'no TLS (the scheme is always `http`)' \
  'HTTP/2 or WebSocket over' \
  'filesystem' \
  'no abstract namespace'; do
  require_agents_behavior_fact "agents-behavior-unix-$fact" "$fact"
done
for handler in \
  'BufferedHandler' \
  'PinnedStreamingHandler' \
  'H2StreamingHandler' \
  'H2Response' \
  'H2TrailerStreamingHandler' \
  'ReadControls' \
  'StreamingResponseHead' \
  'ResponseSinkStatus' \
  'ResponseSink' \
  'PinnedResponsePlan' \
  'ResponsePlan' \
  'PinnedResponsePlanHandler' \
  'PinnedStreamingRequest' \
  'PinnedBodyRead' \
  'PinnedStreamingBodyReader' \
  'H2ResponseSink' \
  'H2ResponsePlan' \
  'H2ResponsePlanResult' \
  'H2ResponsePlanHandler'; do
  require_agents_behavior_fact "agents-behavior-handler-$handler" "$handler"
done
for fact in \
  'serveH2CarrierGroupPinnedStreamingTrailers' \
  'serveH2CarrierGroupPinnedStreamingInlineTrailers' \
  'serveH2SinglePinnedStreamingTrailers' \
  'maxResponsePendingBytes' \
  'responsePendingBytes' \
  'responseCredit' \
  'encodeResponseTrailers' \
  'serveH2SharedPoolWidth' \
  'compiled reader child' \
  'uniform framing' \
  'http-server-leanin-proxy-streaming-sink-contract' \
  '1316 PASS assertions across rows PS1–PS10' \
  'fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points)' \
  '25 named serving entry points in total' \
  'no blocking-pool worker pinned per idle or gated stream'; do
  require_agents_behavior_fact "agents-behavior-h2-$fact" "$fact"
done
for fact in \
  'http-server-leanin` Unix-domain H1 streaming-sink contract. The Linux-only' \
  'target is a non-default Lake target and is not' \
  'part of the default build or gate; it is not in the package default build/check block above.' \
  'on a check-owned temporary filesystem socket path' \
  'rows R1–R11 (324 PASS, 0 FAIL), no wall-clock/elapsed assertion, and one optional injected' \
  'It runs on Linux only under an outer timeout:' \
  'nix develop "path:$PWD" -c bash -c '"'"'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'"'"'' \
  'transport-leanin` Unix-domain carrier contract. The Linux-only' \
  'target is a non-default Lake target and is not part of' \
  'the default build or gate. It drives the public `TransportLeanin.Unix` entries' \
  'peer on a temporary filesystem socket path inside `Runtime.withCarrierLoop`' \
  'It prints one `PASS UNIX<n>` or' \
  'FAIL UNIX<n>: detail` line per row (rows UNIX1–UNIX10) and exits nonzero when any assertion' \
  'nix develop "path:$PWD" -c bash -c '"'"'cd packages/transport-leanin && lake build transport-leanin-unix-carrier-contract && lake exe transport-leanin-unix-carrier-contract'"'"'' \
  'Unix-domain route and admission surface add public shape descriptors API4.S78 `ConnectionFacts`,' \
  'API4.S79 `peerCredentialsError` and API4.S80 `serveH1SinglePinnedStreamingSinkUnix`, mutation' \
  'controls API4.C11 (ConnectionFacts path binder type) and API4.C12 (removed Unix route' \
  'connectionContext?` default), and presence rows API5.N1–N3 beside the existing API5.C0' \
  'command, recording 294 passed rows including API4.S78–S80, API4.C11–C12 and API5.N1–N3, with the' \
  'existing 286 rows unchanged.'; do
  require_agents_checks_fact "agents-checks-unix-$fact" "$fact"
done
for route in \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming'; do
  require_agents_checks_fact "agents-checks-route-$route" "$route"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-agents: AGENTS.md route matrix pointer and canonical descriptions present\n'
fi

group_fail=0
require_file_fact "$performance" docs-performance glossary-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$performance" docs-performance history-policy 'Historical benchmark naming'
for mode in \
  'h1-single-pinned-buffered' \
  'h1-carrier-group-queued-buffered' \
  'h1-carrier-group-pinned-buffered' \
  'h1-single-queued-buffered' \
  'h1-single-pinned-streaming' \
  'h1-carrier-group-pinned-streaming' \
  'h1-carrier-group-pinned-dispatch-mailbox' \
  'h1-carrier-group-pinned-streaming-upgrade' \
  'h2-carrier-group-pinned-streaming' \
  'h2-carrier-group-pinned-streaming-inline' \
  'h2-carrier-group-pinned-streaming-dispatch-inline'; do
  require_file_fact "$performance" docs-performance "performance-mode-$mode" "$mode"
done
for sink_route in \
  'serveH1CarrierGroupPinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSink' \
  'serveH1SinglePinnedStreamingSinkUnix' \
  'serveH2CarrierGroupPinnedStreamingSink' \
  'serveH2CarrierGroupPinnedStreamingInlineSink' \
  'serveH2SinglePinnedStreamingSink' \
  'http-server-leanin-proxy-streaming-sink-contract' \
  'http-server-leanin-unix-streaming-sink-contract'; do
  require_file_fact "$performance" docs-performance "performance-sink-$sink_route" "$sink_route"
done
for fact in \
  'The streaming-response-sink sibling routes ' \
  'The separate Unix-domain H1 streaming-sink sibling entry' \
  'reuses the h1/single/pinned/streaming sink cell over a filesystem Unix socket' \
  '324 assertions across rows R1–R11' \
  'adds no canonical route-table row, benchmark arm, or 20/26/17 arm-count change'; do
  require_file_fact "$performance" docs-performance "performance-unix-$fact" "$fact"
done
require_file_fact "$performance" docs-performance historical-old-row '| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |'
require_file_fact "$performance" docs-performance historical-old-meta 'oldshape-meta arms=h1-shared,h1-compat,node-h1'
require_file_fact "$performance" docs-performance historical-old-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
for fact in \
  'H2TrailerStreamingHandler' \
  'serveH2CarrierGroupPinnedStreamingInlineTrailers' \
  'serveH2SinglePinnedStreamingTrailers' \
  'maxResponsePendingBytes' \
  'encodeResponseTrailers' \
  'serveH2SharedPoolWidth' \
  'compiled connection reader child'; do
  require_file_fact "$performance" docs-performance "performance-h2-$fact" "$fact"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-performance: PERFORMANCE route matrix pointer, annotation, and historical anchors present\n'
fi

group_fail=0
require_file_fact "$h1_verification" docs-h1 glossary-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$h1_verification" docs-h1 history-policy 'Historical benchmark naming'
for fact in \
  'h1-single-pinned-buffered' \
  'serveH1SinglePinnedBuffered' \
  'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered' \
  'h1-compat' \
  'not a matrix route cell'; do
  require_file_fact "$h1_verification" docs-h1 "h1-$fact" "$fact"
done
require_same_line "$h1_verification" docs-h1 legacy-alias-policy-deprecated 'deprecated' 'input alias'
require_same_line "$h1_verification" docs-h1 legacy-alias-policy-legacy 'legacy' 'input alias'
require_file_fact "$h1_verification" docs-h1 historical-old-row '| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |'
require_file_fact "$h1_verification" docs-h1 historical-old-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-h1: H1-VERIFICATION route matrix pointer, canonical current prose, annotation, and historical anchors present\n'
fi

group_fail=0
require_file_fact "$transport_leanin" docs-transport "client-facade-mode-h2" 'h2-carrier-group-pinned-streaming'
require_file_fact "$transport_leanin" docs-transport "client-facade-mode-h1" 'h1-single-pinned-buffered'
require_file_fact "$transport_leanin" docs-transport client-facade-legacy 'h2-serve'
require_file_fact "$transport_leanin" docs-transport client-facade-legacy-h1 'h1-shared'
require_file_fact "$transport_leanin" docs-transport client-facade-alias-policy 'legacy'
for fact in \
  'TransportLeanin.Unix' \
  'FixedAuthority' \
  'Its constructor is private' \
  'TransportLeanin.Unix.FixedAuthority' \
  'TransportLeanin.Unix.FixedAuthority.of?' \
  'TransportLeanin.Unix.FixedAuthority.hostHeader' \
  'TransportLeanin.Unix.carrier' \
  'TransportLeanin.Unix.sessionTransport' \
  'TransportLeanin.exchangeOverTransport' \
  'Error.unsupportedScheme' \
  'Error.invalidUrl' \
  'Error.invalidHost' \
  'unsupported scheme: ...' \
  'invalid URL: ...' \
  'invalid host: ...' \
  'sendBounded?' \
  'transport-leanin-unix-carrier-contract' \
  'rows UNIX1–UNIX10' \
  'Linux-only' \
  'It is a non-default Lake target' \
  'not part of the repository default gate' \
  'does not run on non-Linux' \
  'no TLS over Unix (the scheme is always `http`)' \
  'no HTTP/2' \
  'no pooling or connection reuse' \
  'filesystem socket path' \
  'prints one `PASS UNIX<n>` or `FAIL UNIX<n>: detail` line per row'; do
  require_file_fact "$transport_leanin" docs-transport "transport-unix-$fact" "$fact"
done
require_file_fact "$transport_leanin" docs-transport transport-unix-command \
  'nix develop "path:$PWD" -c bash -c '"'"'cd packages/transport-leanin && lake build transport-leanin-unix-carrier-contract && lake exe transport-leanin-unix-carrier-contract'"'"''
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-transport: transport-leanin README canonical client-facade modes and Unix carrier facts present\n'
fi

# --- H1P owner-lane adoption and revision-11 criterion facts ---
group_fail=0
require_h1p_flat_fact() {
  local file="$1" name="$2" text="$3"
  local flat
  flat="$(tr '\n' ' ' <"$file" | tr -s '[:space:]' ' ')"
  if [[ $flat != *"$text"* ]]; then
    printf 'FAIL docs-h1p: missing %s in %s\n' "$name" "$file" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
while IFS= read -r line; do
  [ -z "$line" ] && continue
  require_h1p_flat_fact "$package_readme" "pkg-${line%%@@@*}" "${line#*@@@}"
done <<'EOF'
adoption-pointer@@@H1P owner-lane adoption on this pin
recv-send@@@Pinned streaming reads through `PinnedConn.recvWithPinned` (direct receive) and writes through `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`
buffered-direct-loop@@@the pinned buffered group runs a direct owner-lane `Pinned` loop (not a compiled `recvWith?`/`sendAsync` machine) with the owner context bound once per connection
buffered-owner-context@@@binds its handler owner context once per connection
buffered-table-loop@@@The connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine): it reads through `PinnedConn.recvWithPinned`
inline-fused@@@dispatch inline uses fused owner-lane bookkeeping
mailbox-deferred@@@dispatch mailbox selection remains the merged base implementation deferred on `#298`/`#302`/`#316`
p2-preserved@@@The P2 streaming-response-sink routes (`ResponseSink`, `StreamJob`, `PinnedResponsePlan`) are preserved unchanged.
criterion@@@the owner-lane eager/ready fast path is lock-free (no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all)
residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
contract@@@records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions
adverse@@@pipelined group streaming Ir `+6.3%` and alloc `+11.5%`, pipelined single streaming Ir `+6.4%` and alloc `+11.6%`, and dispatch inline pipelined throughput `-22.9%`
throughput@@@`1.042x` group streaming, `1.043x` single streaming, `1.366x` dispatch inline, `1.230x` dispatch mailbox (deferred baseline) and `1.962x` pinned buffered
report-pointer@@@Recorded H1P owner-lane adoption (LeanIn v0.30.0)
EOF
while IFS= read -r line; do
  [ -z "$line" ] && continue
  require_h1p_flat_fact "$root_readme" "root-${line%%@@@*}" "${line#*@@@}"
done <<'EOF'
criterion@@@The H1P owner-lane adoption on LeanIn `v0.30.0` satisfies the approved revision-11 acceptance criterion
residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
contract@@@412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions
pointer@@@Recorded H1P owner-lane adoption (LeanIn v0.30.0)
buffered-direct-loop@@@The connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine)
mailbox-deferred@@@dispatch mailbox selection remains the merged base implementation
send-helper@@@PinnedConn.sendAllOnDeliverRoute
EOF
while IFS= read -r line; do
  [ -z "$line" ] && continue
  require_h1p_flat_fact "$agents" "agents-${line%%@@@*}" "${line#*@@@}"
done <<'EOF'
adoption-bullet@@@H1P owner-lane adoption on LeanIn `v0.30.0`
criterion@@@the owner-lane eager/ready fast path is lock-free (no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all)
residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
contract@@@records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions
mailbox-deferred@@@dispatch mailbox selection remains the merged base implementation deferred on `#298`/`#302`/`#316`
p2-preserved@@@P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes are preserved
send-helper@@@PinnedConn.sendAllOnDeliverRoute
EOF
while IFS= read -r line; do
  [ -z "$line" ] && continue
  require_h1p_flat_fact "$performance" "performance-${line%%@@@*}" "${line#*@@@}"
done <<'EOF'
heading@@@Recorded H1P owner-lane adoption (LeanIn v0.30.0)
criterion@@@the owner-lane eager/ready fast path is lock-free with no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all
residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
contract@@@Final state `412 PASS / 0 FAIL`; base `408 PASS / 4 FAIL` on the scenarios' own `pinnedTaken` assertions
adverse@@@Adverse rows disclosed: pipelined group streaming Ir `+6.3%` and alloc `+11.5%`; pipelined single streaming Ir `+6.4%` and alloc `+11.6%`; dispatch inline pipelined throughput `-22.9%`.
paired-params@@@h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1
pipelined-client@@@Pipelined external Node client (`N=10000` one-write batches, 3 rounds
mailbox-deferred@@@The dispatch mailbox selection is deferred baseline (`#298`/`#302`/`#316`), not claimed lock-free or faster.
residual-basemutex@@@`std::mutex`/`lean_io_basemutex` lock
residual-watch@@@`Leaf.watchCancel` observer lock (symbol `Leaf_watchCancel`)
throughput@@@`62223 -> 64857` (`1.042x`)
pipelined-group@@@`75028 -> 81719` (`+8.9%`)
pipelined-inline@@@dispatch inline `55785 -> 43009` (`-22.9%`
preserved@@@The historical v0.30.0 pin section and earlier sections and rows remain preserved as history
EOF
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-h1p: H1P owner-lane adoption descriptions, revision-11 criterion, residual #319, adverse rows, contract results, and preserved history present across the documents\n'
fi

# --- Whole-document guards ---
group_fail=0
for checked_doc in \
  "$package_readme" "$root_readme" "$agents" "$performance" \
  "$h1_verification" "$transport_leanin" "$transport_std"; do
  if guard_process_vocab "$checked_doc"; then
    printf 'FAIL guards: process vocabulary in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_local_home_path "$checked_doc"; then
    printf 'FAIL guards: local path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_dag_v023_path "$checked_doc"; then
    printf 'FAIL guards: dag-v023 path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_scratch_path "$checked_doc"; then
    printf 'FAIL guards: scratch path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_escape_artifacts "$checked_doc"; then
    printf 'FAIL guards: escape artifact in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_follow_on_item_names "$checked_doc"; then
    printf 'FAIL guards: follow-on item name in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
done
for plan_doc in "$agents" "$performance" "$h1_verification"; do
  if guard_plan_vocab "$plan_doc"; then
    printf 'FAIL guards: plan vocabulary in %s\n' "$plan_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
done
if guard_transport_std_bench "$transport_std"; then
  printf 'FAIL guards: stale benchmark passage in %s\n' "$transport_std" >&2
  fail=$((fail + 1))
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards: no forbidden vocabulary, local paths, escape artifacts, or stale transport-std bench passage\n'
fi

if [ "$fail" -ne 0 ]; then
  exit 1
fi
exit 0
