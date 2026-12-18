#!/usr/bin/env python3
"""Summarize a raw callgrind profile collected over a windowed HTTP/1.1 workload.

Input format
------------
The parser reads callgrind's raw text format (the format valgrind writes with
--callgrind-out-file). It requires an ``events:`` line containing ``Ir``, resolves compressed
``fn=``/``cfn=``, ``fl=``/``cfi=`` and ``ob=``/``cob=`` identifiers, and tracks the current
function, file and object context. Cost lines carry one value per ``positions:`` field followed by
one value per ``events:`` event; the Ir value is taken from the ``Ir`` event column. A cost line
immediately following a ``calls=`` line is that call record's callee-inclusive cost and is excluded
from the caller's self Ir; every other cost line is self Ir of the current function. Each
``calls=`` line is one call record: its count is added to the total call count, the edge count and
the target function's incoming call count.

The ``summary:`` header is not used for validation. A profile collected with
``--instr-atstart=no`` and enabled/disabled with ``callgrind_control -i on`` / ``-i off`` reports
``summary: 0`` even though the body carries the real costs; the total self Ir is computed from the
parsed self cost lines and, when the ``totals:`` footer is present, that computed total must equal
``totals:``. A profile without an ``events:`` line containing ``Ir``, without any ``fn=``
section, with a malformed line, or with non-positive self Ir is refused before anything is printed
to stdout.

Function classification
-----------------------
Each function's symbol (and the source file/object names recorded for it) is classified by the
first matching rule, in this fixed order:

1. ``alloc``: allocator symbols. A symbol starting with ``lean_alloc_`` (or equal to
   ``lean_alloc``), a symbol starting with ``mi_`` (mimalloc's allocator symbols), or a base
   symbol (with any ``@version`` suffix stripped) equal to ``malloc``, ``calloc``, ``realloc``,
   ``free``, ``_Znwm``, ``_Znam``, ``_ZdlPv``, ``_ZdlPvm`` or ``_ZdaPv`` (or starting with one of
   the mangled prefixes), or a symbol starting with ``operator new`` or ``operator delete``.
2. ``http``: symbols starting with ``Http.``, ``Http::``, ``HttpServerLeanin.``,
   ``HttpServerLeanin::``, ``Http.H1.`` or ``Http.Server.``, or with Lean's package-mangled
   prefix ``lp_http_`` (which covers the ``http`` root package and the ``http-server-leanin``
   package compiled as ``lp_http_x2dserver_x2dleanin_``).
3. ``runtime``: symbols starting with ``LeanIn.``, ``LeanIn::``, ``lean_`` (non-allocator),
   ``lean::`` (the Lean C++ runtime), ``l_lean`` or Lean's package-mangled ``lp_leanin_``.
4. ``system``: exact symbols ``syscall``, ``read``, ``write``, ``close``, ``socket``,
   ``connect``, ``memcpy``, ``memmove`` or ``memset``; symbols starting with ``uv_``, ``__``,
   ``pthread_``, ``epoll``, ``poll``, ``recv``, ``send`` or ``accept``; or functions whose file or
   object name contains ``/libc``, ``libc.so``, ``libuv`` or ``ld-linux`` (case-insensitive),
   excluding symbols already classified as ``alloc``. Lean-compiled C++ standard library symbols
   (``std::__1::...``) and remaining Lean core library symbols (``l_*`` other than ``l_lean``)
   fall to ``other``.
5. ``other``: every remaining symbol.

Output (stdout, emitted only after full validation)
---------------------------------------------------
``cg Ir total=<int> requests=<int> ir_per_req=<float:.1f>``
``cg category <http|runtime|alloc|system|other> ir=<int> share_pct=<float:.1f>`` (fixed order,
category Ir sums to total)
``cg alloc calls=<int> ir=<int> ir_per_req=<float:.1f>`` (incoming calls to alloc functions and
their self Ir)
up to ``--top`` ``cg alloc-symbol symbol=<token> calls=<int> ir=<int>`` rows sorted by calls
descending, Ir descending, symbol ascending (alloc functions only)
``cg call total_calls=<int> edges=<int>``
up to ``--top`` ``cg call-symbol symbol=<token> calls=<int> ir=<int>`` rows sorted by calls
descending, Ir descending, symbol ascending

Whitespace inside a symbol token is percent-encoded as ``%20``.
"""

import argparse
import re
import sys

IR_EVENT = "Ir"
CATEGORY_ORDER = ("http", "runtime", "alloc", "system", "other")
ALLOC_EXACT = frozenset(
    ("malloc", "calloc", "realloc", "free", "_Znwm", "_Znam", "_ZdlPv", "_ZdlPvm", "_ZdaPv")
)
ALLOC_MANGLED_PREFIXES = ("_Znwm", "_Znam", "_ZdlPv", "_ZdlPvm", "_ZdaPv")
HTTP_PREFIXES = (
    "Http.",
    "Http::",
    "HttpServerLeanin.",
    "HttpServerLeanin::",
    "Http.H1.",
    "Http.Server.",
    "lp_http_",
)
RUNTIME_PREFIXES = ("LeanIn.", "LeanIn::", "lean_", "lean::", "l_lean", "lp_leanin_")
SYSTEM_EXACT = frozenset(
    ("syscall", "read", "write", "close", "socket", "connect", "memcpy", "memmove", "memset")
)
SYSTEM_PREFIXES = ("uv_", "__", "pthread_", "epoll", "poll", "recv", "send", "accept")
SYSTEM_PATH_MARKERS = ("/libc", "libc.so", "libuv", "ld-linux")
POSITION_RE = re.compile(r"\*|[+-]?[0-9]+")
DIGITS_RE = re.compile(r"[0-9]+")
WHITESPACE_RE = re.compile(r"\s")


class ProfileError(Exception):
    """A malformed or inconsistent callgrind raw profile."""


class FunctionRecord:
    __slots__ = ("symbol", "self_ir", "calls", "files", "objects", "category")

    def __init__(self, symbol):
        self.symbol = symbol
        self.self_ir = 0
        self.calls = 0
        self.files = set()
        self.objects = set()
        self.category = "other"


class ParsedProfile:
    __slots__ = ("functions", "total_self_ir", "total_calls", "edges", "totals")

    def __init__(self, functions, total_self_ir, total_calls, edges, totals):
        self.functions = functions
        self.total_self_ir = total_self_ir
        self.total_calls = total_calls
        self.edges = edges
        self.totals = totals


def parse_compressed(value, table, kind):
    """Resolve a callgrind compressed name or ``(id) name`` definition."""
    text = value.strip()
    if text.startswith("("):
        end = text.find(")")
        if end == -1:
            raise ProfileError(f"malformed {kind} reference {value!r}")
        ident = text[1:end]
        if not ident:
            raise ProfileError(f"empty {kind} identifier in {value!r}")
        name = text[end + 1 :].strip()
        if name:
            table[ident] = name
            return name
        if ident not in table:
            raise ProfileError(f"undefined {kind} id ({ident})")
        return table[ident]
    if not text:
        raise ProfileError(f"empty {kind} name")
    return text


def parse_profile(text):
    positions = None
    events = None
    ir_index = None
    totals = None
    total_calls = 0
    edges = 0
    fn_section_count = 0

    functions = {}
    fn_ids = {}
    file_ids = {}
    object_ids = {}

    current_fn = None
    current_callee = None
    current_file = None
    current_object = None
    callee_file = None
    callee_object = None
    expect_callee_cost = False

    def record(symbol):
        rec = functions.get(symbol)
        if rec is None:
            rec = FunctionRecord(symbol)
            functions[symbol] = rec
        return rec

    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        first = line[0]
        is_cost_line = first.isdigit() or first in "*+-"
        if is_cost_line:
            if events is None or ir_index is None:
                raise ProfileError(
                    f"line {lineno}: cost line appears before an events: line containing Ir"
                )
            npos = len(positions) if positions is not None else 1
            tokens = line.split()
            expected = npos + len(events)
            if len(tokens) != expected:
                raise ProfileError(
                    f"line {lineno}: cost line has {len(tokens)} fields, expected {expected}"
                )
            for token in tokens[:npos]:
                if not POSITION_RE.fullmatch(token):
                    raise ProfileError(f"line {lineno}: malformed position field {token!r}")
            values = []
            for token in tokens[npos:]:
                if not DIGITS_RE.fullmatch(token):
                    raise ProfileError(f"line {lineno}: malformed event count {token!r}")
                values.append(int(token))
            if current_fn is None:
                raise ProfileError(f"line {lineno}: cost line appears before any fn= line")
            if expect_callee_cost:
                # The first cost line after calls= is the callee-inclusive call cost, not self Ir.
                expect_callee_cost = False
            else:
                rec = record(current_fn)
                rec.self_ir += values[ir_index]
                if current_file:
                    rec.files.add(current_file)
                if current_object:
                    rec.objects.add(current_object)
            continue

        expect_callee_cost = False
        colon = line.find(":")
        if colon != -1 and (line.find("=") == -1 or colon < line.find("=")):
            key = line[:colon].strip()
            value = line[colon + 1 :].strip()
            if key == "positions":
                positions = value.split()
                if not positions:
                    raise ProfileError(f"line {lineno}: empty positions: line")
            elif key == "events":
                events = value.split()
                if not events:
                    raise ProfileError(f"line {lineno}: empty events: line")
                if IR_EVENT not in events:
                    raise ProfileError(f"line {lineno}: events: line does not contain Ir")
                ir_index = events.index(IR_EVENT)
            elif key == "totals":
                if not DIGITS_RE.fullmatch(value):
                    raise ProfileError(f"line {lineno}: malformed totals value {value!r}")
                totals = int(value)
            elif key == "summary":
                # The summary: header is reported as 0 for --instr-atstart=no windowed profiles;
                # self Ir is computed from cost lines and checked against totals: instead.
                pass
            continue

        equals = line.find("=")
        if equals == -1:
            raise ProfileError(f"line {lineno}: malformed line {line!r}")
        key = line[:equals].strip()
        value = line[equals + 1 :]
        if key == "fl" or key == "fi":
            current_file = parse_compressed(value, file_ids, "file")
        elif key == "cfi":
            callee_file = parse_compressed(value, file_ids, "file")
        elif key == "ob":
            current_object = parse_compressed(value, object_ids, "object")
        elif key == "cob":
            callee_object = parse_compressed(value, object_ids, "object")
        elif key == "fn":
            symbol = parse_compressed(value, fn_ids, "function")
            current_fn = symbol
            current_callee = None
            # A new function section starts from its own object/file context for calls.
            callee_file = current_file
            callee_object = current_object
            fn_section_count += 1
            rec = record(symbol)
            if current_file:
                rec.files.add(current_file)
            if current_object:
                rec.objects.add(current_object)
        elif key == "cfn":
            symbol = parse_compressed(value, fn_ids, "function")
            current_callee = symbol
            rec = record(symbol)
            if callee_file:
                rec.files.add(callee_file)
            if callee_object:
                rec.objects.add(callee_object)
        elif key == "calls":
            parts = value.split()
            if not parts or not DIGITS_RE.fullmatch(parts[0]):
                raise ProfileError(f"line {lineno}: malformed calls= line {line!r}")
            if current_callee is None:
                raise ProfileError(f"line {lineno}: calls= line without a preceding cfn= line")
            count = int(parts[0])
            record(current_callee).calls += count
            total_calls += count
            edges += 1
            expect_callee_cost = True
        else:
            # Other callgrind keys (jump=, jcnd=, cfl=, ...) do not alter self Ir or call counts.
            pass

    if events is None or ir_index is None:
        raise ProfileError("profile has no events: line containing Ir")
    if fn_section_count == 0:
        raise ProfileError("profile contains no fn= function sections")
    total_self_ir = sum(rec.self_ir for rec in functions.values())
    if total_self_ir <= 0:
        raise ProfileError("profile has non-positive self Ir total")
    if totals is not None and totals != total_self_ir:
        raise ProfileError(
            f"profile totals: {totals} does not match parsed self Ir total {total_self_ir}"
        )
    return ParsedProfile(functions, total_self_ir, total_calls, edges, totals)


def classify(symbol, files, objects):
    """Classify one function symbol by the documented first-match rule order."""
    if (
        symbol.startswith("lean_alloc_")
        or symbol == "lean_alloc"
        or symbol.startswith("mi_")
        or symbol.startswith(("operator new", "operator delete"))
    ):
        return "alloc"
    base = symbol.split("@", 1)[0]
    if base in ALLOC_EXACT or base.startswith(ALLOC_MANGLED_PREFIXES):
        return "alloc"
    if symbol.startswith(HTTP_PREFIXES):
        return "http"
    if symbol.startswith(RUNTIME_PREFIXES):
        return "runtime"
    if symbol in SYSTEM_EXACT or symbol.startswith(SYSTEM_PREFIXES):
        return "system"
    for marker in (files | objects):
        lowered = marker.lower()
        if any(needle in lowered for needle in SYSTEM_PATH_MARKERS):
            return "system"
    return "other"


def encode_symbol(symbol):
    return WHITESPACE_RE.sub("%20", symbol)


def summarize(text, requests, top):
    parsed = parse_profile(text)
    total = parsed.total_self_ir
    category_ir = {name: 0 for name in CATEGORY_ORDER}
    for rec in parsed.functions.values():
        rec.category = classify(rec.symbol, rec.files, rec.objects)
        category_ir[rec.category] += rec.self_ir
    if sum(category_ir.values()) != total:
        raise ProfileError(
            f"category Ir sum {sum(category_ir.values())} does not equal total {total}"
        )

    lines = [
        f"cg Ir total={total} requests={requests} ir_per_req={total / requests:.1f}"
    ]
    for name in CATEGORY_ORDER:
        share = category_ir[name] * 100.0 / total
        lines.append(
            f"cg category {name} ir={category_ir[name]} share_pct={share:.1f}"
        )

    alloc_records = [rec for rec in parsed.functions.values() if rec.category == "alloc"]
    alloc_calls = sum(rec.calls for rec in alloc_records)
    alloc_ir = sum(rec.self_ir for rec in alloc_records)
    lines.append(
        f"cg alloc calls={alloc_calls} ir={alloc_ir} "
        f"ir_per_req={alloc_ir / requests:.1f}"
    )
    alloc_symbols = sorted(
        (rec for rec in alloc_records if rec.calls > 0 or rec.self_ir > 0),
        key=lambda rec: (-rec.calls, -rec.self_ir, rec.symbol),
    )
    for rec in alloc_symbols[:top]:
        lines.append(
            f"cg alloc-symbol symbol={encode_symbol(rec.symbol)} "
            f"calls={rec.calls} ir={rec.self_ir}"
        )

    lines.append(
        f"cg call total_calls={parsed.total_calls} edges={parsed.edges}"
    )
    call_symbols = sorted(
        (
            rec
            for rec in parsed.functions.values()
            if rec.calls > 0 or rec.self_ir > 0
        ),
        key=lambda rec: (-rec.calls, -rec.self_ir, rec.symbol),
    )
    for rec in call_symbols[:top]:
        lines.append(
            f"cg call-symbol symbol={encode_symbol(rec.symbol)} "
            f"calls={rec.calls} ir={rec.self_ir}"
        )
    return lines


def positive_int(text):
    if not DIGITS_RE.fullmatch(text):
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {text!r}")
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {text!r}")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Summarize a raw callgrind profile for the H1 verification fixture."
    )
    parser.add_argument("--profile", required=True, help="raw callgrind output file")
    parser.add_argument(
        "--requests", required=True, type=positive_int, help="request count in the measured window"
    )
    parser.add_argument(
        "--top", type=positive_int, default=10, help="number of symbol rows per summary list"
    )
    args = parser.parse_args(argv)
    try:
        with open(args.profile, "r", encoding="utf-8") as handle:
            text = handle.read()
        lines = summarize(text, args.requests, args.top)
    except (OSError, UnicodeDecodeError, ProfileError) as error:
        sys.stderr.write(f"FAIL h1-callgrind-summarize: {error}\n")
        return 1
    sys.stdout.write("".join(line + "\n" for line in lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
