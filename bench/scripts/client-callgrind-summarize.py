#!/usr/bin/env python3
"""Summarize a raw callgrind profile of a client investigation run.

Input format
------------
The parser reads callgrind's raw text format (the format valgrind writes with
``--callgrind-out-file``). It requires an ``events:`` line containing ``Ir``, resolves compressed
``fn=``/``cfn=``, ``fl=``/``cfi=`` and ``ob=``/``cob=`` identifiers, and tracks the current
function, file and object context. Cost lines carry one value per ``positions:`` field followed by
one value per ``events:`` event; the Ir value is taken from the ``Ir`` event column. A cost line
immediately following a ``calls=`` line is that call record's callee-inclusive cost and is excluded
from the caller's self Ir; every other cost line is self Ir of the current function. Each
``calls=`` line is one call record: its count is added to the total call count and the target
function's incoming call count.

The ``summary:`` header is not used for validation. A profile collected with
``--instr-atstart=no`` and enabled/disabled with ``callgrind_control -i on`` / ``-i off`` reports
``summary: 0`` even though the body carries the real costs; the total self Ir is computed from the
parsed self cost lines and, when the ``totals:`` footer is present, that computed total must equal
``totals:``. A profile without an ``events:`` line containing ``Ir``, without any ``fn=``
section, with a malformed line, with non-positive self Ir, or whose ``totals:`` disagrees with the
parsed self Ir is refused before anything is printed to stdout.

Attribution buckets
-------------------
Each function is classified exactly once into one fixed attribution bucket, by the
first matching rule in the order below. Output rows are emitted in the separate fixed
``BUCKET_ORDER`` (the attributed table order), and the sum of bucket Ir equals the total self Ir.

Classification rules (first match wins):

1. ``alloc``: allocator symbols. ``lean_alloc_*``, ``lean_alloc``, ``mi_*``, strings starting
   ``operator new``/``operator delete``, and base symbols (before any ``@version``) equal to
   ``malloc``, ``calloc``, ``realloc``, ``free``, ``_Znwm``, ``_Znam``, ``_ZdlPv``, ``_ZdlPvm`` or
   ``_ZdaPv``, or starting with a mangled alloc prefix.
2. ``driver-schedule-wait``: lowered symbol contains ``clientinvestigation``, ``lp_cinv_``,
   ``driver.``, ``measureloop``, ``runworkerprogram``, ``runpinnedworkers``, ``runpinnedexact``,
   ``runpinnedtimed``, ``runexact``, ``runtimed``, ``exactloop``, ``timedloop``,
   ``pullstreamevents``, ``finishstream``, ``runworkload``, ``coldhandshake``,
   ``clientoperation``, ``standaloneoperation``, ``executemode``, ``runcarriers``,
   ``executor_park``, ``executor.park``, ``parkcount``, ``unpark``, ``mononanos``,
   ``io_sleep``, ``lean_dbg_sleep``, ``sleep_for`` or ``thread_sleep``. This rule is checked
   before the client-bucket rules so driver helpers (for example ``pullStreamEventsTimed``)
   do not land in a protocol bucket.
3. ``awaited-send-recv``: lowered symbol contains any of ``awaitedroute``, ``awaited_route``,
   ``awaitedsend``, ``awaitedrecv``, ``awaited_send``, ``awaited_recv``, ``rawsend``,
   ``rawrecv``, ``sendrecv``, ``recvwith``, ``sendwith``, ``sendallwith``, ``sendbuffered``,
   ``recvcore``, ``readslot_recv``, ``pinnedclient_send``, ``pinnedclient_recv``,
   ``awaitread``, ``awaitwrite``, ``await_read``, ``await_write``, ``socketread``,
   ``socketwrite``, ``streamread``, ``streamwrite``, ``tcpread``, ``tcpwrite``,
   ``pinnedconn``, ``connection_start``, ``transportleanin_connection``,
   ``transportleanin_exchange``, ``transportleanin_transport``, ``transportleanin.connection``,
   ``transportleanin.exchange`` or ``transportleanin.transport``.
4. ``pinned-entry-stop-item``: lowered symbol contains any of ``pinnedentry``, ``pinned_entry``,
   ``stopitem``, ``stop_item``, ``stoptask``, ``stop_task``, ``readstop``, ``newstoptask``,
   ``task.cancel``, ``task_cancel``, ``cancelsettle`` or ``pinned.start``.
5. ``io-ref-latch``: lowered symbol contains any of ``io.ref``, ``io_ref``, ``ioref``, ``latch``,
   ``std.mutex``, ``std_mutex``, ``condvar``, ``refcell``, ``np_atomic`` or ``threadcell``.
6. ``refcount-mark``: lowered symbol contains any of ``refcount``, ``ref_count``, ``lean_inc``,
   ``lean_dec``, ``lean_del``, ``lean_mark``, ``lean_unmark``, ``mark_persistent``, ``rc_inc``,
   ``rc_dec`` or ``delayedrc``.
7. ``body-source-reader``: lowered symbol contains any of ``bodysource``, ``body_source``,
   ``bodyreader``, ``body_reader``, ``openreader``, ``open_reader``, ``writebody``, ``readbody``,
   ``read_body``, ``pullnext``, ``pull_next``, ``pullstream``, ``streampiece``,
   ``foldstreaming`` or ``sourceopen``.
8. ``machine-cell-join``: lowered symbol contains any of ``machine``, ``managercell``,
   ``manager_cell``, ``threadcell``, ``cell``, ``join.onready``, ``joinonready``, ``task.join``,
   ``task_join``, ``runmach``, ``promise`` or ``awaitshared``.
9. ``stream-dispatch``: lowered symbol contains any of ``h2connection``, ``h2_connection``,
   ``streamhandle``, ``stream_handle``, ``openstream``, ``open_stream``, ``streampolicy``,
   ``stream_policy``, ``session_stream``, ``streamdispatch``, ``admitgates``, ``performactions``,
   ``applyevent`` or ``multiplex``.
10. ``h1-pool-queue``: lowered symbol contains any of ``h1pool``, ``h1_pool``, ``originpool``,
    ``origin_pool``, ``poolkey``, ``pool_key``, ``openlease``, ``open_lease``, ``acquirelease``,
    ``acquire_lease``, ``lanecommand``, ``lane_command``, ``wakeactor``, ``wake_actor``,
    ``pendingqueue``, ``pending_queue``, ``pending_limit``, ``enqueue`` or ``dequeue``.
11. ``http-protocol``: symbols starting ``Http.``, ``Http::``, ``Http.H1.``, ``Http.Server.``,
    ``lp_http_``, or lowered symbol starting ``http.``, ``http::``, ``http_``, ``l_http``,
    ``httpwire``, ``httpsession``, ``httph1``, ``httph2`` or ``lp_http_``.
12. ``runtime-other``: symbols starting ``LeanIn.``, ``LeanIn::``, ``lean_`` (non-allocator),
    ``lean::``, ``l_lean``, ``lp_leanin_``, ``TransportLeanin.``, ``TransportLeanin::``,
    ``TransportStd.``, ``TransportStd::``, ``lp_transport_`` or lowered symbol starting
    ``leanin.``, ``leanin::``, ``lean::``, ``l_``, ``np_``, ``l_leanin``, ``l_lean``,
    ``l_transport``, ``transportleanin.``, ``transportstd.``, ``std.async.`` or ``std::__1``.
    Lean native runtime helpers (including the IR interpreter used by ``lean --run``) also
    land here when they are not matched by a more specific client bucket.
13. ``system``: exact ``syscall``/``read``/``write``/``close``/``socket``/``connect``/``memcpy``/
    ``memmove``/``memset``/``nanosleep``/``clock_nanosleep``; symbols starting ``uv_``, ``__``,
    ``pthread_``, ``epoll``, ``poll``, ``recv``, ``send`` or ``accept``; or a function whose
    non-unknown file/object names all contain ``/libc``, ``libc.so``, ``libuv`` or
    ``ld-linux`` (case-insensitive), excluding allocator symbols.
14. ``other``: every remaining symbol.

Categories
----------
Categories are derived from the bucket so they form an exact partition of the same total, in the
fixed order ``alloc system http runtime other``: bucket ``alloc`` maps to ``alloc``, ``system`` to
``system``, ``http-protocol`` to ``http``, ``other`` to ``other``, and every other attribution
bucket maps to ``runtime``.

Output (stdout, emitted only after full validation, in this fixed order)
-----------------------------------------------------------------------
1. ``cinv-cg profile execution=<interpreted|native|unknown> Ir_total=<int> requests=<int>
   ir_per_req=<float:.1f>`` (the execution label comes from ``--execution``; default
   ``unknown``)
2. ``cinv-cg category <alloc|system|http|runtime|other> ir=<int> share_pct=<float:.1f>``
3. ``cinv-cg alloc calls=<int> ir=<int> ir_per_req=<float:.1f>`` (incoming calls to and self Ir
   of alloc-bucket functions)
4. up to ``--top`` ``cinv-cg alloc-symbol symbol=<token> calls=<int> ir=<int>`` rows, sorted by
   calls descending, Ir descending, symbol ascending.
5. ``cinv-cg bucket <name> ir=<int> calls=<int>`` for each name in the fixed ``BUCKET_ORDER``:
   ``awaited-send-recv pinned-entry-stop-item io-ref-latch refcount-mark alloc
   body-source-reader machine-cell-join stream-dispatch h1-pool-queue driver-schedule-wait
   http-protocol runtime-other system other``. Bucket Ir sums to the total; ``calls`` is the sum
   of incoming calls of functions in that bucket.
6. Blocking-pool sub-attribution: ``cinv-cg blocking-pool calls=<int> ir=<int>`` aggregates
   every function whose lowered symbol contains ``blockingpool``, ``blocking_pool`` or
   ``spawnblocking`` (incoming calls and self Ir); followed by up to ``--top``
   ``cinv-cg blocking-pool-symbol symbol=<token> calls=<int> ir=<int>`` rows sorted by calls
   descending, Ir descending, symbol ascending. `blocking-pool` is a cross-cutting
   sub-attribution independent of the 14-bucket partition; matching symbols keep their own
   bucket classification (the real `Std_Mutex.atomically` helpers match the earlier `std_mutex`
   rule and classify in `io-ref-latch`, while other matching `BlockingPool`/`spawnBlocking`
   symbols fall in `runtime-other`); the 14-bucket partition and sums are unchanged.
7. ``cinv-cg syscall symbol=<token> calls=<int> ir=<int>`` for every function whose base symbol
   matches the syscall vocabulary: exact ``syscall``, ``read``, ``write``, ``close``, ``socket``,
   ``connect``, ``recv``, ``send``, ``recvfrom``, ``sendto``, ``accept``, ``accept4``, ``poll``,
   ``epoll_wait``, ``epoll_ctl``, ``epoll_create1``, ``memcpy``, ``memmove``, ``memset``; or a
   base prefix ``uv_``, ``syscall``, ``recv``, ``send``, ``read``, ``write``, ``__libc_``.
8. up to ``--top`` ``cinv-cg symbol symbol=<token> calls=<int> ir=<int>`` self symbols sorted by
   self Ir descending, calls descending, symbol ascending.

Whitespace inside a symbol token is percent-encoded as ``%20``.
"""

import argparse
import re
import sys

IR_EVENT = "Ir"
CATEGORY_ORDER = ("alloc", "system", "http", "runtime", "other")
BUCKET_ORDER = (
    "awaited-send-recv",
    "pinned-entry-stop-item",
    "io-ref-latch",
    "refcount-mark",
    "alloc",
    "body-source-reader",
    "machine-cell-join",
    "stream-dispatch",
    "h1-pool-queue",
    "driver-schedule-wait",
    "http-protocol",
    "runtime-other",
    "system",
    "other",
)
BUCKET_TO_CATEGORY = {
    "alloc": "alloc",
    "system": "system",
    "http-protocol": "http",
    "other": "other",
}
ALLOC_EXACT = frozenset(
    ("malloc", "calloc", "realloc", "free", "_Znwm", "_Znam", "_ZdlPv", "_ZdlPvm", "_ZdaPv")
)
ALLOC_MANGLED_PREFIXES = ("_Znwm", "_Znam", "_ZdlPv", "_ZdlPvm", "_ZdaPv")
BLOCKING_POOL_MARKERS = ("blockingpool", "blocking_pool", "spawnblocking")
SYSTEM_EXACT = frozenset(
    (
        "syscall",
        "read",
        "write",
        "close",
        "socket",
        "connect",
        "memcpy",
        "memmove",
        "memset",
        "nanosleep",
        "clock_nanosleep",
    )
)
SYSTEM_PREFIXES = ("uv_", "__", "pthread_", "epoll", "poll", "recv", "send", "accept")
SYSTEM_PATH_MARKERS = ("/libc", "libc.so", "libuv", "ld-linux")
SYSCALL_EXACT = frozenset(
    (
        "syscall",
        "read",
        "write",
        "close",
        "socket",
        "connect",
        "recv",
        "send",
        "recvfrom",
        "sendto",
        "accept",
        "accept4",
        "poll",
        "epoll_wait",
        "epoll_ctl",
        "epoll_create1",
        "memcpy",
        "memmove",
        "memset",
    )
)
SYSCALL_PREFIXES = ("uv_", "syscall", "recv", "send", "read", "write", "__libc_")
AWAITED_SEND_RECV_MARKERS = (
    "awaitedroute",
    "awaited_route",
    "awaitedsend",
    "awaitedrecv",
    "awaited_send",
    "awaited_recv",
    "rawsend",
    "rawrecv",
    "sendrecv",
    "recvwith",
    "sendwith",
    "sendallwith",
    "sendbuffered",
    "recvcore",
    "readslot_recv",
    "pinnedclient_send",
    "pinnedclient_recv",
    "awaitread",
    "awaitwrite",
    "await_read",
    "await_write",
    "socketread",
    "socketwrite",
    "streamread",
    "streamwrite",
    "tcpread",
    "tcpwrite",
    "pinnedconn",
    "connection_start",
    "transportleanin_connection",
    "transportleanin_exchange",
    "transportleanin_transport",
    "transportleanin.connection",
    "transportleanin.exchange",
    "transportleanin.transport",
)
PINNED_STOP_MARKERS = (
    "pinnedentry",
    "pinned_entry",
    "stopitem",
    "stop_item",
    "stoptask",
    "stop_task",
    "readstop",
    "newstoptask",
    "task.cancel",
    "task_cancel",
    "cancelsettle",
    "pinned.start",
)
IO_REF_LATCH_MARKERS = (
    "io.ref",
    "io_ref",
    "ioref",
    "latch",
    "std.mutex",
    "std_mutex",
    "condvar",
    "refcell",
    "np_atomic",
    "threadcell",
)
REFCOUNT_MARKERS = (
    "refcount",
    "ref_count",
    "lean_inc",
    "lean_dec",
    "lean_del",
    "lean_mark",
    "lean_unmark",
    "mark_persistent",
    "rc_inc",
    "rc_dec",
    "delayedrc",
)
BODY_SOURCE_MARKERS = (
    "bodysource",
    "body_source",
    "bodyreader",
    "body_reader",
    "openreader",
    "open_reader",
    "writebody",
    "readbody",
    "read_body",
    "pullnext",
    "pull_next",
    "pullstream",
    "streampiece",
    "foldstreaming",
    "sourceopen",
)
MACHINE_CELL_JOIN_MARKERS = (
    "machine",
    "managercell",
    "manager_cell",
    "threadcell",
    "cell",
    "join.onready",
    "joinonready",
    "task.join",
    "task_join",
    "runmach",
    "promise",
    "awaitshared",
)
STREAM_DISPATCH_MARKERS = (
    "h2connection",
    "h2_connection",
    "streamhandle",
    "stream_handle",
    "openstream",
    "open_stream",
    "streampolicy",
    "stream_policy",
    "session_stream",
    "streamdispatch",
    "admitgates",
    "performactions",
    "applyevent",
    "multiplex",
)
H1_POOL_QUEUE_MARKERS = (
    "h1pool",
    "h1_pool",
    "originpool",
    "origin_pool",
    "poolkey",
    "pool_key",
    "openlease",
    "open_lease",
    "acquirelease",
    "acquire_lease",
    "lanecommand",
    "lane_command",
    "wakeactor",
    "wake_actor",
    "pendingqueue",
    "pending_queue",
    "pending_limit",
    "enqueue",
    "dequeue",
)
DRIVER_SCHEDULE_MARKERS = (
    "clientinvestigation",
    "lp_cinv_",
    "driver.",
    "measureloop",
    "runworkerprogram",
    "runpinnedworkers",
    "runpinnedexact",
    "runpinnedtimed",
    "runexact",
    "runtimed",
    "exactloop",
    "timedloop",
    "pullstreamevents",
    "finishstream",
    "runworkload",
    "coldhandshake",
    "clientoperation",
    "standaloneoperation",
    "executemode",
    "runcarriers",
    "executor_park",
    "executor.park",
    "parkcount",
    "unpark",
    "mononanos",
    "io_sleep",
    "lean_dbg_sleep",
    "sleep_for",
    "thread_sleep",
)
HTTP_PREFIXES = (
    "Http.",
    "Http::",
    "Http.H1.",
    "Http.Server.",
    "lp_http_",
)
HTTP_LOWER_PREFIXES = (
    "http.",
    "http::",
    "http_",
    "l_http",
    "httpwire",
    "httpsession",
    "httph1",
    "httph2",
    "lp_http_",
)
RUNTIME_PREFIXES = (
    "LeanIn.",
    "LeanIn::",
    "lean_",
    "lean::",
    "l_lean",
    "lp_leanin_",
    "TransportLeanin.",
    "TransportLeanin::",
    "TransportStd.",
    "TransportStd::",
    "lp_transport_",
)
RUNTIME_LOWER_PREFIXES = (
    "leanin.",
    "leanin::",
    "lean::",
    "l_",
    "np_",
    "transportleanin.",
    "transportstd.",
    "std.async.",
    "std::__1",
)
POSITION_RE = re.compile(r"\*|[+-]?[0-9]+")
DIGITS_RE = re.compile(r"[0-9]+")
WHITESPACE_RE = re.compile(r"\s")


class ProfileError(Exception):
    """A malformed or inconsistent callgrind raw profile."""


class FunctionRecord:
    __slots__ = ("symbol", "self_ir", "calls", "files", "objects", "category", "bucket")

    def __init__(self, symbol):
        self.symbol = symbol
        self.self_ir = 0
        self.calls = 0
        self.files = set()
        self.objects = set()
        self.category = "other"
        self.bucket = "other"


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


def _contains_any(lowered, markers):
    return any(marker in lowered for marker in markers)


def classify_bucket(symbol, files, objects):
    """Classify one symbol into its attribution bucket by the documented first-match order."""
    lowered = symbol.lower()
    base = symbol.split("@", 1)[0]
    if (
        symbol.startswith("lean_alloc_")
        or symbol == "lean_alloc"
        or symbol.startswith("mi_")
        or symbol.startswith(("operator new", "operator delete"))
    ):
        return "alloc"
    if base in ALLOC_EXACT or base.startswith(ALLOC_MANGLED_PREFIXES):
        return "alloc"
    if _contains_any(lowered, DRIVER_SCHEDULE_MARKERS):
        return "driver-schedule-wait"
    if _contains_any(lowered, AWAITED_SEND_RECV_MARKERS):
        return "awaited-send-recv"
    if _contains_any(lowered, PINNED_STOP_MARKERS):
        return "pinned-entry-stop-item"
    if _contains_any(lowered, IO_REF_LATCH_MARKERS):
        return "io-ref-latch"
    if _contains_any(lowered, REFCOUNT_MARKERS):
        return "refcount-mark"
    if _contains_any(lowered, BODY_SOURCE_MARKERS):
        return "body-source-reader"
    if _contains_any(lowered, MACHINE_CELL_JOIN_MARKERS):
        return "machine-cell-join"
    if _contains_any(lowered, STREAM_DISPATCH_MARKERS):
        return "stream-dispatch"
    if _contains_any(lowered, H1_POOL_QUEUE_MARKERS):
        return "h1-pool-queue"
    if symbol.startswith(HTTP_PREFIXES) or lowered.startswith(HTTP_LOWER_PREFIXES):
        return "http-protocol"
    if symbol.startswith(RUNTIME_PREFIXES) or lowered.startswith(RUNTIME_LOWER_PREFIXES):
        return "runtime-other"
    if base in SYSTEM_EXACT or symbol.startswith(SYSTEM_PREFIXES):
        return "system"
    known_objects = [
        marker for marker in (files | objects) if marker and marker != "???" and not marker.endswith("/???")
    ]
    if known_objects and all(
        any(needle in marker.lower() for needle in SYSTEM_PATH_MARKERS)
        for marker in known_objects
    ):
        return "system"
    return "other"


def category_for_bucket(bucket):
    return BUCKET_TO_CATEGORY.get(bucket, "runtime")


def is_syscall_symbol(symbol):
    base = symbol.split("@", 1)[0]
    lowered = base.lower()
    return base in SYSCALL_EXACT or lowered.startswith(SYSCALL_PREFIXES)


def encode_symbol(symbol):
    return WHITESPACE_RE.sub("%20", symbol)


def summarize(text, requests, top, execution="unknown"):
    parsed = parse_profile(text)
    total = parsed.total_self_ir
    category_ir = {name: 0 for name in CATEGORY_ORDER}
    bucket_ir = {name: 0 for name in BUCKET_ORDER}
    bucket_calls = {name: 0 for name in BUCKET_ORDER}

    for rec in parsed.functions.values():
        rec.bucket = classify_bucket(rec.symbol, rec.files, rec.objects)
        rec.category = category_for_bucket(rec.bucket)
        category_ir[rec.category] += rec.self_ir
        bucket_ir[rec.bucket] += rec.self_ir
        bucket_calls[rec.bucket] += rec.calls

    if sum(category_ir.values()) != total:
        raise ProfileError(
            f"category Ir sum {sum(category_ir.values())} does not equal total {total}"
        )
    if sum(bucket_ir.values()) != total:
        raise ProfileError(f"bucket Ir sum {sum(bucket_ir.values())} does not equal total {total}")

    lines = [
        f"cinv-cg profile execution={execution} Ir_total={total} requests={requests} "
        f"ir_per_req={total / requests:.1f}"
    ]
    for name in CATEGORY_ORDER:
        share = category_ir[name] * 100.0 / total
        lines.append(f"cinv-cg category {name} ir={category_ir[name]} share_pct={share:.1f}")

    alloc_records = [
        rec for rec in parsed.functions.values() if rec.bucket == "alloc"
    ]
    alloc_calls = sum(rec.calls for rec in alloc_records)
    alloc_ir = sum(rec.self_ir for rec in alloc_records)
    lines.append(
        f"cinv-cg alloc calls={alloc_calls} ir={alloc_ir} "
        f"ir_per_req={alloc_ir / requests:.1f}"
    )
    alloc_symbols = sorted(
        (rec for rec in alloc_records if rec.calls > 0 or rec.self_ir > 0),
        key=lambda rec: (-rec.calls, -rec.self_ir, rec.symbol),
    )
    for rec in alloc_symbols[:top]:
        lines.append(
            f"cinv-cg alloc-symbol symbol={encode_symbol(rec.symbol)} "
            f"calls={rec.calls} ir={rec.self_ir}"
        )

    for name in BUCKET_ORDER:
        lines.append(
            f"cinv-cg bucket {name} ir={bucket_ir[name]} calls={bucket_calls[name]}"
        )

    blocking_records = [
        rec
        for rec in parsed.functions.values()
        if _contains_any(rec.symbol.lower(), BLOCKING_POOL_MARKERS)
        and (rec.calls > 0 or rec.self_ir > 0)
    ]
    blocking_calls = sum(rec.calls for rec in blocking_records)
    blocking_ir = sum(rec.self_ir for rec in blocking_records)
    lines.append(f"cinv-cg blocking-pool calls={blocking_calls} ir={blocking_ir}")
    blocking_symbols = sorted(
        blocking_records, key=lambda rec: (-rec.calls, -rec.self_ir, rec.symbol)
    )
    for rec in blocking_symbols[:top]:
        lines.append(
            f"cinv-cg blocking-pool-symbol symbol={encode_symbol(rec.symbol)} "
            f"calls={rec.calls} ir={rec.self_ir}"
        )

    syscall_records = sorted(
        (
            rec
            for rec in parsed.functions.values()
            if is_syscall_symbol(rec.symbol) and (rec.calls > 0 or rec.self_ir > 0)
        ),
        key=lambda rec: (-rec.calls, -rec.self_ir, rec.symbol),
    )
    for rec in syscall_records:
        lines.append(
            f"cinv-cg syscall symbol={encode_symbol(rec.symbol)} "
            f"calls={rec.calls} ir={rec.self_ir}"
        )

    top_symbols = sorted(
        (
            rec
            for rec in parsed.functions.values()
            if rec.calls > 0 or rec.self_ir > 0
        ),
        key=lambda rec: (-rec.self_ir, -rec.calls, rec.symbol),
    )
    for rec in top_symbols[:top]:
        lines.append(
            f"cinv-cg symbol symbol={encode_symbol(rec.symbol)} "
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
        description="Summarize a raw callgrind profile of a client investigation run."
    )
    parser.add_argument("--profile", required=True, help="raw callgrind output file")
    parser.add_argument(
        "--requests", required=True, type=positive_int, help="measured request count in the profile"
    )
    parser.add_argument(
        "--top", type=positive_int, default=10, help="number of symbol rows per summary list"
    )
    parser.add_argument(
        "--execution",
        choices=("interpreted", "native", "unknown"),
        default="unknown",
        help="execution label recorded in the profile summary header",
    )
    args = parser.parse_args(argv)
    try:
        with open(args.profile, "r", encoding="utf-8") as handle:
            text = handle.read()
        lines = summarize(text, args.requests, args.top, args.execution)
    except (OSError, UnicodeDecodeError, ProfileError) as error:
        sys.stderr.write(f"FAIL client-callgrind-summarize: {error}\n")
        return 1
    sys.stdout.write("".join(line + "\n" for line in lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
