# H1 verification fixture

Reusable loopback-only fixture for the Gavin-shape H1 regression and gated callgrind A/B: the
old-shape request-throughput table for the serving arms (`h1-single-pinned-buffered`, `h1-compat`,
`node-h1`) and a callgrind profile summary over 200 sequential keep-alive requests. The canonical
route-matrix glossary and old-to-canonical mapping live in `packages/http-server-leanin/README.md`
and under **Historical benchmark naming** below. Every figure in the historical workstation
development-loop sections below is a workstation development-loop baseline recorded from an
executed run, while the v0.27.0 reference-instance section records the leased-instance rows; the
fixture behavior checks and drivers assert output shapes only and never assert measured values,
while the document-shape phase asserts recorded documentation facts only. The current LeanIn pin is `v0.34.1` at commit
`8fd028ee28d00368e40c2fcfad1c31258f4ef099`. The recorded baseline rows below are historical
workstation development-loop baselines from an earlier pin, recorded and never asserted; the
historical LeanIn `v0.26.0` final re-run at commit
`8e75510b78165c89c7d1f1207c4e1de42dc093f8` is recorded under
**Recorded workstation development-loop final verification (LeanIn v0.26.0)**, while the earlier
baselines remain as history. A final v0.26.0 verification at LeanIn `v0.26.1` is recorded under
**Recorded v0.26.0 final verification (LeanIn v0.26.1)**; earlier sections are preserved as
history. The v0.27.0 reference-instance H1 verification at LeanIn `v0.34.0` is recorded under
**Recorded v0.27.0 reference-instance H1 verification (LeanIn v0.34.0)**; earlier sections are
preserved as history.

Historical `node-h1` single-process rows in this document and in `docs/PERFORMANCE.md` compare a
single-process Node anchor against Lean and other server rows with different request-processing
worker/thread counts; those unmatched-thread comparisons are diagnostic-only and are never headline
or acceptance evidence. The dated **Recorded workstation development-loop matched-worker serving
matrix (2026-12-21)** section in `docs/PERFORMANCE.md` records the matched-worker profile at 1/2/4/8
workers and supersedes them for equal-thread comparisons. Every historical heading, row, command,
and annotation in this document remains preserved as recorded.

## Construction

All traffic is loopback `127.0.0.1` on an ephemeral port announced by the server as exactly one
`PORT <n>` line. Every response is HTTP/1.1 status 200 with `Content-Length: 200` and the same
fixed 200-byte body.

- **Serving arms.**
  - `h1-single-pinned-buffered`: `bench/.lake/build/bin/bench-serving --mode h1-single-pinned-buffered`,
    the single/pinned/buffered/h1 route `HttpServerLeanin.serveH1SinglePinnedBuffered` with the
    `BufferedHandler Context` handler contract; legacy `h1-shared` remains accepted as a deprecated input alias.
  - `h1-compat`: `bench/.lake/build/bin/bench-h1-compat`, built from `bench/H1CompatBench.lean`
    through the additive `bench-h1-compat` lake target. It is the H1 compatibility-driver arm and
    not a matrix route cell: it binds `127.0.0.1` ephemeral through the public
    `HttpServerLeanin.H1.serveConn` route with a direct `H1.StreamHandler` calling
    `H1.respond`, raises `H1.Limits.maxMessages` to `1000000000` so one keep-alive connection
    serves a whole workload point, keeps `stallTimeout` at 12000, prints `PORT <n>`, and exits 0
    on stdin EOF. `--help` exits 0 with `usage: bench-h1-compat`; invalid arguments exit nonzero
    with usage on stderr.
  - `node-h1`: `node bench/anchor-node/server.mjs --proto h1`, the existing Node `node:http`
    anchor used unchanged. It runs on the dev shell's `node`, whose version is recorded in every
    old-shape and callgrind metadata block.
- **Old-shape workloads** (`bench/scripts/h1-old-shape-client.mjs`, raw `node:net`):
  - `d1`: C persistent keep-alive connections with one outstanding request each.
  - `p16`: C persistent keep-alive connections with a pipeline window of 16 requests, refilled as
    each response completes.
  - `churn`: fresh TCP connection per request with `Connection: close`.
    The client validates an `HTTP/1.1 200` status line, a single `Content-Length: 200`, and a
    200-byte response body by length (body bytes are not compared); any socket error, premature
    close, stall, malformed or non-200 response, or zero-completion run exits nonzero.
- **Old-shape driver** (`bench/scripts/run-h1-old-shape.sh`): defaults are arms
  `h1-single-pinned-buffered,h1-compat,node-h1` (legacy `h1-shared` accepted as a deprecated input
  alias), workloads `d1,p16,churn`, connections `1,8,32`, point duration
  5000 ms, server CPU 2, client CPU 3, output `bench/results/h1-old-shape`, binaries
  `bench/.lake/build/bin/bench-serving` and `bench/.lake/build/bin/bench-h1-compat`; `--no-build`
  skips the one-time build of both targets. Each point starts a fresh server process with
  FIFO-held stdin pinned with `taskset -c <server_cpu>`, drives
  one client pinned with `taskset -c <client_cpu>` for the point duration, closes server stdin,
  and waits for clean server exit 0. CPUs are validated nonnegative, distinct, and below `nproc`.
  Raw per-point server and client captures are written under `--out` (`bench/results/` is
  gitignored).
- **Sequential client** (`bench/scripts/h1-sequential-client.mjs`): one TCP connection carrying
  exactly N sequential keep-alive `GET <path>` requests (default path `/bench`), validating a
  complete response with status `HTTP/1.1 200`, a single `Content-Length: 200`, and 200 body bytes
  (by length; body bytes are not compared) before sending the next. With `--gate-stdin` it prints
  `READY`, waits for one `GO` line, sends the requests, prints and flushes
  `DONE requests=<N> completed=<N> errors=0` immediately after the final response completes while
  the keep-alive connection is still open, then waits for stdin EOF before `closeGracefully` and
  exit 0. Without `--gate-stdin` it prints `DONE` while the connection is open and closes
  gracefully before exiting 0. On a request or connection error it prints
  `DONE requests=<N> completed=<c> errors=1`, destroys the socket, and exits 1 immediately without
  waiting for stdin EOF; argument errors print usage to stderr and exit 1 without a `DONE` line. A
  successful or failed request run prints exactly one `DONE` line.
- **Callgrind driver** (`bench/scripts/run-h1-callgrind.sh`): defaults are
  `--arm h1-single-pinned-buffered` (or `h1-compat`; legacy `h1-shared` accepted as a deprecated
  input alias), `--requests 200`, `--path /bench`, server CPU 2, client CPU 3, output
  `bench/results/h1-callgrind`, `--valgrind valgrind`, `--callgrind-control callgrind_control`,
  `--server-bin bench/.lake/build/bin/bench-serving` and
  `--compat-bin bench/.lake/build/bin/bench-h1-compat`; `--no-build` skips the one-target build.
- **Summarizer** (`bench/scripts/h1-callgrind-summarize.py`): Python 3 stdlib raw-callgrind-format
  parser emitting the `cg` summary rows below. It reads the raw text format, requires an `events:`
  line containing `Ir`, resolves compressed function/file/object identifiers, counts self Ir from
  non-`calls=` cost lines, and treats the cost line after a `calls=` line as callee cost excluded
  from the caller's self Ir. Calls, edges, and per-target call counts come from `calls=`/`cfn=`
  records. The CLI takes required `--profile PATH` and `--requests N` and optional `--top N`
  (default 10, the row cap for both symbol lists); `cg alloc` sums incoming call counts targeting
  alloc-classified functions and their self Ir, and `cg call` sums the call counts of every call
  record and counts the records as edges. The header `summary:` line is ignored because a
  windowed profile started with `--instr-atstart=no` and toggled with
  `callgrind_control -i on`/`-i off` can report `summary: 0`
  while the footer `totals:` carries the real window Ir; when `totals:` is present the parsed
  self-Ir total must equal it. A profile without `events:` containing `Ir`, without any `fn=`
  section, with a malformed line, or with non-positive self Ir exits 1 with
  `FAIL h1-callgrind-summarize: <reason>` on stderr and no stdout.
- **Fixture contract** (`bench/contracts/h1-verification-shape.sh`): bounded shape contract over
  parser controls, a tiny honest old-shape matrix, the H1-compat health and gated-client ordering
  checks, summarizer positive/negative controls, callgrind gate refusals, and both actual gated
  callgrind recipes when host tools are present. It asserts shapes, bindings, relations, and exit
  statuses, never figure values.

### Function classification

The summarizer classifies each function's symbol with the first matching rule in this fixed order
(the full rules are in the script docstring):

1. `alloc`: `lean_alloc_*` or `lean_alloc`, `mi_*`, `operator new`/`operator delete`, base
   `malloc`/`calloc`/`realloc`/`free`, and mangled `_Znwm`/`_Znam`/`_ZdlPv`/`_ZdlPvm`/`_ZdaPv`.
1. `http`: symbols starting with `Http.`, `Http::`, `HttpServerLeanin.`, `HttpServerLeanin::`,
   `Http.H1.`, `Http.Server.`, or `lp_http_`.
1. `runtime`: symbols starting with `LeanIn.`, `LeanIn::`, `lean_` (non-allocator), `lean::`,
   `l_lean`, or `lp_leanin_`.
1. `system`: exact `syscall`/`read`/`write`/`close`/`socket`/`connect`/`memcpy`/`memmove`/`memset`;
   prefixes `uv_`, `__`, `pthread_`, `epoll`, `poll`, `recv`, `send`, `accept`; or file/object
   names containing `/libc`, `libc.so`, `libuv`, or `ld-linux`, excluding allocator symbols.
1. `other`: every remaining symbol, including `std::__1::...` and remaining `l_*` symbols.

## Exact repo-root commands

Run all commands from the repository root through the flake dev shell:

```bash
# Build both bench executables once.
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'

# Full default old-shape table: 3 arms x 3 workloads x C=1,8,32 at 5000 ms points.
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh

# Gated callgrind 200-request workload, one arm at a time.
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat

# Fixture contract (builds both targets once, then runs bounded checks and both callgrind arms).
nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh

# Callgrind tool-gate refusal controls (expected exit 2, before any build or run).
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh \
  --valgrind /nonexistent/valgrind --no-build
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh \
  --callgrind-control /nonexistent/callgrind_control --no-build
```

The driver options also allow short runs, for example
`bash bench/scripts/run-h1-old-shape.sh --arms h1-compat --workloads d1 --connections 1 --duration-ms 250 --no-build`.

The repository's full gate is unchanged by this fixture. The final measured rows and the
`docs/PERFORMANCE.md`/`AGENTS.md` entries are recorded under **Recorded workstation
development-loop final verification (LeanIn v0.26.0)** below and in `docs/PERFORMANCE.md`; the
historical development-loop baselines, fixture construction, commands, and grammar remain recorded
here.

## Output grammar

All meta and table rows are single keyed lines on stdout; errors go to stderr and exit nonzero.

- `oldshape-meta <key>=<value>` emits exactly 15 single-key lines:
  `timestamp`, `uname`, `lean_version`, `node_version`, `nproc`, `cpu_model`, `governor`,
  `server_cpu`, `client_cpu`, `pinning`, `duration_ms`, `arms`, `workloads`, `connections`,
  `caveat`. `pinning` records `taskset -c <server_cpu> server; taskset -c <client_cpu> client (disjoint)`, and `caveat` records that values are workstation development-loop baselines,
  recorded, never asserted.
- `oldshape arm=<h1-single-pinned-buffered|h1-compat|node-h1> workload=<d1|p16|churn> connections=<C> requests=<n> elapsed_ms=<n.n> req_s=<n.nn> errors=0`
  emits one row per point in arm-outer, workload-middle, connections-inner order.
- Old-shape captures: `<point>.server.txt` carries exactly one `PORT <n>` line, and
  `<point>.client.txt` carries exactly one
  `client workload=<d1|p16|churn> connections=<C> requests=<n> elapsed_ms=<n.n> req_s=<n.nn> errors=0`
  row matching the table row.
- `cg-meta <key>=<value>` emits exactly 18 single-key lines: `timestamp`, `arm`, `server_bin`,
  `requests`, `path`, `server_cpu`, `client_cpu`, `pinning`, `valgrind_version`, `lean_version`,
  `node_version`, `uname`, `nproc`, `cpu_model`, `governor`, `profile`, `instrumentation`,
  `caveat`.
- `cg-event seq=<1..9> name=<name> ts_ns=<positive integer>` emits exactly nine boundary
  lines in strict sequence on success: `ready`, `instrument_on`, `go`, `done_validated`,
  `instrument_off`, `client_stdin_closed`, `client_exit`, `server_stdin_closed`, `server_exit`.
  `ts_ns` is read from the monotonic clock via
  `python3 -c 'import time; print(time.monotonic_ns())'` and is nondecreasing in `seq` order.
- `cg Ir total=<int> requests=<N> ir_per_req=<one-decimal>`.
- `cg category <http|runtime|alloc|system|other> ir=<int> share_pct=<one-decimal>` emits five
  lines in that fixed order; category Ir sums exactly to `total`, and each share is
  `ir / total * 100`.
- `cg alloc calls=<int> ir=<int> ir_per_req=<one-decimal>`.
- Up to `--top` (default 10) `cg alloc-symbol symbol=<token> calls=<int> ir=<int>` rows, sorted
  by calls descending, Ir descending, symbol ascending; whitespace in the symbol token is
  percent-encoded as `%20`.
- `cg call total_calls=<int> edges=<int>`.
- Up to `--top` (default 10) `cg call-symbol symbol=<token> calls=<int> ir=<int>` rows with the
  same sort order.
- Client/protocol rows: server `PORT <n>`, gated client `READY` and `GO` on stdin, and
  `DONE requests=<N> completed=<n> errors=<e>` (exit 0 only when `completed == N` and `errors == 0`).

## Callgrind gate and instrumentation window

`run-h1-callgrind.sh` requires `valgrind`, `callgrind_control`, `taskset`, `node`, and `python3`.
The tools are host-gated optional dependencies, not supplied by the flake dev shell, and are
checked before any build or run. A missing tool prints on stderr

```text
FAIL callgrind-tooling-unavailable: <label> not found (<tool>); callgrind profiling needs host-gated tools not supplied by the flake dev shell (valgrind, callgrind_control, util-linux taskset) plus node and python3
```

and exits 2 without creating a profile or output directory. A path override containing `/` must be
executable; a bare name is resolved with `command -v`. The old-shape driver similarly refuses
with a clear diagnostic when `taskset` is missing.

Instrumentation window construction:

1. Start the server pinned under `taskset -c <server_cpu>` with
   `valgrind --tool=callgrind --instr-atstart=no --callgrind-out-file=<profile>` and FIFO-held
   stdin; wait bounded for exactly one `PORT <n>`.
1. Start the pinned sequential client with `--gate-stdin` and its stdin as a FIFO; wait bounded
   for `READY`, which means the TCP connection is established, then emit `cg-event seq=1 name=ready`. Connection setup is therefore before instrumentation starts.
1. Run `callgrind_control -i on <server_pid>` and require exit 0, then emit `cg-event seq=2 name=instrument_on`.
1. Write `GO` to the client stdin FIFO and keep the write end open, then emit `cg-event seq=3 name=go`. The client sends 200 sequential keep-alive requests and prints `DONE` while the
   connection remains open (its `closeGracefully` path waits for stdin EOF).
1. Wait bounded for the `DONE` line while the client process is alive and the connection is still
   open; validate exactly one bound
   `DONE requests=<N> completed=<N> errors=0` row and confirm the client is still alive, then
   emit `cg-event seq=4 name=done_validated`.
1. Immediately run `callgrind_control -i off <server_pid>` and require exit 0, then emit
   `cg-event seq=5 name=instrument_off`.
1. Close the client stdin FIFO (EOF), emit `cg-event seq=6 name=client_stdin_closed`, and let the
   client run `closeGracefully` and exit 0. Wait bounded for client exit 0, reconfirm exactly one
   `DONE` row, and emit `cg-event seq=7 name=client_exit`.
1. Close the server stdin FIFO, emit `cg-event seq=8 name=server_stdin_closed`, wait bounded for
   server exit 0, emit `cg-event seq=9 name=server_exit`, verify the profile is non-empty, and
   run the summarizer.

Instrumentation is on only from `callgrind_control -i on before GO` until
`callgrind_control -i off after DONE is validated while the connection is still open`. Connection
setup before `-i on` and client close plus server shutdown after `-i off` are excluded. On any
failure after `-i on` the cleanup trap still attempts `callgrind_control -i off` while the server
is alive.

Window evidence: the nine `cg-event` lines record the observed boundaries with a monotonic
clock. The wrapper-observed `-i on` timestamp lies within `[ready, instrument_on]`, and the
wrapper-observed `-i off` timestamp lies within `[done_validated, instrument_off]`. The event
timestamps are nondecreasing along the chain `instrument_off`, `client_stdin_closed`,
`client_exit`, `server_stdin_closed`, `server_exit`, so instrumentation is switched off before the
client stdin EOF, client exit, and server shutdown. The gated sequential client prints `DONE` while the keep-alive connection is
still open and waits for stdin EOF before closing; a loopback peer serving the gated requests
observes the client EOF only after the stdin close. Event lines use the `cg-event ` prefix, not
`cg ` or `cg-meta `, so the meta and summary parsers are unaffected. A successful run emits all
nine event lines in strict sequence; a run that fails after a boundary has already emitted a
prefix of them. The summary blocks below were recorded from the baseline run and are unchanged by
the added event lines.

## Recorded workstation development-loop baseline

Observed on this host from a single run of each baseline command below, all exiting 0. The
recorded metadata printed by the old-shape driver was:

```text
oldshape-meta timestamp=2026-12-18T15:31:21Z
oldshape-meta uname=Linux 6.18.67
oldshape-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
oldshape-meta node_version=v24.21.0
oldshape-meta nproc=32
oldshape-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
oldshape-meta governor=performance
oldshape-meta server_cpu=2
oldshape-meta client_cpu=3
oldshape-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
oldshape-meta duration_ms=5000
oldshape-meta arms=h1-shared,h1-compat,node-h1
oldshape-meta workloads=d1,p16,churn
oldshape-meta connections=1,8,32
oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Command `nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh` (exit 0) printed the
27 old-shape rows (fresh server per point, server core 2, client core 3, 5000 ms points):

| arm | workload | connections | requests | elapsed_ms | req_s |
| --- | --- | --- | --- | --- | --- |
| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |
| h1-shared | d1 | 8 | 136328 | 5003.5 | 27246.40 |
| h1-shared | d1 | 32 | 147524 | 5005.1 | 29474.48 |
| h1-shared | p16 | 1 | 102776 | 5007.1 | 20526.24 |
| h1-shared | p16 | 8 | 156791 | 5009.1 | 31301.20 |
| h1-shared | p16 | 32 | 214853 | 5020.5 | 42794.86 |
| h1-shared | churn | 1 | 27709 | 5000.3 | 5541.51 |
| h1-shared | churn | 8 | 47940 | 5002.3 | 9583.66 |
| h1-shared | churn | 32 | 54516 | 5003.0 | 10896.73 |
| h1-compat | d1 | 1 | 95676 | 5000.9 | 19131.83 |
| h1-compat | d1 | 8 | 60470 | 5005.0 | 12082.03 |
| h1-compat | d1 | 32 | 120070 | 5005.4 | 23988.30 |
| h1-compat | p16 | 1 | 114391 | 5003.0 | 22864.41 |
| h1-compat | p16 | 8 | 192023 | 5006.3 | 38356.49 |
| h1-compat | p16 | 32 | 191114 | 5018.2 | 38084.13 |
| h1-compat | churn | 1 | 477 | 5008.5 | 95.24 |
| h1-compat | churn | 8 | 3776 | 5008.2 | 753.97 |
| h1-compat | churn | 32 | 11348 | 5002.4 | 2268.51 |
| node-h1 | d1 | 1 | 193578 | 5000.9 | 38708.93 |
| node-h1 | d1 | 8 | 284615 | 5003.6 | 56881.72 |
| node-h1 | d1 | 32 | 308979 | 5003.6 | 61751.05 |
| node-h1 | p16 | 1 | 522672 | 5000.8 | 104517.22 |
| node-h1 | p16 | 8 | 539703 | 5002.6 | 107885.31 |
| node-h1 | p16 | 32 | 563917 | 5010.5 | 112547.16 |
| node-h1 | churn | 1 | 51161 | 5000.1 | 10231.98 |
| node-h1 | churn | 8 | 78187 | 5000.5 | 15635.89 |
| node-h1 | churn | 32 | 82813 | 5001.0 | 16559.36 |

Caveat: single workstation run on a shared host with separate pinned cores; the rows are a
development-loop reference, not a headline, and the fixture behavior checks and drivers never
assert measured values, while the document-shape phase asserts recorded documentation facts only.

### Callgrind baseline: h1-shared

Command `nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared`
(exit 0) recorded `timestamp=2026-12-18T15:33:50Z`, `server_bin=bench/.lake/build/bin/bench-serving`,
`requests=200`, `path=/bench`, `valgrind_version=valgrind-3.27.1`, the same host and toolchain
metadata above (`uname=Linux 6.18.67`, `nproc=32`, `node_version=v24.21.0`,
`governor=performance`, server core 2, client core 3), and
`profile=bench/results/h1-callgrind/callgrind.h1-shared.out`. Its summary rows as printed:

```text
cg Ir total=49834517 requests=200 ir_per_req=249172.6
cg category http ir=7485624 share_pct=15.0
cg category runtime ir=24276542 share_pct=48.7
cg category alloc ir=7634673 share_pct=15.3
cg category system ir=4345527 share_pct=8.7
cg category other ir=6092151 share_pct=12.2
cg alloc calls=474005 ir=7634673 ir_per_req=38173.4
cg alloc-symbol symbol=mi_free calls=172488 ir=3451360
cg alloc-symbol symbol=lean_alloc_small_object_core calls=125001 ir=2128649
cg alloc-symbol symbol=mi_malloc calls=47492 ir=710888
cg alloc-symbol symbol=mi_free_size calls=47488 ir=47488
cg alloc-symbol symbol=lean_alloc_object calls=29690 ir=267210
cg alloc-symbol symbol=malloc calls=11201 ir=405547
cg alloc-symbol symbol=free calls=11200 ir=470400
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=9200 ir=101200
cg alloc-symbol symbol=operator%20delete(void*) calls=9200 ir=18400
cg alloc-symbol symbol=operator%20delete(void*,%20unsigned%20long) calls=9200 ir=9200
cg call total_calls=1768683 edges=1675
cg call-symbol symbol=mi_free calls=172488 ir=3451360
cg call-symbol symbol=lean_dec_ref_cold calls=166899 ir=4331837
cg call-symbol symbol=lean_alloc_small_object_core calls=125001 ir=2128649
cg call-symbol symbol=lean_free_object calls=80550 ir=609790
cg call-symbol symbol=lean_string_utf8_set calls=75800 ir=2685000
cg call-symbol symbol=l_Char_utf8Size calls=75800 ir=303200
cg call-symbol symbol=mi_malloc calls=47492 ir=710888
cg call-symbol symbol=mi_free_size calls=47488 ir=47488
cg call-symbol symbol=pthread_mutex_lock@@GLIBC_2.2.5 calls=38560 ir=1349600
cg call-symbol symbol=__pthread_mutex_unlock_usercnt calls=38560 ir=925440
```

### Callgrind baseline: h1-compat

Command `nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat`
(exit 0) recorded `timestamp=2026-12-18T15:33:58Z`,
`server_bin=bench/.lake/build/bin/bench-h1-compat`, `requests=200`, `path=/bench`,
`valgrind_version=valgrind-3.27.1`, the same host and toolchain metadata above, and
`profile=bench/results/h1-callgrind/callgrind.h1-compat.out`. Its summary rows as printed:

```text
cg Ir total=47317231 requests=200 ir_per_req=236586.2
cg category http ir=4616432 share_pct=9.8
cg category runtime ir=25444541 share_pct=53.8
cg category alloc ir=7856413 share_pct=16.6
cg category system ir=6726907 share_pct=14.2
cg category other ir=2672938 share_pct=5.6
cg alloc calls=512399 ir=7856413 ir_per_req=39282.1
cg alloc-symbol symbol=mi_free calls=179759 ir=3595656
cg alloc-symbol symbol=lean_alloc_small_object_core calls=120554 ir=2052558
cg alloc-symbol symbol=mi_malloc calls=59211 ir=886053
cg alloc-symbol symbol=mi_free_size calls=59203 ir=59203
cg alloc-symbol symbol=lean_alloc_object calls=52929 ir=476361
cg alloc-symbol symbol=free calls=8677 ir=356458
cg alloc-symbol symbol=malloc calls=8677 ir=313843
cg alloc-symbol symbol=operator%20delete(void*) calls=6877 ir=13754
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=6876 ir=75636
cg alloc-symbol symbol=operator%20delete(void*,%20unsigned%20long) calls=6439 ir=6439
cg call total_calls=1761030 edges=2330
cg call-symbol symbol=lean_dec_ref_cold calls=184137 ir=4134173
cg call-symbol symbol=mi_free calls=179759 ir=3595656
cg call-symbol symbol=lean_alloc_small_object_core calls=120554 ir=2052558
cg call-symbol symbol=lean_free_object calls=90374 ir=742311
cg call-symbol symbol=mi_malloc calls=59211 ir=886053
cg call-symbol symbol=mi_free_size calls=59203 ir=59203
cg call-symbol symbol=pthread_mutex_lock@@GLIBC_2.2.5 calls=53400 ir=1869000
cg call-symbol symbol=__pthread_mutex_unlock_usercnt calls=53399 ir=1281576
cg call-symbol symbol=pthread_mutex_unlock@@GLIBC_2.2.5 calls=53399 ir=160197
cg call-symbol symbol=lean_alloc_object calls=52929 ir=476361
```

These callgrind values are workstation development-loop baselines recorded by the two exact
commands above; they are never asserted.

## Recorded workstation development-loop final verification (LeanIn v0.26.0)

This section records the final workstation development-loop H1 verification run: the final
old-shape request-throughput table for `h1-shared`, `h1-compat`, and `node-h1`, and the
same-session gated callgrind before/after comparison for `h1-shared` and `h1-compat`. The
measured code state is `5d6443d6fc0a3c42b9068834e38724ac36b1b2d4`; documentation edits were made
only after that commit and do not change the bench binaries or production sources. The before
tree is `b6baef65a4f5a303dd19420b19807642d16de4d3` with LeanIn `v0.23.0` at commit
`60324d8bd10a4fc0bfa0fd84263dd098b84b6a16`; the after tree carries LeanIn `v0.26.0` at commit
`8e75510b78165c89c7d1f1207c4e1de42dc093f8`, and both trees pin `sc_tls` `v0.7.0` at commit
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. The historical sections above are unchanged.

Construction and host facts: the workstation is `guanyin` on `Linux 6.18.68` (x86_64) with
`nproc=32`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, and `governor=performance`. The toolchain
records `Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)`, `node_version=v24.21.0`, and
`valgrind_version=valgrind-3.27.1`. Every callgrind run uses `requests=200` sequential keep-alive
requests for the fixed `200-byte` body on a single loopback connection at `path=/bench`, with
`server_cpu=2`, `client_cpu=3`, and `pinning=taskset -c 2 server; taskset -c 3 client (disjoint)`.
The callgrind profiles are `bench/results/h1-callgrind/callgrind.h1-shared.out` and
`bench/results/h1-callgrind/callgrind.h1-compat.out`. The instrumentation window is:
callgrind_control -i on before GO and -i off after DONE is validated while the connection is
still open; server started with --instr-atstart=no; connection setup and shutdown excluded
(setup before -i on; client close and server shutdown after -i off). The raw metadata caveat is
`these are workstation development-loop baselines; values are recorded, never asserted`.

The host load averages (`/proc/loadavg`, first three fields) were captured outside the driver:
`4.45 3.59 2.84` before the old-shape run, `3.71 3.54 2.93` after it, `3.50 3.50 2.92` before the
callgrind quartet, `3.08 3.40 2.90` between the before and after callgrind runs, and
`2.62 3.29 2.87` after the quartet. The four callgrind timestamps are `2026-12-19T07:23:24Z`
(before `h1-shared`), `2026-12-19T07:23:32Z` (before `h1-compat`), `2026-12-19T07:23:39Z` (after
`h1-shared`), and `2026-12-19T07:23:46Z` (after `h1-compat`).

Exact commands (run from the repository root through the flake):

```bash
# Build both bench executables on the final tree.
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
# Final old-shape table.
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh
# Export and build the before tree.
TREE_BEFORE="$(mktemp -d)"
git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
# Same-session before/after callgrind quartet.
nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared
nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
```

The raw `oldshape-meta` block as printed (15 lines):

```text
oldshape-meta timestamp=2026-12-19T07:20:55Z
oldshape-meta uname=Linux 6.18.68
oldshape-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
oldshape-meta node_version=v24.21.0
oldshape-meta nproc=32
oldshape-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
oldshape-meta governor=performance
oldshape-meta server_cpu=2
oldshape-meta client_cpu=3
oldshape-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
oldshape-meta duration_ms=5000
oldshape-meta arms=h1-shared,h1-compat,node-h1
oldshape-meta workloads=d1,p16,churn
oldshape-meta connections=1,8,32
oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

The 27 old-shape rows as printed:

| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |
| --- | --- | --- | --- | --- | --- | --- |
| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | d1 | 8 | 491484 | 5002.9 | 98240.43 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | d1 | 32 | 538195 | 5001.9 | 107598.05 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | p16 | 1 | 417282 | 5000.4 | 83450.34 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | p16 | 8 | 613927 | 5002.3 | 122727.73 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | p16 | 32 | 653227 | 5014.3 | 130273.00 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | churn | 1 | 53807 | 5000.1 | 10761.14 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | churn | 8 | 87103 | 5000.4 | 17419.23 | req/s = requests * 1000 / elapsed_ms |
| h1-shared | churn | 32 | 94067 | 5000.9 | 18810.18 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 1 | 146912 | 5000.2 | 29380.94 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 8 | 287726 | 5001.1 | 57532.65 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 32 | 329664 | 5003.5 | 65886.72 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 1 | 221278 | 5002.1 | 44236.76 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 8 | 338738 | 5005.9 | 67667.14 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 32 | 366734 | 5016.2 | 73109.55 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 1 | 483 | 5009.5 | 96.42 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 8 | 3784 | 5008.0 | 755.60 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 32 | 12422 | 5009.6 | 2479.62 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 1 | 244917 | 5000.0 | 48983.85 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 8 | 459326 | 5002.9 | 91812.28 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 32 | 465998 | 5005.2 | 93103.58 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 1 | 576925 | 5000.8 | 115367.31 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 8 | 571257 | 5004.7 | 114144.55 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 32 | 573343 | 5012.0 | 114393.99 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 1 | 60830 | 5000.2 | 12165.62 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 8 | 86334 | 5000.4 | 17265.39 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 32 | 91986 | 5000.8 | 18394.23 | req/s = requests * 1000 / elapsed_ms |

`req_s` is requests per second, computed as completed requests multiplied by 1000 divided by
elapsed milliseconds: `requests * 1000 / elapsed_ms`, as `bench/scripts/h1-old-shape-client.mjs`
computes from its measured `completed` count and `elapsedMs`. The table prints `elapsed_ms` to one
decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal
places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.

The four raw `cg-meta` blocks as printed, in run order (before `h1-shared`, before `h1-compat`,
after `h1-shared`, after `h1-compat`).

Before `h1-shared`:

```text
cg-meta timestamp=2026-12-19T07:23:24Z
cg-meta arm=h1-shared
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=32
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/h1-callgrind/callgrind.h1-shared.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Before `h1-compat`:

```text
cg-meta timestamp=2026-12-19T07:23:32Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=32
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/h1-callgrind/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

After `h1-shared`:

```text
cg-meta timestamp=2026-12-19T07:23:39Z
cg-meta arm=h1-shared
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=32
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/h1-callgrind/callgrind.h1-shared.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

After `h1-compat`:

```text
cg-meta timestamp=2026-12-19T07:23:46Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=32
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/h1-callgrind/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Callgrind summary (copied from the four runs above; the raw rows remain authoritative):

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h1-shared` | before (`v0.23.0`) | 20697607 | 103488.0 | 153824 | 2510036 | 12550.2 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-shared` | after (`v0.26.0`) | 13625164 | 68125.8 | 113145 | 1861803 | 9309.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-compat` | before (`v0.23.0`) | 31682898 | 158414.5 | 296088 | 4603695 | 23018.5 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-compat` | after (`v0.26.0`) | 20620262 | 103101.3 | 209762 | 3236697 | 16183.5 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is
allocation instructions per request: allocation `Ir` divided by `requests`. Each recorded callgrind
run used `requests=200`, and `bench/scripts/h1-callgrind-summarize.py` reports both ratios to one
decimal place, so every row's `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its
`alloc Ir / 200`.

Recorded deltas (after minus before): for `h1-shared`, `-7,072,443 Ir (-34.2%)`,
`-35,362.2 Ir/req (-34.2%)`, `-40,679 allocation calls (-26.4%)`, and
`-648,233 allocation Ir (-25.8%, -3,241.2 Ir/req)`; for `h1-compat`, `-11,062,636 Ir (-34.9%)`,
`-55,313.2 Ir/req (-34.9%)`, `-86,326 allocation calls (-29.2%)`, and
`-1,366,998 allocation Ir (-29.7%, -6,835.0 Ir/req)`. Each percentage is the change relative to
the before value, `(after - before) / before * 100%`, rounded to one decimal place.

Limits and cadence: each callgrind row covers 200 sequential keep-alive requests over a single
loopback connection with one 200-byte response body, one before/after pair on a shared host, and
one run of each command. These are workstation development-loop baselines; their values are
recorded and never asserted. Re-measure this section whenever the H1 serving path, the LeanIn
pin, or `bench-serving` changes; a later run on the leased reference-instance replaces these
baselines as the canonical figures. The rows record observed instruction and allocation counts
with no timing or causal attribution beyond the recorded counts.

## Recorded v0.26.0 final verification (LeanIn v0.26.1)

This section records the final v0.26.0 workstation development-loop H1 verification: the final
old-shape request-throughput table for `h1-single-pinned-buffered`, `h1-compat`, and `node-h1`,
and the same-session gated callgrind before/after comparison for the single pinned buffered route
and `h1-compat`. Measured code state is `0537c9689093dd8d3f2acc62d62b2854545cb142` (production and
bench code final); the documentation edits follow measurement and do not change the bench binaries
or production sources. The final tree pins LeanIn `v0.26.1` at commit
`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87` and sc_tls `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2`. The historical before tree is
`b6baef65a4f5a303dd19420b19807642d16de4d3` with LeanIn `v0.23.0` at commit
`60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` and `sc_tls` `v0.7.0` at commit
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. Earlier sections are unchanged.

Host `guanyin`, Linux `6.18.68` x86_64, with host `nproc=32`/`nproc_all=32` and scope `nproc=4`;
CPU `AMD Ryzen 9 7950X3D 16-Core Processor` and CPU governor `performance`; topology 32 online
CPUs `0-31`, 1 socket/16 cores/2 threads per core/1 NUMA node, `cpus_allowed_list=0-31`, and
`OMP_NUM_THREADS`/`LEAN_NUM_THREADS` are unset. The environment shows memory total 127907 MB,
available 99863 MB at capture, swap 958/975 MB used, and host load average 5.55 7.71 7.79 at
environment capture on the shared host. Every final-tree measurement ran inside
`systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- ...`, with
`memory.max=6442450944` and `cpu.max=400000 100000`; the scope limits CPU to four cores and memory
to 6G with no swap, and the rows remain workstation development-loop baselines under the shared
host and swap limitation. Tool versions: Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, Python `3.14.7`, h2load
`nghttp2/1.70.0`, valgrind `3.27.1`, taskset util-linux `2.42.4`, cargo `1.98.0`, rustc `1.98.1`.

The raw outputs stay untracked under `bench/results/v2-final/`: `bench/results/v2-final/h1-old-shape`,
`bench/results/v2-final/h1-callgrind`, and `bench/results/v2-final/h1-callgrind-before`. The printed
metadata, rows, and cg-meta blocks below are copied from those raw outputs. One earlier before-tree
callgrind attempt that ran from the wrong working directory was discarded and is not used.

Every callgrind run uses `requests=200` sequential keep-alive requests for the fixed `200-byte`
body on a single loopback connection at `path=/bench`, with `server_cpu=2`, `client_cpu=3`, and
`pinning=taskset -c 2 server; taskset -c 3 client (disjoint)`. The instrumentation window is:
callgrind_control -i on before GO and -i off after DONE is validated while the connection is
still open; server started with --instr-atstart=no; connection setup and shutdown excluded
(setup before -i on; client close and server shutdown after -i off). The raw metadata caveat is
`these are workstation development-loop baselines; values are recorded, never asserted`.

Exact commands (run from the repository root through the flake; every before-tree command runs
from the exported before tree in `$TREE_BEFORE`):

```bash
TREE_BEFORE="$(mktemp -d)"
REPO="$PWD"
git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat')
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared --out "$REPO/bench/results/v2-final/h1-callgrind-before")
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out "$REPO/bench/results/v2-final/h1-callgrind-before")
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh --out bench/results/v2-final/h1-old-shape
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh
```

The raw `oldshape-meta` block as printed (15 lines):

```text
oldshape-meta timestamp=2026-12-20T07:56:15Z
oldshape-meta uname=Linux 6.18.68
oldshape-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
oldshape-meta node_version=v24.21.0
oldshape-meta nproc=4
oldshape-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
oldshape-meta governor=performance
oldshape-meta server_cpu=2
oldshape-meta client_cpu=3
oldshape-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
oldshape-meta duration_ms=5000
oldshape-meta arms=h1-single-pinned-buffered,h1-compat,node-h1
oldshape-meta workloads=d1,p16,churn
oldshape-meta connections=1,8,32
oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

The 27 old-shape rows as printed in the raw output directory
`bench/results/v2-final/h1-old-shape`:

| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |
| --- | --- | --- | --- | --- | --- | --- |
| h1-single-pinned-buffered | d1 | 1 | 180495 | 5000.4 | 36095.92 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | d1 | 8 | 428996 | 5002.9 | 85749.46 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | d1 | 32 | 442732 | 5005.1 | 88455.96 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 1 | 359572 | 5001.4 | 71894.49 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 8 | 597230 | 5003.5 | 119363.31 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 32 | 640783 | 5011.5 | 127861.68 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 1 | 50390 | 5000.1 | 10077.74 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 8 | 84528 | 5000.5 | 16904.04 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 32 | 89708 | 5001.1 | 17937.59 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 1 | 138986 | 5000.6 | 27793.98 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 8 | 151797 | 5001.5 | 30350.26 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 32 | 240017 | 5005.8 | 47948.21 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 1 | 203853 | 5004.0 | 40738.09 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 8 | 318921 | 5007.0 | 63694.52 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 32 | 366274 | 5013.0 | 73064.45 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 1 | 485 | 5010.0 | 96.81 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 8 | 3760 | 5004.1 | 751.38 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 32 | 12576 | 5013.0 | 2508.69 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 1 | 246067 | 5000.0 | 49213.19 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 8 | 427615 | 5000.5 | 85514.47 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 32 | 454341 | 5005.1 | 90776.06 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 1 | 564768 | 5000.5 | 112941.24 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 8 | 566244 | 5003.9 | 113160.82 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 32 | 549893 | 5011.2 | 109732.44 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 1 | 48344 | 5000.2 | 9668.45 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 8 | 46879 | 5000.6 | 9374.76 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 32 | 75720 | 5001.0 | 15141.09 | req/s = requests * 1000 / elapsed_ms |

All 27 rows record `errors=0` in the raw log. `req_s` is requests per second, computed as
completed requests multiplied by 1000 divided by elapsed milliseconds:
`requests * 1000 / elapsed_ms`. The table prints `elapsed_ms` to one decimal place while `req_s`
is computed from the unrounded elapsed time and printed to two decimal places, so recomputing
from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.

The four raw `cg-meta` blocks as printed, in run order (before `h1-shared`, before `h1-compat`,
after `h1-single-pinned-buffered`, after `h1-compat`). The before arm label h1-shared is the legacy
accepted alias of h1-single-pinned-buffered.

Before `h1-shared`:

```text
cg-meta timestamp=2026-12-20T08:03:07Z
cg-meta arm=h1-shared
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind-before/callgrind.h1-shared.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Before `h1-compat`:

```text
cg-meta timestamp=2026-12-20T08:03:14Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind-before/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

After `h1-single-pinned-buffered`:

```text
cg-meta timestamp=2026-12-20T07:58:48Z
cg-meta arm=h1-single-pinned-buffered
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind/callgrind.h1-single-pinned-buffered.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

After `h1-compat`:

```text
cg-meta timestamp=2026-12-20T07:58:53Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Callgrind summary (copied from the four runs above; the raw rows remain authoritative):

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h1-shared` | before (`v0.23.0`) | 20685351 | 103426.8 | 153752 | 2508858 | 12544.3 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-single-pinned-buffered` | after (`v0.26.1`) | 13594956 | 67974.8 | 113002 | 1859252 | 9296.3 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-compat` | before (`v0.23.0`) | 32455075 | 162275.4 | 303638 | 4720004 | 23600.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-compat` | after (`v0.26.1`) | 20142454 | 100712.3 | 204781 | 3157934 | 15789.7 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is
allocation instructions per request: allocation `Ir` divided by `requests`. Each recorded callgrind
run used `requests=200`, so every row's `Ir/req` is `Ir total / 200` and its `alloc Ir/req` is
`alloc Ir / 200`.

Recorded deltas (after minus before): for `h1-single-pinned-buffered` versus the before
`h1-shared` alias, `-7,090,395 Ir (-34.3%)`, `-35,452.0 Ir/req (-34.3%)`,
`-40,750 alloc calls (-26.5%)`, and `-649,606 alloc Ir (-25.9%, -3,248.0 Ir/req)`; for
`h1-compat`, `-12,312,621 Ir (-37.9%)`, `-61,563.1 Ir/req (-37.9%)`,
`-98,857 alloc calls (-32.6%)`, and `-1,562,070 alloc Ir (-33.1%, -7,810.3 Ir/req)`. Deltas
are computed as (after - before) / before * 100%, rounded to one decimal place.

Limits and cadence: each callgrind pair covers 200 sequential requests over a single loopback
connection with one 200-byte response body, one before/after pair on a shared host, and one run of
each command; values are recorded, never asserted. The status is reference-instance-pending: no
reference-instance rows are recorded or claimed, and no canonical claim is made; a later
reference-instance run replaces these workstation baselines only when recorded canonical rows
exist. Re-measure this section whenever the H1 serving path, the LeanIn pin, or bench-serving
changes. The rows record observed instruction and allocation counts with no timing or causal
attribution.

## Recorded v0.27.0 reference-instance H1 verification (LeanIn v0.34.0)

This section records the canonical v0.27.0 reference-instance H1 verification on collector commit
`834f2e3` with LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and `sc_tls`
`v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`; documentation-only commits
`b541ddd`, `44c5d6a`, `f86739c`, `8d162f4`, `7164a64`, `c997329`, `58f3505`, and all subsequent
documentation-only commits through the final documentation commit do not change the bench
binaries. Earlier
sections, including their historical reference-instance-pending wording, remain preserved as recorded.

Host: leased spot `c4-highcpu-8`, 8 vCPU / 16 GB cloud shape (`ram_total_mb=15992`), `europe-west9-a`,
NixOS Linux `6.18.64` x86_64, `nproc=8`, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, KVM,
host load `0.77/1.00/0.57` at start, `2.73/2.63/2.25` after the main series, and `1.87/1.86/2.02` after the
follow-up. `LEAN_NUM_THREADS` and `OMP_NUM_THREADS` were unset, `CARGO_NET_OFFLINE=true`, and tool
versions were Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Lake
`5.0.0-src+eb6cafb`, cargo `1.98.0`, rustc `1.98.1`, gcc `16.2.0`, h2load `nghttp2/1.70.0`,
valgrind `3.27.1`, Node `v24.21.0`, hyper `1.13.1`, tokio `1.54.2`, and Nix `2.34.9`. Raw
outputs stay external and untracked; the leased instance was deleted after the results returned.

Exact commands (run from the repository root through the flake, raw outputs under an external
directory outside the tracked repository):

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh --out <external raw output directory>/h1-old-shape
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --requests 200 --out <external raw output directory>/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --requests 200 --out <external raw output directory>/h1-callgrind
nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh
```

The raw `oldshape-meta` block as printed (15 lines):

```text
oldshape-meta timestamp=2026-12-23T18:14:43Z
oldshape-meta uname=Linux 6.18.64
oldshape-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
oldshape-meta node_version=v24.21.0
oldshape-meta nproc=8
oldshape-meta cpu_model=INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz
oldshape-meta governor=unknown
oldshape-meta server_cpu=2
oldshape-meta client_cpu=3
oldshape-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
oldshape-meta duration_ms=5000
oldshape-meta arms=h1-single-pinned-buffered,h1-compat,node-h1
oldshape-meta workloads=d1,p16,churn
oldshape-meta connections=1,8,32
oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

The 27 old-shape rows as printed; every row records `errors=0`, and `req_s` is requests per second
computed as `requests * 1000 / elapsed_ms`. The single-process `node-h1` rows are unmatched-thread
diagnostic-only rows and are never the accepted Node comparison.

| arm | workload | connections | requests | elapsed_ms | req_s | errors | req_s unit and construction |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| h1-single-pinned-buffered | d1 | 1 | 164081 | 5001.0 | 32809.51 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | d1 | 8 | 434694 | 5001.7 | 86908.45 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | d1 | 32 | 485419 | 5005.2 | 96982.03 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 1 | 447844 | 5000.8 | 89555.05 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 8 | 567360 | 5004.5 | 113370.66 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | p16 | 32 | 596959 | 5021.1 | 118890.21 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 1 | 62658 | 5000.2 | 12531.16 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 8 | 115070 | 5000.7 | 23010.68 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-single-pinned-buffered | churn | 32 | 118869 | 5001.2 | 23767.99 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 1 | 148313 | 5001.1 | 29656.02 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 8 | 250339 | 5001.8 | 50049.70 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | d1 | 32 | 270502 | 5005.0 | 54046.26 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 1 | 246648 | 5003.8 | 49292.12 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 8 | 301375 | 5004.9 | 60215.41 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | p16 | 32 | 316586 | 5020.6 | 63057.95 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 1 | 486 | 5001.1 | 97.18 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 8 | 3768 | 5008.1 | 752.38 | 0 | req/s = requests * 1000 / elapsed_ms |
| h1-compat | churn | 32 | 9275 | 5022.4 | 1846.73 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 1 | 160586 | 5000.5 | 32114.04 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 8 | 378801 | 5004.8 | 75687.08 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | d1 | 32 | 391892 | 5005.7 | 78289.56 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 1 | 492924 | 5000.9 | 98567.15 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 8 | 472467 | 5003.5 | 94427.51 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | p16 | 32 | 486151 | 5014.8 | 96943.25 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 1 | 71269 | 5000.2 | 14253.32 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 8 | 101222 | 5000.6 | 20242.00 | 0 | req/s = requests * 1000 / elapsed_ms |
| node-h1 | churn | 32 | 109179 | 5001.1 | 21830.94 | 0 | req/s = requests * 1000 / elapsed_ms |

`req_s` is requests per second, computed as completed requests multiplied by 1000 divided by
elapsed milliseconds: `requests * 1000 / elapsed_ms`. The table prints `elapsed_ms` to one decimal
place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places.

Two gated callgrind runs over 200 sequential keep-alive requests on one loopback connection at
`path=/bench`, `server_cpu=2`, `client_cpu=3`, disjoint `taskset -c 2`/`taskset -c 3`, window
toggled on before GO and off after DONE validation while the connection is still open (setup and
shutdown excluded). The two raw `cg-meta` blocks as printed, with the external profile-path line
omitted here because raw outputs stay outside the tracked repository:

```text
cg-meta timestamp=2026-12-23T18:14:14Z
cg-meta arm=h1-single-pinned-buffered
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.64
cg-meta nproc=8
cg-meta cpu_model=INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz
cg-meta governor=unknown
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

```text
cg-meta timestamp=2026-12-23T18:14:21Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.64
cg-meta nproc=8
cg-meta cpu_model=INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz
cg-meta governor=unknown
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Callgrind summary:

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `h1-single-pinned-buffered` | `v0.34.0` reference instance | 11911028 | 59555.1 | 97622 | 1573876 | 7869.4 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h1-compat` | `v0.34.0` reference instance | 19096187 | 95480.9 | 201347 | 3101961 | 15509.8 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

Each callgrind row used `requests=200`, with categories recorded in `docs/PERFORMANCE.md` and the
raw profile outputs external. Limits and cadence: these are single-instance reference rows on one
shared host with recorded load variation; values are recorded, never asserted; callgrind symbol
counts are deterministic only under the fixed workload and no threshold claim is made;
matched-thread rows recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread
reference instance (LeanIn v0.34.0)** are the only accepted Node and hyper comparison, while the
`node-h1` old-shape rows here are unmatched diagnostic-only. Re-measure this section whenever the
H1 serving path, H1-compat fixture, LeanIn pin, or bench-serving changes, or on the next run on
the leased reference instance.

## Recorded v0.27.0 default-profile and streaming-scaling supplement (LeanIn v0.34.0)

This supplement records `h1-carrier-group-pinned-streaming` on the same code state
`834f2e3` with LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and
`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`. Two leased spot
`c4-highcpu-8` instances were used (8 vCPU / 16 GB cloud shape, `ram_total_mb=15992`,
`europe-west9-a`, NixOS Linux `6.18.64` x86_64, `nproc=8`, CPU
`INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, under KVM), with `LEAN_NUM_THREADS` and
`OMP_NUM_THREADS` unset and `CARGO_NET_OFFLINE=true`; host load at start and after was not
recorded. Raw outputs stay external and untracked. The instances
`v027-v034-default-ref-01a275e6` and `v027-streaming-ref-01a275e6` were deleted after the
results returned. Values are recorded, never asserted; matched-thread rows in
`docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread reference instance
(LeanIn v0.34.0)** are the only accepted Node and hyper comparison, while the default-profile
`node-h1` and `hyper-h1` rows below are diagnostic-only and not a matched-worker comparison.

Default-profile run (`matrix-meta timestamp=2026-12-23T22:06:36Z`, 3 rounds, 10000 requests,
4 h2load clients, 1000-request warmup, one fresh server process per arm and round):

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh --profile default --rounds 3 --nrequests 10000 --out <external raw output directory>/default-ref
```

| Arm | workers/runtime | req/s median (min-max) | p50 | p99 | max |
| --- | --- | ---: | ---: | ---: | ---: |
| `h1-carrier-group-pinned-dispatch-inline-1` | 1/leanin | 53,479.37 (50,176.87-53,527.75) | 60us | 129us | 543us |
| `h1-carrier-group-pinned-dispatch-inline-4` | 4/leanin | 80,206.61 (77,724.84-80,378.10) | 48us | 85us | 457us |
| `h1-carrier-group-pinned-dispatch-mailbox` | 1/leanin | 27,189.50 (26,757.36-28,300.39) | 109us | 251us | 816us |
| `h1-carrier-group-pinned-streaming` | 1/leanin | 62,529.31 (59,487.34-64,018.44) | 52us | 122us | 434us |
| `h1-single-pinned-buffered` | 1/leanin | 91,848.45 (90,260.04-92,601.17) | 43us | 58us | 401us |
| `hyper-h1` | 8/multi | 144,500.32 (139,118.82-157,368.79) | 26us | 49us | 164us |
| `node-h1` | 1/single | 58,286.27 (57,987.49-59,111.44) | 44us | 208us | 5.35ms |

Focused `h1-carrier-group-pinned-streaming` worker scaling (`matrix-meta timestamp=2026-12-23T22:20:17Z`,
3 rounds, 10000 requests, 4 clients, 1000-request warmup, H1 `--h1`, `--workers N` emitting N
carrier rows, one fresh server process per arm and round):

| Arm | workers | req/s median (min-max) | p50 | p99 | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| `h1-carrier-group-pinned-streaming-w1` | 1 | 63,664.26 (62,130.32-64,590.72) | 48us | 121us | 380us |
| `h1-carrier-group-pinned-streaming-w2` | 2 | 73,090.33 (57,756.06-73,636.62) | 39us | 100us | 295us |
| `h1-carrier-group-pinned-streaming-w4` | 4 | 117,962.09 (97,743.11-123,386.72) | 31us | 48us | 371us |
| `h1-carrier-group-pinned-streaming-w8` | 8 | 106,229.29 (101,441.48-129,612.59) | 29us | 66us | 270us |

The same one-worker H1 arm measured 62,529 req/s in the default-profile run and 63,664 req/s
in the focused scaling run (1.8% difference in median throughput). The H2 inline streaming
comparison and the full default-profile 20-arm table are recorded in `docs/PERFORMANCE.md`
under **Recorded v0.27.0 default-profile and streaming-scaling supplement (LeanIn v0.34.0)**.
Limits and cadence: single-instance supplemental rows on leased spot `c4-highcpu-8` with
host-load variance not recorded and visible run-to-run spread; w8 runs eight server workers
alongside four h2load client processes on eight vCPUs; no thresholds are asserted; the
instances were deleted after results; raw outputs stay external and untracked; re-measure when
the H1 streaming path, `bench-serving`, the LeanIn pin, or the host surface changes.

## Historical old LeanIn reference

`docs/ROADMAP.v025-now.md` records the project's historical A/B context: the old-codec H1-compat route
on the recorded pinned runtime costs about 238.6k Ir/req versus 48.4k Ir/req for the old LeanIn `554e3b0`
server. The 48.4k Ir/req figure is a historical external reference; this fixture does not
re-measure it. The observed `h1-compat` row above is 236586.2 Ir/req and `h1-shared` is
249172.6 Ir/req on this host.

Old LeanIn is not vendored in this repository, and its old-shape throughput was not measured by
this fixture. To compare against old LeanIn, obtain LeanIn at commit `554e3b0` in a separate
checkout outside this repository (Apache-2.0, Scidonia Limited), build its server executable per
that repository's own instructions, and run it and its own harness on loopback outside this
repository. This repository's fixture scripts launch only its own `bench-serving`
(`h1-shared`), `bench-h1-compat` (`h1-compat`), and the existing Node anchor (`node-h1`)
processes; no old LeanIn source, binary, or script text is copied, imported, adapted, or started
by the fixture.

## Attribution

All new fixture scripts in `bench/scripts/` (shell, Node, and Python), the fixture contract
`bench/contracts/h1-verification-shape.sh`, and `bench/H1CompatBench.lean` are original minimal
implementations written for this repository. No old LeanIn script text or other third-party code
is reused or adapted, so `docs/THIRD_PARTY.md` is unchanged. If adaptation were ever introduced, it
would be recorded in `docs/THIRD_PARTY.md` first.

## Limits

- The figures are workstation development-loop baselines recorded on one host; the fixture
  behavior checks and drivers never assert measured values, while the document-shape phase
  asserts recorded documentation facts only.
- `valgrind`, `callgrind_control`, and `taskset` are host-gated tools not supplied by the flake
  dev shell; the callgrind driver refuses with exit 2 when any required tool is missing.
- Every server and client binds or connects only to loopback `127.0.0.1`; no public network is
  used.
- The Node anchor is the existing `bench/anchor-node/server.mjs` run on the dev shell's `node`;
  the recorded `node_version` is the observed version (v24.21.0 in the run above).
- Final measured rows and `AGENTS.md` entries are recorded under **Recorded workstation
  development-loop final verification (LeanIn v0.26.0)** above and in `docs/PERFORMANCE.md`;
  this fixture records the construction, commands, grammar, and observed rows.
- The final v0.26.0 verification rows are recorded under **Recorded v0.26.0 final verification
  (LeanIn v0.26.1)** and in `docs/PERFORMANCE.md`.

## Historical benchmark naming

Historical benchmark records preserve measured values, row labels, host metadata, section
headings, and command lines verbatim; those old labels are annotated here rather than rewritten.
The canonical route-matrix glossary, axes, and full old-to-canonical mapping live in
`packages/http-server-leanin/README.md` (the Route-matrix glossary).

- Old mode/arm `h1-shared` maps to canonical `h1-single-pinned-buffered` (route `serveH1SinglePinnedBuffered`, the single pinned buffered route); legacy `h1-shared` remains accepted as a deprecated input alias; canonical tokens are emitted by current drivers.
- The matrix arm `h1-shared` maps to `h1-single-pinned-buffered` and `serveH1SinglePinnedBuffered`
  (single pinned buffered), while the focused-scaling arm `h1-shared-n` maps to
  `h1-carrier-group-queued-buffered` and `serveH1CarrierGroupQueuedBuffered` (carrier-group queued
  buffered).
- `h1-compat` is kept and is not a matrix route cell.
- Historical commands showing `nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared` and `oldshape-meta arms=h1-shared,h1-compat,node-h1` are preserved as records;
  the current canonical command uses `--arm h1-single-pinned-buffered`.
