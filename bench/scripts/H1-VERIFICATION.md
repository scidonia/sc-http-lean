# H1 verification fixture

Reusable loopback-only fixture for the Gavin-shape H1 regression and gated callgrind A/B: the
old-shape request-throughput table for the serving arms (`h1-shared`, `h1-compat`, `node-h1`)
and a callgrind profile summary over 200 sequential keep-alive requests. Every figure below is a
workstation development-loop baseline recorded from an executed run; values are printed and
documented, never asserted. The current LeanIn pin is `v0.26.0` at commit
`8e75510b78165c89c7d1f1207c4e1de42dc093f8`; the recorded rows below are historical workstation
development-loop baselines from an earlier pin, recorded and never asserted, and a later re-run
replaces them.

## Construction

All traffic is loopback `127.0.0.1` on an ephemeral port announced by the server as exactly one
`PORT <n>` line. Every response is HTTP/1.1 status 200 with `Content-Length: 200` and the same
fixed 200-byte body.

- **Serving arms.**
  - `h1-shared`: `bench/.lake/build/bin/bench-serving --mode h1-shared`.
  - `h1-compat`: `bench/.lake/build/bin/bench-h1-compat`, built from `bench/H1CompatBench.lean`
    through the additive `bench-h1-compat` lake target. It binds `127.0.0.1` ephemeral through
    the public `HttpServerLeanin.H1.serveConn` route with a direct `H1.StreamHandler` calling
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
  `h1-shared,h1-compat,node-h1`, workloads `d1,p16,churn`, connections `1,8,32`, point duration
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
- **Callgrind driver** (`bench/scripts/run-h1-callgrind.sh`): defaults are `--arm h1-shared`
  (or `h1-compat`), `--requests 200`, `--path /bench`, server CPU 2, client CPU 3, output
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
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared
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

The repository's full gate is unchanged by this fixture. Final measured rows and the
`docs/PERFORMANCE.md`/`AGENTS.md` entries belong to the overall measurement pass; this file
records the fixture construction, commands, grammar, and development-loop baselines.

## Output grammar

All meta and table rows are single keyed lines on stdout; errors go to stderr and exit nonzero.

- `oldshape-meta <key>=<value>` emits exactly 15 single-key lines:
  `timestamp`, `uname`, `lean_version`, `node_version`, `nproc`, `cpu_model`, `governor`,
  `server_cpu`, `client_cpu`, `pinning`, `duration_ms`, `arms`, `workloads`, `connections`,
  `caveat`. `pinning` records `taskset -c <server_cpu> server; taskset -c <client_cpu> client (disjoint)`, and `caveat` records that values are workstation development-loop baselines,
  recorded, never asserted.
- `oldshape arm=<h1-shared|h1-compat|node-h1> workload=<d1|p16|churn> connections=<C> requests=<n> elapsed_ms=<n.n> req_s=<n.nn> errors=0`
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
development-loop reference, not a headline, and are never asserted by the fixture or contract.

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

## Historical old LeanIn reference

`ROADMAP.v025-now.md` records the project's historical A/B context: the old-codec H1-compat route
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
is reused or adapted, so `THIRD_PARTY.md` is unchanged. If adaptation were ever introduced, it
would be recorded in `THIRD_PARTY.md` first.

## Limits

- The figures are workstation development-loop baselines recorded on one host in one run;
  they are never asserted by the fixture or its contract.
- `valgrind`, `callgrind_control`, and `taskset` are host-gated tools not supplied by the flake
  dev shell; the callgrind driver refuses with exit 2 when any required tool is missing.
- Every server and client binds or connects only to loopback `127.0.0.1`; no public network is
  used.
- The Node anchor is the existing `bench/anchor-node/server.mjs` run on the dev shell's `node`;
  the recorded `node_version` is the observed version (v24.21.0 in the run above).
- Final `docs/PERFORMANCE.md` rows and `AGENTS.md` entries belong to the overall measurement
  pass and are not edited by this fixture.
