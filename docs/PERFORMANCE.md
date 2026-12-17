# Performance

This is the repository's performance record: the serving routes on loopback against Node and
hyper anchors, the outbound HTTP/2 dispatcher on one pinned connection, the pure-core wire
codecs as native executables, and the HTTP/2 serving-cost decomposition on the owner lane. Every
figure below was observed in an executed run and is quoted as it was printed. The headline rows
are the canonical figures from the leased reference gcloud instance run described under
**Reference instance**; the workstation development-loop baselines remain recorded under
**Recorded workstation development-loop baseline**, and a workstation development-loop run at
LeanIn `v0.20.0` paired against that baseline is recorded under
**Recorded workstation development-loop run at LeanIn v0.20.0**.

## Construction

The machine and toolchain for the canonical rows are the ones the drivers report in their
metadata: the serving-matrix run of `2026-12-16T21:55:34Z` at git head `817a454` and the dispatcher
run of `2026-12-16T19:28:55Z` at git head `a2f047e` recorded `uname` `Linux 6.18.64` (x86_64), Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`, Node `v24.21.0`, `cargo 1.98.0`, `rustc 1.98.1`, and the hyper anchor lockfile's `hyper 1.13.1` and `tokio 1.54.2`. The
microbenchmark executables ran on the same machine and toolchain immediately after the dispatcher
measurement, at git head `a2f047e`. The decomposition run of `2026-12-16T23:23:07Z` at git head
`9eb0111` ran on the same reference instance whose `uname` `Linux 6.18.64` (x86_64) the
serving-matrix and dispatcher runs recorded, and its metadata records Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`).

What is measured, and what every row carries in common:

- **Serving matrix rows (req/s).** Every arm is driven by `h2load` from the dev shell over
  loopback `127.0.0.1` on a fresh ephemeral port, one fresh server process per (arm, round), with
  `-n 10000 -c 4`. HTTP/1.1 arms (`h1-serve`, `h1-shared`, `h1-dispatched-1`, `h1-dispatched-n`,
  `h1-dispatched-mailbox`, `node-h1`, `hyper-h1`) use `--h1`. HTTP/2 arms use `-p h2c -m 8`:
  four client connections with up to eight concurrent streams each (at most 32 outstanding
  requests), the protocol's multiplexing behavior stated explicitly rather than pinned to one
  request in flight. Four matched-concurrency variants — `h2-serve-m1`, `h2-inline-m1`,
  `node-h2-m1`, and `hyper-h2-m1` — drive the same server mode or anchor as their `-m 8` twin at
  `-p h2c -m 1 -c 4`: four client connections with one concurrent stream each (at most 4
  outstanding requests), matching the h1 arms' `-c 4`; `h2-serve-4` is `-m 8`-only and runs
  `bench-serving --mode h2-serve --workers 4` (4 carriers). `h1-dispatched-n` runs 4 carriers,
  `h1-dispatched-mailbox` runs 1 carrier and 1 mailbox of capacity 64, and every other Lean arm
  runs 1 carrier. The driver states the matched-concurrency construction in its meta line
  `matched_concurrency=matched -m 1 beside -m 8 for h2 arms at 4 clients; h1 arms --h1 at 4 clients`.
  One discard warmup round of 1000 requests runs against `h1-serve` before round 1. Connections
  are keep-alive, each request is a bodyless `GET /`, and `h2load` is the sole request generator.
  Rounds are shown raw and never averaged; the headline is the median across the three rounds with
  min–max.
- **Dispatcher rows (streams/s and per-stream latency).** One pass submits 200 bodyless `GET /`
  requests over one freshly connected pinned HTTP/2 session to a `bench-serving --mode h2-serve`
  peer serving the same fixed body. Submission is made from four dedicated non-owner OS threads,
  each with at most one stream outstanding, so at most four streams are in flight on the one
  pinned connection and every `Session.openStream` runs off the carrier loop's owning thread. The
  session is closed cleanly at the end of each pass. Per-stream latency runs from just before
  `Session.openStream` to complete response return from `StreamHandle.await`; p50 and p99 are
  nearest-rank percentiles over that pass's streams, and streams/s is completed streams divided by
  the elapsed time from first submission to last completion. One discard baseline warmup pass
  runs before the measured passes, and the arms alternate twice: baseline 1, worker0-contention 1,
  baseline 2, worker0-contention 2. The contention arm runs the calibrated parse-work saturator on
  the loop owner's worker-0 pinned lane, disclosed by its metadata line: 24
  `Http.H1.parseRequestHead` iterations over a fixed in-memory request head per ~100 us slice
  (calibrated on this machine at ~97 us per slice), one non-blocking loop drive per slice,
  re-submitted through `Executor.pushPinnedRaw` while the pass runs. The headline is the median
  across the two passes (the midpoint of the two values) with min–max.
- **Microbenchmark rows (ns/op).** Each row is a native executable built and run through
  `lake exe` (never `lean --run`), timing 10000 calls per pass, with two separately timed passes
  per arm (arms alternate A B A B; a single-arm executable runs its arm twice). The iteration
  index selects the input so the compiler cannot hoist a closed pure computation, and every timed
  call is checked and folded into a checksum that must equal 10000. ns/op is the pass's elapsed
  nanoseconds divided by 10000. Passes are shown raw and never averaged; the headline is the
  median across the two passes (the midpoint of the two values) with min–max.
- **Decomposition rows (ns/op, req/s, and p50/p99 latency).** The decomposition executable
  mirrors the shipped `serveH2` route's per-request stage sequence in memory on one thread,
  timing six component rows, one op per request-cycle stage, at 10000 calls per pass with two
  separately timed passes per row; every timed call is checked and folded into a checksum that
  must equal the call count, and each row's output is validated against the fixed workload by a
  precondition before each timed pass. The cycle row submits one outstanding request at a time
  and reports per-request p50 and p99 nearest-rank latency; the throughput row uses the
  dispatcher baseline construction (four dedicated non-owner OS threads, at most one outstanding
  stream each); the unattributed remainder is computed per pass as that pass's cycle p50 in
  nanoseconds minus the sum of the six component rows' ns/op values from the same pass. Passes
  are shown raw and never averaged; the headline is the median across the two passes (the
  midpoint of the two values) with min–max.
- **Payload.** Every arm on every server returns status 200, keep-alive, an explicit
  `Content-Length`, and the same fixed 200-byte body: the repeated prefix `sc-http-lean bench-serving fixed 200-byte response body ` padded with `x`, whose SHA-256 digest is
  `9b91e8309abf484f604c37fc6794310bb18cd8e554d45a26316104d903e312e2`. The body is byte-identical
  across every arm: all seven bench-serving modes and both anchors on both protocols.
  `bench/contracts/anchor-servers.sh` compares each anchor's served body digest against the
  bench-serving reference digest.

## Reference instance

The canonical figures come from a leased reference gcloud instance with a fixed machine shape, no
background noise, no user-profile inheritance, and a reproducible environment others can
re-measure against: the serving-matrix run of `2026-12-16T21:55:34Z` at git head `817a454`, the
dispatcher run of `2026-12-16T19:28:55Z` at git head `a2f047e` (v0.22.0), and the decomposition
run of `2026-12-16T23:23:07Z` at git head `9eb0111`, all on a spot `c4-highcpu-8` (8 vCPU, 16 GB)
in `europe-west9-a`, booted from the `nixos-x86-64` image with kernel `Linux 6.18.64` (x86_64). The machine has no desktop session or background load; the Lean
toolchain was provided from a copied Nix store closure, the bench package's git dependencies were
materialized from a local checkout, and executables were linked with `LEAN_CC` pointing at the dev
shell's gcc wrapper so they carry the Nix store glibc interpreter.

The workstation development-loop baselines are retained under **Recorded workstation
development-loop baseline**. They are workstation development-loop baselines, with the caveat
printed by both drivers: they include desktop background noise, an unspecified workstation shape,
and whatever the invoking environment inherits.

Per headline row, the event that produces its re-measurement is whichever comes first:

1. any change lands on the row's measured surface — the serving routes, dispatcher, or runtime for
   serving and dispatcher rows; the anchors or the anchor toolchains for anchor rows; the pure
   codecs for microbenchmark rows; the decomposition mirror or instrument for decomposition rows;
   or
1. the next run on the leased reference gcloud instance, whose figures replace these workstation
   baselines as the canonical rows (the workstation figures remain recorded here as the
   development-loop baseline with this caveat).

### Superseded 9-arm serving matrix (2026-12-16T19:23:51Z)

The earlier reference-instance serving run of `2026-12-16T19:23:51Z` at git head `a2f047e`
recorded the nine-arm table below under a mixed-concurrency construction: h2 arms at `-p h2c -m 8`
without matched `-m 1` rows. It is kept as recorded and is superseded by the 16-arm run of
`2026-12-16T21:55:34Z` whose canonical rows are under **Headline rows**.

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 9545.53 (9281.48–9595.53) | 9545.53 | 9281.48 | 9595.53 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `h1-shared` | 20862.93 (20458.22–21367.80) | 21367.80 | 20458.22 | 20862.93 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `h1-dispatched-1` | 9522.88 (9450.38–9559.13) | 9559.13 | 9450.38 | 9522.88 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 7249.48 (7080.28–9271.93) | 7249.48 | 7080.28 | 9271.93 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h2-serve` | 5607.43 (5526.72–5664.02) | 5664.02 | 5526.72 | 5607.43 | `serveH2` h2c route, 1 carrier; `-p h2c -m 8` |
| `node-h1` | 50803.20 (50390.78–51017.28) | 51017.28 | 50390.78 | 50803.20 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `node-h2` | 53584.54 (52186.62–55151.42) | 55151.42 | 52186.62 | 53584.54 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `hyper-h1` | 135762.58 (133472.14–140722.19) | 133472.14 | 135762.58 | 140722.19 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `hyper-h2` | 255056.50 (236961.21–257148.73) | 255056.50 | 257148.73 | 236961.21 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 9545.53 | 417us | 459us |
| 1 | `h1-shared` | 21367.80 | 186us | 202us |
| 1 | `h1-dispatched-1` | 9559.13 | 417us | 451us |
| 1 | `h1-dispatched-n` | 7249.48 | 520us | 686us |
| 1 | `h2-serve` | 5664.02 | 5.50ms | 6.74ms |
| 1 | `node-h1` | 51017.28 | 54us | 226us |
| 1 | `node-h2` | 55151.42 | 429us | 1.95ms |
| 1 | `hyper-h1` | 133472.14 | 28us | 49us |
| 1 | `hyper-h2` | 255056.50 | 94us | 224us |
| 2 | `h1-serve` | 9281.48 | 427us | 501us |
| 2 | `h1-shared` | 20458.22 | 196us | 215us |
| 2 | `h1-dispatched-1` | 9450.38 | 421us | 462us |
| 2 | `h1-dispatched-n` | 7080.28 | 531us | 711us |
| 2 | `h2-serve` | 5526.72 | 5.74ms | 6.68ms |
| 2 | `node-h1` | 50390.78 | 50us | 278us |
| 2 | `node-h2` | 52186.62 | 449us | 2.11ms |
| 2 | `hyper-h1` | 135762.58 | 28us | 48us |
| 2 | `hyper-h2` | 257148.73 | 94us | 272us |
| 3 | `h1-serve` | 9595.53 | 415us | 454us |
| 3 | `h1-shared` | 20862.93 | 190us | 213us |
| 3 | `h1-dispatched-1` | 9522.88 | 418us | 453us |
| 3 | `h1-dispatched-n` | 9271.93 | 336us | 623us |
| 3 | `h2-serve` | 5607.43 | 5.66ms | 6.43ms |
| 3 | `node-h1` | 50803.20 | 54us | 283us |
| 3 | `node-h2` | 53584.54 | 446us | 1.93ms |
| 3 | `hyper-h1` | 140722.19 | 26us | 46us |
| 3 | `hyper-h2` | 236961.21 | 99us | 355us |

## Fairness

- **Paired same-session rule.** Arms are measured inside the same driver invocation on the same
  machine and toolchain, alternating inside that invocation. Serving-matrix rounds run the sixteen
  declared arms in the order `h1-serve`, `node-h1`, `h1-shared`, `hyper-h1`, `h1-dispatched-1`,
  `h1-dispatched-n`, `h1-dispatched-mailbox`, `h2-serve`, `h2-serve-m1`, `h2-serve-4`,
  `h2-inline`, `h2-inline-m1`, `node-h2`, `node-h2-m1`, `hyper-h2`, `hyper-h2-m1` in each of
  three rounds, and each matched arm's `-m 8` and `-m 1` runs alternate inside the same invocation
  within each round; dispatcher passes alternate baseline and worker0-contention; microbenchmark
  arms alternate A B A B; the decomposition runs both passes in one invocation with each pass's
  cycle p50 paired against that pass's component sum inside the instrument. Rounds are visible in
  every table, never averaged into a single number,
  and each headline is the median with min–max.
- **Verified `TCP_NODELAY` symmetry.** The anchors and our Lean routes run with Nagle disabled:
  the hyper anchor sets `stream.set_nodelay(true)` explicitly on every accepted connection,
  justified by the measured Nagle artifact on loopback where a multi-segment response waits on
  the peer's delayed ACK; Node's sockets default to `noDelay`; and the Lean routes receive it from
  LeanIn's own accept and connect path, which calls `uv_tcp_nodelay(&c->handle, 1)` in the accept
  callback at `netuv.c:2459` with the delayed-ACK comment: Nagle off, because a response written
  as more than one segment otherwise waits on the peer's delayed ACK, tens of milliseconds on
  loopback. The socket options are therefore verified identical across arms.
- **Identical generator; idiomatic baselines.** The same `h2load` generator, payload, loopback
  path, and keep-alive behavior are used against every serving arm, so the fairness discipline
  bites on the anchor implementations themselves: each stack runs in its idiomatic
  configuration, which is the fair baseline for comparing route implementations.
- **Anchor framing.** hyper 1.x on Tokio is a compiled, non-garbage-collected library embedded in
  a host application and is the closest structural comparison to our routes, but it has no
  garbage collector and no runtime interpreter. The absolute gap against hyper therefore measures
  Lean's runtime model (GC and the interpreter on non-compiled paths), not HTTP work itself. The
  anchors are for scale, not targets, and no rivalry is claimed; because the socket options are
  verified identical (`netuv.c:2459`), reading the gap is unconfounded by Nagle or delayed-ACK
  asymmetry.

## Headline rows

Informative comparisons are our Lean arms against each other; the Node and hyper anchors are for
scale, not targets.

### Serving routes

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 9824.68 (9791.38–10155.57) | 9791.38 | 9824.68 | 10155.57 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 51966.68 (49294.59–53408.53) | 53408.53 | 51966.68 | 49294.59 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 22203.67 (22173.24–22542.68) | 22173.24 | 22542.68 | 22203.67 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 140922.48 (140692.49–145511.69) | 140692.49 | 145511.69 | 140922.48 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 9874.61 (9522.54–10010.63) | 9522.54 | 10010.63 | 9874.61 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 9227.91 (9015.84–13791.71) | 9015.84 | 9227.91 | 13791.71 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 8335.36 (8233.48–8618.78) | 8335.36 | 8233.48 | 8618.78 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 5679.67 (5650.63–5876.16) | 5650.63 | 5876.16 | 5679.67 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 6168.19 (5760.29–6343.98) | 5760.29 | 6343.98 | 6168.19 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-serve-4` | 3949.01 (3528.10–4565.30) | 3949.01 | 3528.10 | 4565.30 | `serveH2` per-stream mailbox dispatch, 4 carriers (`bench-serving --mode h2-serve --workers 4`); `-p h2c -m 8` |
| `h2-inline` | 8696.91 (8583.69–8850.53) | 8583.69 | 8696.91 | 8850.53 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 7837.25 (7612.54–7841.46) | 7612.54 | 7837.25 | 7841.46 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `node-h2` | 52635.18 (51694.28–52838.20) | 51694.28 | 52635.18 | 52838.20 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 36094.57 (33561.89–36828.34) | 36094.57 | 33561.89 | 36828.34 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `hyper-h2` | 288176.13 (285046.46–293849.73) | 285046.46 | 293849.73 | 288176.13 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 117005.59 (114420.40–122583.57) | 122583.57 | 114420.40 | 117005.59 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` (4 outstanding) |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 9791.38 | 406us | 456us |
| 1 | `node-h1` | 53408.53 | 50us | 246us |
| 1 | `h1-shared` | 22173.24 | 179us | 203us |
| 1 | `hyper-h1` | 140692.49 | 26us | 48us |
| 1 | `h1-dispatched-1` | 9522.54 | 415us | 540us |
| 1 | `h1-dispatched-n` | 9015.84 | 336us | 637us |
| 1 | `h1-dispatched-mailbox` | 8335.36 | 477us | 551us |
| 1 | `h2-serve` | 5650.63 | 5.58ms | 6.75ms |
| 1 | `h2-serve-m1` | 5760.29 | 683us | 835us |
| 1 | `h2-serve-4` | 3949.01 | 5.69ms | 13.23ms |
| 1 | `h2-inline` | 8583.69 | 3.71ms | 3.98ms |
| 1 | `h2-inline-m1` | 7612.54 | 520us | 643us |
| 1 | `node-h2` | 51694.28 | 463us | 2.30ms |
| 1 | `node-h2-m1` | 36094.57 | 68us | 416us |
| 1 | `hyper-h2` | 285046.46 | 87us | 159us |
| 1 | `hyper-h2-m1` | 122583.57 | 24us | 47us |
| 2 | `h1-serve` | 9824.68 | 405us | 471us |
| 2 | `node-h1` | 51966.68 | 48us | 244us |
| 2 | `h1-shared` | 22542.68 | 177us | 200us |
| 2 | `hyper-h1` | 145511.69 | 25us | 47us |
| 2 | `h1-dispatched-1` | 10010.63 | 399us | 451us |
| 2 | `h1-dispatched-n` | 9227.91 | 330us | 634us |
| 2 | `h1-dispatched-mailbox` | 8233.48 | 484us | 564us |
| 2 | `h2-serve` | 5876.16 | 5.42ms | 6.38ms |
| 2 | `h2-serve-m1` | 6343.98 | 630us | 713us |
| 2 | `h2-serve-4` | 3528.10 | 7.54ms | 13.89ms |
| 2 | `h2-inline` | 8696.91 | 3.69ms | 4.02ms |
| 2 | `h2-inline-m1` | 7837.25 | 508us | 614us |
| 2 | `node-h2` | 52635.18 | 452us | 2.32ms |
| 2 | `node-h2-m1` | 33561.89 | 79us | 390us |
| 2 | `hyper-h2` | 293849.73 | 84us | 156us |
| 2 | `hyper-h2-m1` | 114420.40 | 26us | 48us |
| 3 | `h1-serve` | 10155.57 | 395us | 439us |
| 3 | `node-h1` | 49294.59 | 56us | 264us |
| 3 | `h1-shared` | 22203.67 | 179us | 201us |
| 3 | `hyper-h1` | 140922.48 | 26us | 50us |
| 3 | `h1-dispatched-1` | 9874.61 | 404us | 453us |
| 3 | `h1-dispatched-n` | 13791.71 | 285us | 373us |
| 3 | `h1-dispatched-mailbox` | 8618.78 | 467us | 529us |
| 3 | `h2-serve` | 5679.67 | 5.55ms | 7.11ms |
| 3 | `h2-serve-m1` | 6168.19 | 639us | 754us |
| 3 | `h2-serve-4` | 4565.30 | 6.85ms | 9.23ms |
| 3 | `h2-inline` | 8850.53 | 3.59ms | 4.18ms |
| 3 | `h2-inline-m1` | 7841.46 | 507us | 633us |
| 3 | `node-h2` | 52838.20 | 420us | 2.50ms |
| 3 | `node-h2-m1` | 36828.34 | 68us | 379us |
| 3 | `hyper-h2` | 288176.13 | 85us | 165us |
| 3 | `hyper-h2-m1` | 117005.59 | 25us | 48us |

On the product question recorded on issue #107 — whether a trivial h2 handler pays a mailbox hop —
the inline selection's row sits beside `h2-serve`'s on this machine. `h2-inline` runs
`serveH2` with `H2Options.dispatch := .inline`, where no per-stream mailbox channel is created,
no per-stream worker computation is spawned, and no `H2WorkItem` is offered; the connection's owner
lane runs the handler computation. `h2-serve` runs the same route with the default `.mailbox`
dispatch, offering each stream's `H2WorkItem` to a per-stream bounded mailbox received by a
per-stream worker. Handshake, pure-core feeding, event channel, blocking pool, and response framing
are shared; the dispatch selection is the difference. On this machine the inline selection is
faster than the per-stream mailbox in both the `-m 8` and matched `-m 1` pairs: at `-p h2c -m 8`,
`h2-inline` median 8696.91 req/s (8583.69–8850.53) against `h2-serve` median 5679.67 req/s
(5650.63–5876.16); at `-p h2c -m 1 -c 4`, `h2-inline-m1` median 7837.25 req/s (7612.54–7841.46)
against `h2-serve-m1` median 6168.19 req/s (5760.29–6343.98).

### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer.

| Row | Median streams/s (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `baseline` | 5123.29 (4988.96–5257.62) | 5257.62 | 4988.96 | No saturator on the loop owner |
| `worker0-contention` | 394.915 (394.23–395.60) | 394.23 | 395.60 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| `baseline` | 1 | 5257.62 | 754.616us | 1.031ms |
| `baseline` | 2 | 4988.96 | 793.573us | 1.057ms |
| `worker0-contention` | 1 | 394.23 | 10.200ms | 10.606ms |
| `worker0-contention` | 2 | 395.60 | 10.169ms | 10.683ms |

The contention arm measures what occupying the loop owner's lane costs under disclosed CPU work: the
saturator's slices run the repository's own request-head parse (`Http.H1.parseRequestHead`,
calibrated at 24 iterations per ~100 us slice) as a stand-in for application CPU work — a
client-side dispatcher has no literal HTTP handler, and a server-side handler's cost under real
load is what the serving matrix measures. With the loop owner occupied by those slices, throughput
falls from the baseline median 5123.29 streams/s to 394.915 streams/s, per-stream p50 latency
moves from 754.616–793.573us to 10.169–10.200ms, and p99 moves to 10.606–10.683ms.

### Pure-core microbenchmarks

Native executables, 10000 calls per timed pass, two separately timed passes per arm (A B A B for
two-arm executables; the single arm twice for one-arm executables), input selected by iteration
index, every timed call sanity-checked and checksummed.

| Row | Arm | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `bench-h1-head-parse` | `parseRequestHead` | 8235.5 (8215–8256) | 8256 | 8215 | `Http.H1.parseRequestHead` over one of four fixed in-memory GET request heads (4 headers), default `Http.Wire.Limits`; one parse per op |
| `bench-h2-frame-decode` | `decodeHeader` | 119 (119–119) | 119 | 119 | `Http.H2.Codec.decodeHeader` over four fixed frame headers in a rotation selected by the iteration index; one op covers four header decodes |
| `bench-h2-frame-decode` | `decode` | 448 (447–449) | 447 | 449 | `Http.H2.Codec.decode` over the same four fixed frames (SETTINGS, HEADERS, DATA, WINDOW_UPDATE) in a rotated order; one op covers four frame decodes |
| `bench-hpack-encode` | `encodeHeaderList` | 2782.5 (2782–2783) | 2783 | 2782 | `Http.H2.Codec.Hpack.encodeHeaderList` over one of four fixed 7-field header lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-encode` | `encodeHeadersDynamic` | 2786 (2778–2794) | 2794 | 2778 | `Http.H2.Codec.Hpack.encodeHeadersDynamic` over the same four 7-field lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-decode` | `decodeHeaders` | 2646 (2645–2647) | 2645 | 2647 | `Http.H2.Codec.Hpack.decodeHeaders` over one of four fixed pre-encoded 7-field blocks with a fresh default dynamic table per call and `maxHeaderListSize` 65536; one block per op |

### HTTP/2 serving-cost decomposition

Recorded by the `bench-h2-decomp` instrument run of `2026-12-16T23:23:07Z` at git head
`9eb0111` on the leased reference instance (spot `c4-highcpu-8`, 8 vCPU, 16 GB, `europe-west9-a`,
`Linux 6.18.64`, x86_64) with Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), against a `bench-serving --mode h2-serve` peer
(1 carrier, fixed 200-byte body). The instrument exited 0 and the peer exited 0 after stdin EOF.

The six component rows are an in-memory, single-threaded mirror of the shipped `serveH2` route's
per-request stage sequence over public surfaces; the route itself is not instrumented. The mirror
uses the fixed matrix payload — a bodyless `GET /` with the four pseudo-header fields
(`:method`, `:scheme`, `:authority`, `:path`) and the fixed 200-byte `bench-serving` response —
and the once-per-connection handshake is processed once in setup outside the timed ops. Each
component row times 10000 calls per pass in two separately timed passes, with the iteration
index selecting the input where an input varies, every timed call checked and folded into a
checksum that must equal 10000, and a precondition validating each row's output against the
fixed workload before each timed pass. Passes are shown raw and never averaged; the headline is
the median across the two passes (the midpoint of the two values) with min–max.

| Row | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `frame-decode` | 229.5 (184–275) | 184 | 275 | `Http.H2.Codec.decodeHeader` plus `Http.H2.Codec.decode` over the fixed request HEADERS frame (END_STREAM and END_HEADERS), rotated across stream identifiers 1, 3, 5, 7; the handshake SETTINGS frame is decoded once outside the timed op — the mirror of the route's `parseOneFrame` |
| `hpack-decode` | 2795.5 (2616–2975) | 2616 | 2975 | `Http.H2.Server.decodeRequestHead` over the fixed request header block with one connection-wide dynamic table held across the pass; the block is encoded `withoutIndexing`, so the held table stays at its steady-state empty contents — the mirror of the route's connection-wide table |
| `stream-state-offer` | 3046.5 (2970–3123) | 2970 | 3123 | `Http.H2.Server.step` over the request HEADERS event from the post-handshake state, plus `LeanIn.Task.Sync.Channel.new` at the route's per-stream mailbox capacity (8) and a `trySend`-only offer of a work-item-shaped message — the mirror of `openStreamIO`; the handshake SETTINGS is stepped once outside the timed op |
| `drain-await-handler` | 1010 (988–1032) | 988 | 1032 | one `Channel.recv` of the offered item, the trivial handler call returning the prebuilt fixed response, the drain-after-work `recv` returning closed for a bodyless request, and a per-stream outcome cell resolve/await shaped like the route's publish handling |
| `response-encode` | 1412 (1408–1416) | 1408 | 1416 | `Http.H2.Server.encodeResponseHead` for the fixed response head plus `Http.H2.Codec.encode` of the response HEADERS frame and the one END_STREAM DATA frame, rotated across stream identifiers 1, 3, 5, 7 |
| `socket-write` | 19971.5 (19629–20314) | 20314 | 19629 | the response-side core work through `Http.H2.Server.step` over the response events (`responseHead`, `responseChunk` carrying the 200-byte body, `bodyConsumed` of 0 octets), producing the HEADERS and END_STREAM DATA write actions, plus a real loopback TCP write of the encoded response frame bytes to a draining peer opened once per pass (LeanIn listener plus outbound connect inside the executable; the pass validates total drained octets equal the encoded response octets). For the bodyless payload the shipped route emits no `WINDOW_UPDATE`: the credit-return path runs through the `bodyConsumed` bookkeeping and produces no frame |

The bench-side message offered through the mailbox is the instrument's own work-item-shaped
value (a stream identifier and the decoded request head): the route's `H2WorkItem` and
`StreamMessage` types are package-private, so the channel capacity and offer discipline are the
route's while the payload shape is bench-side.

Cycle and throughput are client-observed through the repository's outbound h2 stack
(`TransportLeanin.H2.Outbound`) against the same `bench-serving --mode h2-serve` peer the matrix
`h2-serve` arm serves, each pass opening one freshly connected pinned session: the cycle section
submits 200 bodyless `GET /` requests strictly one at a time from one dedicated non-owner OS
thread (the idle-connection single-request cycle), per-request latency running from just before
`Session.openStream` to complete response return from `StreamHandle.await` with nearest-rank p50
and p99; the throughput section submits the same request count from four dedicated non-owner OS
threads with at most one outstanding stream per thread (the dispatcher's matched `-m 1` baseline
construction), reporting completed streams over the elapsed time from first submission to last
completion. **Correction (decomposition-v2 arithmetic, pre-W2):** the original remainder subtracted all six
component rows — including `socket-write`, the one row that contains a real loopback TCP write —
from a cycle that also contains real writes, leaving the socket boundary double-counted inside the
"unattributed" share. The corrected arithmetic keeps the modeled in-memory stage rows and the
real socket/loopback row in separate columns and subtracts only the in-memory stages from the
cycle; the residual is then genuinely scheduler/allocator/wake work rather than a mixture.
Crossing counts in the route topology remain inferred until the migrated-route instrument measures
them (W2's stage-timing ring).

| Pass | Cycle p50 | In-memory stage sum (5 rows) | Socket/loopback row | Corrected remainder ns | (Original remainder ns) |
| --- | --- | --- | --- | --- | --- |
| 1 | 304.508us | 8,493.5 | 19,971.5 | 296,014.5 | 276,028 |
| 2 | 272.892us | 7,688 | 19,629 | 265,204 | 244,442 |

The corrected remainder subtracts only the five in-memory stage rows (frame-decode, hpack-decode,
stream-state-offer, drain-await-handler, response-encode) from the cycle p50; the socket/loopback
row is reported alongside rather than inside the subtraction, because the cycle's writes are real
and the row's kernel share is not separable from the cycle's by this instrument. The residual is
the unattributed share: the client stack's own cost, the kernel loopback round trip, executor
scheduling, the event-channel crossings, the blocking-pool dispatch, GC pauses,

The remainder is the unattributed share: the client stack's own cost, the kernel loopback round
trip, executor scheduling, the event-channel crossings, the blocking-pool dispatch, GC pauses,
and everything else the in-memory mirror does not model.

**Allocations:** not exposed: the Lean toolchain exposes no per-op allocation counter; no proxy
is claimed.

The instrument's caveat line reads `these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance`, printed unconditionally as both existing drivers (the serving-matrix and dispatcher drivers) print theirs; on the leased reference instance the recorded figures are the canonical rows under the Reference-instance cadence.

## Recorded workstation development-loop baseline

The following figures were recorded on the workstation before the reference-instance run: the
serving-matrix run of `2026-12-16T13:07:32Z` and the dispatcher run of `2026-12-16T13:08:54Z`
recorded `uname` `Linux 6.18.67` (x86_64), both at git head `9246a8c`; the microbenchmark
executables ran on the same machine and toolchain immediately after the dispatcher measurement.
They are kept as the record of the development-loop baseline and are not the canonical rows.

### Serving routes

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.
| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 9173.72 (5696.66–13000.05) | 5696.66 | 13000.05 | 9173.72 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `h1-shared` | 25421.62 (22635.14–25920.43) | 22635.14 | 25920.43 | 25421.62 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `h1-dispatched-1` | 10556.44 (9834.27–11831.83) | 9834.27 | 11831.83 | 10556.44 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 7852.01 (7809.11–11453.76) | 7809.11 | 7852.01 | 11453.76 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h2-serve` | 7491.16 (7436.48–7739.99) | 7491.16 | 7739.99 | 7436.48 | `serveH2` h2c route, 1 carrier; `-p h2c -m 8` |
| `node-h1` | 45885.87 (44591.10–59323.24) | 45885.87 | 59323.24 | 44591.10 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `node-h2` | 68510.51 (67560.72–70233.10) | 68510.51 | 67560.72 | 70233.10 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `hyper-h1` | 133951.30 (107574.31–139696.02) | 107574.31 | 139696.02 | 133951.30 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `hyper-h2` | 374195.48 (369699.43–384009.83) | 374195.48 | 384009.83 | 369699.43 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 5696.66 | 586us | 3.11ms |
| 1 | `h1-shared` | 22635.14 | 158us | 387us |
| 1 | `h1-dispatched-1` | 9834.27 | 396us | 652us |
| 1 | `h1-dispatched-n` | 7809.11 | 468us | 724us |
| 1 | `h2-serve` | 7491.16 | 4.18ms | 5.53ms |
| 1 | `node-h1` | 45885.87 | 66us | 402us |
| 1 | `node-h2` | 68510.51 | 360us | 1.82ms |
| 1 | `hyper-h1` | 107574.31 | 35us | 66us |
| 1 | `hyper-h2` | 374195.48 | 57us | 129us |
| 2 | `h1-serve` | 13000.05 | 298us | 416us |
| 2 | `h1-shared` | 25920.43 | 151us | 218us |
| 2 | `h1-dispatched-1` | 11831.83 | 321us | 513us |
| 2 | `h1-dispatched-n` | 7852.01 | 475us | 718us |
| 2 | `h2-serve` | 7739.99 | 4.05ms | 5.48ms |
| 2 | `node-h1` | 59323.24 | 40us | 236us |
| 2 | `node-h2` | 67560.72 | 368us | 1.76ms |
| 2 | `hyper-h1` | 139696.02 | 26us | 47us |
| 2 | `hyper-h2` | 384009.83 | 56us | 196us |
| 3 | `h1-serve` | 9173.72 | 422us | 745us |
| 3 | `h1-shared` | 25421.62 | 151us | 231us |
| 3 | `h1-dispatched-1` | 10556.44 | 355us | 566us |
| 3 | `h1-dispatched-n` | 11453.76 | 270us | 583us |
| 3 | `h2-serve` | 7436.48 | 4.18ms | 6.22ms |
| 3 | `node-h1` | 44591.10 | 59us | 398us |
| 3 | `node-h2` | 70233.10 | 351us | 1.66ms |
| 3 | `hyper-h1` | 133951.30 | 28us | 50us |
| 3 | `hyper-h2` | 369699.43 | 57us | 147us |

### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer.

| Row | Median streams/s (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `baseline` | 6333.165 (6269.80–6396.53) | 6269.80 | 6396.53 | No saturator on the loop owner |
| `worker0-contention` | 653.05 (651.29–654.81) | 654.81 | 651.29 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| `baseline` | 1 | 6269.80 | 634.709us | 795.555us |
| `baseline` | 2 | 6396.53 | 609.281us | 895.236us |
| `worker0-contention` | 1 | 654.81 | 6.070ms | 7.897ms |
| `worker0-contention` | 2 | 651.29 | 6.150ms | 6.776ms |

The contention arm measures what occupying the loop owner's lane costs under disclosed CPU work: the
saturator's slices run the repository's own request-head parse (`Http.H1.parseRequestHead`,
calibrated at 24 iterations per ~100 us slice) as a stand-in for application CPU work — a
client-side dispatcher has no literal HTTP handler, and a server-side handler's cost under real
load is what the serving matrix measures. With the loop owner occupied by those slices, throughput
falls from the baseline median 6333.165 streams/s to 653.05 streams/s, per-stream p50 latency moves
from 609.281–634.709us to 6.070–6.150ms, and p99 moves to 6.776–7.897ms.

### Pure-core microbenchmarks

Native executables, 10000 calls per timed pass, two separately timed passes per arm (A B A B for
two-arm executables; the single arm twice for one-arm executables), input selected by iteration
index, every timed call sanity-checked and checksummed.

| Row | Arm | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `bench-h1-head-parse` | `parseRequestHead` | 4810 (4662–4958) | 4958 | 4662 | `Http.H1.parseRequestHead` over one of four fixed in-memory GET request heads (4 headers), default `Http.Wire.Limits`; one parse per op |
| `bench-h2-frame-decode` | `decodeHeader` | 107.5 (102–113) | 113 | 102 | `Http.H2.Codec.decodeHeader` over four fixed frame headers in a rotation selected by the iteration index; one op covers four header decodes |
| `bench-h2-frame-decode` | `decode` | 293.5 (285–302) | 302 | 285 | `Http.H2.Codec.decode` over the same four fixed frames (SETTINGS, HEADERS, DATA, WINDOW_UPDATE) in a rotated order; one op covers four frame decodes |
| `bench-hpack-encode` | `encodeHeaderList` | 1449.5 (1442–1457) | 1442 | 1457 | `Http.H2.Codec.Hpack.encodeHeaderList` over one of four fixed 7-field header lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-encode` | `encodeHeadersDynamic` | 1438 (1434–1442) | 1434 | 1442 | `Http.H2.Codec.Hpack.encodeHeadersDynamic` over the same four 7-field lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-decode` | `decodeHeaders` | 1689 (1681–1697) | 1697 | 1681 | `Http.H2.Codec.Hpack.decodeHeaders` over one of four fixed pre-encoded 7-field blocks with a fresh default dynamic table per call and `maxHeaderListSize` 65536; one block per op |

## Recorded workstation development-loop run at LeanIn v0.20.0

This is the 0.18-vs-0.20 pair on the same serving matrix and benchmark contract shape: the
historical baseline above was recorded at git head `9246a8c` on the `v0.18.0` pin, and this
section records the `v0.20.0` pin (`b9ec88b`) at git head `8df375f`. It is a workstation
development-loop run, carrying the caveat printed by both drivers: it includes desktop
background noise, an unspecified workstation shape, and whatever the invoking environment
inherits. The reference-instance re-run is a subsequent measurement, not part of this run.

The serving-matrix run of `2026-12-17T07:31:13Z`, the dispatcher run of `2026-12-17T07:37:53Z`,
and the decomposition run of `2026-12-17T07:38:16Z` recorded `uname` `Linux 6.18.67` (x86_64)
with Lean `4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), all at git head `8df375f`
on the `v0.20.0` LeanIn pin `b9ec88b`. The serving-matrix metadata recorded `h2load nghttp2/1.70.0`, Node `v24.21.0`, `cargo 1.98.0`, `rustc 1.98.1`, and the hyper anchor lockfile's
`hyper 1.13.1` and `tokio 1.54.2`. The microbenchmark executables ran on the same machine and
toolchain immediately after the decomposition measurement. The arm list is unchanged from the
matrix driver's declared sixteen arms (`h1-serve`, `node-h1`, `h1-shared`, `hyper-h1`,
`h1-dispatched-1`, `h1-dispatched-n`, `h1-dispatched-mailbox`, `h2-serve`, `h2-serve-m1`,
`h2-serve-4`, `h2-inline`, `h2-inline-m1`, `node-h2`, `node-h2-m1`, `hyper-h2`, `hyper-h2-m1`);
the historical baseline above predates the matched-concurrency and comparison arms and carries the
nine arms declared then.

### Serving routes

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 11192.36 (10281.74–11746.67) | 11192.36 | 10281.74 | 11746.67 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 59449.50 (57154.94–63689.40) | 57154.94 | 63689.40 | 59449.50 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 26008.61 (15183.42–26260.57) | 15183.42 | 26260.57 | 26008.61 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 131023.82 (102727.41–145135.77) | 102727.41 | 131023.82 | 145135.77 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 11072.80 (10126.75–11786.27) | 10126.75 | 11072.80 | 11786.27 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 13520.86 (11090.63–14021.45) | 14021.45 | 11090.63 | 13520.86 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 9419.63 (8901.14–9529.65) | 9529.65 | 8901.14 | 9419.63 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 7349.12 (6834.86–7937.77) | 6834.86 | 7937.77 | 7349.12 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 7373.44 (6815.05–7423.69) | 7423.69 | 6815.05 | 7373.44 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-serve-4` | 7374.21 (7255.35–7555.79) | 7374.21 | 7255.35 | 7555.79 | `serveH2` per-stream mailbox dispatch, 4 carriers (`bench-serving --mode h2-serve --workers 4`); `-p h2c -m 8` |
| `h2-inline` | 10894.22 (9713.96–11067.38) | 11067.38 | 10894.22 | 9713.96 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 8991.93 (8260.64–9427.34) | 8991.93 | 8260.64 | 9427.34 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `node-h2` | 66033.62 (66024.03–68543.85) | 66033.62 | 66024.03 | 68543.85 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 43461.63 (41277.45–43890.83) | 43890.83 | 43461.63 | 41277.45 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `hyper-h2` | 395335.05 (383215.18–428338.90) | 428338.90 | 383215.18 | 395335.05 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 129025.60 (127637.31–129389.54) | 127637.31 | 129025.60 | 129389.54 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` (4 outstanding) |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 11192.36 | 355us | 452us |
| 1 | `node-h1` | 57154.94 | 44us | 244us |
| 1 | `h1-shared` | 15183.42 | 216us | 711us |
| 1 | `hyper-h1` | 102727.41 | 37us | 62us |
| 1 | `h1-dispatched-1` | 10126.75 | 369us | 631us |
| 1 | `h1-dispatched-n` | 14021.45 | 225us | 476us |
| 1 | `h1-dispatched-mailbox` | 9529.65 | 410us | 585us |
| 1 | `h2-serve` | 6834.86 | 4.60ms | 6.40ms |
| 1 | `h2-serve-m1` | 7423.69 | 528us | 732us |
| 1 | `h2-serve-4` | 7374.21 | 2.89ms | 10.10ms |
| 1 | `h2-inline` | 11067.38 | 2.81ms | 3.86ms |
| 1 | `h2-inline-m1` | 8991.93 | 438us | 586us |
| 1 | `node-h2` | 66033.62 | 335us | 1.92ms |
| 1 | `node-h2-m1` | 43890.83 | 60us | 344us |
| 1 | `hyper-h2` | 428338.90 | 52us | 125us |
| 1 | `hyper-h2-m1` | 127637.31 | 21us | 42us |
| 2 | `h1-serve` | 10281.74 | 392us | 610us |
| 2 | `node-h1` | 63689.40 | 36us | 250us |
| 2 | `h1-shared` | 26260.57 | 150us | 181us |
| 2 | `hyper-h1` | 131023.82 | 27us | 46us |
| 2 | `h1-dispatched-1` | 11072.80 | 354us | 471us |
| 2 | `h1-dispatched-n` | 11090.63 | 317us | 674us |
| 2 | `h1-dispatched-mailbox` | 8901.14 | 446us | 512us |
| 2 | `h2-serve` | 7937.77 | 3.95ms | 5.06ms |
| 2 | `h2-serve-m1` | 6815.05 | 581us | 757us |
| 2 | `h2-serve-4` | 7255.35 | 3.09ms | 9.57ms |
| 2 | `h2-inline` | 10894.22 | 2.95ms | 3.33ms |
| 2 | `h2-inline-m1` | 8260.64 | 487us | 699us |
| 2 | `node-h2` | 66024.03 | 368us | 1.68ms |
| 2 | `node-h2-m1` | 43461.63 | 56us | 346us |
| 2 | `hyper-h2` | 383215.18 | 55us | 108us |
| 2 | `hyper-h2-m1` | 129025.60 | 21us | 40us |
| 3 | `h1-serve` | 11746.67 | 327us | 462us |
| 3 | `node-h1` | 59449.50 | 42us | 238us |
| 3 | `h1-shared` | 26008.61 | 150us | 216us |
| 3 | `hyper-h1` | 145135.77 | 26us | 40us |
| 3 | `h1-dispatched-1` | 11786.27 | 330us | 450us |
| 3 | `h1-dispatched-n` | 13520.86 | 228us | 535us |
| 3 | `h1-dispatched-mailbox` | 9419.63 | 400us | 633us |
| 3 | `h2-serve` | 7349.12 | 4.27ms | 5.54ms |
| 3 | `h2-serve-m1` | 7373.44 | 539us | 716us |
| 3 | `h2-serve-4` | 7555.79 | 3.68ms | 7.72ms |
| 3 | `h2-inline` | 9713.96 | 3.27ms | 4.46ms |
| 3 | `h2-inline-m1` | 9427.34 | 417us | 544us |
| 3 | `node-h2` | 68543.85 | 351us | 1.86ms |
| 3 | `node-h2-m1` | 41277.45 | 61us | 363us |
| 3 | `hyper-h2` | 395335.05 | 53us | 200us |
| 3 | `hyper-h2-m1` | 129389.54 | 21us | 39us |

### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer.

| Row | Median streams/s (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `baseline` | 5775.59 (5604.47–5946.71) | 5604.47 | 5946.71 | No saturator on the loop owner |
| `worker0-contention` | 930.80 (928.31–933.29) | 928.31 | 933.29 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| `baseline` | 1 | 5604.47 | 715.075us | 832.429us |
| `baseline` | 2 | 5946.71 | 671.782us | 777.324us |
| `worker0-contention` | 1 | 928.31 | 4.065ms | 5.997ms |
| `worker0-contention` | 2 | 933.29 | 4.137ms | 4.875ms |

The contention arm measures what occupying the loop owner's lane costs under disclosed CPU work: the
saturator's slices run the repository's own request-head parse (`Http.H1.parseRequestHead`,
calibrated at 24 iterations per ~100 us slice) as a stand-in for application CPU work — a
client-side dispatcher has no literal HTTP handler, and a server-side handler's cost under real
load is what the serving matrix measures. With the loop owner occupied by those slices, throughput
falls from the baseline median 5775.59 streams/s to 930.80 streams/s, per-stream p50 latency moves
from 671.782–715.075us to 4.065–4.137ms, and p99 moves to 4.875–5.997ms.

### Pure-core microbenchmarks

Native executables, 10000 calls per timed pass, two separately timed passes per arm (A B A B for
two-arm executables; the single arm twice for one-arm executables), input selected by iteration
index, every timed call sanity-checked and checksummed.

| Row | Arm | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `bench-h1-head-parse` | `parseRequestHead` | 4823.5 (4730–4917) | 4917 | 4730 | `Http.H1.parseRequestHead` over one of four fixed in-memory GET request heads (4 headers), default `Http.Wire.Limits`; one parse per op |
| `bench-h2-frame-decode` | `decodeHeader` | 115 (92–138) | 138 | 92 | `Http.H2.Codec.decodeHeader` over four fixed frame headers in a rotation selected by the iteration index; one op covers four header decodes |
| `bench-h2-frame-decode` | `decode` | 306 (285–327) | 327 | 285 | `Http.H2.Codec.decode` over the same four fixed frames (SETTINGS, HEADERS, DATA, WINDOW_UPDATE) in a rotated order; one op covers four frame decodes |
| `bench-hpack-encode` | `encodeHeaderList` | 1559.5 (1524–1595) | 1524 | 1595 | `Http.H2.Codec.Hpack.encodeHeaderList` over one of four fixed 7-field header lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-encode` | `encodeHeadersDynamic` | 1422.5 (1412–1433) | 1433 | 1412 | `Http.H2.Codec.Hpack.encodeHeadersDynamic` over the same four 7-field lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-decode` | `decodeHeaders` | 1539.5 (1511–1568) | 1568 | 1511 | `Http.H2.Codec.Hpack.decodeHeaders` over one of four fixed pre-encoded 7-field blocks with a fresh default dynamic table per call and `maxHeaderListSize` 65536; one block per op |

### HTTP/2 serving-cost decomposition

Recorded by the `bench-h2-decomp` instrument run of `2026-12-17T07:38:16Z` at git head
`8df375f` on the workstation (`Linux 6.18.67`, x86_64) with Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), against a `bench-serving --mode h2-serve` peer
(1 carrier, fixed 200-byte body). The instrument exited 0 and the peer exited 0 after stdin EOF.

The six component rows are an in-memory, single-threaded mirror of the shipped `serveH2` route's
per-request stage sequence over public surfaces; the route itself is not instrumented. The mirror
uses the fixed matrix payload — a bodyless `GET /` with the four pseudo-header fields
(`:method`, `:scheme`, `:authority`, `:path`) and the fixed 200-byte `bench-serving` response —
and the once-per-connection handshake is processed once in setup outside the timed ops. Each
component row times 10000 calls per pass in two separately timed passes, with the iteration
index selecting the input where an input varies, every timed call checked and folded into a
checksum that must equal 10000, and a precondition validating each row's output against the
fixed workload before each timed pass. Passes are shown raw and never averaged; the headline is
the median across the two passes (the midpoint of the two values) with min–max.

| Row | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `frame-decode` | 99.5 (99–100) | 100 | 99 | `Http.H2.Codec.decodeHeader` plus `Http.H2.Codec.decode` over the fixed request HEADERS frame (END_STREAM and END_HEADERS), rotated across stream identifiers 1, 3, 5, 7; the handshake SETTINGS frame is decoded once outside the timed op — the mirror of the route's `parseOneFrame` |
| `hpack-decode` | 1869.5 (1842–1897) | 1897 | 1842 | `Http.H2.Server.decodeRequestHead` over the fixed request header block with one connection-wide dynamic table held across the pass; the block is encoded `withoutIndexing`, so the held table stays at its steady-state empty contents — the mirror of the route's connection-wide table |
| `stream-state-offer` | 2358 (2339–2377) | 2377 | 2339 | `Http.H2.Server.step` over the request HEADERS event from the post-handshake state, plus `LeanIn.Task.Sync.Channel.new` at the route's per-stream mailbox capacity (8) and a `trySend`-only offer of a work-item-shaped message — the mirror of `openStreamIO`; the handshake SETTINGS is stepped once outside the timed op |
| `drain-await-handler` | 677.5 (643–712) | 643 | 712 | one `Channel.recv` of the offered item, the trivial handler call returning the prebuilt fixed response, the drain-after-work `recv` returning closed for a bodyless request, and a per-stream outcome cell resolve/await shaped like the route's publish handling |
| `response-encode` | 852.5 (842–863) | 842 | 863 | `Http.H2.Server.encodeResponseHead` for the fixed response head plus `Http.H2.Codec.encode` of the response HEADERS frame and the one END_STREAM DATA frame, rotated across stream identifiers 1, 3, 5, 7 |
| `socket-write` | 23240 (23019–23461) | 23461 | 23019 | the response-side core work through `Http.H2.Server.step` over the response events (`responseHead`, `responseChunk` carrying the 200-byte body, `bodyConsumed` of 0 octets), producing the HEADERS and END_STREAM DATA write actions, plus a real loopback TCP write of the encoded response frame bytes to a draining peer opened once per pass (LeanIn listener plus outbound connect inside the executable; the pass validates total drained octets equal the encoded response octets). For the bodyless payload the shipped route emits no `WINDOW_UPDATE`: the credit-return path runs through the `bodyConsumed` bookkeeping and produces no frame |

The bench-side message offered through the mailbox is the instrument's own work-item-shaped
value (a stream identifier and the decoded request head): the route's `H2WorkItem` and
`StreamMessage` types are package-private, so the channel capacity and offer discipline are the
route's while the payload shape is bench-side.

Cycle and throughput are client-observed through the repository's outbound h2 stack
(`TransportLeanin.H2.Outbound`) against the same `bench-serving --mode h2-serve` peer the matrix
`h2-serve` arm serves, each pass opening one freshly connected pinned session: the cycle section
submits 200 bodyless `GET /` requests strictly one at a time from one dedicated non-owner OS
thread (the idle-connection single-request cycle), per-request latency running from just before
`Session.openStream` to complete response return from `StreamHandle.await` with nearest-rank p50
and p99; the throughput section submits the same request count from four dedicated non-owner OS
threads with at most one outstanding stream per thread (the dispatcher's matched `-m 1` baseline
construction), reporting completed streams over the elapsed time from first submission to last
completion. The remainder is computed per pass as that pass's cycle p50 in nanoseconds minus the
sum of the six component rows' ns/op values from the same pass; per-pass pairing of each cycle
reading with its same-pass component sum is inside the instrument, so the paired same-session
rule applies to the decomposition rows from this one invocation.

**Correction (decomposition-v2 arithmetic, pre-W2):** same double-count defect as the 0.18 section
below — the original remainder subtracted all six rows including the real-write `socket-write` row
from a cycle containing real writes. Corrected: in-memory stage rows only in the subtraction;
socket/loopback reported alongside.

| Pass | Cycle p50 | In-memory stage sum (5 rows) | Socket/loopback row | Corrected remainder ns | (Original remainder ns) |
| --- | --- | --- | --- | --- | --- |
| 1 | 263.373us | 5,856.5 | 23,240 | 257,516.5 | 234,053 |
| 2 | 266.669us | 5,916.5 | 23,019 | 260,752.5 | 237,795 |

The remainder is the unattributed share: the client stack's own cost, the kernel loopback round
trip, executor scheduling, the event-channel crossings, the blocking-pool dispatch, GC pauses,
and everything else the in-memory mirror does not model.

**Allocations:** not exposed: the Lean toolchain exposes no per-op allocation counter; no proxy
is claimed.

## Reproducing

Run every command through the flake from the repository root. Raw benchmark output under
`bench/results/` is untracked run state; the recorded figures live in this document.

On the NixOS reference instance these commands ran inside a `nix develop` shell after three
preparations: the bench package's git dependencies (`leanin` at `1fabec3`, `sc_tls` at `bc21224`)
were materialized under `bench/.lake/packages/` from a local checkout because the instance has no
IPv4 route to the forge; the Lean toolchain was provided from a copied store closure; and
`LEAN_CC` was exported as the dev shell's `gcc` wrapper before building, because the bundled
clang links a generic `/lib64` interpreter the image cannot start.

For the LeanIn `v0.20.0` workstation run recorded above, the bench package's `leanin` dependency
was verified materialized under `bench/.lake/packages/leanin` at `b9ec88b` (`v0.20.0`) and
`sc_tls` at `bc21224` (`v0.7.0`), matching the bench manifest, before measuring; the commands ran
inside the dev shell through the flake.

- Serving matrix (defaults: 3 rounds, 10000 requests, all 16 arms, warmup on `h1-serve`):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh
  ```

  The driver prints `matrix-meta ...` lines and one `matrix <round> <arm> ...` line per (arm,
  round), and writes raw per-(arm, round) h2load output to `bench/results/`.

- Outbound dispatcher at the recorded size, against a `bench-serving --mode h2-serve` peer started
  with FIFO-held stdin:

  ```bash
  peer_out="$(mktemp)"
  peer_fifo="$(mktemp -u)"
  mkfifo "$peer_fifo"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-serve' \
    <"$peer_fifo" >"$peer_out" 2>&1 &
  peer_pid=$!
  exec 3>"$peer_fifo"
  until grep -q '^PORT [0-9]' "$peer_out"; do sleep 0.1; done
  port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" | head -n 1)"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-dispatcher --port "$1" --streams 200' _ "$port"
  exec 3>&-
  wait "$peer_pid"
  rm -f "$peer_fifo" "$peer_out"
  ```

- Serving-cost decomposition, against a `bench-serving --mode h2-serve` peer started with
  FIFO-held stdin:

  ```bash
  peer_out="$(mktemp)"
  peer_fifo="$(mktemp -u)"
  mkfifo "$peer_fifo"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-serve' \
    <"$peer_fifo" >"$peer_out" 2>&1 &
  peer_pid=$!
  exec 3>"$peer_fifo"
  until grep -q '^PORT [0-9]' "$peer_out"; do sleep 0.1; done
  port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" | head -n 1)"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-h2-decomp --port "$1"' _ "$port"
  exec 3>&-
  wait "$peer_pid"
  rm -f "$peer_fifo" "$peer_out"
  ```

  The instrument prints `decomp-meta ...` lines, keyed `decomp validation`, `decomp component`,
  `decomp cycle`, `decomp throughput`, and `decomp remainder` lines.

- Microbenchmark executables:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd bench &&
    lake exe bench-h1-head-parse &&
    lake exe bench-h2-frame-decode &&
    lake exe bench-hpack-encode &&
    lake exe bench-hpack-decode'
  ```

- The pinned behavior checks for the benchmark surface:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/devshell-toolchains.sh
  nix develop "path:$PWD" -c bash bench/contracts/microbench-structure.sh
  nix develop "path:$PWD" -c bash bench/contracts/serving-modes.sh
  nix develop "path:$PWD" -c bash bench/contracts/serving-matrix-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/anchor-servers.sh
  nix develop "path:$PWD" -c bash bench/contracts/dispatcher-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/decomp-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh
  ```
