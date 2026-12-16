# Performance

This is the repository's performance record: the serving routes on loopback against Node and
hyper anchors, the outbound HTTP/2 dispatcher on one pinned connection, and the pure-core wire
codecs as native executables. Every figure below was observed in an executed run and is quoted as
it was printed. The headline rows are the canonical figures from the leased reference gcloud
instance run described under **Reference instance**; the workstation development-loop baselines
remain recorded under **Recorded workstation development-loop baseline**.

## Construction

The machine and toolchain for the canonical rows are the ones the drivers report in their
metadata: the reference-instance serving-matrix run of `2026-12-16T19:23:51Z` and the dispatcher
run of `2026-12-16T19:28:55Z` recorded `uname` `Linux 6.18.64` (x86_64), Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`, Node `v24.21.0`, `cargo 1.98.0`, `rustc 1.98.1`, and the hyper anchor lockfile's `hyper 1.13.1` and `tokio 1.54.2`. Both
invocations recorded git head `a2f047e`; the microbenchmark executables ran on the same machine
and toolchain immediately after the dispatcher measurement.

What is measured, and what every row carries in common:

- **Serving matrix rows (req/s).** Every arm is driven by `h2load` from the dev shell over
  loopback `127.0.0.1` on a fresh ephemeral port, one fresh server process per (arm, round), with
  `-n 10000 -c 4`. HTTP/1.1 arms use `--h1`. HTTP/2 arms use `-p h2c -m 8`: four client
  connections with up to eight concurrent streams each (at most 32 outstanding requests), the
  protocol's multiplexing behavior stated explicitly rather than pinned to one request in flight.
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
- **Payload.** Every arm on every server returns status 200, keep-alive, an explicit
  `Content-Length`, and the same fixed 200-byte body: the repeated prefix `sc-http-lean bench-serving fixed 200-byte response body ` padded with `x`, whose SHA-256 digest is
  `9b91e8309abf484f604c37fc6794310bb18cd8e554d45a26316104d903e312e2`. The body is byte-identical
  across every arm: all five bench-serving modes and both anchors on both protocols.
  `bench/contracts/anchor-servers.sh` compares each anchor's served body digest against the
  bench-serving reference digest.

## Reference instance

The canonical figures come from a leased reference gcloud instance with a fixed machine shape, no
background noise, no user-profile inheritance, and a reproducible environment others can
re-measure against: the run of `2026-12-16T19:23:51Z` (serving matrix) and `2026-12-16T19:28:55Z`
(dispatcher) on a spot `c4-highcpu-8` (8 vCPU, 16 GB) in `europe-west9-a`, booted from the
`nixos-x86-64` image with kernel `Linux 6.18.64` (x86_64), at git head `a2f047e` (v0.22.0). The
machine has no desktop session or background load; the Lean toolchain was provided from a copied
Nix store closure, the bench package's git dependencies were materialized from a local checkout,
and executables were linked with `LEAN_CC` pointing at the dev shell's gcc wrapper so they carry
the Nix store glibc interpreter.

The workstation development-loop baselines are retained under **Recorded workstation
development-loop baseline**. They are workstation development-loop baselines, with the caveat
printed by both drivers: they include desktop background noise, an unspecified workstation shape,
and whatever the invoking environment inherits.

Per headline row, the event that produces its re-measurement is whichever comes first:

1. any change lands on the row's measured surface — the serving routes, dispatcher, or runtime for
   serving and dispatcher rows; the anchors or the anchor toolchains for anchor rows; the pure
   codecs for microbenchmark rows; or
1. the next run on the leased reference gcloud instance, whose figures replace these workstation
   baselines as the canonical rows (the workstation figures remain recorded here as the
   development-loop baseline with this caveat).

## Fairness

- **Paired same-session rule.** Arms are measured inside the same driver invocation on the same
  machine and toolchain, alternating inside that invocation. Serving-matrix rounds run the nine
  arms in the declared order `h1-serve`, `node-h1`, `h1-shared`, `hyper-h1`, `h1-dispatched-1`,
  `h1-dispatched-n`, `h2-serve`, `node-h2`, `hyper-h2` in each of three rounds; dispatcher passes
  alternate baseline and worker0-contention; microbenchmark arms alternate A B A B. Rounds are
  visible in every table, never averaged into a single number, and each headline is the median
  with min–max.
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

## Reproducing

Run every command through the flake from the repository root. Raw benchmark output under
`bench/results/` is untracked run state; the recorded figures live in this document.

On the NixOS reference instance these commands ran inside a `nix develop` shell after three
preparations: the bench package's git dependencies (`leanin` at `1fabec3`, `sc_tls` at `bc21224`)
were materialized under `bench/.lake/packages/` from a local checkout because the instance has no
IPv4 route to the forge; the Lean toolchain was provided from a copied store closure; and
`LEAN_CC` was exported as the dev shell's `gcc` wrapper before building, because the bundled
clang links a generic `/lib64` interpreter the image cannot start.

- Serving matrix (defaults: 3 rounds, 10000 requests, all 9 arms, warmup on `h1-serve`):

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
  ```
