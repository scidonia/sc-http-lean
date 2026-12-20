# Performance

This is the repository's performance record: the serving routes on loopback against Node and
hyper anchors, the outbound HTTP/2 dispatcher on one pinned connection, the pure-core wire
codecs as native executables, the HTTP/2 serving-cost decomposition on the owner lane, and the
HTTP/1.1 serving-cost decomposition on a warm loopback connection. Every figure below was
observed in an executed run and is quoted as it was printed. The headline rows are the
canonical figures from the leased reference gcloud instance run described under **Reference
instance**; the workstation development-loop baselines remain recorded under **Recorded
workstation development-loop baseline**, a workstation development-loop run at LeanIn `v0.20.0`
paired against that baseline is recorded under **Recorded workstation development-loop run at
LeanIn v0.20.0**, and a workstation development-loop run at LeanIn `v0.21.0` paired against the
`v0.20.0` seam-migration row-set is recorded under **Recorded workstation development-loop run
at LeanIn v0.21.0**, and a same-session paired `h2-serve-4` run at LeanIn `v0.20.0` versus
`v0.21.0` is recorded under **Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs
v0.21.0)**, a same-session paired `h2-serve-4` machine-line attribution and fix measurement is
recorded under **Paired workstation run: h2-serve-4 machine-line attribution and fix
measurement**, a recorded workstation development-loop WebSocket echo and throughput run is
recorded under **Recorded workstation development-loop WebSocket echo and throughput**, and a
recorded workstation development-loop HTTP/1.1 serving-cost decomposition is
recorded under **Recorded workstation development-loop HTTP/1.1 serving-cost decomposition**. A
same-session
paired LaneHandoff `CommandMailbox` and `Dispatch.Mailbox` run at LeanIn `v0.22.1`, which adopted
the dispatch mailbox crossing and rejected the outbound mailbox crossing on measurement, is
recorded under **Paired workstation run: Dispatch mailbox LaneHandoff adoption and outbound
mailbox revert (LeanIn v0.22.1)**. A recorded workstation development-loop WebSocket concurrent
echo run is recorded under **Recorded workstation development-loop WebSocket concurrent echo**. A
same-session paired `h2-serve-4` run comparing the W14 writer-bridge tree with the writer-bridge
collapse at LeanIn `v0.23.0` is recorded under **Paired workstation run: h2-serve-4 writer-bridge
collapse (LeanIn v0.23.0)**. A same-session paired outbound `CommandMailbox` wake-path run at
LeanIn `v0.23.0`, with the dispatch mailbox pool unchanged, is recorded under **Paired workstation
run: outbound CommandMailbox LaneHandoff wake path (LeanIn v0.23.0)**. A recorded workstation
development-loop H1 fast-path adoption run at LeanIn `v0.25.0`, comparing the H1 shared and
compatibility routes against the base pin, is recorded under **Recorded workstation
development-loop H1 fast-path adoption (LeanIn v0.25.0)**. A recorded workstation development-loop
client facade benchmark at LeanIn `v0.26.0`, covering per-worker HTTP/2 connection and handshake
overhead, HTTP/2 stream concurrency, HTTP/1.1 backpressure, and HTTP/1.1 `maxConnections` sizing,
is recorded under **Recorded workstation development-loop client facade benchmark (LeanIn
v0.26.0)**. A final workstation development-loop H1 verification run at LeanIn `v0.26.0` is
recorded under **Final workstation development-loop H1 verification (LeanIn v0.26.0)**, covering
the final old-shape table and a same-session before/after callgrind comparison; all earlier
recorded sections are preserved as history. A final workstation development-loop client facade
benchmark and verification run at LeanIn `v0.26.0`, covering the final client facade benchmark
re-run and the final verification contracts, is recorded under **Final workstation development-loop
client facade benchmark and verification (LeanIn v0.26.0)**; the historical client facade
benchmark section is preserved as history. A recorded workstation development-loop HTTP/2 inline
response fast-path measurement at LeanIn `v0.26.0`, covering paired `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline` throughput tables and same-session before/after callgrind profiles, is recorded under **Recorded
workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)**.
The current LeanIn pin is `v0.26.1` at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`; the
earlier `v0.26.0` pin at commit `8e75510b78165c89c7d1f1207c4e1de42dc093f8` is preserved as history,
and the final H1 verification, final client facade benchmark and verification, and HTTP/2 inline
response fast-path sections below record their runs at that earlier `v0.26.0` pin. A recorded
workstation development-loop raw-op pin adoption run at LeanIn `v0.26.1`, comparing the raw-op
pin adoption against the `v0.26.0` base pin, is recorded under **Recorded workstation
development-loop raw-op pin adoption (LeanIn v0.26.1)**; earlier recorded rows below are history
and are not re-measured by this pin move. A focused client performance harness for pre-optimization
client measurement is documented under **Focused client performance harness**; it records no
reference-instance rows yet, its focused shape contract is
`bench/contracts/client-perf-shape.sh`, and the historical client facade benchmark rows remain
preserved as workstation development-loop smoke and history. A recorded workstation
development-loop HTTP/2 inline connection overhead measurement at LeanIn `v0.26.1`, covering paired `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline` callgrind profiles, stage decomposition rows, and focused
`h2-carrier-group-pinned-streaming-inline-n` scaling rows, is recorded under **Recorded workstation development-loop HTTP/2
inline connection overhead measurement (LeanIn v0.26.1)**. The current `sc_tls` pin is `v0.8.0`
at commit `766d720d0cc55416b634772b192f807265c2e6c2`; earlier recorded rows naming
`v0.7.0`/`bc21224` are history and are not rewritten or re-measured.

## Construction

In this Construction section, route names and bench mode tokens are written in their current canonical form; the legacy token used in a recorded run is an accepted input alias for the same route or mode. The recorded rows, section headings, and historical commands below preserve their original labels, with old-to-canonical annotations in **Historical benchmark naming**.

The machine and toolchain for the canonical rows are the ones the drivers report in their
metadata: the serving-matrix run of `2026-12-18T13:06:31Z` at git head `87c1a32`, the dispatcher
run of `2026-12-18T13:07:41Z`, the decomposition run of `2026-12-18T13:07:47Z`, and the WebSocket
runs of `2026-12-18T13:07:55Z` and `2026-12-18T13:08:16Z`, all at git head `87c1a32`
(`87c1a325e12733ed172bf65b8bfb837d2351d561`) on one reference instance. The drivers recorded
`uname` `Linux 6.18.64` (x86_64), `nproc` 7 on the 8-vCPU shape, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, Lean `4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`),
`h2load nghttp2/1.70.0`, Node `v24.21.0`, `cargo 1.98.0`, `rustc 1.98.1`, and the hyper anchor
lockfile's `hyper 1.13.1` and `tokio 1.54.2`. The microbenchmark executables ran on the same
machine and toolchain immediately before the serving matrix, at git head `87c1a32`. The host load
average (`/proc/loadavg`, first field) observed during the run was 0.77 at start and 1.44–1.88
during and after the measured stages.

What is measured, and what every row carries in common:

- **Serving matrix rows (req/s).** Every arm is driven by `h2load` from the dev shell over
  loopback `127.0.0.1` on a fresh ephemeral port, one fresh server process per (arm, round), with
  `-n 10000 -c 4`. HTTP/1.1 arms (`h1-carrier-group-pinned-streaming`, `h1-single-pinned-buffered`, `h1-carrier-group-pinned-dispatch-inline-1`, `h1-carrier-group-pinned-dispatch-inline-4`, `h1-carrier-group-pinned-dispatch-mailbox`, `node-h1`, `hyper-h1`) use `--h1`. HTTP/2 arms use `-p h2c -m 8`:
  four client connections with up to eight concurrent streams each (at most 32 outstanding
  requests), the protocol's multiplexing behavior stated explicitly rather than pinned to one
  request in flight. Five matched-concurrency variants — `h2-carrier-group-pinned-streaming-m1`, `h2-carrier-group-pinned-streaming-dispatch-inline-m1`, `h2-carrier-group-pinned-streaming-inline-m1`, `node-h2-m1`, and `hyper-h2-m1` — drive the same server mode or anchor as their
  `-m 8` twin at `-p h2c -m 1 -c 4`: four client connections with one concurrent stream each (at
  most 4 outstanding requests), matching the h1 arms' `-c 4`. `h2-carrier-group-pinned-streaming-4`, `h2-carrier-group-pinned-streaming-dispatch-inline-4`, and `h2-carrier-group-pinned-streaming-inline-4` are `-m 8`-only and run `bench-serving --mode h2-carrier-group-pinned-streaming`, `--mode h2-carrier-group-pinned-streaming-dispatch-inline`, and `--mode h2-carrier-group-pinned-streaming-inline` with `--workers 4` (4 carriers); `h2-carrier-group-pinned-streaming-inline` is `-m 8`-only at 1 carrier.
  `h1-carrier-group-pinned-dispatch-inline-4` runs 4 carriers, `h1-carrier-group-pinned-dispatch-mailbox` runs 1 carrier and 1 mailbox of
  capacity 64, and every other Lean arm runs 1 carrier. The driver states the matched-concurrency
  construction in its meta line
  `matched_concurrency=matched -m 1 beside -m 8 for h2 arms at 4 clients; h1 arms --h1 at 4 clients`.
  One discard warmup round of 1000 requests runs against `h1-carrier-group-pinned-streaming` before round 1. Connections
  are keep-alive, each request is a bodyless `GET /`, and `h2load` is the sole request generator.
  Rounds are shown raw and never averaged; the headline is the median across the three rounds with
  min–max. The two-column `h2-serve-4` pair recorded in the LeanIn `v0.20.0`/`v0.21.0` sections
  comes from separate runs and is historical; the current paired `h2-serve-4` result is recorded
  under **Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs v0.21.0)**.
- **Paired h2-serve-4 rows (req/s).** Two exported repository trees — arm A at commit
  `397cca4896bb801d9da01a222d12e454639e60c8` with LeanIn pin `b9ec88b8493b9e88fd1b176dc33f65e44a869aac`
  (`v0.20.0`, interim scoped CPS retention at `recvEvent`/`sendEventPinned`) and arm B at commit
  `028bf276b7141a1f05ea0bdd4460bb70129289a7` with LeanIn pin
  `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, pinned-route event awaits on the
  connection route machine line), both with `sc_tls` at
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` — are exported outside the repository with
  `git archive` and each built with its own flake (`nix develop path:$TREE -c bash -c 'cd bench && lake build bench-serving'`). One session alternates A then B for three rounds (A B A B A B) on
  the same host, with one discard 1000-request warmup on each arm before round 1. Every measured
  run starts a fresh server process `bench-serving --mode h2-carrier-group-pinned-streaming --workers 4` (4 carriers) and
  drives it with `h2load -n 4000 -p h2c -m 8 -c 4` on loopback; no CPU pinning is used. The host
  load average (`/proc/loadavg`, first field) is read before and after every run and recorded with
  the per-run row. Rounds are shown raw and never averaged; each arm's headline is the median
  across the three rounds with min–max, and the figures are workstation development-loop baselines
  whose values are never asserted.
- **Three-arm paired h2-serve-4 rows (req/s).** Three repository trees — arm A at commit
  `a90b7cb` with LeanIn pin `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, CPS retention
  at `recvEvent`/`sendEventPinned`, post-W2-tail), arm B at commit `028bf27` with LeanIn pin
  `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, machine-line flip), and arm C at commit
  `4452bc993ea9e28e735420d2730e02fe8196d49d` with LeanIn pin
  `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, W14 fix: one long-lived compiled
  connection event-loop machine launched once per connection through `route.run`, handshake and
  frame loop in one machine, persistent owner-lane `Pinned` writer bridge with a bounded FIFO
  channel, coalesced `sendAll` batches and awaited completion cells), all with `sc_tls` at
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` — A and B are the existing exported factorial trees,
  exported outside the repository with `git archive`, and C is the W14 worktree at commit
  `4452bc993ea9e28e735420d2730e02fe8196d49d` built in place; each tree was built with its own
  flake (`nix develop path:$TREE -c bash -c 'cd bench && lake build bench-serving'`). One session rotates the three arms per round (round 1 A B C, round 2 B C A, round 3 C A B, repeating) for 10 measured rounds on the same host, with one discard 1000-request warmup on each arm before round 1. Every measured run starts a fresh server process `bench-serving --mode h2-carrier-group-pinned-streaming --workers 4` (4 carriers) and drives it with `h2load -n 4000 -p h2c -m 8 -c 4` on loopback; no CPU pinning is used. The host load average (`/proc/loadavg`, first field) is read before and after every run and recorded with the per-run row. Rounds are shown raw and never averaged; each arm's headline is the median across the 10 rounds (the midpoint of the two central values) with min–max, and the figures are workstation development-loop baselines whose values are never asserted.
- **Paired LaneHandoff mailbox rows (req/s and streams/s).** Two exported repository trees — arm A
  base at commit `83a423e3ad321f13e5a42c25b731d78f18943d02`, and arm B at either the initial
  `ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb` (production commits
  `954428dd745ed7669bc697e6dd7978187005622a` for the outbound `CommandMailbox` on LeanIn
  `Runtime.LaneHandoff.Mpsc` and `e3e20b3864fc9bf387c5535523516fcc1c87b101` for the dispatch
  mailbox pool on `LeanIn.Runtime.LaneHandoff.Mpsc` with `SharedWake`) or the reverted
  `599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5` (restoring `TransportLeanin/H2/Outbound.lean` to base
  bytes and keeping the dispatch mailbox pool at `e3e20b3`) — both with LeanIn pin
  `cc6a4c3987580e1473dd51e3fe70974e92933d1b` (`v0.22.1`) and `sc_tls` pin
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. Each tree is exported outside the repository with
  `git archive` and built with its own flake
  (`nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'`).
  The `h2-serve-4` guard uses `bench/scripts/run-paired-h2-serve-4.sh`, a fresh
  `bench-serving --mode h2-carrier-group-pinned-streaming --workers 4` server per run, `h2load -n 4000 -p h2c -m 8 -c 4`,
  3 rounds alternating A then B, and one discard 1000-request warmup per arm.
  The `h1-carrier-group-pinned-dispatch-mailbox` primary arm uses `bench/scripts/run-paired-serving.sh --mode h1-carrier-group-pinned-dispatch-mailbox --workers 1`, a fresh server per run with FIFO-held stdin,
  `h2load --h1 -n 4000 -c 4`, 5 rounds alternating A then B, and one discard 1000-request warmup
  per arm. The dispatcher outbound guard uses `bench/scripts/run-paired-dispatcher.sh`, a fixed
  base-built `bench-serving --mode h2-carrier-group-pinned-streaming` peer per run, base-built versus after-built
  `bench-dispatcher --streams 200`, one discard warmup plus two passes per arm in the order
  baseline pass 1, worker0-contention pass 1, baseline pass 2, worker0-contention pass 2, and 3
  paired rounds with tree order A then B, B then A, A then B. The host load average (`/proc/loadavg`, first field) is
  read before and after every measured run and recorded with the row; no CPU pinning is used.
  Rounds and pass rows are shown raw and never averaged; the headline is the 3-round median for
  `h2-carrier-group-pinned-streaming-4`, the 5-round median for `h1-carrier-group-pinned-dispatch-mailbox`, and the 6-pass-row median (the
  midpoint of the two central values) per dispatcher arm, each with min–max. These are workstation
  development-loop baselines whose values are never asserted. Path coverage:
  `h1-carrier-group-pinned-dispatch-mailbox` exercises `Dispatch.Mailbox` through `RequestMailbox.new`/`Mailbox.new`
  and not the outbound `CommandMailbox`; `bench-dispatcher` exercises the outbound
  `CommandMailbox` and not `Dispatch.Mailbox`; `h2-carrier-group-pinned-streaming-4` exercises the `serveH2CarrierGroupPinnedStreaming` route's
  separate per-stream `Task.Sync.Channel` mailbox and neither crossing. In the initial pair the
  base-to-`ba21375` production diff is limited to `Outbound.lean` and `Dispatch.lean`, while the
  reverted base-to-`599814a` production diff is limited to `Dispatch.lean` (outbound restored to
  base bytes).
- **Paired writer-bridge collapse h2-serve-4 rows (req/s).** Two exported repository trees — arm
  A at the W14 commit `587c848c684f129cf5158fe36364cf8062710f08` with LeanIn pin
  `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, persistent owner-lane `Pinned` writer
  child) and arm B at the collapsed commit `ade73e68ec12d529dbee3fcff2f5af59dd8d08df` with LeanIn
  pin `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`, writer child and handoff path
  retired, writes awaited from the compiled connection machine via
  `PinnedConn.sendAsync`/`sendAllAsync`), both with `sc_tls` pin
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` (`v0.7.0`) — are exported outside the repository with
  `git archive` and each built with its own flake after materializing its own manifest pin
  (`nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving'`). One session
  alternates A then B for 10 measured rounds on the same host, with one discard 1000-request
  warmup per arm before round 1. Every measured run starts a fresh server process
  `bench-serving --mode h2-carrier-group-pinned-streaming --workers 4` (4 carriers) and drives it with
  `h2load -n 4000 -p h2c -m 8 -c 4` on loopback; no CPU pinning is used. The host load average
  (`/proc/loadavg`, first field) is read before and after every run and recorded with the per-run
  row. All 20 measured runs were clean (4000 succeeded, 0 failed, 0 errored, 0 timeout, server
  exit 0). Rounds are shown raw and never averaged; each arm's headline is the median across the
  10 rounds (the midpoint of the two central values) with min–max. The tree B delta includes the
  LeanIn `v0.21.0` -> `v0.23.0` pin move alongside the H2 writer-bridge collapse; these are
  workstation development-loop baselines whose values are never asserted.
- **Paired outbound CommandMailbox wake-path rows (req/s and streams/s).** Two repository trees —
  arm A base at commit `0a6aff1ac51929781a62809c5b51fc71c39e4638`, and arm B at commit
  `8d792e64bd8b7317572a7424904734a4f15c26b7` (outbound `CommandMailbox` on
  `LeanIn.Runtime.LaneHandoff.Mpsc` with a capacity-64 data ring, a capacity-1 control ring
  carrying the outstanding read outcome, a `PinnedConn.attachWake` registration handed to
  `Mpsc.attachOwner`, and a lane wait through `PinnedConn.awaitLeaf` running `Mpsc.awaitOwner`) —
  both with LeanIn pin `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`) and `sc_tls` pin
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`, built with their own trees'
  `nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'`.
  The dispatcher pair uses `bench/scripts/run-paired-dispatcher.sh` with a fixed base-built
  `bench-serving --mode h2-carrier-group-pinned-streaming` peer per run and 10 paired rounds (20 pass rows per arm per
  tree). The `h2-carrier-group-pinned-streaming-4` guard uses `bench/scripts/run-paired-h2-serve-4.sh` for 3 rounds with
  `bench-serving --mode h2-carrier-group-pinned-streaming --workers 4` and `h2load -n 4000 -p h2c -m 8 -c 4`; the
  `h1-carrier-group-pinned-dispatch-mailbox` guard uses `bench/scripts/run-paired-serving.sh --mode h1-carrier-group-pinned-dispatch-mailbox --workers 1` for 5 rounds with `h2load --h1 -n 4000 -c 4`. No CPU
  pinning is used and the host load average (`/proc/loadavg`, first field) is recorded before and
  after every measured run. Rounds and pass rows are shown raw and never averaged; the
  dispatcher headline is the 20-pass-row median per arm, the `h2-carrier-group-pinned-streaming-4` headline the 3-round
  median, and the `h1-carrier-group-pinned-dispatch-mailbox` headline the 5-round median, each with min–max.
- **Dispatcher rows (streams/s and per-stream latency).** One pass submits 200 bodyless `GET /`
  requests over one freshly connected pinned HTTP/2 session to a `bench-serving --mode h2-carrier-group-pinned-streaming`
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
  mirrors the shipped `serveH2CarrierGroupPinnedStreaming` route's per-request stage sequence in memory on one thread,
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
- **HTTP/1.1 serving-cost decomposition rows (ns/op, p50/p99 latency, and small-allocs/op).**
  The `bench-h1-decomp` instrument mirrors four component rows in memory on one thread —
  `parse-head`, `handler`, `response-encode`, and a one-way loopback `socket-write` — at 10000
  calls per pass in two separately timed passes; every timed call is checked and folded into a
  checksum that must equal 10000, and each row's output is validated against the fixed workload
  by a precondition before each timed pass. The cycle row is a single warm persistent keep-alive
  connection to a `bench-serving --mode h1-single-pinned-buffered` peer, with 10 discard warmup requests
  excluded and 1000 timed sequential requests, reporting mean ns/op and nearest-rank p50/p99;
  connect/accept and close are excluded. The remainder is computed per pass as that pass's
  cycle ns/op minus the same pass's in-memory `parse-head`, `handler`, and `response-encode`
  ns/op values; `socket-write` is reported alongside and not subtracted. `small-allocs/op` is
  the `IO.getNumHeartbeats` per-thread small-object allocation event count read outside the
  timed intervals. Passes are shown raw and never averaged; the headline is the median across
  the two passes (the midpoint of the two values) with min–max.
- **Client facade rows (ns, req/s, and p50/p99 latency).** Every arm is driven by the public
  `TransportLeanin.Client` facade through a temporary Lean measurement driver generated inside
  the run and removed on exit, against one fresh `bench-serving` process per arm
  (`--mode h2-carrier-group-pinned-streaming` or `--mode h1-single-pinned-buffered`, `--workers 1`, FIFO-held stdin) on loopback
  `127.0.0.1`; the script builds `bench-serving` once and never calls `nix develop` from inside
  the dev shell. The rows cover (a) per-worker HTTP/2 connection and handshake overhead,
  (b) HTTP/2 stream concurrency and HTTP/1.1 backpressure throughput and latency, and (c) HTTP/1.1
  `maxConnections` sizing; every row is printed raw with its keyed `cfbench` label and
  construction fields, and measured values are never asserted. Full construction, host metadata,
  raw rows, limits and re-measure cadence are in **Recorded workstation development-loop client
  facade benchmark (LeanIn v0.26.0)** for the historical run and **Final workstation
  development-loop client facade benchmark and verification (LeanIn v0.26.0)** for the final run.
- **WebSocket echo and throughput rows (msgs/s and p50/p99 latency).** The server peer is
  `bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` over `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` (1 pinned carrier, RFC 6455
  handshake validated by `validateServerRequest` and echo continuation over `UpgradeChannel`).
  `bench-websocket` drives the message arms through `WebSocketLeanin.connect`
  (`sendBinary`/`receive?`) on `TransportLeanin.Config.clientKind` pinned and ordinary, the socket
  arms through `WebSocketLeanin.Socket.connect` + `Socket.write` + `Socket.stream` +
  `LeanIn.Net.BufReader` pinned, the upgrade arms as fresh-connection
  connect-to-validated-handshake latency (1 discard warmup connection then 100 measured fresh
  connections per pass, clean close each), and the ceiling control through
  `bench/scripts/ws-ceiling-peer.c`, a raw TCP `127.0.0.1` octet echo peer using the same
  masked-frame encode/write/read/decode loop per size, with no HTTP upgrade and no `serveH1CarrierGroupPinnedStreamingUpgrade`
  route. Sizes are `16`, `64`, `256`, `512`, and `65536` bytes across 32 declared arms: the 22
  original upgrade, sequential message, socket, and ceiling arms plus 10 concurrent arms
  (`concurrent-pinned-16`, `concurrent-ordinary-16`, `concurrent-pinned-64`,
  `concurrent-ordinary-64`, `concurrent-pinned-256`, `concurrent-ordinary-256`,
  `concurrent-pinned-512`, `concurrent-ordinary-512`, `concurrent-pinned-65536`, and
  `concurrent-ordinary-65536`) inserted after the sequential message arms and before the socket
  arms; each round runs all 32 arms in declared order (upgrade, sequential echo, concurrent,
  socket, ceiling). Echo, socket, and ceiling arms open one fresh connection per
  (arm, round), discard 20 warmup echoes, then run 500 sequential one-in-flight echoes validating
  each echoed payload byte-for-byte. Host load is the first field of `/proc/loadavg`, read before
  and after every pass. p50 and p99 are nearest-rank percentiles over the pass's samples, and
  `msgs_s` is messages divided by elapsed time; no CPU pinning is used. These are workstation
  development-loop baselines whose values are never asserted in contracts. Concurrent arms add
  `--connections` (default `4`), `--in-flight` (default `4`), and `--workers` (default `4`); each
  concurrent arm pass spawns 4 fresh connections as concurrent connection tasks on one shared
  executor with 4 worker lanes, with both pinned and ordinary connection tasks bound to the
  carrier lane where they start, discards 20 warmup echoes per connection, runs 500 messages per
  connection in batches of 4 in-flight sends-then-receives with byte-for-byte echo validation,
  and closes cleanly. For concurrent arms `messages` is the total across connections (4 × 500 =
  2000), per-message send-to-validation latency runs from each send to its echo validation,
  `msgs_s` is total messages over global elapsed from the earliest first send start to the
  latest last echo completion, and p50/p99 are nearest-rank percentiles over all per-message
  samples across all connections. Host load is read before and after every pass and the values
  are never asserted. The driver's `concurrent_construction` meta line states: `one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection's message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections`.
- **Payload.** Every HTTP serving arm on every server returns status 200, keep-alive, an explicit
  `Content-Length`, and the same fixed 200-byte body: the repeated prefix `sc-http-lean bench-serving fixed 200-byte response body ` padded with `x`, whose SHA-256 digest is
  `9b91e8309abf484f604c37fc6794310bb18cd8e554d45a26316104d903e312e2`. The body is byte-identical
  across every HTTP serving arm: all seven HTTP bench-serving modes and both anchors on both
  protocols. `bench/contracts/anchor-servers.sh` compares each anchor's served body digest against
  the bench-serving reference digest.
- **Carrier snapshot rows (diagnostic, never asserted).** `bench-serving`, `bench-dispatcher`,
  and `run-serving-matrix.sh` read `Executor.carrierSnapshot`/`Executor.carrierSnapshots` from the
  plain-executor snapshot API (LeanIn `v0.21.0`, upstream #212) per carrier alongside the
  headline figures: `bench-serving` prints `serve-carrier` rows, `bench-dispatcher` prints
  `dispatcher-carrier` rows, and `run-serving-matrix.sh` forwards the server's rows beside each
  measured Lean arm's `matrix` row as `matrix-carrier` rows. Each row carries `carrier`,
  `worker_index`, `park_count`, `unpark_count`, `queue_depth`, and `pinned_depth`, bound by
  `mode`, `arm`, `pass`, and `round` as the row class requires, and states `metered=true|false`
  and its cadence. Snapshot reads are read-only and taken from the executor, every field an
  independent approximate read at snapshot time — two atomic boundary counts, the pool in-flight
  depth under its lock, and the pinned-lane atomic depth — not one atomic view; no clock is read,
  and the snapshot is available on plain and metered executors alike, where on a metered run it
  leaves the metered `Metrics.carriers` counters untouched. Rows are emitted on plain and metered
  runs and are never confined to a metered-only run; they are diagnostic corroboration of CPU
  burn versus parked waiting per carrier, never headline throughput, and their values are never
  asserted. `bench-serving` reads them after the route returns and before the executor stops
  (`cadence=after-route-return-before-executor-stop`); `bench-dispatcher` reads them after each
  pass returns and before the executor stops, including the discard warmup baseline pass 0
  (`cadence=after-pass-before-executor-stop`), with each measured pass's carrier row printed
  immediately before its `dispatcher <arm> <pass>` summary line; `run-serving-matrix.sh` prints
  each measured Lean arm's `matrix-carrier` rows immediately after that arm's `matrix` row, and
  anchors and warmup rounds emit none.
- **Focused client harness rows.** The focused client performance harness
  (`bench/scripts/run-client-perf.sh`) measures the 13 declared client arms over 8 workloads
  against one fresh `anchor-hyper` peer per job on loopback `127.0.0.1`, with fixed-duration
  same-process warmup and measured windows, alternating round order, process-tree client and
  server CPU, load before and after, topology/pinning metadata, and `cperf-headroom` rows derived
  from the hyper-multi rows. Its construction, arm and workload definitions, commands, limits,
  and pending canonical pre-optimization reference baseline are in **Focused client performance
  harness**; its focused shape contract is `bench/contracts/client-perf-shape.sh`. No measured
  values are asserted and no reference-instance rows are recorded yet. The historical client
  facade rows above remain preserved as workstation development-loop smoke and history.

## Reference instance

The canonical figures come from a leased reference gcloud instance with a fixed machine shape, no
background noise, no user-profile inheritance, and a reproducible environment others can
re-measure against: the serving-matrix run of `2026-12-19T09:57:49Z` at git head `978479b`
(immediate repeat matrix ended `10:00:09Z`), replacing the earlier serving-matrix run of
`2026-12-18T13:06:31Z` at git head `87c1a32`; the dispatcher run of `2026-12-18T13:07:41Z`,
decomposition run of `2026-12-18T13:07:47Z`, and WebSocket runs of `2026-12-18T13:07:55Z` and
`2026-12-18T13:08:16Z` remain recorded at git head `87c1a32`. All on a spot `c4-highcpu-8`
(8 vCPU, 16 GB, guest `nproc` 7) in `europe-west9-a`, booted from the `nixos-x86-64` image with
kernel `Linux 6.18.64` (x86_64) and CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`. The
serving-matrix instance had no desktop session or background load; the Lean toolchain was
provided from a copied Nix store closure (Nix 2.34.9), the bench package's git dependencies
(`leanin` `8e75510b` = v0.26.0, `sc_tls` `bc21224` = v0.7.0) were materialized from a local
checkout, and executables were linked with `LEAN_CC` pointing at the dev shell's gcc wrapper so
they carry the Nix store glibc interpreter. The serving matrix's host load average
(`/proc/loadavg`, first field) was 1.75 at start and 1.57–2.04 during and after the matrix; the
immediate repeat ran at 1.26–1.81. This run replaces the 2026-12-18 16-arm serving-matrix run;
the superseded 16-arm and 9-arm tables are retained below as recorded, and the workstation
development-loop baselines remain recorded under their own sections.

The workstation development-loop baselines are retained under **Recorded workstation
development-loop baseline**. They are workstation development-loop baselines, with the caveat
printed by both drivers: they include desktop background noise, an unspecified workstation shape,
and whatever the invoking environment inherits.

Per headline row, the event that produces its re-measurement is whichever comes first:

1. any change lands on the row's measured surface — the serving routes, dispatcher, or runtime for
   serving and dispatcher rows; the anchors or the anchor toolchains for anchor rows; the pure
   codecs for microbenchmark rows; the decomposition mirror or instrument for decomposition rows;
   the serveUpgrade WebSocket upgrade route/handover or `UpgradeChannel`, the WebSocket frame
   codec/handshake, the `WebSocketLeanin` client or `Socket` view, or the `TransportLeanin` client
   path/`openStream`/`takeover?` for WebSocket rows; or the concurrent arm's
   connection-task/executor-worker/scheduling path; or
1. the next run on the leased reference gcloud instance, whose figures replace these workstation
   baselines as the canonical rows (the workstation figures remain recorded here as the
   development-loop baseline with this caveat).

The focused client performance harness baseline is prepared but not yet recorded: no
reference-instance rows exist yet. The canonical pre-optimization reference baseline remains to
be run on a leased spot `c4-highcpu-8` (8 vCPU, 16 GB, `europe-west9-a`) or a documented
equivalent with no desktop or background load, using the bounded selection of all 13 arms for
`bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`,
`streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure; its
canonical rows will follow in a later documentation commit. The historical client facade
`cfbench` rows remain preserved as workstation development-loop smoke and history, not canonical
figures. For the focused client rows, re-measure when the client facade, the LeanIn runtime or
pin, the anchors, the peer, or `run-client-perf.sh` changes; a later reference-instance run
replaces the pending baseline as the canonical client rows. Revisit the LeanIn H2 duplex
bounded-contract exemption only after a verified production fix for issue #211.

### Superseded 9-arm serving matrix (2026-12-16T19:23:51Z)

The earlier reference-instance serving run of `2026-12-16T19:23:51Z` at git head `a2f047e`
recorded the nine-arm table below under a mixed-concurrency construction: h2 arms at `-p h2c -m 8`
without matched `-m 1` rows. It is kept as recorded and is superseded first by the 16-arm run of
`2026-12-18T13:06:31Z` and now by the 20-arm run of `2026-12-19T09:57:49Z` at git head `978479b`
whose canonical rows are under **Headline rows**.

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
  machine and toolchain, alternating inside that invocation. Serving-matrix rounds run the twenty
  declared arms in the order `h1-serve`, `node-h1`, `h1-shared`, `hyper-h1`, `h1-dispatched-1`,
  `h1-dispatched-n`, `h1-dispatched-mailbox`, `h2-serve`, `h2-serve-m1`, `h2-serve-4`,
  `h2-inline`, `h2-inline-m1`, `h2-inline-4`, `h2-shared`, `h2-shared-m1`, `h2-shared-4`,
  `node-h2`, `node-h2-m1`, `hyper-h2`, `hyper-h2-m1` in each of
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
- **Focused client harness fairness.** The focused client harness runs all 13 declared arms and
  8 workloads in one dev-shell invocation against one fresh `anchor-hyper` peer per job on
  loopback `127.0.0.1`, with odd rounds in declared order and even rounds in exact reverse order,
  same-process warmup inside each client invocation before its fixed-duration measured window,
  and no CPU pinning by default (`pinning=none`) unless explicit `--server-cpus`/`--client-cpus`
  are given. Client and server CPU are both recorded as process-tree `/proc/<pid>/stat` deltas,
  and the peer headroom rows are derived from the hyper-multi rows; same-host loopback rows
  include peer and client CPU together. The historical client facade benchmark remains smoke
  history and is not part of the focused comparison.

## Headline rows

Informative comparisons are our Lean arms against each other; the Node and hyper anchors are for
scale, not targets.

### Serving routes

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.
Run at git head `978479b` (LeanIn v0.26.0, Lean 4.35.0, Node v24.21.0, hyper 1.13.1 on Tokio
1.54.2, h2load nghttp2/1.70.0) on the leased reference instance.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 11227.18 (11216.65–11316.84) | 11316.84 | 11227.18 | 11216.65 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 60884.65 (58006.66–62561.78) | 60884.65 | 58006.66 | 62561.78 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 83537.30 (81312.05–87101.19) | 83537.30 | 87101.19 | 81312.05 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 157731.19 (152070.44–159362.55) | 159362.55 | 157731.19 | 152070.44 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 7947.24 (7377.78–8100.48) | 7947.24 | 8100.48 | 7377.78 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 6775.20 (6635.32–6829.61) | 6829.61 | 6635.32 | 6775.20 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 6583.91 (6509.38–6737.57) | 6509.38 | 6583.91 | 6737.57 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 7950.55 (7658.72–8188.27) | 7950.55 | 8188.27 | 7658.72 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 6809.37 (6618.13–7240.56) | 6809.37 | 6618.13 | 7240.56 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-serve-4` | 8818.73 (7115.04–9981.53) | 9981.53 | 7115.04 | 8818.73 | `serveH2` per-stream mailbox dispatch, 4 carriers (`bench-serving --mode h2-serve --workers 4`); `-p h2c -m 8` |
| `h2-inline` | 9262.87 (9067.28–9281.89) | 9281.89 | 9067.28 | 9262.87 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 8277.57 (7844.72–8402.75) | 7844.72 | 8277.57 | 8402.75 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-inline-4` | 7237.59 (7215.12–7241.18) | 7241.18 | 7215.12 | 7237.59 | `serveH2` inline selection (no per-stream mailbox), 4 carriers (`bench-serving --mode h2-inline --workers 4`); `-p h2c -m 8` |
| `h2-shared` | 9132.14 (9006.42–9425.96) | 9132.14 | 9425.96 | 9006.42 | `serveH2Inline` route (shared-serve serving shape), 1 carrier; `-p h2c -m 8` |
| `h2-shared-m1` | 7915.39 (7723.49–8184.45) | 7915.39 | 7723.49 | 8184.45 | `serveH2Inline` route (shared-serve serving shape), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-shared-4` | 7067.11 (6287.52–7530.10) | 7067.11 | 6287.52 | 7530.10 | `serveH2Inline` route (shared-serve serving shape), 4 carriers (`bench-serving --mode h2-shared --workers 4`); `-p h2c -m 8` |
| `node-h2` | 66155.94 (60706.50–69323.13) | 66155.94 | 60706.50 | 69323.13 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 44675.77 (38793.82–45729.34) | 44675.77 | 38793.82 | 45729.34 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `hyper-h2` | 330011.22 (329077.27–338317.88) | 330011.22 | 329077.27 | 338317.88 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 138991.20 (129612.59–142257.63) | 138991.20 | 129612.59 | 142257.63 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` (4 outstanding) |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 11316.84 | 346us | 428us |
| 1 | `node-h1` | 60884.65 | 45us | 253us |
| 1 | `h1-shared` | 83537.30 | 46us | 67us |
| 1 | `hyper-h1` | 159362.55 | 22us | 44us |
| 1 | `h1-dispatched-1` | 7947.24 | 489us | 616us |
| 1 | `h1-dispatched-n` | 6829.61 | 423us | 822us |
| 1 | `h1-dispatched-mailbox` | 6509.38 | 600us | 807us |
| 1 | `h2-serve` | 7950.55 | 3.72ms | 6.62ms |
| 1 | `h2-serve-m1` | 6809.37 | 565us | 1.01ms |
| 1 | `h2-serve-4` | 9981.53 | 3.14ms | 4.32ms |
| 1 | `h2-inline` | 9281.89 | 3.34ms | 4.11ms |
| 1 | `h2-inline-m1` | 7844.72 | 495us | 642us |
| 1 | `h2-inline-4` | 7241.18 | 4.36ms | 5.24ms |
| 1 | `h2-shared` | 9132.14 | 3.40ms | 4.19ms |
| 1 | `h2-shared-m1` | 7915.39 | 486us | 672us |
| 1 | `h2-shared-4` | 7067.11 | 4.52ms | 5.41ms |
| 1 | `node-h2` | 66155.94 | 377us | 1.70ms |
| 1 | `node-h2-m1` | 44675.77 | 61us | 312us |
| 1 | `hyper-h2` | 330011.22 | 76us | 135us |
| 1 | `hyper-h2-m1` | 138991.20 | 22us | 42us |
| 2 | `h1-serve` | 11227.18 | 350us | 426us |
| 2 | `node-h1` | 58006.66 | 43us | 241us |
| 2 | `h1-shared` | 87101.19 | 45us | 61us |
| 2 | `hyper-h1` | 157731.19 | 23us | 44us |
| 2 | `h1-dispatched-1` | 8100.48 | 481us | 590us |
| 2 | `h1-dispatched-n` | 6635.32 | 456us | 834us |
| 2 | `h1-dispatched-mailbox` | 6583.91 | 592us | 753us |
| 2 | `h2-serve` | 8188.27 | 3.59ms | 6.50ms |
| 2 | `h2-serve-m1` | 6618.13 | 575us | 1.04ms |
| 2 | `h2-serve-4` | 7115.04 | 3.87ms | 6.64ms |
| 2 | `h2-inline` | 9067.28 | 3.41ms | 4.40ms |
| 2 | `h2-inline-m1` | 8277.57 | 467us | 602us |
| 2 | `h2-inline-4` | 7215.12 | 3.15ms | 6.39ms |
| 2 | `h2-shared` | 9425.96 | 3.31ms | 3.92ms |
| 2 | `h2-shared-m1` | 7723.49 | 501us | 672us |
| 2 | `h2-shared-4` | 6287.52 | 4.35ms | 7.16ms |
| 2 | `node-h2` | 60706.50 | 397us | 1.68ms |
| 2 | `node-h2-m1` | 38793.82 | 67us | 310us |
| 2 | `hyper-h2` | 329077.27 | 76us | 141us |
| 2 | `hyper-h2-m1` | 129612.59 | 23us | 44us |
| 3 | `h1-serve` | 11216.65 | 349us | 419us |
| 3 | `node-h1` | 62561.78 | 38us | 200us |
| 3 | `h1-shared` | 81312.05 | 49us | 61us |
| 3 | `hyper-h1` | 152070.44 | 24us | 47us |
| 3 | `h1-dispatched-1` | 7377.78 | 554us | 623us |
| 3 | `h1-dispatched-n` | 6775.20 | 435us | 850us |
| 3 | `h1-dispatched-mailbox` | 6737.57 | 573us | 753us |
| 3 | `h2-serve` | 7658.72 | 3.93ms | 6.89ms |
| 3 | `h2-serve-m1` | 7240.56 | 533us | 979us |
| 3 | `h2-serve-4` | 8818.73 | 2.57ms | 5.45ms |
| 3 | `h2-inline` | 9262.87 | 3.38ms | 4.38ms |
| 3 | `h2-inline-m1` | 8402.75 | 467us | 599us |
| 3 | `h2-inline-4` | 7237.59 | 3.12ms | 6.02ms |
| 3 | `h2-shared` | 9006.42 | 3.56ms | 4.20ms |
| 3 | `h2-shared-m1` | 8184.45 | 476us | 642us |
| 3 | `h2-shared-4` | 7530.10 | 4.12ms | 5.15ms |
| 3 | `node-h2` | 69323.13 | 344us | 1.55ms |
| 3 | `node-h2-m1` | 45729.34 | 58us | 298us |
| 3 | `hyper-h2` | 338317.88 | 74us | 134us |
| 3 | `hyper-h2-m1` | 142257.63 | 21us | 40us |

On the product question recorded on issue #107 — whether a trivial h2 handler pays a mailbox hop —
the inline selection's row sits beside `h2-serve`'s on this machine. `h2-inline` runs `serveH2`
with `H2Options.dispatch := .inline`, where no per-stream mailbox channel is created, no per-stream
worker computation is spawned, and no `H2WorkItem` is offered; the connection's owner lane runs
the handler computation. `h2-serve` runs the same route with the default `.mailbox` dispatch,
offering each stream's `H2WorkItem` to a per-stream bounded mailbox received by a per-stream
worker. Handshake, pure-core feeding, event channel, blocking pool, and response framing are
shared; the dispatch selection is the difference. On this machine the inline selection is faster
than the per-stream mailbox in both the `-m 8` and matched `-m 1` pairs: at `-p h2c -m 8`,
`h2-inline` median 9262.87 req/s (9067.28–9281.89) against `h2-serve` median 7950.55 req/s
(7658.72–8188.27); at `-p h2c -m 1 -c 4`, `h2-inline-m1` median 8277.57 req/s (7844.72–8402.75)
against `h2-serve-m1` median 6809.37 req/s (6618.13–7240.56). The `h2-shared` mode drives
`serveH2Inline` (the shared-serve serving shape, fixed inline dispatch) and lands close to the
`h2-inline` selection at one carrier: `h2-shared` median 9132.14 req/s (9006.42–9425.96) and
`h2-shared-m1` median 7915.39 req/s (7723.49–8184.45); the four-carrier variants (`h2-inline-4`,
`h2-shared-4`) are slower than their one-carrier counterparts on this guest, while `h2-serve-4`
was the noisiest arm. The caller-owned `serveH2Shared` entry point is covered by
`H2CallerOwnedServeContract` but is not a separate arm in this serving matrix;
`bench-serving --mode h2-shared` drives `serveH2Inline`, and `h2-inline` drives `serveH2`'s
`.inline` dispatch.

An immediate repeat of the full serving matrix on the same reference instance reproduced every
arm's median within ±7% except `h2-serve-4` (-15.0%, the noisiest 4-carrier arm); `h1-shared`
moved +6.6%, `node-h1` +5.7%, `h2-inline` +1.6%, `h2-shared` -0.7%, `node-h2` +2.1%, and
`node-h2-m1` -0.5%.

### Superseded 16-arm serving matrix (2026-12-18T13:06:31Z)

Historical run at git head `87c1a32`, kept as recorded and superseded by the 20-arm run above.

Headline: median req/s across three rounds with min–max. All rows: `h2load -n 10000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Round 3 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 7767.55 (7758.93–7847.61) | 7767.55 | 7847.61 | 7758.93 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 48291.45 (43544.71–53231.41) | 43544.71 | 53231.41 | 48291.45 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 24120.56 (24017.16–24233.67) | 24120.56 | 24233.67 | 24017.16 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 141406.71 (135047.54–143465.85) | 135047.54 | 141406.71 | 143465.85 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 5415.68 (5288.16–5640.62) | 5415.68 | 5288.16 | 5640.62 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 4298.52 (3113.68–4302.80) | 4298.52 | 4302.80 | 3113.68 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 4591.00 (4405.86–4619.59) | 4619.59 | 4405.86 | 4591.00 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 6383.96 (6187.74–6410.50) | 6410.50 | 6187.74 | 6383.96 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 4952.59 (4929.23–5121.18) | 4952.59 | 5121.18 | 4929.23 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-serve-4` | 6320.27 (6268.10–6383.77) | 6268.10 | 6383.77 | 6320.27 | `serveH2` per-stream mailbox dispatch, 4 carriers (`bench-serving --mode h2-serve --workers 4`); `-p h2c -m 8` |
| `h2-inline` | 6878.76 (6834.16–7122.16) | 6878.76 | 6834.16 | 7122.16 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 6066.58 (6057.54–6108.47) | 6066.58 | 6108.47 | 6057.54 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `node-h2` | 55442.51 (53630.81–56048.16) | 53630.81 | 56048.16 | 55442.51 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 36656.35 (34102.34–36682.98) | 36656.35 | 34102.34 | 36682.98 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `hyper-h2` | 272360.82 (270182.64–282781.44) | 272360.82 | 282781.44 | 270182.64 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 114854.08 (114822.43–120864.91) | 114854.08 | 114822.43 | 120864.91 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` (4 outstanding) |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 7767.55 | 513us | 575us |
| 1 | `node-h1` | 43544.71 | 58us | 256us |
| 1 | `h1-shared` | 24120.56 | 165us | 182us |
| 1 | `hyper-h1` | 135047.54 | 28us | 47us |
| 1 | `h1-dispatched-1` | 5415.68 | 732us | 831us |
| 1 | `h1-dispatched-n` | 4298.52 | 686us | 1.22ms |
| 1 | `h1-dispatched-mailbox` | 4619.59 | 870us | 973us |
| 1 | `h2-serve` | 6410.50 | 4.58ms | 7.81ms |
| 1 | `h2-serve-m1` | 4952.59 | 790us | 1.38ms |
| 1 | `h2-serve-4` | 6268.10 | 3.64ms | 7.43ms |
| 1 | `h2-inline` | 6878.76 | 4.65ms | 5.11ms |
| 1 | `h2-inline-m1` | 6066.58 | 651us | 815us |
| 1 | `node-h2` | 53630.81 | 450us | 2.02ms |
| 1 | `node-h2-m1` | 36656.35 | 67us | 411us |
| 1 | `hyper-h2` | 272360.82 | 92us | 161us |
| 1 | `hyper-h2-m1` | 114854.08 | 24us | 48us |
| 2 | `h1-serve` | 7847.61 | 508us | 559us |
| 2 | `node-h1` | 53231.41 | 43us | 222us |
| 2 | `h1-shared` | 24233.67 | 164us | 182us |
| 2 | `hyper-h1` | 141406.71 | 26us | 47us |
| 2 | `h1-dispatched-1` | 5288.16 | 760us | 814us |
| 2 | `h1-dispatched-n` | 4302.80 | 680us | 1.21ms |
| 2 | `h1-dispatched-mailbox` | 4405.86 | 901us | 1.03ms |
| 2 | `h2-serve` | 6187.74 | 4.77ms | 8.07ms |
| 2 | `h2-serve-m1` | 5121.18 | 763us | 1.24ms |
| 2 | `h2-serve-4` | 6383.77 | 3.59ms | 7.40ms |
| 2 | `h2-inline` | 6834.16 | 4.67ms | 5.11ms |
| 2 | `h2-inline-m1` | 6108.47 | 644us | 842us |
| 2 | `node-h2` | 56048.16 | 431us | 2.08ms |
| 2 | `node-h2-m1` | 34102.34 | 79us | 398us |
| 2 | `hyper-h2` | 282781.44 | 88us | 163us |
| 2 | `hyper-h2-m1` | 114822.43 | 25us | 47us |
| 3 | `h1-serve` | 7758.93 | 515us | 561us |
| 3 | `node-h1` | 48291.45 | 56us | 241us |
| 3 | `h1-shared` | 24017.16 | 166us | 182us |
| 3 | `hyper-h1` | 143465.85 | 26us | 45us |
| 3 | `h1-dispatched-1` | 5640.62 | 702us | 826us |
| 3 | `h1-dispatched-n` | 3113.68 | 1.19ms | 1.62ms |
| 3 | `h1-dispatched-mailbox` | 4591.00 | 867us | 981us |
| 3 | `h2-serve` | 6383.96 | 4.62ms | 7.82ms |
| 3 | `h2-serve-m1` | 4929.23 | 796us | 1.25ms |
| 3 | `h2-serve-4` | 6320.27 | 3.62ms | 7.40ms |
| 3 | `h2-inline` | 7122.16 | 4.46ms | 4.93ms |
| 3 | `h2-inline-m1` | 6057.54 | 652us | 833us |
| 3 | `node-h2` | 55442.51 | 431us | 2.02ms |
| 3 | `node-h2-m1` | 36682.98 | 62us | 424us |
| 3 | `hyper-h2` | 270182.64 | 93us | 165us |
| 3 | `hyper-h2-m1` | 120864.91 | 23us | 45us |

On the product question recorded on issue #107 — whether a trivial h2 handler pays a mailbox hop —
the inline selection's row sits beside `h2-serve`'s on this machine. `h2-inline` runs
`serveH2` with `H2Options.dispatch := .inline`, where no per-stream mailbox channel is created,
no per-stream worker computation is spawned, and no `H2WorkItem` is offered; the connection's owner
lane runs the handler computation. `h2-serve` runs the same route with the default `.mailbox`
dispatch, offering each stream's `H2WorkItem` to a per-stream bounded mailbox received by a
per-stream worker. Handshake, pure-core feeding, event channel, blocking pool, and response framing
are shared; the dispatch selection is the difference. On this machine the inline selection is
faster than the per-stream mailbox in both the `-m 8` and matched `-m 1` pairs: at `-p h2c -m 8`,
`h2-inline` median 6878.76 req/s (6834.16–7122.16) against `h2-serve` median 6383.96 req/s
(6187.74–6410.50); at `-p h2c -m 1 -c 4`, `h2-inline-m1` median 6066.58 req/s (6057.54–6108.47)
against `h2-serve-m1` median 4952.59 req/s (4929.23–5121.18).

An immediate repeat of the full serving matrix on the same reference instance reproduced every
arm's median within ±3% except `h1-dispatched-n` (the noisiest arm in both runs) and `node-h1`
(+7.4%), with `h1-serve`, `h1-shared`, `h2-serve`, `h2-serve-4` and `h2-inline` within ±2%.

### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer.

| Row | Median streams/s (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `baseline` | 4837.765 (4796.50–4879.03) | 4879.03 | 4796.50 | No saturator on the loop owner |
| `worker0-contention` | 364.6 (363.84–365.36) | 365.36 | 363.84 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| `baseline` | 1 | 4879.03 | 797.411us | 1.135ms |
| `baseline` | 2 | 4796.50 | 803.343us | 1.158ms |
| `worker0-contention` | 1 | 365.36 | 10.932ms | 11.582ms |
| `worker0-contention` | 2 | 363.84 | 11.024ms | 12.298ms |

The contention arm measures what occupying the loop owner's lane costs under disclosed CPU work: the
saturator's slices run the repository's own request-head parse (`Http.H1.parseRequestHead`,
calibrated at 24 iterations per ~100 us slice) as a stand-in for application CPU work — a
client-side dispatcher has no literal HTTP handler, and a server-side handler's cost under real
load is what the serving matrix measures. With the loop owner occupied by those slices, throughput
falls from the baseline median 4837.765 streams/s to 364.6 streams/s, per-stream p50 latency
moves from 797.411–803.343us to 10.932–11.024ms, and p99 moves to 11.582–12.298ms.

### Pure-core microbenchmarks

Native executables, 10000 calls per timed pass, two separately timed passes per arm (A B A B for
two-arm executables; the single arm twice for one-arm executables), input selected by iteration
index, every timed call sanity-checked and checksummed.

| Row | Arm | Median ns/op (min–max) | Pass 1 | Pass 2 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `bench-h1-head-parse` | `parseRequestHead` | 8944 (8939–8949) | 8939 | 8949 | `Http.H1.parseRequestHead` over one of four fixed in-memory GET request heads (4 headers), default `Http.Wire.Limits`; one parse per op |
| `bench-h2-frame-decode` | `decodeHeader` | 128 (127–129) | 127 | 129 | `Http.H2.Codec.decodeHeader` over four fixed frame headers in a rotation selected by the iteration index; one op covers four header decodes |
| `bench-h2-frame-decode` | `decode` | 596 (595–597) | 595 | 597 | `Http.H2.Codec.decode` over the same four fixed frames (SETTINGS, HEADERS, DATA, WINDOW_UPDATE) in a rotated order; one op covers four frame decodes |
| `bench-hpack-encode` | `encodeHeaderList` | 2838 (2813–2863) | 2813 | 2863 | `Http.H2.Codec.Hpack.encodeHeaderList` over one of four fixed 7-field header lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-encode` | `encodeHeadersDynamic` | 2833.5 (2830–2837) | 2830 | 2837 | `Http.H2.Codec.Hpack.encodeHeadersDynamic` over the same four 7-field lists with a fresh empty dynamic table per call; one header list per op |
| `bench-hpack-decode` | `decodeHeaders` | 2720.5 (2715–2726) | 2715 | 2726 | `Http.H2.Codec.Hpack.decodeHeaders` over one of four fixed pre-encoded 7-field blocks with a fresh default dynamic table per call and `maxHeaderListSize` 65536; one block per op |

### HTTP/2 serving-cost decomposition

Recorded by the `bench-h2-decomp` instrument run of `2026-12-18T13:07:47Z` at git head
`87c1a32` on the leased reference instance (spot `c4-highcpu-8`, 8 vCPU, 16 GB, `europe-west9-a`,
`Linux 6.18.64`, x86_64, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`) with Lean `4.35.0`
(commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), against a `bench-serving --mode h2-serve` peer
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
| `frame-decode` | 221 (217–225) | 225 | 217 | `Http.H2.Codec.decodeHeader` plus `Http.H2.Codec.decode` over the fixed request HEADERS frame (END_STREAM and END_HEADERS), rotated across stream identifiers 1, 3, 5, 7; the handshake SETTINGS frame is decoded once outside the timed op — the mirror of the route's `parseOneFrame` |
| `hpack-decode` | 3077 (3059–3095) | 3095 | 3059 | `Http.H2.Server.decodeRequestHead` over the fixed request header block with one connection-wide dynamic table held across the pass; the block is encoded `withoutIndexing`, so the held table stays at its steady-state empty contents — the mirror of the route's connection-wide table |
| `stream-state-offer` | 3932 (3888–3976) | 3976 | 3888 | `Http.H2.Server.step` over the request HEADERS event from the post-handshake state, plus `LeanIn.Task.Sync.Channel.new` at the route's per-stream mailbox capacity (8) and a `trySend`-only offer of a work-item-shaped message — the mirror of `openStreamIO`; the handshake SETTINGS is stepped once outside the timed op |
| `drain-await-handler` | 887.5 (865–910) | 865 | 910 | one `Channel.recv` of the offered item, the trivial handler call returning the prebuilt fixed response, the drain-after-work `recv` returning closed for a bodyless request, and a per-stream outcome cell resolve/await shaped like the route's publish handling |
| `response-encode` | 1583 (1540–1626) | 1626 | 1540 | `Http.H2.Server.encodeResponseHead` for the fixed response head plus `Http.H2.Codec.encode` of the response HEADERS frame and the one END_STREAM DATA frame, rotated across stream identifiers 1, 3, 5, 7 |
| `socket-write` | 24513 (24413–24613) | 24413 | 24613 | the response-side core work through `Http.H2.Server.step` over the response events (`responseHead`, `responseChunk` carrying the 200-byte body, `bodyConsumed` of 0 octets), producing the HEADERS and END_STREAM DATA write actions, plus a real loopback TCP write of the encoded response frame bytes to a draining peer opened once per pass (LeanIn listener plus outbound connect inside the executable; the pass validates total drained octets equal the encoded response octets). For the bodyless payload the shipped route emits no `WINDOW_UPDATE`: the credit-return path runs through the `bodyConsumed` bookkeeping and produces no frame |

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
| 1 | 359.560us | 9,787 | 24,413 | 349,773 | 325,360 |
| 2 | 389.873us | 9,614 | 24,613 | 380,259 | 355,646 |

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

### WebSocket rows

Recorded by the two `bench-websocket` runs of `2026-12-18T13:07:55Z` (sequential arms) and
`2026-12-18T13:08:16Z` (concurrent arms) at git head `87c1a32` on the same reference instance
(kernel `Linux 6.18.64`, x86_64, guest `nproc` 7, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), against a
`bench-serving --mode ws-serve` peer and the `ws-ceiling-peer` raw TCP octet echo peer on
loopback, with the same construction as the workstation WebSocket sections (three rounds, 500
messages per round, 100 fresh upgrade connections, 20 discard warmup echoes, no CPU pinning; the
concurrent arms run `--connections 4 --in-flight 4 --workers 4` with 2000 messages per round
across the four connections). Headline: median across three rounds with min–max; rounds are shown
raw in the recorded logs and never averaged. These figures are recorded documentation facts and
are never asserted in contracts.

Upgrade latency (connect to validated handshake):

| Arm | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- |
| `upgrade-pinned` | 395.871us (382.173us–400.069us) | 459.934us (445.885us–524.693us) |
| `upgrade-ordinary` | 379.810us (369.738us–384.995us) | 473.905us (427.077us–496.486us) |

Echo message arms, socket view arms and ceiling control arms (msgs/s):

| Size | `pinned` msgs/s (min–max) | `ordinary` msgs/s (min–max) | `socket` msgs/s (min–max) | `ceiling` msgs/s (min–max) |
| --- | --- | --- | --- | --- |
| 16 | 13281.57 (13251.94–13831.05) | 13750.56 (13372.50–13800.38) | 12879.77 (12444.24–12988.86) | 16185.76 (16029.07–16444.20) |
| 64 | 13359.42 (13302.88–13568.24) | 13324.09 (13186.26–13383.95) | 12668.19 (12663.97–12796.88) | 16655.28 (15834.64–16742.07) |
| 256 | 12680.46 (12494.56–12855.26) | 12839.89 (12289.63–12847.79) | 12336.75 (12171.78–12588.35) | 15781.09 (15195.06–15914.55) |
| 512 | 12202.68 (12024.22–12319.13) | 12296.32 (11992.89–12691.79) | 11870.42 (11641.24–12140.11) | 15135.60 (14665.98–15741.65) |
| 65536 | 1085.96 (1073.26–1095.32) | 1074.18 (1072.35–1093.41) | 1076.91 (1072.11–1084.12) | 1859.39 (1831.23–1900.80) |

Concurrent multi-connection arms (`connections=4`, `in_flight=4`, 2000 messages per round):

| Size | `concurrent-pinned` msgs/s (min–max) | `concurrent-ordinary` msgs/s (min–max) |
| --- | --- | --- |
| 16 | 17945.72 (17914.93–22503.28) | 18776.54 (13035.25–18920.16) |
| 64 | 18014.13 (17130.06–19480.02) | 18527.09 (18085.39–18934.19) |
| 256 | 19299.74 (16534.59–19876.13) | 16640.70 (15211.66–16955.07) |
| 512 | 18008.59 (16946.87–18178.67) | 17909.64 (17732.18–18583.97) |
| 65536 | 2281.66 (2270.83–2293.00) | 2300.98 (2282.56–2317.88) |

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
| 2 | 266.669us | 5,949 | 23,019 | 260,720 | 237,795 |

The remainder is the unattributed share: the client stack's own cost, the kernel loopback round
trip, executor scheduling, the event-channel crossings, the blocking-pool dispatch, GC pauses,
and everything else the in-memory mirror does not model.

**Allocations:** not exposed: the Lean toolchain exposes no per-op allocation counter; no proxy
is claimed.

### Seam-migration row-set (W2)

This row-set re-measures the seam-affected arms at git head `a83d079` on the `v0.20.0` LeanIn pin
`b9ec88b` (`Linux 6.18.67`, x86_64, Lean `4.35.0` commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, AMD Ryzen 9 7950X3D 16-core processor, 32 threads,
governor `performance`). Every run was on the workstation development-loop machine, not the leased
reference gcloud instance; the load average recorded beside the stage, socket-write, dispatcher,
CPU-split, and metered runs was 2.9–4.6 (the machine was not quiet; the serving-matrix driver
records no load-average field); pinning is stated per driver and the caveat line is printed
unconditionally by every driver: these are workstation development-loop baselines and canonical
figures come from the leased reference instance. Arms inside each invocation are interleaved as
stated; passes are shown raw and never averaged, and each headline is the median with min–max. The
serving-matrix run of `2026-12-17T12:48:30Z` ran the fifteen arms below in two interleaved rounds
of 4000 requests; the
`h2-serve-4` arm was blocked at that head by an observed multi-carrier defect and is recorded as
a measured row on the retained bytes below.

#### Serving routes

Headline: median req/s across the two rounds with min–max. All rows: `h2load -n 4000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`; arms run
in the declared matrix order in each round, with `h2-serve-4` skipped at that blocked head and
recorded separately on the retained bytes below.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `h1-serve` | 10787.72 (9845.40–11730.03) | 9845.40 | 11730.03 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 46527.44 (45572.62–47482.25) | 45572.62 | 47482.25 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 24831.27 (24403.79–25258.74) | 25258.74 | 24403.79 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 134065.25 (133186.83–134943.66) | 133186.83 | 134943.66 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 9377.26 (8888.57–9865.95) | 8888.57 | 9865.95 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 11778.67 (8618.09–14939.25) | 8618.09 | 14939.25 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 8686.57 (8382.60–8990.54) | 8382.60 | 8990.54 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 6026.28 (5948.08–6104.48) | 6104.48 | 5948.08 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 5791.17 (5584.01–5998.32) | 5584.01 | 5998.32 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` |
| `h2-inline` | 8415.00 (8403.91–8426.09) | 8403.91 | 8426.09 | `serveH2` inline selection, 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 7171.48 (6968.24–7374.71) | 7374.71 | 6968.24 | `serveH2` inline selection, 1 carrier; matched `-p h2c -m 1 -c 4` |
| `node-h2` | 52459.91 (50747.90–54171.91) | 54171.91 | 50747.90 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 34093.64 (33992.22–34195.05) | 33992.22 | 34195.05 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` |
| `hyper-h2` | 380412.77 (340657.47–420168.07) | 340657.47 | 420168.07 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 128730.81 (126008.06–131453.55) | 131453.55 | 126008.06 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` |

Per-round raw h2load figures bound to the same runs (the Lean serving arms):

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 9845.40 | 402us | 507us |
| 1 | `h1-shared` | 25258.74 | 155us | 209us |
| 1 | `h1-dispatched-1` | 8888.57 | 439us | 674us |
| 1 | `h1-dispatched-n` | 8618.09 | 382us | 861us |
| 1 | `h1-dispatched-mailbox` | 8382.60 | 482us | 576us |
| 1 | `h2-serve` | 6104.48 | 5.17ms | 6.70ms |
| 1 | `h2-serve-m1` | 5584.01 | 721us | 917us |
| 1 | `h2-inline` | 8403.91 | 3.76ms | 4.21ms |
| 1 | `h2-inline-m1` | 7374.71 | 532us | 842us |
| 2 | `h1-serve` | 11730.03 | 340us | 401us |
| 2 | `h1-shared` | 24403.79 | 156us | 270us |
| 2 | `h1-dispatched-1` | 9865.95 | 411us | 543us |
| 2 | `h1-dispatched-n` | 14939.25 | 255us | 367us |
| 2 | `h1-dispatched-mailbox` | 8990.54 | 448us | 516us |
| 2 | `h2-serve` | 5948.08 | 5.33ms | 6.61ms |
| 2 | `h2-serve-m1` | 5998.32 | 666us | 853us |
| 2 | `h2-inline` | 8426.09 | 3.50ms | 4.75ms |
| 2 | `h2-inline-m1` | 6968.24 | 579us | 769us |

#### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer on CPU 2 with the
dispatcher on CPUs 4–7. Two independent invocations ran at `12:53:29Z` and `12:53:29Z`, load
average 2.94.

| Row | Median streams/s (min–max) | Raw passes (4) | Construction delta |
| --- | --- | --- | --- |
| `baseline` | 4817.19 (4714.86–4890.39) | 4714.86, 4757.05, 4890.39, 4877.33 | No saturator on the loop owner |
| `worker0-contention` | 944.13 (839.08–957.15) | 932.23, 957.15, 839.08, 956.03 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Run | Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- | --- |
| 1 | `baseline` | 1 | 4714.86 | 841.614us | 1.050ms |
| 1 | `baseline` | 2 | 4757.05 | 839.020us | 1.101ms |
| 1 | `worker0-contention` | 1 | 932.23 | 4.261ms | 5.293ms |
| 1 | `worker0-contention` | 2 | 957.15 | 4.139ms | 5.007ms |
| 2 | `baseline` | 1 | 4890.39 | 810.445us | 1.072ms |
| 2 | `baseline` | 2 | 4877.33 | 808.782us | 1.071ms |
| 2 | `worker0-contention` | 1 | 839.08 | 4.373ms | 5.998ms |
| 2 | `worker0-contention` | 2 | 956.03 | 4.139ms | 5.453ms |

#### HTTP/2 stage decomposition-v2

The route's stage instrument is dormant unless `H2_STAGE_INSTRUMENT` is set; an empty value uses
`/tmp/h2-stage-instrument.dump`, and a value is the dump path optionally followed by `|N` to sample
one request in `N` (default 64; the first request of each cycle is sampled). When enabled it keeps
a bounded ring of 1024 request records (oldest overwritten) and writes one single-line record per
sampled request at route end; it is a diagnostic, never headline throughput. This measurement ran
with `H2_STAGE_INSTRUMENT=<dump>|1`, sampling every request, on the
`bench-serving --mode h2-serve` arm (1 carrier, fixed 200-byte body, no CPU pinning) at
`2026-12-17T12:35:28Z`, load average 4.61, with `h2load -n 800 -p h2c -m 1 -c 1`
(idle-connection single-request construction) in two passes; each pass wrote an 800-record dump and
a raw `h2load` file. `bench-h2-stage` parsed the records and reported per-stage
nearest-rank p50/p99 with min–max, per-request crossing counts, and the decomposition-v2 rows. The
connection `accept` timestamp is taken once per connection, so per-request stages measure from
`read` onward; the accept-to-first-read interval is reported separately as `connection-setup`
(115.049us in pass 1, 124.207us in pass 2). The route's own stage timestamps and crossing counters
carry provenance `route-counter`; the client-observed loopback/client share is a separate
`bench-side` row (the `h2load` request median minus the route span; client request p50/p99 was
201us/273us in pass 1 and 208us/271us in pass 2); the remainder is labelled `not-instrumented` and
is the route span minus the sum of the per-stage medians, which isolates the non-additivity of
per-stage medians (its negative p99 is that arithmetic effect, not negative time). No mirror
component is subtracted: only the actually-instrumented route stages enter the subtraction.

| Row | Provenance | p50 ns median (min–max) | Pass 1 p50/p99 ns | Pass 2 p50/p99 ns | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `read-decode` | `route-counter` | 15489.5 (15419–15560) | 15419/22292 | 15560/21842 | route timestamps `read`→`decode` |
| `decode-stream-open` | `route-counter` | 2795.5 (2795–2796) | 2796/4098 | 2795/4559 | `decode`→`stream-open` |
| `stream-open-handler-start` | `route-counter` | 12759.0 (12694–12824) | 12694/18826 | 12824/19778 | `stream-open`→`handler-start` |
| `handler-start-handler-done` | `route-counter` | 450.0 (450–450) | 450/822 | 450/731 | `handler-start`→`handler-done` |
| `handler-done-response-encode` | `route-counter` | 806.5 (801–812) | 801/1513 | 812/1914 | `handler-done`→`response-encode` |
| `response-encode-write-complete` | `route-counter` | 79431.5 (76706–82157) | 76706/113156 | 82157/115229 | `response-encode`→`write-complete` |
| `route-span` | `route-counter` | 111772.5 (108997–114548) | 108997/155156 | 114548/153142 | `write-complete`−`read` |
| `client-loopback` | `bench-side` | 92727.5 (92003–93452) | 92003/117844 | 93452/117858 | `h2load` request median − route span p50; p99 row is `h2load` p99 − route-span p99 |
| `remainder` | `not-instrumented` | 40.5 (−50–131) | 131/−5551 | −50/−10911 | route-span p50 − sum of per-stage p50 values (median non-additivity) |

Per-request crossing counts are constant in both passes over 800 sampled records each: `spawns`
mean 5.00 (min 5, max 5), `channel` mean 6.00 (min 6, max 6), `outcome-awaits` mean 1.00 (min 1,
max 1). The legacy mirror decomposition ran once at the same head (`bench-h2-decomp` of
`2026-12-17T12:55:02Z`, raw saved with the run): its `socket-write` row was 22980/23100 ns and its
cycle p50 was 304.731us/309.129us across its two passes; that row is kept out of the v2 subtraction
below and superseded by the measured route stages and the socket-write resolution.

#### Socket-write resolution

The `bench-socket-write` micro-driver timed the same encoded fixed-response frame payload (225
octets) written through `Conn.send` to a real draining peer: a loopback peer on `127.0.0.1` and a
peer bound to the host's non-loopback interface address `10.64.10.10` (same host, different path;
no second host was available), unpinned, at 2000 iterations per run, two runs at 12:35:46Z and
12:36:00Z, load average 4.33 and 4.04. Each write's own `Conn.send` duration was recorded, together
with the connection setup (`Io.connect` completion), the first write, and the elapsed time from the
first write until the peer read every octet and returned its one-octet completion ack.

| Peer | Run | Setup ns | First write ns | Write p50 / p99 | Write total ns | Drain total ns | Write share |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `loopback` (`127.0.0.1`) | 1 | 139596 | 52440 | 13.946us / 23.455us | 30229410 | 31490245 | 95.99% |
| `loopback` (`127.0.0.1`) | 2 | 160807 | 44575 | 13.646us / 17.944us | 27346887 | 28490251 | 95.98% |
| `nonloopback` (`10.64.10.10`) | 1 | 96524 | 30779 | 13.716us / 22.052us | 27732947 | 28712484 | 96.58% |
| `nonloopback` (`10.64.10.10`) | 2 | 94911 | 32573 | 13.626us / 22.753us | 27769757 | 29026823 | 95.66% |

The resolution: the write path itself costs ~13.6–13.9 us per 225-octet write on both paths
(median p50 13.796 us loopback, 13.671 us same-host non-loopback), so the legacy ~23 us
`socket-write` row is response-side core work plus this ~13.7 us write, not a loopback-versus-remote
line charge; connection setup is 95–161 us per connection (paid once per connection, not per
request), and the write share of the drain window is ~96% because each `Conn.send` completion waits
for the peer to drain once the socket buffer is full — the server's timed write path completes per
write and the peer drains concurrently. Neither the legacy 23.2 us row nor a separate ~8.2 us
summary is used as a denominator.

#### CPU-burn versus waiting split

`perf stat -p <server-pid> -e task-clock,cycles,instructions,cache-misses,context-switches, cpu-migrations,page-faults` (perf 7.3.9, source `perf` on every run; the `/proc/<pid>/stat`
user+sys reading corroborated it) ran while `h2load -n 12000 -p h2c -m 8 -c 4` drove
`bench-serving --mode h2-serve --workers 1`, with `taskset -c 2` for the server and `taskset -c 4-7`
for `h2load` (disjoint), governor `performance`. Two sequences are recorded: two standalone tip
runs at `12:36:19Z` (load 3.54) and an interleaved tip/base pair at `12:53:47Z`–`12:54:44Z` (load
3.80–4.29), where the base revision is `b6a84f6a4a6e32c28b96f211af7488f9d7244019` built in a
disposable checkout outside the repository.

| Revision | Sequence | Run | req/s | task-clock s | CPU ns/request | cycles | instructions | cache-misses | page-faults |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `a83d079` | standalone | 1 | 4394.43 | 2.545390 | 212115 | 8117401655 | 13654236854 | 72698612 | 709 |
| `a83d079` | standalone | 2 | 4396.64 | 2.543820 | 211985 | 8105888874 | 13657180832 | 73859372 | 718 |
| `a83d079` | interleaved | tip1 | 4217.26 | 2.631030 | 219252 | 8473685636 | 13648958530 | 84916100 | 693 |
| `b6a84f6a` | interleaved | base1 | 5149.79 | 2.147970 | 178997 | 6406129799 | 10632023939 | 66273702 | 660 |
| `a83d079` | interleaved | tip2 | 4364.94 | 2.563640 | 213636 | 8112296223 | 13654860576 | 73686280 | 677 |
| `b6a84f6a` | interleaved | base2 | 5171.83 | 2.138840 | 178236 | 6408243265 | 10636479614 | 60978101 | 692 |

At the tip (four runs): CPU ns/request median 212875.5 (211985–219252), req/s median 4379.685
(4217.26–4396.64). On the interleaved pair: tip CPU ns/request 216444 (213636–219252) versus base
178616.5 (178236–178997), +21.2%; req/s tip 4291.10 (4217.26–4364.94) versus base 5160.81
(5149.79–5171.83). Task-clock divided by the h2load wall window is 92.4–93.3% for the tip pair
(92.2% for the base pair): the single carrier is predominantly CPU-burning in server work, with
waiting and idle time ~7–8% of the wall window. The `/proc` user+sys corroboration was 2.66–2.74 s
at the tip and 2.25–2.26 s at base for 12000 requests. `context-switches` and `cpu-migrations` read
0 under the user-only counter mode the workstation permits.

LeanIn counters corroborate the split and are diagnostic only: `Executor.newMetered` adds per-item
clock/lock work and is never headline throughput. The metered diagnostics run through
`bench/scripts/run-metered-diagnostics.sh`, with the server on CPU 2 and `h2load` or the dispatcher
on CPUs 4–7: `h2load -n 2000 -p h2c -m 8 -c 4` against
`bench-serving --mode h2-serve --workers 1 --metered`, then
`bench-dispatcher --streams 200 --metered` against a `bench-serving --mode h2-serve` peer. On the
dispatcher's worker0-contention arm the
metered per-carrier busy fraction (`Executor.metrics`, read after each pass before
`executor.stop`; component-wise reading, not an atomic snapshot) is 0.638–0.644 on the two
baseline passes and 0.992–0.993 on the two worker0-contention passes (`fired` 7533–7653 baseline,
4447–4471 contention; `ready=0 parked=0`), so the contended arm is nearly fully CPU-busy while the
baseline carrier is ~36% parked. `Carriers.metrics` plus `Carriers.loopObservations` on the metered
`bench-serving --mode h2-serve --metered` route read once after route return: `ready=0 parked=0`,
carrier 0 `tid=1229205 fired=67545 busy_nanos=319109821` over the 387.89 ms h2load window
(82.3% item-busy over that window; `poll_count=1012`, `signal_waiter=none`). The dispatcher run
under `perf stat` for both metered arms recorded 659.61 ms task-clock, 2688372595 cycles, and
8150263808 instructions.

#### Measured row: `h2-serve-4`

The `h2-serve-4` arm (`bench-serving --mode h2-serve --workers 4`, `h2load -p h2c -m 8 -c 4`)
was blocked at `a83d079` by an observed multi-carrier defect: `h2load -n 200 -p h2c -m 8 -c 4`
timed out at 10 s in 2 of 3 runs, the `-n 4000` matrix arm timed out at 120 s after `h2-serve` and
`h2-serve-m1` completed, the paired base control `b6a84f6a4a6e32c28b96f211af7488f9d7244019`
passed 3/3 at `--workers 2`, `4` and `8`, and the instrumented hang dump had one connection's
`read` timestamp fixed across its last four records while siblings progressed before its next
event receive/decode. The defect is the pre-existing leanin waiter-misdelivery exposed by the
migrated pinned route awaits: an awaited pinned recv/send waiter flushed from the owner worker's
LIFO slot to the shared inject fires on a sibling carrier, where `PinnedConnRoute.requireOwner`
refuses. The interim correction retains the two pinned-route awaits (`recvEvent`/`sendEventPinned`)
in CPS form over `Pinned.awaitShared` and leaves the rest of the route on the machine line; the
flip condition is leanin #217 routing pinned-connection awaited waiters through the connection's owner
push and this package's leanin pin moving to that release. The figure below is recorded on those
retained bytes.

A serving-matrix invocation of `2026-12-17T14:00:07Z` ran all sixteen arms in the declared order in
two interleaved rounds of 4000 requests on the retained bytes (git head `8474fef` plus the interim
seam retention as uncommitted working-tree bytes at recording time, committed as the following
commit; h2load nghttp2/1.70.0, Linux 6.18.67, same caveat line as above:
these are workstation development-loop baselines and canonical figures come from the leased
reference instance). The 10 s-bound repro matrix — `bench-serving --mode h2-serve --workers N`
under `h2load -n 200 -p h2c -m 8 -c 4` — passed 10/10 runs at each of `--workers` 1, 2, 4 and 8 on
the same bytes. Both `h2-serve-4` raw rounds completed 4000 of 4000 requests with
0 failed, 0 errored and 0 timeout.

| Row | Median req/s (min–max) | Round 1 | Round 2 | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` | 7450.125 (7128.55–7771.70) | 7128.55 | 7771.70 | `serveH2` per-stream mailbox dispatch, 4 carriers (`--workers 4`), interim scoped CPS retention at `recvEvent`/`sendEventPinned`; `-p h2c -m 8` |

Per-round raw h2load figures bound to the same run:

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h2-serve-4` | 7128.55 | 3.11ms | 9.61ms |
| 2 | `h2-serve-4` | 7771.70 | 3.02ms | 6.01ms |

## Recorded workstation development-loop run at LeanIn v0.21.0

This section records the `v0.21.0` pin (`65072940b3526cebdc3ae7163676362059f760ce`) at git head
`028bf27` on the machine-line bytes, with the pinned-route event awaits (`recvEvent`,
`sendEventPinned`) on the connection route's machine line, beside the recorded `v0.20.0`
seam-migration row-set above and its separately recorded `h2-serve-4` measured row. The two sides
are two recorded workstation row-sets from separate runs: the `v0.20.0` side is the fifteen-arm
seam-migration matrix at git head `a83d079` on `v0.20.0` (`b9ec88b`), and the `v0.21.0` side is
the sixteen-arm matrix below on the machine-line bytes. The earlier cross-run `h2-serve-4` pair
recorded from those separate runs is historical and is superseded by the same-session paired
result under **Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs v0.21.0)**; for the remaining
fifteen arms, no causal attribution beyond the recorded numbers is claimed across the pair.

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged.

The serving-matrix run of `2026-12-17T16:33:24Z` and the dispatcher run of
`2026-12-17T16:39:55Z`–`16:39:56Z` recorded `uname` `Linux 6.18.67` (x86_64), AMD Ryzen 9 7950X3D
16-core processor (32 threads, governor `performance`), Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), all at git head `028bf27` on the `v0.21.0` LeanIn pin
`65072940b3526cebdc3ae7163676362059f760ce`. The serving-matrix metadata recorded
`h2load nghttp2/1.70.0`, Node `v24.21.0`, `cargo 1.98.0`, `rustc 1.98.1`, and the hyper anchor
lockfile's `hyper 1.13.1` and `tokio 1.54.2`. The arm list is the driver's declared sixteen arms
in declared order in two interleaved rounds of 4000 requests, four clients, and one discard
1000-request warmup on `h1-serve`. The load average observed around the serving-matrix run was
`5.94` before and `5.86` after (the matrix driver records no load-average field); the dispatcher
run recorded load average `4.60–5.26` (`4.74` at each invocation).

### Serving routes

Headline: median req/s across the two rounds with min–max. All rows: `h2load -n 4000 -c 4`,
keep-alive, loopback, fixed 200-byte body, one discard 1000-request warmup on `h1-serve`; arms run
in the declared matrix order in each round. The `v0.20.0` column is the recorded seam-migration
row-set above (fifteen arms in two interleaved rounds of 4000 requests); the `v0.21.0` column and
its raw rounds are the sixteen-arm matrix on the machine-line bytes. The `h2-serve-4` row is
omitted from this cross-run table: its earlier cross-run pair is historical and is superseded by
the same-session paired result under **Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs
v0.21.0)**.

| Row | LeanIn v0.20.0 median req/s (min–max) | LeanIn v0.21.0 median req/s (min–max) | v0.21.0 Round 1 | v0.21.0 Round 2 | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `h1-serve` | 10787.72 (9845.40–11730.03) | 10520.89 (10253.89–10787.89) | 10787.89 | 10253.89 | `HttpServerLeanin.serve`, pinned group carriers, 1 carrier; `--h1` |
| `node-h1` | 46527.44 (45572.62–47482.25) | 35169.87 (34730.06–35609.68) | 34730.06 | 35609.68 | anchor: `node:http`, Node v24.21.0; `--h1` |
| `h1-shared` | 24831.27 (24403.79–25258.74) | 24881.57 (24016.81–25746.32) | 25746.32 | 24016.81 | `serveShared` on the caller-owned carrier loop with `ServerContext`, 1 carrier; `--h1` |
| `hyper-h1` | 134065.25 (133186.83–134943.66) | 130606.78 (127648.71–133564.85) | 127648.71 | 133564.85 | anchor: hyper 1.13.1 on Tokio 1.54.2; `--h1` |
| `h1-dispatched-1` | 9377.26 (8888.57–9865.95) | 11888.92 (11410.93–12366.90) | 12366.90 | 11410.93 | `serveDispatched` inline selection, 1 carrier; `--h1` |
| `h1-dispatched-n` | 11778.67 (8618.09–14939.25) | 9117.26 (8864.50–9370.03) | 9370.03 | 8864.50 | `serveDispatched` inline selection, 4 carriers (default N); `--h1` |
| `h1-dispatched-mailbox` | 8686.57 (8382.60–8990.54) | 8761.05 (8681.84–8840.25) | 8840.25 | 8681.84 | `serveDispatched` mailbox selection on 1 carrier and 1 mailbox (capacity 64); `--h1` |
| `h2-serve` | 6026.28 (5948.08–6104.48) | 6034.65 (5776.62–6292.69) | 5776.62 | 6292.69 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; `-p h2c -m 8` |
| `h2-serve-m1` | 5791.17 (5584.01–5998.32) | 5706.37 (5659.31–5753.43) | 5659.31 | 5753.43 | `serveH2` h2c route, per-stream mailbox dispatch, 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `h2-inline` | 8415.00 (8403.91–8426.09) | 8609.10 (8389.82–8828.39) | 8828.39 | 8389.82 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; `-p h2c -m 8` |
| `h2-inline-m1` | 7171.48 (6968.24–7374.71) | 7331.43 (6737.09–7925.77) | 7925.77 | 6737.09 | `serveH2` inline selection (no per-stream mailbox), 1 carrier; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `node-h2` | 52459.91 (50747.90–54171.91) | 53915.85 (53528.89–54302.82) | 53528.89 | 54302.82 | anchor: `node:http2`, Node v24.21.0; `-p h2c -m 8` |
| `node-h2-m1` | 34093.64 (33992.22–34195.05) | 34453.29 (33776.94–35129.63) | 35129.63 | 33776.94 | anchor: `node:http2`, Node v24.21.0; matched `-p h2c -m 1 -c 4` (4 outstanding) |
| `hyper-h2` | 380412.77 (340657.47–420168.07) | 380916.94 (355618.78–406215.09) | 355618.78 | 406215.09 | anchor: hyper 1.13.1 on Tokio 1.54.2; `-p h2c -m 8` |
| `hyper-h2-m1` | 128730.81 (126008.06–131453.55) | 129381.26 (127040.59–131721.93) | 131721.93 | 127040.59 | anchor: hyper 1.13.1 on Tokio 1.54.2; matched `-p h2c -m 1 -c 4` (4 outstanding) |

Historical note: the earlier cross-run `h2-serve-4` pair — 7450.125 req/s (7128.55–7771.70) on
`v0.20.0` at `397cca4` (interim scoped CPS retention at `recvEvent`/`sendEventPinned`, LeanIn
`b9ec88b8493b9e88fd1b176dc33f65e44a869aac`) and 4183.57 req/s (3631.57–4735.56) on `v0.21.0` at
`028bf27` (pinned-route event awaits on the connection route machine line, LeanIn
`65072940b3526cebdc3ae7163676362059f760ce`) — comes from two separate runs and is superseded by
the same-session paired result in **Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs
v0.21.0)**.

The historical `h2-serve-4` row on the `v0.21.0` side runs on the flipped machine-line bytes: the
pinned-route event awaits (`recvEvent`, `sendEventPinned`) compose on the connection route's
machine line instead of the interim CPS retention recorded with the `v0.20.0` measured row. The
10 s-bound repro matrix — `bench-serving --mode h2-serve --workers N` under
`h2load -n 200 -p h2c -m 8 -c 4` — passed 10/10 runs at each of `--workers` 1, 2, 4 and 8 on the
same bytes (40/40 clean; every run completed 200 of 200 requests with 0 failed, 0 errored and
0 timeout; load average 5.74–6.65 during the repro runs). Both raw rounds of the `v0.21.0`
matrix `h2-serve-4` arm completed 4000 of 4000 requests with 0 failed, 0 errored and 0 timeout.

Per-round raw h2load figures bound to the same `v0.21.0` runs (the Lean serving arms):

| Round | Arm | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | `h1-serve` | 10787.89 | 371us | 506us |
| 1 | `h1-shared` | 25746.32 | 151us | 207us |
| 1 | `h1-dispatched-1` | 12366.90 | 322us | 387us |
| 1 | `h1-dispatched-n` | 9370.03 | 360us | 609us |
| 1 | `h1-dispatched-mailbox` | 8840.25 | 450us | 568us |
| 1 | `h2-serve` | 5776.62 | 5.40ms | 6.88ms |
| 1 | `h2-serve-m1` | 5659.31 | 707us | 913us |
| 1 | `h2-serve-4` | 4735.56 | 5.92ms | 9.47ms |
| 1 | `h2-inline` | 8828.39 | 3.58ms | 4.02ms |
| 1 | `h2-inline-m1` | 7925.77 | 493us | 741us |
| 2 | `h1-serve` | 10253.89 | 372us | 672us |
| 2 | `h1-shared` | 24016.81 | 158us | 283us |
| 2 | `h1-dispatched-1` | 11410.93 | 344us | 482us |
| 2 | `h1-dispatched-n` | 8864.50 | 393us | 693us |
| 2 | `h1-dispatched-mailbox` | 8681.84 | 450us | 757us |
| 2 | `h2-serve` | 6292.69 | 5.01ms | 6.05ms |
| 2 | `h2-serve-m1` | 5753.43 | 701us | 880us |
| 2 | `h2-serve-4` | 3631.57 | 6.82ms | 16.41ms |
| 2 | `h2-inline` | 8389.82 | 3.65ms | 6.17ms |
| 2 | `h2-inline-m1` | 6737.09 | 589us | 867us |

### Outbound dispatcher

200 streams per pass, four dedicated non-owner submitting threads, one freshly connected pinned
session per pass, one discard baseline warmup pass, baseline and worker0-contention alternating
twice per run, fixed 200-byte body from a `bench-serving --mode h2-serve` peer on CPU 2 with the
dispatcher on CPUs 4–7. Two independent invocations ran at `16:39:55Z` and `16:39:56Z`, load
average 4.60–5.26 (4.74 at each invocation).

| Row | Median streams/s (min–max) | Raw passes (4) | Construction delta |
| --- | --- | --- | --- |
| `baseline` | 5019.80 (4959.28–5044.08) | 5044.08, 5035.04, 4959.28, 5004.56 | No saturator on the loop owner |
| `worker0-contention` | 559.75 (553.56–577.10) | 554.86, 564.64, 553.56, 577.10 | Calibrated worker-0 pinned-lane saturator: 24 `parseRequestHead` iterations per ~100 us slice (~97 us measured per slice), re-submitted via `Executor.pushPinnedRaw` during the pass |

Per-pass raw dispatcher figures:

| Run | Arm | Pass | streams/s | p50 | p99 |
| --- | --- | --- | --- | --- | --- |
| 1 | `baseline` | 1 | 5044.08 | 778.082us | 1.086ms |
| 1 | `baseline` | 2 | 5035.04 | 776.669us | 1.066ms |
| 1 | `worker0-contention` | 1 | 554.86 | 7.080ms | 8.970ms |
| 1 | `worker0-contention` | 2 | 564.64 | 6.935ms | 8.754ms |
| 2 | `baseline` | 1 | 4959.28 | 789.594us | 1.109ms |
| 2 | `baseline` | 2 | 5004.56 | 787.209us | 1.050ms |
| 2 | `worker0-contention` | 1 | 553.56 | 6.979ms | 8.288ms |
| 2 | `worker0-contention` | 2 | 577.10 | 6.933ms | 7.313ms |

## Recorded workstation development-loop HTTP/1.1 serving-cost decomposition

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution is claimed.

Construction: recorded by `bench-h1-decomp` run `2026-12-17T21:29:22Z` at git head `7d21fb4`
against a `bench-serving --mode h1-shared` peer (1 carrier, fixed 200-byte body) on loopback
with FIFO-held stdin; the instrument exited 0 and the peer exited 0 after stdin EOF. Host
facts: `uname` `Linux 6.18.67 #1-NixOS SMP PREEMPT_DYNAMIC @1796515771 x86_64 GNU/Linux`, CPU
AMD Ryzen 9 7950X3D 16-Core Processor, `nproc=32`, governor `performance`, Lean `4.35.0`
(commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), load average (`/proc/loadavg`, first
field) before 2.54 and after 2.73.

The four component rows are in-memory mirrors over public surfaces over the fixed workload: a
bodyless `GET /` with the four fixed request headers (`Host`, `User-Agent`, `Accept`,
`Connection`) and the fixed 200-byte `bench-serving` response. Each component row times 10000
calls per pass in two separately timed passes, with the iteration index selecting the input
where an input varies, every timed call checked and folded into a checksum that must equal
10000, and a precondition validating each row's output against the fixed workload before each
timed pass. Each row also reports `small-allocs/op` from `IO.getNumHeartbeats` reads taken
outside the timed intervals. Passes are shown raw and never averaged; the headline is the
median across the two passes (the midpoint of the two values) with min–max.

| Row | Median ns/op (min–max) | Pass 1 | Pass 2 | Small-allocs/op (Pass 1 / Pass 2) | Construction delta |
| --- | --- | --- | --- | --- | --- |
| `parse-head` | 4742.5 (4658–4827) | 4827 | 4658 | 311.00 / 311.00 | `Http.H1.parseRequestHead` with default `Http.Wire.Limits` over the four fixed in-memory GET request heads (4 headers each), rotated by iteration index, one parse per op — the same workload as `bench-h1-head-parse` |
| `handler` | 52.5 (52–53) | 53 | 52 | 5.00 / 5.00 | the trivial fixed-response handler shaped like `serveShared`'s handler: ignores context and request and returns the prebuilt fixed 200 response |
| `response-encode` | 1790 (1764–1816) | 1816 | 1764 | 128.00 / 128.00 | a bench-side mirror of the private `HttpServerLeanin.Server.writeResponseBuffered` path over public `Http.Server.Response`, `Http.Header`, and `Http.H1.encodeResponseHead`, isolated from the socket: refuses informational statuses and any `Transfer-Encoding` field, applies the 204 and 205 branches, and on the ordinary branch parses one unique decimal `Content-Length`, drains the body fully, rejects a declared-length mismatch, adds an absent `Content-Length`, removes handler `Connection` fields, adds `Connection: close` only when not persistent, and encodes the head; excludes the socket send and the route's connection-reuse decision |
| `socket-write` | 19852.5 (19758–19947) | 19758 | 19947 | 230.99 / 230.99 | the prepared fixed response bytes (head plus 200-byte body) written once per iteration over one-way loopback TCP to a draining peer opened once per pass (LeanIn listener plus outbound connect inside the executable; the pass validates total drained octets equal `iterations × responseBytes.size`) |

The cycle is client-observed through the repository's public persistent HTTP/1.1 carrier
(`TransportLeanin.Exchange`): one warm persistent keep-alive connection to the same
`bench-serving --mode h1-shared` peer, with 10 discard warmup requests excluded before the
timed requests, then 1000 timed requests strictly one at a time on that same warm connection.
TCP connect/accept and connection close are excluded from timing. For each timed request the
instrument records per-request duration from before `Connection.start` until the response body
is fully read, reports the mean per-request `ns/op` and nearest-rank p50/p99 latency, and reads
`IO.getNumHeartbeats` outside the timed interval for `small-allocs/op`. The remainder is
computed per pass as that pass's cycle `ns/op` minus the same pass's in-memory `parse-head`,
`handler`, and `response-encode` `ns/op` values; the `socket-write` row is reported alongside
and is not subtracted.

| Pass | Cycle ns/op | p50 | p99 | Small-allocs/op | In-memory component sum ns | Socket-write ns/op | Remainder ns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 136958 | 133.795us | 195.853us | 1836.85 | 6696 | 19758 | 130262 |
| 2 | 138825 | 134.747us | 182.247us | 1835.83 | 6474 | 19947 | 132351 |

**Baseline provenance:** the issue #96 rider's `39.3us/request` baseline and `~4.8us` / `~12%`
parse share refer to the recorded workstation development-loop baseline rows in this document:
`h1-shared` at `25421.62` req/s (`1e6 / 25421.62 = 39.34us/request`, under **Recorded
workstation development-loop baseline**, Serving routes) and `bench-h1-head-parse` at `4810`
ns/op (`4.81us`; `4.81 / 39.34 = 12.2%`, under **Recorded workstation development-loop
baseline**, Pure-core microbenchmarks). The reference-instance canonical rows — `h1-shared`
`22203.67` req/s (`~45.0us/request`) under **Headline rows**, Serving routes, and
`bench-h1-head-parse` `8235.5` ns/op (`~18.3%` of `45.04us`) under **Headline rows**,
Pure-core microbenchmarks — come from a different machine and run and are not mixed with the
rider percentages. The new instrument's own paired per-pass measurements attribute its own
measured cycle: the same-pass `parse-head` plus `handler` plus `response-encode` sum is
subtracted per pass and the remainder is printed, while these cycle latencies are not the
throughput-derived `39.34us/request` baseline.

**Limits:** the cycle is a single warm persistent keep-alive connection with one outstanding
sequential client request at a time; it excludes connection accept/connect, connection close,
and the warmup requests. It is not the four-client `h2load` serving-matrix construction, so its
cycle latency is not a throughput-derived wall/request figure. The component rows are in-memory
mirrors and the route itself is not instrumented. The `response-encode` row mirrors the private
`writeResponseBuffered` validation, filtering, drain, and encode path over public surfaces and
excludes the socket send and the route's connection-reuse decision. The `parse-head` row uses
the four-header microbenchmark heads while the cycle's rendered request head differs. The
`socket-write` row is a one-way loopback response write reported alongside and not subtracted
from the cycle. The remainder names the client request encode/write and response read/decode,
the server route read/framing/body/reuse dispatch and `ServerContext`/blocking-pool crossings,
the kernel loopback round trips, executor scheduling and event/channel crossings, GC and
allocator work, and everything else the mirror does not model.

**Allocations:** `small-allocs/op` is the `IO.getNumHeartbeats` per-thread small-object
allocation event count (the Lean heartbeat counter), read outside the timed intervals and
reported raw per pass. It excludes `lean_alloc_object` allocations (arrays, strings, byte
arrays, closures) and exposes no allocation bytes; no complete allocation count and no proxy is
claimed. The `Allocations` statement in the HTTP/2 decomposition sections above — that the
Lean toolchain exposes no per-op allocation counter — remains accurate for a complete per-op
allocation count and for allocation bytes.

## Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs v0.21.0)

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged.

Construction: one session at `2026-12-17T20:46:56Z` on the same host, alternating A then B for
three rounds (A B A B A B), with no CPU pinning. Host facts: `uname` `Linux 6.18.67`, CPU AMD
Ryzen 9 7950X3D 16-Core Processor, `nproc=32`, governor `performance`, Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`. Arm A is commit
`397cca4896bb801d9da01a222d12e454639e60c8` with LeanIn pin
`b9ec88b8493b9e88fd1b176dc33f65e44a869aac` (`v0.20.0`, interim scoped CPS retention at
`recvEvent`/`sendEventPinned` over `Pinned.awaitShared`); arm B is commit
`028bf276b7141a1f05ea0bdd4460bb70129289a7` with LeanIn pin
`65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, pinned-route event awaits on the
connection route machine line). Both trees pin `sc_tls` at
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`; each tree's `bench/lake-manifest.json` was verified
against its `bench/.lake/packages/leanin` HEAD, and both trees were exported outside the
repository with `git archive` and built with their own flake (`nix develop path:$TREE -c bash -c 'cd bench && lake build bench-serving'`, 298 and 322 build jobs, both exit 0). Each measured run
starts a fresh server process `bench-serving --mode h2-serve --workers 4` (4 carriers) and drives
it with `h2load -n 4000 -p h2c -m 8 -c 4`; one discard 1000-request warmup runs on each arm
before round 1. The host load average (`/proc/loadavg`, first field) is recorded as load
before/after each measured run and listed below. All six measured runs completed 4000 succeeded of
4000 with 0 failed, 0 errored and 0 timeout, with server exit 0.

Headline: median req/s across the three rounds with min–max. Arm A recorded the higher req/s in
all three rounds; no causal attribution beyond the recorded paired numbers is claimed.

| Row | Arm A (v0.20.0) median req/s (min–max) | Arm B (v0.21.0) median req/s (min–max) | Construction delta |
| --- | --- | --- | --- |
| `h2-serve-4` | 8693.72 (6017.65–10763.02) | 4863.56 (4265.93–7123.72) | A: `serveH2` per-stream mailbox dispatch, 4 carriers (`--workers 4`), interim scoped CPS retention at `recvEvent`/`sendEventPinned`; B: pinned-route event awaits on the machine line; 4 carriers, `-p h2c -m 8`; same-session alternating A/B |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 10763.02 | 2.84ms | 4.48ms | 0.97 | 0.97 |
| 1 | B | 7123.72 | 4.18ms | 8.74ms | 0.97 | 0.97 |
| 2 | A | 6017.65 | 4.38ms | 9.64ms | 0.97 | 1.21 |
| 2 | B | 4863.56 | 4.35ms | 14.83ms | 1.21 | 1.21 |
| 3 | A | 8693.72 | 2.99ms | 7.35ms | 1.21 | 1.21 |
| 3 | B | 4265.93 | 5.97ms | 16.93ms | 1.21 | 1.21 |

## Paired workstation run: h2-serve-4 machine-line attribution and fix measurement

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical, paired `v0.20.0`/`v0.21.0` and HTTP/1.1
serving-cost decomposition sections above are unchanged.

### 2x2 factorial attribution

The attribution records the earlier 2x2 factorial over four existing exported trees on one host
(alternating same-host `h2-serve-4`, 3 rounds of 4000 requests after a 1000-request discard
warmup, fresh server per run); it is sourced from the earlier factorial records and is not
re-derived here. Arms:

- A `397cca4`: LeanIn `v0.20.0` pin `b9ec88b8493b9e88fd1b176dc33f65e44a869aac`, interim CPS
  retention at `recvEvent`/`sendEventPinned`, pre-W2-tail.
- B `b09aa43`: LeanIn `v0.20.0` pin, retention, post-W2-tail.
- C `a90b7cb`: LeanIn `v0.21.0` pin `65072940b3526cebdc3ae7163676362059f760ce`, retention,
  post-W2-tail; only pin files differ from B.
- D `028bf27`: LeanIn `v0.21.0` pin, machine-line flip, post-W2-tail; only `H2.lean` differs from
  C.

| Pair | What it isolates | Result |
| --- | --- | --- |
| C vs D | flip at `v0.21.0` pin, identical content | D slower in 9/9 rounds across three sessions; median drop ~35% / ~23% / ~26% (C 4708.67 vs D 3061.79; 6301.08 vs 4872.13; 7418.77 vs 5494.88 req/s); p50/p99 worse on D throughout |
| A vs B | W2-tail at `v0.20.0` pin, retention both | no consistent drop (medians 6032/6529 and 7301/7176, round order flips both ways) |
| B vs C | pin bump `v0.20.0` -> `v0.21.0` at identical source, retention both | no drop (5876/6563 and 6962/6586; set 3 partial) |
| A vs D (sanity) | recap of W10 | ~39% and ~45% drop, matching W10's ~44% at low load |

Conclusion: **the machine-line flip of `recvEvent`/`sendEventPinned` is the causal factor.**
The `v0.21.0` pin bump shows no throughput drop, so `leanin#217`'s ownerPush route is not
implicated and `leanin#231` was closed as not-LeanIn; the W2-tail shows no consistent drop. The
flip replaces the two per-event CPS `Pinned.awaitShared` seams with compiled
`PinnedConn.route.run` machines; that hot-path change is where the cost lives.

Factorial caveats: the host was not idle (a W12 build ran during sets 1-2; load 8.2 -> 1.9 across
the session), so magnitudes are noisy (D medians 3062-5495 across sessions); a smaller pin x flip
interaction cannot be excluded with these four trees (no `v0.20.0`+flip arm exists, the
known-hanging configuration); two intermittent 120s `h2load` timeouts occurred on `v0.20.0`-pin
servers (A in set 2, B in set 3), both after `PORT`, with no residual processes and not isolated.
No re-derivation is claimed.

### Same-session three-arm fix measurement

Construction: one session at timestamp `2026-12-18T00:10:43Z` on the same host, rotating three
arms in one session with no CPU pinning. Host facts: `uname` `Linux 6.18.67`, CPU AMD Ryzen 9
7950X3D 16-Core Processor, `nproc=32`, governor `performance`, Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`; host load average
(`/proc/loadavg`, first field) was 2.35–3.19 before/after each run (host shared with other work).
Arm A is commit `a90b7cb` (LeanIn `v0.21.0` pin
`65072940b3526cebdc3ae7163676362059f760ce`, CPS retention at `recvEvent`/`sendEventPinned`,
post-W2-tail); arm B is commit `028bf27` (LeanIn `v0.21.0` pin, machine-line flip); arm C is
commit `4452bc993ea9e28e735420d2730e02fe8196d49d` (W14 fix: one long-lived compiled connection
event-loop machine launched once per connection through the route's `route.run`, handshake and
frame loop in one machine, persistent owner-lane `Pinned` writer bridge with a bounded FIFO
channel, coalesced `sendAll` batches and awaited completion cells). All three pin LeanIn
`65072940b3526cebdc3ae7163676362059f760ce` and `sc_tls`
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. A and B are the existing exported factorial trees,
exported outside the repository with `git archive`, and C is the W14 worktree at commit `4452bc9`
built in place; each tree was built with its own flake (`nix develop path:$TREE -c bash -c 'cd bench && lake build bench-serving'`). The driver's three-arm mode runs one discard 1000-request warmup
per arm before round 1, then 10 measured rounds with the arm order rotated per round (round 1 A B
C, round 2 B C A, round 3 C A B, repeating). Every measured run starts a fresh server process
`bench-serving --mode h2-serve --workers 4` (4 carriers) and drives it with
`h2load -n 4000 -p h2c -m 8 -c 4` on loopback. All 30 measured runs completed 4000 succeeded of
4000 with 0 failed, 0 errored and 0 timeout, and server exit 0.

Headline: median req/s across the 10 rounds (midpoint of the two central values) with min–max.
Rounds are shown raw below and never averaged.

| Row | Arm A retention median req/s (min–max) | Arm B flip median req/s (min–max) | Arm C fix median req/s (min–max) | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` | 7015.005 (5909.78–7887.69) | 4880.965 (3594.33–7634.11) | 6650.29 (5372.83–8155.97) | A: `a90b7cb` CPS retention at `recvEvent`/`sendEventPinned`, 4 carriers; B: `028bf27` machine-line flip, 4 carriers; C: `4452bc9` W14 fix with one long-lived connection event-loop machine and persistent `Pinned` writer bridge, 4 carriers; `-p h2c -m 8`, rotating A B C per round |

Per-round raw h2load figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 7305.83 | 3.10ms | 8.65ms | 2.35 | 2.35 |
| 1 | B | 4683.17 | 5.81ms | 9.71ms | 2.35 | 2.35 |
| 1 | C | 8155.97 | 2.84ms | 6.10ms | 2.40 | 2.40 |
| 2 | B | 7634.11 | 3.99ms | 6.23ms | 2.40 | 2.40 |
| 2 | C | 5588.13 | 5.61ms | 7.44ms | 2.40 | 2.40 |
| 2 | A | 7788.51 | 3.99ms | 6.21ms | 2.40 | 2.40 |
| 3 | C | 7958.73 | 2.89ms | 7.37ms | 2.40 | 2.40 |
| 3 | A | 6494.57 | 4.30ms | 7.16ms | 2.40 | 2.40 |
| 3 | B | 5737.91 | 3.80ms | 12.57ms | 2.40 | 2.85 |
| 4 | A | 6754.19 | 3.15ms | 10.89ms | 2.85 | 2.85 |
| 4 | B | 4505.11 | 5.98ms | 11.54ms | 2.85 | 2.85 |
| 4 | C | 6668.77 | 3.47ms | 9.92ms | 2.85 | 2.85 |
| 5 | B | 3594.33 | 7.88ms | 16.19ms | 2.85 | 2.85 |
| 5 | C | 6026.31 | 4.24ms | 9.39ms | 2.85 | 2.94 |
| 5 | A | 6035.11 | 4.13ms | 9.89ms | 2.94 | 2.94 |
| 6 | C | 6602.94 | 3.47ms | 10.06ms | 2.94 | 2.94 |
| 6 | A | 6405.35 | 3.43ms | 10.43ms | 2.94 | 2.94 |
| 6 | B | 4999.84 | 4.50ms | 14.35ms | 2.94 | 2.94 |
| 7 | A | 7275.82 | 3.06ms | 8.87ms | 2.94 | 2.94 |
| 7 | B | 4563.79 | 5.90ms | 11.61ms | 3.03 | 3.03 |
| 7 | C | 6631.81 | 4.06ms | 9.01ms | 3.03 | 3.03 |
| 8 | B | 4997.10 | 4.34ms | 15.06ms | 3.03 | 3.03 |
| 8 | C | 7739.41 | 2.94ms | 8.01ms | 3.03 | 3.03 |
| 8 | A | 7887.69 | 2.82ms | 6.33ms | 3.03 | 3.03 |
| 9 | C | 7986.92 | 3.80ms | 7.10ms | 3.03 | 3.19 |
| 9 | A | 7291.98 | 3.06ms | 9.41ms | 3.19 | 3.19 |
| 9 | B | 7070.51 | 4.12ms | 9.13ms | 3.19 | 3.19 |
| 10 | A | 5909.78 | 5.05ms | 9.73ms | 3.19 | 3.19 |
| 10 | B | 4764.83 | 4.53ms | 14.92ms | 3.19 | 3.19 |
| 10 | C | 5372.83 | 5.79ms | 9.32ms | 3.19 | 3.19 |

Among the ten paired rounds, the fix arm C beat the pre-fix flip arm B in 9 of the 10
alternating rounds, with a median gain of ~36% over the flip (6650.29 vs 4880.965 req/s). Against
the CPS-retention baseline A, C trails the median by ~5% (6650.29 vs 7015.005 req/s); C is
higher in 4 of the 10 rounds and its p99 latency is lower in 6 of the 10 rounds. The fix recovers
most of the flip regression. No causal attribution beyond these paired numbers is claimed.

**Residual and upstream ask:** the residual ~5% median gap against the CPS-retention baseline
lies in LeanIn `v0.21.0`'s compiled pinned-body await path (`route.awaitOp` stop-registration and
owner-lane commit per machine await) and in the Pinned-only send constraint (`PinnedConn.send`
and `PinnedConn.sendAll` are `Pinned`-monad only; the persistent `Pinned` writer bridge costs one
`Channel` offer/`Join` completion crossing plus a writer `awaitShared` per write, where the
baseline CPS used `awaitShared` event waits and direct `PinnedConn.send` with no per-write
crossing). Source anchors in `packages/http-server-leanin/HttpServerLeanin/H2.lean`:
`connectionEventMachine` and `recvEventMachine` (`:2454-2459`, `:613-619`) route each event
receive through `awaitOp` and `Channel.recv`; `writeChunksMachine` and `writeRequestOp`
(`:1683-1689`, `:640-648`) with `writerLoop` (`:671-694`) cross the channel and `awaitShared` per
write; `performActionsMachine` lifts IO actions through `liftedIO` (`:1729-1800`, `:568`); and
`readerLoopMachine` (`:712-738`) awaits `recvWith?` and sends events with `Channel.send`. The
residual and this reproduction are posted on #123 and reported upstream to the LeanIn
maintainers, with the upstream ask: a machine-awaitable pinned send alongside `recvWith?` and/or
a lower-cost pinned-body await.

**Multi-carrier reproduction:** on the fix bytes at commit
`4452bc993ea9e28e735420d2730e02fe8196d49d`, each of `workers=1`, `workers=2`, `workers=4` and
`workers=8` ran 10 consecutive fresh server processes with FIFO-held stdin under
`timeout --kill-after=1s 10s h2load -n 200 -p h2c -m 8 -c 4`; all 40/40 runs were clean (200
succeeded, 0 failed, 0 errored, 0 timeout, server exit 0). The `workers=4` set is 10 consecutive
clean runs, covering the `>=10` consecutive clean runs bar; the host load average was ~3.1–3.6
during those checks.

**Limits:** these are workstation development-loop numbers on a shared host with background
workload (load average 2.35–3.19 during the paired session), no CPU pinning and ambient noise;
the paired session has 10 measured rounds per arm and each median is the midpoint of the two
central values; no cross-run causal attribution beyond the paired numbers is claimed; the
canonical reference-instance rows and the historical, paired `v0.20.0`/`v0.21.0` and HTTP/1.1
decomposition sections above are unchanged; the production bytes are fixed at
`4452bc993ea9e28e735420d2730e02fe8196d49d`, and later bench/docs changes do not alter `H2.lean`.

## Recorded workstation development-loop WebSocket echo and throughput

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution is claimed.

Construction: recorded by `bench-websocket` run `2026-12-18T01:43:12Z` at git head `b562323`
against a `bench-serving --mode ws-serve` peer and the `ws-ceiling-peer` raw TCP octet echo peer on
loopback, driven by `bench/scripts/run-websocket-bench.sh`, which exited 0. Host facts: `uname`
`Linux 6.18.67`, CPU AMD Ryzen 9 7950X3D 16-Core Processor, `nproc=32`, governor `performance`,
Lean `4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), and host load average
(`/proc/loadavg`, first field) observed between 2.00 and 2.23 across the per-arm load-before and
load-after readings. Command:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --out bench/results/websocket
```

The `ws-serve` peer serves over `HttpServerLeanin.serveUpgrade` on 1 pinned carrier with an
RFC 6455 handshake validated by `validateServerRequest` and an echo continuation over
`UpgradeChannel`. `bench-websocket` drives the message arms through `WebSocketLeanin.connect`
(`sendBinary`/`receive?`) on `TransportLeanin.Config.clientKind` pinned and ordinary, the socket
arms through `WebSocketLeanin.Socket.connect` + `Socket.write` + `Socket.stream` +
`LeanIn.Net.BufReader` pinned, the upgrade arms as fresh-connection
connect-to-validated-handshake latency (1 discard warmup connection then 100 measured fresh
connections per pass, clean close each), and the ceiling control through
`bench/scripts/ws-ceiling-peer.c`, a raw TCP `127.0.0.1` octet echo peer using the same
masked-frame encode/write/read/decode loop per size with no HTTP upgrade and no `serveUpgrade`
route. Sizes are `16`, `64`, `256`, `512`, and `65536` bytes across 22 declared arms; each of the
three rounds runs all 22 arms in declared order. Bounds and payload validation match the
Construction bullet: echo, socket, and ceiling arms open one fresh connection per (arm, round),
discard 20 warmup echoes, then run 500 sequential one-in-flight echoes validating each echoed
payload byte-for-byte. Host load is the first field of `/proc/loadavg`, read before and after
every pass; p50 and p99 are nearest-rank percentiles, and `msgs_s` is messages divided by elapsed
time. No CPU pinning is used, and these workstation development-loop baseline values are never
asserted in contracts.

Median across the three rounds (the middle value sorted) with min–max; rounds are shown raw below
and never averaged.

Upgrade latency:

| Arm | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- |
| `upgrade-pinned` | 269.393us (256.388us–272.348us) | 325.811us (325.720us–426.703us) |
| `upgrade-ordinary` | 264.834us (259.815us–265.215us) | 324.308us (305.783us–329.587us) |

Echo message arms:

| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- | --- |
| `pinned-16` | 13466.38 (12637.39–13635.92) | 70.655us (69.823us–76.666us) | 113.787us (94.229us–117.213us) |
| `ordinary-16` | 13611.22 (12971.29–13758.08) | 72.438us (71.697us–76.125us) | 109.268us (90.963us–115.090us) |
| `pinned-64` | 13300.80 (13079.18–13585.03) | 72.779us (71.045us–75.914us) | 101.493us (95.673us–104.268us) |
| `ordinary-64` | 13164.16 (12461.59–13388.10) | 73.179us (73.129us–73.560us) | 104.599us (102.355us–126.671us) |
| `pinned-256` | 12275.16 (10992.77–12501.43) | 79.260us (78.790us–82.267us) | 106.243us (100.001us–145.026us) |
| `ordinary-256` | 13031.77 (12488.76–13043.13) | 75.013us (74.512us–78.379us) | 94.951us (93.689us–97.736us) |
| `pinned-512` | 12167.81 (9518.09–12472.84) | 79.562us (77.628us–84.130us) | 107.645us (101.814us–151.819us) |
| `ordinary-512` | 12416.92 (12073.83–12893.49) | 77.167us (75.554us–79.392us) | 109.198us (95.492us–113.947us) |
| `pinned-65536` | 1460.14 (1266.87–1468.74) | 672.290us (660.758us–730.782us) | 851.743us (819.661us–1.125ms) |
| `ordinary-65536` | 1439.93 (1423.94–1454.94) | 682.681us (669.936us–685.806us) | 903.651us (879.856us–919.481us) |

Socket view arms:

| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- | --- |
| `socket-16` | 12982.20 (12594.74–13061.94) | 73.580us (73.010us–74.752us) | 107.925us (104.199us–108.757us) |
| `socket-64` | 12776.64 (12500.57–13169.50) | 73.099us (71.256us–73.340us) | 109.278us (102.135us–115.861us) |
| `socket-256` | 12196.23 (11844.83–12241.88) | 77.117us (76.666us–77.687us) | 116.572us (108.577us–143.944us) |
| `socket-512` | 12095.46 (12076.31–12481.27) | 79.301us (78.019us–82.117us) | 111.683us (103.327us–115.731us) |
| `socket-65536` | 1468.97 (1448.62–1487.77) | 660.679us (657.282us–674.965us) | 863.926us (815.534us–894.764us) |

Ceiling control arms:

| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- | --- |
| `ceiling-16` | 17310.75 (17073.56–17522.67) | 55.396us (54.213us–56.719us) | 77.137us (67.639us–89.110us) |
| `ceiling-64` | 16801.97 (16585.09–17324.70) | 57.430us (54.123us–58.591us) | 77.127us (72.077us–90.493us) |
| `ceiling-256` | 16426.88 (16151.17–16719.75) | 58.953us (55.916us–60.395us) | 81.255us (73.610us–95.231us) |
| `ceiling-512` | 16023.99 (15578.10–16099.75) | 60.265us (59.603us–60.936us) | 86.585us (76.696us–99.690us) |
| `ceiling-65536` | 2752.88 (2717.13–2797.81) | 362.120us (353.243us–367.089us) | 396.927us (389.112us–398.980us) |

Median msgs/s comparison against the ceiling control at each size. Share is the arm's median
msgs/s divided by the ceiling median msgs/s at the same size, computed from the medians above:

| Size | `pinned` share | `ordinary` share | `socket` share | Ceiling median msgs/s |
| --- | --- | --- | --- | --- |
| 16 | 77.79% | 78.63% | 75.00% | 17310.75 |
| 64 | 79.16% | 78.35% | 76.04% | 16801.97 |
| 256 | 74.73% | 79.33% | 74.25% | 16426.88 |
| 512 | 75.93% | 77.49% | 75.48% | 16023.99 |
| 65536 | 53.04% | 52.31% | 53.36% | 2752.88 |

Raw per-round upgrade rows:

| Round | Arm | Upgrades | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `upgrade-pinned` | 100 | 272.348us | 426.703us | 2.00 | 2.00 |
| 1 | `upgrade-ordinary` | 100 | 265.215us | 324.308us | 2.00 | 2.00 |
| 2 | `upgrade-pinned` | 100 | 256.388us | 325.720us | 2.08 | 2.08 |
| 2 | `upgrade-ordinary` | 100 | 264.834us | 329.587us | 2.08 | 2.08 |
| 3 | `upgrade-pinned` | 100 | 269.393us | 325.811us | 2.08 | 2.08 |
| 3 | `upgrade-ordinary` | 100 | 259.815us | 305.783us | 2.08 | 2.08 |

Raw per-round echo, socket, and ceiling rows:

| Round | Arm | Kind | Size | Messages | msgs/s | p50 | p99 | Load before | Load after | Peer |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `pinned-16` | echo | 16 | 500 | 13635.92 | 70.655us | 94.229us | 2.00 | 2.00 | ws-serve |
| 1 | `ordinary-16` | echo | 16 | 500 | 13758.08 | 71.697us | 90.963us | 2.00 | 2.00 | ws-serve |
| 1 | `pinned-64` | echo | 64 | 500 | 13585.03 | 71.045us | 95.673us | 2.00 | 2.00 | ws-serve |
| 1 | `ordinary-64` | echo | 64 | 500 | 12461.59 | 73.129us | 126.671us | 2.00 | 2.00 | ws-serve |
| 1 | `pinned-256` | echo | 256 | 500 | 12275.16 | 79.260us | 106.243us | 2.00 | 2.00 | ws-serve |
| 1 | `ordinary-256` | echo | 256 | 500 | 13043.13 | 75.013us | 93.689us | 2.00 | 2.00 | ws-serve |
| 1 | `pinned-512` | echo | 512 | 500 | 12167.81 | 79.562us | 107.645us | 2.00 | 2.00 | ws-serve |
| 1 | `ordinary-512` | echo | 512 | 500 | 12893.49 | 75.554us | 95.492us | 2.00 | 2.00 | ws-serve |
| 1 | `pinned-65536` | echo | 65536 | 500 | 1468.74 | 660.758us | 819.661us | 2.00 | 2.08 | ws-serve |
| 1 | `ordinary-65536` | echo | 65536 | 500 | 1454.94 | 669.936us | 903.651us | 2.08 | 2.08 | ws-serve |
| 1 | `socket-16` | socket | 16 | 500 | 12594.74 | 74.752us | 108.757us | 2.08 | 2.08 | ws-serve |
| 1 | `socket-64` | socket | 64 | 500 | 12776.64 | 73.099us | 109.278us | 2.08 | 2.08 | ws-serve |
| 1 | `socket-256` | socket | 256 | 500 | 12196.23 | 77.687us | 108.577us | 2.08 | 2.08 | ws-serve |
| 1 | `socket-512` | socket | 512 | 500 | 12481.27 | 78.019us | 103.327us | 2.08 | 2.08 | ws-serve |
| 1 | `socket-65536` | socket | 65536 | 500 | 1487.77 | 657.282us | 863.926us | 2.08 | 2.08 | ws-serve |
| 1 | `ceiling-16` | ceiling | 16 | 500 | 17073.56 | 56.719us | 89.110us | 2.08 | 2.08 | raw-echo |
| 1 | `ceiling-64` | ceiling | 64 | 500 | 16801.97 | 57.430us | 90.493us | 2.08 | 2.08 | raw-echo |
| 1 | `ceiling-256` | ceiling | 256 | 500 | 16426.88 | 58.953us | 95.231us | 2.08 | 2.08 | raw-echo |
| 1 | `ceiling-512` | ceiling | 512 | 500 | 16099.75 | 59.603us | 99.690us | 2.08 | 2.08 | raw-echo |
| 1 | `ceiling-65536` | ceiling | 65536 | 500 | 2797.81 | 353.243us | 398.980us | 2.08 | 2.08 | raw-echo |
| 2 | `pinned-16` | echo | 16 | 500 | 13466.38 | 69.823us | 113.787us | 2.08 | 2.08 | ws-serve |
| 2 | `ordinary-16` | echo | 16 | 500 | 13611.22 | 72.438us | 109.268us | 2.08 | 2.08 | ws-serve |
| 2 | `pinned-64` | echo | 64 | 500 | 13300.80 | 72.779us | 101.493us | 2.08 | 2.08 | ws-serve |
| 2 | `ordinary-64` | echo | 64 | 500 | 13388.10 | 73.179us | 102.355us | 2.08 | 2.08 | ws-serve |
| 2 | `pinned-256` | echo | 256 | 500 | 12501.43 | 78.790us | 100.001us | 2.08 | 2.08 | ws-serve |
| 2 | `ordinary-256` | echo | 256 | 500 | 13031.77 | 74.512us | 97.736us | 2.08 | 2.08 | ws-serve |
| 2 | `pinned-512` | echo | 512 | 500 | 12472.84 | 77.628us | 101.814us | 2.08 | 2.08 | ws-serve |
| 2 | `ordinary-512` | echo | 512 | 500 | 12416.92 | 77.167us | 109.198us | 2.08 | 2.08 | ws-serve |
| 2 | `pinned-65536` | echo | 65536 | 500 | 1460.14 | 672.290us | 851.743us | 2.08 | 2.08 | ws-serve |
| 2 | `ordinary-65536` | echo | 65536 | 500 | 1439.93 | 685.806us | 879.856us | 2.08 | 2.08 | ws-serve |
| 2 | `socket-16` | socket | 16 | 500 | 13061.94 | 73.580us | 104.199us | 2.08 | 2.08 | ws-serve |
| 2 | `socket-64` | socket | 64 | 500 | 12500.57 | 73.340us | 115.861us | 2.08 | 2.08 | ws-serve |
| 2 | `socket-256` | socket | 256 | 500 | 11844.83 | 77.117us | 143.944us | 2.08 | 2.08 | ws-serve |
| 2 | `socket-512` | socket | 512 | 500 | 12076.31 | 79.301us | 115.731us | 2.08 | 2.08 | ws-serve |
| 2 | `socket-65536` | socket | 65536 | 500 | 1448.62 | 674.965us | 894.764us | 2.08 | 2.08 | ws-serve |
| 2 | `ceiling-16` | ceiling | 16 | 500 | 17522.67 | 55.396us | 67.639us | 2.08 | 2.08 | raw-echo |
| 2 | `ceiling-64` | ceiling | 64 | 500 | 16585.09 | 58.591us | 72.077us | 2.08 | 2.08 | raw-echo |
| 2 | `ceiling-256` | ceiling | 256 | 500 | 16151.17 | 60.395us | 73.610us | 2.08 | 2.08 | raw-echo |
| 2 | `ceiling-512` | ceiling | 512 | 500 | 16023.99 | 60.936us | 76.696us | 2.08 | 2.08 | raw-echo |
| 2 | `ceiling-65536` | ceiling | 65536 | 500 | 2717.13 | 367.089us | 396.927us | 2.08 | 2.08 | raw-echo |
| 3 | `pinned-16` | echo | 16 | 500 | 12637.39 | 76.666us | 117.213us | 2.08 | 2.08 | ws-serve |
| 3 | `ordinary-16` | echo | 16 | 500 | 12971.29 | 76.125us | 115.090us | 2.08 | 2.08 | ws-serve |
| 3 | `pinned-64` | echo | 64 | 500 | 13079.18 | 75.914us | 104.268us | 2.08 | 2.08 | ws-serve |
| 3 | `ordinary-64` | echo | 64 | 500 | 13164.16 | 73.560us | 104.599us | 2.08 | 2.08 | ws-serve |
| 3 | `pinned-256` | echo | 256 | 500 | 10992.77 | 82.267us | 145.026us | 2.08 | 2.08 | ws-serve |
| 3 | `ordinary-256` | echo | 256 | 500 | 12488.76 | 78.379us | 94.951us | 2.08 | 2.08 | ws-serve |
| 3 | `pinned-512` | echo | 512 | 500 | 9518.09 | 84.130us | 151.819us | 2.08 | 2.08 | ws-serve |
| 3 | `ordinary-512` | echo | 512 | 500 | 12073.83 | 79.392us | 113.947us | 2.08 | 2.08 | ws-serve |
| 3 | `pinned-65536` | echo | 65536 | 500 | 1266.87 | 730.782us | 1.125ms | 2.08 | 2.08 | ws-serve |
| 3 | `ordinary-65536` | echo | 65536 | 500 | 1423.94 | 682.681us | 919.481us | 2.08 | 2.08 | ws-serve |
| 3 | `socket-16` | socket | 16 | 500 | 12982.20 | 73.010us | 107.925us | 2.08 | 2.08 | ws-serve |
| 3 | `socket-64` | socket | 64 | 500 | 13169.50 | 71.256us | 102.135us | 2.08 | 2.08 | ws-serve |
| 3 | `socket-256` | socket | 256 | 500 | 12241.88 | 76.666us | 116.572us | 2.08 | 2.08 | ws-serve |
| 3 | `socket-512` | socket | 512 | 500 | 12095.46 | 82.117us | 111.683us | 2.08 | 2.08 | ws-serve |
| 3 | `socket-65536` | socket | 65536 | 500 | 1468.97 | 660.679us | 815.534us | 2.08 | 2.23 | ws-serve |
| 3 | `ceiling-16` | ceiling | 16 | 500 | 17310.75 | 54.213us | 77.137us | 2.23 | 2.23 | raw-echo |
| 3 | `ceiling-64` | ceiling | 64 | 500 | 17324.70 | 54.123us | 77.127us | 2.23 | 2.23 | raw-echo |
| 3 | `ceiling-256` | ceiling | 256 | 500 | 16719.75 | 55.916us | 81.255us | 2.23 | 2.23 | raw-echo |
| 3 | `ceiling-512` | ceiling | 512 | 500 | 15578.10 | 60.265us | 86.585us | 2.23 | 2.23 | raw-echo |
| 3 | `ceiling-65536` | ceiling | 65536 | 500 | 2752.88 | 362.120us | 389.112us | 2.23 | 2.23 | raw-echo |

**Server-bound evidence:** comparing each WebSocket arm against the same-invocation ceiling
control at the same size, with each arm at its own recorded host load (an arm and its ceiling
counterpart are not load-matched): every WebSocket arm is below the raw TCP octet echo ceiling. At
the 16-byte through 512-byte sizes the echo medians range from 12167.81 to 13611.22 msgs/s and the
socket medians from 12095.46 to 12982.20 msgs/s against ceiling medians from 16023.99 to 17310.75
msgs/s; at 65536 bytes the echo medians are 1460.14 (pinned) and 1439.93 (ordinary) and the socket
median is 1468.97 msgs/s against a ceiling median of 2752.88 msgs/s. The shares are 74.25%–79.33%
at the small sizes and 52.31%–53.36% at 65536 bytes. Because the ceiling peer is a raw TCP octet
echo with no HTTP upgrade and no server WebSocket codec, it bounds the generator's frame
encode/decode and loopback exchange; the WebSocket arms' lower rates show the generator ceiling
sits above the measured server routes, supporting a server-bound reading for these arms. No
per-event attribution is claimed, and the ceiling is a bench control, not a route.

**Limits:** these are workstation development-loop baselines on a shared host with background
load; no CPU pinning was used; each arm runs a single connection with one message in flight at a
time and a sequential single binary-frame workload (65536 bytes uses the 64-bit extended length
and reassembly across reads, with no fragmented-message sequence); the raw TCP octet echo ceiling
is a bench measurement control, not a route claim and not a WebSocket server; the measured values
are never asserted in contracts; host metadata varies between runs and is recorded from the run's
own metadata lines.

**#123/#124 relation:** the `ws-serve` echo continuation runs one `UpgradeChannel.recv`/send pair
per echoed frame on the pinned owner lane. This run measured whole round-trip latency and
throughput only; it did not isolate a per-event machine or await cost pattern like #123, so no
such pattern was observed in this measurement and no #123/#124 causal claim is made. No route or
source workaround was applied.

**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes
first: any change to the `serveUpgrade` WebSocket upgrade route/handover or `UpgradeChannel`, the
WebSocket frame codec/handshake, the `WebSocketLeanin` client or `Socket` view, or the
`TransportLeanin` client path/`openStream`/`takeover?`; or the next run on the leased reference
gcloud instance, whose figures replace these workstation baselines as the canonical rows (the
workstation figures remain recorded here as the development-loop baseline with this caveat).

## Recorded workstation development-loop WebSocket concurrent echo

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution is claimed.

Construction: recorded by `bench-websocket` run `2026-12-18T10:41:24Z` at git head `2efa327`
against a `bench-serving --mode ws-serve` peer and the `ws-ceiling-peer` raw TCP octet echo peer on
loopback, driven by `bench/scripts/run-websocket-bench.sh`, which exited 0. Host facts: `uname`
`Linux 6.18.67`, CPU AMD Ryzen 9 7950X3D 16-Core Processor, `nproc=32`, governor `performance`,
Lean `4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), and host load average
(`/proc/loadavg`, first field) observed between 17.24 and 17.70 across the per-arm load-before and
load-after readings. Command:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4 --out bench/results/websocket-concurrent
```

The `ws-serve` peer serves over `HttpServerLeanin.serveUpgrade` on 1 pinned carrier with an
RFC 6455 handshake validated by `validateServerRequest` and an echo continuation over
`UpgradeChannel`, and the run's 32 declared arms cover the 22 original arms plus the 10 concurrent
arms. Each concurrent arm pass spawns 4 fresh connections as concurrent connection tasks on one
shared executor with 4 worker lanes (`--connections 4 --in-flight 4 --workers 4`), with both
pinned and ordinary connection tasks bound to the carrier lane where they start; each connection
discards 20 warmup echoes, then runs 500 messages per connection in batches of 4 in-flight
sends-then-receives, validating each echoed payload byte-for-byte and closing cleanly.
Messages are the total across all connections (4 × 500 = 2000 per arm pass); per-message
send-to-validation latency runs from just before each `sendBinary` to its echo validation, and
`msgs_s` is total messages divided by global elapsed from the earliest first send start to the
latest last echo completion, with p50 and p99 nearest-rank percentiles over all per-message
samples across all connections. Host load is the first field of `/proc/loadavg`, read before and
after every pass; no CPU pinning is used, and these workstation development-loop baseline values
are never asserted in contracts. The driver's `concurrent_construction` meta line states: `one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection's message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections`.

Median across the three rounds (the middle value sorted) with min–max; rounds are shown raw below
and never averaged.

| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |
| --- | --- | --- | --- |
| `concurrent-pinned-16` | 17060.59 (16161.38–17691.74) | 589.804us (548.655us–629.338us) | 951.272us (860.940us–1.071ms) |
| `concurrent-ordinary-16` | 15361.31 (14661.88–15741.69) | 617.096us (513.889us–683.702us) | 1.142ms (1.120ms–1.192ms) |
| `concurrent-pinned-64` | 18633.51 (16346.80–20065.89) | 501.335us (478.511us–603.700us) | 1.311ms (903.000us–1.681ms) |
| `concurrent-ordinary-64` | 20622.48 (17306.09–21618.03) | 434.337us (421.603us–547.262us) | 1.033ms (1.028ms–1.107ms) |
| `concurrent-pinned-256` | 18337.12 (17106.57–20899.82) | 477.310us (428.657us–583.492us) | 961.201us (782.210us–1.022ms) |
| `concurrent-ordinary-256` | 14994.17 (14560.11–16944.38) | 634.989us (513.148us–654.547us) | 1.127ms (1.062ms–1.281ms) |
| `concurrent-pinned-512` | 16120.74 (14983.73–17920.70) | 570.016us (519.289us–571.188us) | 1.300ms (1.107ms–1.737ms) |
| `concurrent-ordinary-512` | 15619.86 (12232.78–23170.76) | 662.632us (422.725us–782.470us) | 860.009us (680.526us–1.915ms) |
| `concurrent-pinned-65536` | 2356.56 (1624.63–3011.15) | 4.188ms (3.469ms–6.524ms) | 7.296ms (6.080ms–11.422ms) |
| `concurrent-ordinary-65536` | 2708.24 (2620.26–2841.30) | 3.850ms (3.719ms–3.890ms) | 6.551ms (5.929ms–8.279ms) |

Raw per-round concurrent rows:

| Round | Arm | Size | Connections | In flight | Messages | msgs/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `concurrent-pinned-16` | 16 | 4 | 4 | 2000 | 16161.38 | 629.338us | 1.071ms | 17.70 | 17.70 |
| 1 | `concurrent-ordinary-16` | 16 | 4 | 4 | 2000 | 14661.88 | 683.702us | 1.192ms | 17.70 | 17.70 |
| 1 | `concurrent-pinned-64` | 64 | 4 | 4 | 2000 | 18633.51 | 501.335us | 1.311ms | 17.70 | 17.70 |
| 1 | `concurrent-ordinary-64` | 64 | 4 | 4 | 2000 | 20622.48 | 434.337us | 1.107ms | 17.70 | 17.70 |
| 1 | `concurrent-pinned-256` | 256 | 4 | 4 | 2000 | 17106.57 | 583.492us | 1.022ms | 17.70 | 17.70 |
| 1 | `concurrent-ordinary-256` | 256 | 4 | 4 | 2000 | 14994.17 | 654.547us | 1.281ms | 17.70 | 17.70 |
| 1 | `concurrent-pinned-512` | 512 | 4 | 4 | 2000 | 14983.73 | 571.188us | 1.107ms | 17.70 | 17.70 |
| 1 | `concurrent-ordinary-512` | 512 | 4 | 4 | 2000 | 15619.86 | 662.632us | 860.009us | 17.70 | 17.70 |
| 1 | `concurrent-pinned-65536` | 65536 | 4 | 4 | 2000 | 1624.63 | 6.524ms | 11.422ms | 17.70 | 17.70 |
| 1 | `concurrent-ordinary-65536` | 65536 | 4 | 4 | 2000 | 2708.24 | 3.850ms | 6.551ms | 17.70 | 17.56 |
| 2 | `concurrent-pinned-16` | 16 | 4 | 4 | 2000 | 17060.59 | 589.804us | 951.272us | 17.56 | 17.56 |
| 2 | `concurrent-ordinary-16` | 16 | 4 | 4 | 2000 | 15361.31 | 617.096us | 1.120ms | 17.56 | 17.56 |
| 2 | `concurrent-pinned-64` | 64 | 4 | 4 | 2000 | 16346.80 | 603.700us | 1.681ms | 17.56 | 17.56 |
| 2 | `concurrent-ordinary-64` | 64 | 4 | 4 | 2000 | 21618.03 | 421.603us | 1.033ms | 17.56 | 17.56 |
| 2 | `concurrent-pinned-256` | 256 | 4 | 4 | 2000 | 18337.12 | 477.310us | 961.201us | 17.56 | 17.56 |
| 2 | `concurrent-ordinary-256` | 256 | 4 | 4 | 2000 | 16944.38 | 513.148us | 1.127ms | 17.56 | 17.56 |
| 2 | `concurrent-pinned-512` | 512 | 4 | 4 | 2000 | 16120.74 | 570.016us | 1.737ms | 17.56 | 17.56 |
| 2 | `concurrent-ordinary-512` | 512 | 4 | 4 | 2000 | 12232.78 | 782.470us | 1.915ms | 17.56 | 17.56 |
| 2 | `concurrent-pinned-65536` | 65536 | 4 | 4 | 2000 | 2356.56 | 4.188ms | 7.296ms | 17.56 | 17.56 |
| 2 | `concurrent-ordinary-65536` | 65536 | 4 | 4 | 2000 | 2620.26 | 3.890ms | 8.279ms | 17.56 | 17.52 |
| 3 | `concurrent-pinned-16` | 16 | 4 | 4 | 2000 | 17691.74 | 548.655us | 860.940us | 17.52 | 17.52 |
| 3 | `concurrent-ordinary-16` | 16 | 4 | 4 | 2000 | 15741.69 | 513.889us | 1.142ms | 17.52 | 17.52 |
| 3 | `concurrent-pinned-64` | 64 | 4 | 4 | 2000 | 20065.89 | 478.511us | 903.000us | 17.52 | 17.52 |
| 3 | `concurrent-ordinary-64` | 64 | 4 | 4 | 2000 | 17306.09 | 547.262us | 1.028ms | 17.52 | 17.52 |
| 3 | `concurrent-pinned-256` | 256 | 4 | 4 | 2000 | 20899.82 | 428.657us | 782.210us | 17.52 | 17.52 |
| 3 | `concurrent-ordinary-256` | 256 | 4 | 4 | 2000 | 14560.11 | 634.989us | 1.062ms | 17.52 | 17.52 |
| 3 | `concurrent-pinned-512` | 512 | 4 | 4 | 2000 | 17920.70 | 519.289us | 1.300ms | 17.52 | 17.52 |
| 3 | `concurrent-ordinary-512` | 512 | 4 | 4 | 2000 | 23170.76 | 422.725us | 680.526us | 17.52 | 17.52 |
| 3 | `concurrent-pinned-65536` | 65536 | 4 | 4 | 2000 | 3011.15 | 3.469ms | 6.080ms | 17.52 | 17.52 |
| 3 | `concurrent-ordinary-65536` | 65536 | 4 | 4 | 2000 | 2841.30 | 3.719ms | 5.929ms | 17.52 | 17.24 |

**Limits:** these are workstation development-loop baselines on a shared host with background
load; no CPU pinning was used; each concurrent arm runs 4 connections × 4 in-flight on one shared
executor and the 1-pinned-carrier `ws-serve` server, with a batched send-then-receive workload
(not per-message interleaved send/receive) and single binary-frame payloads (65536 bytes uses the
64-bit extended length and reassembly across reads, with no fragmented-message sequence); the
measured values are never asserted in contracts; host metadata varies between runs and is
recorded from the run's own metadata lines.

**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes
first: any change to the `serveUpgrade` WebSocket upgrade route/handover or `UpgradeChannel`, the
WebSocket frame codec/handshake, the `WebSocketLeanin` client or `Socket` view, the
`TransportLeanin` client path/`openStream`/`takeover?`, the concurrent arm's
connection-task/executor-worker/scheduling path, or the next run on the leased reference gcloud
instance, whose figures replace these workstation baselines as the canonical rows (the
workstation figures remain recorded here as the development-loop baseline with this caveat).

## Paired workstation run: Dispatch mailbox LaneHandoff adoption and outbound mailbox revert (LeanIn v0.22.1)

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution beyond the paired numbers is claimed.

Construction: two same-session paired runs on the same host, with no CPU pinning
(`pinning=none`). The initial paired run (`2026-12-18T08:01:14Z` to `2026-12-18T08:01:45Z`)
measured arm A at base commit `83a423e3ad321f13e5a42c25b731d78f18943d02` against arm B at commit
`ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb`, whose production commits are
`954428dd745ed7669bc697e6dd7978187005622a` (the outbound `CommandMailbox` on LeanIn
`Runtime.LaneHandoff.Mpsc`) and `e3e20b3864fc9bf387c5535523516fcc1c87b101` (the dispatch mailbox
pool on `LeanIn.Runtime.LaneHandoff.Mpsc` with `SharedWake`). The reverted confirmation
(`2026-12-18T08:07:12Z` to `2026-12-18T08:07:36Z`) measured arm A at base
`83a423e3ad321f13e5a42c25b731d78f18943d02` against arm B at commit
`599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5`, which restores `TransportLeanin/H2/Outbound.lean` to
base bytes and keeps only the dispatch mailbox pool at `e3e20b3`. Both arms of both runs pin
LeanIn `cc6a4c3987580e1473dd51e3fe70974e92933d1b` (`v0.22.1`) and `sc_tls`
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`; each tree was exported outside the repository with
`git archive` and built with its own flake
(`nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'`).
Host facts from the driver metadata: `uname` `Linux 6.18.67` x86_64, CPU AMD Ryzen 9 7950X3D
16-Core Processor, `nproc=32`, governor `performance`, Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`.

The driver constructions: `h2-serve-4` runs `bench/scripts/run-paired-h2-serve-4.sh` with a fresh
`bench-serving --mode h2-serve --workers 4` server per run driven by
`h2load -n 4000 -p h2c -m 8 -c 4` on loopback, 3 measured rounds alternating A then B, and one
discard 1000-request warmup per arm. `h1-dispatched-mailbox` runs
`bench/scripts/run-paired-serving.sh --mode h1-dispatched-mailbox --workers 1` with a fresh server
per run under FIFO-held stdin driven by `h2load --h1 -n 4000 -c 4`, 5 measured rounds alternating
A then B, and one discard 1000-request warmup per arm; it exercises `Dispatch.Mailbox` through
`RequestMailbox.new`/`Mailbox.new` and not the outbound `CommandMailbox`. `bench-dispatcher` runs
`bench/scripts/run-paired-dispatcher.sh` with a fixed base-built `bench-serving --mode h2-serve`
peer per run and base-built versus after-built `bench-dispatcher --streams 200`, one discard
warmup plus two passes per arm in the order baseline pass 1, worker0-contention pass 1, baseline
pass 2, worker0-contention pass 2, over 3 paired rounds with tree order A then B, B then A, A
then B; it exercises the outbound `CommandMailbox` and not `Dispatch.Mailbox`. `h2-serve-4`
exercises the `serveH2` route's separate per-stream `Task.Sync.Channel` mailbox and neither
crossing. The host load average (`/proc/loadavg`, first field) is recorded before and after every
measured run: the initial session recorded 0.73-0.99 and the reverted session recorded 1.95-2.55
(2.55 for
`h2-serve-4`, 2.13–2.31 for `h1-dispatched-mailbox`, and 1.95–2.04 for the dispatcher rows). Raw
rounds and pass rows are shown below and never averaged; each headline is the median with
min–max, using the 3-round median for `h2-serve-4`, the 5-round median for
`h1-dispatched-mailbox`, and the 6-pass-row median (the midpoint of the two central values) per
dispatcher arm.

### Initial paired run: base `83a423e` versus `ba21375` (both mailbox crossings)

Headline: median req/s or streams/s with min–max, and the direction counts comparing arm B to arm
A. Rounds and pass rows are shown raw below and never averaged.

| Row | Arm A base median (min–max) | Arm B after median (min–max) | Direction and delta | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` (req/s) | 8825.72 (7033.85–9486.54) | 9448.67 (8897.95–9890.00) | B higher 3/3; +7.06% | `serveH2` h2c route, 4 carriers; `-p h2c -m 8`; neither swapped crossing |
| `h1-dispatched-mailbox` (req/s) | 6038.18 (5818.52–6475.59) | 6087.64 (5891.37–6579.29) | B lower 2/5, higher 3/5; +0.82% | `serveDispatched` `.mailbox`, 1 carrier, 1 mailbox capacity 64; `--h1`; `Dispatch.Mailbox` |
| `bench-dispatcher baseline` (streams/s) | 5635.39 (5040.06–6029.25) | 5355.00 (5102.26–5482.08) | B lower 4/6, higher 2/6; -4.98% | outbound `CommandMailbox`; fixed base-built `h2-serve` peer |
| `bench-dispatcher worker0-contention` (streams/s) | 635.87 (631.65–649.83) | 576.72 (541.31–593.43) | B lower 6/6, every B row below every A row; -9.30% | outbound `CommandMailbox` with calibrated parse-work saturator on the owner worker-0 pinned lane |

Initial headline medians with min-max and direction: initial `h2-serve-4` — Arm A median 8825.72
(7033.85-9486.54), Arm B median 9448.67 (8897.95-9890.00), B higher in 3/3 rounds, median +7.06%,
no regression. Initial `h1-dispatched-mailbox` — Arm A median 6038.18 (5818.52-6475.59), Arm B
median 6087.64 (5891.37-6579.29), B lower in 2/5 rounds and higher in 3/5, median +0.82%, no
consistent regression. Initial `bench-dispatcher` baseline — Arm A median 5635.39
(5040.06-6029.25), Arm B median 5355.00 (5102.26-5482.08), B lower in 4/6 pass-paired rows,
median -4.98%. Initial `bench-dispatcher` worker0-contention — Arm A median 635.87
(631.65-649.83), Arm B median 576.72 (541.31-593.43), B lower in 6/6 pass-paired rows, every B
row is below every A row, median -9.30%.

Per-round raw `h2-serve-4` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 9486.54 | 2.43ms | 6.17ms | 0.73 | 0.73 |
| 1 | B | 9890.00 | 2.36ms | 4.78ms | 0.73 | 0.73 |
| 2 | A | 8825.72 | 2.56ms | 7.91ms | 0.73 | 0.73 |
| 2 | B | 9448.67 | 2.33ms | 4.93ms | 0.73 | 0.83 |
| 3 | A | 7033.85 | 3.59ms | 10.01ms | 0.83 | 0.83 |
| 3 | B | 8897.95 | 2.62ms | 6.02ms | 0.83 | 0.83 |

Per-round raw `h1-dispatched-mailbox` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 6038.18 | 661us | 747us | 0.86 | 0.86 |
| 1 | B | 5891.37 | 672us | 784us | 0.86 | 0.86 |
| 2 | A | 5832.01 | 673us | 909us | 0.86 | 0.86 |
| 2 | B | 6072.82 | 652us | 899us | 0.86 | 0.86 |
| 3 | A | 6071.32 | 655us | 800us | 0.86 | 0.86 |
| 3 | B | 6378.46 | 620us | 793us | 0.86 | 0.87 |
| 4 | A | 6475.59 | 610us | 799us | 0.87 | 0.87 |
| 4 | B | 6087.64 | 649us | 848us | 0.87 | 0.87 |
| 5 | A | 5818.52 | 683us | 871us | 0.87 | 0.87 |
| 5 | B | 6579.29 | 587us | 796us | 0.87 | 0.87 |

Per-round raw `bench-dispatcher` baseline figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 5400.33 | 735.340us | 1.159ms | 0.82 | 0.82 |
| 1 | A | 2 | 5040.06 | 741.813us | 1.528ms | 0.82 | 0.82 |
| 1 | B | 1 | 5477.47 | 744.347us | 888.482us | 0.82 | 0.82 |
| 1 | B | 2 | 5482.08 | 735.140us | 948.065us | 0.82 | 0.82 |
| 2 | B | 1 | 5386.49 | 733.968us | 1.037ms | 0.82 | 0.99 |
| 2 | B | 2 | 5251.56 | 756.160us | 936.824us | 0.82 | 0.99 |
| 2 | A | 1 | 5674.29 | 672.621us | 1.058ms | 0.99 | 0.99 |
| 2 | A | 2 | 6029.25 | 636.422us | 911.717us | 0.99 | 0.99 |
| 3 | A | 1 | 5596.48 | 690.374us | 895.536us | 0.99 | 0.99 |
| 3 | A | 2 | 5848.80 | 682.350us | 904.222us | 0.99 | 0.99 |
| 3 | B | 1 | 5102.26 | 755.559us | 1.204ms | 0.99 | 0.99 |
| 3 | B | 2 | 5323.51 | 690.465us | 935.953us | 0.99 | 0.99 |

Per-round raw `bench-dispatcher` worker0-contention figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 634.89 | 6.244ms | 7.048ms | 0.82 | 0.82 |
| 1 | A | 2 | 636.85 | 6.189ms | 7.069ms | 0.82 | 0.82 |
| 1 | B | 1 | 593.43 | 6.625ms | 7.831ms | 0.82 | 0.82 |
| 1 | B | 2 | 588.41 | 6.803ms | 7.572ms | 0.82 | 0.82 |
| 2 | B | 1 | 560.05 | 7.076ms | 8.205ms | 0.82 | 0.99 |
| 2 | B | 2 | 541.31 | 7.221ms | 10.780ms | 0.82 | 0.99 |
| 2 | A | 1 | 644.99 | 6.137ms | 6.810ms | 0.99 | 0.99 |
| 2 | A | 2 | 631.65 | 6.314ms | 7.187ms | 0.99 | 0.99 |
| 3 | A | 1 | 633.71 | 6.233ms | 7.165ms | 0.99 | 0.99 |
| 3 | A | 2 | 649.83 | 6.105ms | 6.881ms | 0.99 | 0.99 |
| 3 | B | 1 | 583.05 | 6.819ms | 7.751ms | 0.99 | 0.99 |
| 3 | B | 2 | 570.40 | 6.996ms | 7.644ms | 0.99 | 0.99 |

**Outbound result and revert decision:** the initial paired run changed both mailbox crossings at
once, and the `bench-dispatcher` arm exercises only the outbound `CommandMailbox` over a fixed
base-built `h2-serve` peer (no `Dispatch.Mailbox` path), so the initial `bench-dispatcher`
regression belongs to the outbound `CommandMailbox` crossing, not `Dispatch.Mailbox`. The
outbound result is negative: `bench-dispatcher` baseline median 5635.39 -> 5355.00 streams/s
(-4.98%, B lower in 4/6 pass rows), and worker0-contention median 635.87 -> 576.72 streams/s
(-9.30%, B lower in 6/6 pass rows with non-overlapping ranges, every B row below every A row).
The outbound `CommandMailbox` crossing is therefore measured, rejected, and reverted at commit
`599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5`: the base hand-rolled `Std.Mutex`/`Std.Condvar`
bounded queue is restored, with no silent revert. The dispatch mailbox pool stays on LeanIn
`LaneHandoff.Mpsc` with `SharedWake`: the primary `h1-dispatched-mailbox` arm shows no consistent
regression (median 6038.18 to 6087.64 req/s (+0.82%, lower in 2/5 rounds)), `h2-serve-4` shows no
regression (median 8825.72 to 9448.67 req/s (+7.06%, B higher in 3/3)), and reverting
`Outbound.lean` cannot affect the dispatch mailbox path. The final framing is that the Dispatch
mailbox crossing is adopted and the outbound mailbox crossing is examined and rejected on
measurement and reverted. This is not both crossings adopted.

### Reverted confirmation: base `83a423e` versus `599814a` (dispatch mailbox crossing only)

Headline: median req/s or streams/s with min–max, and the direction counts comparing arm B to arm
A. Rounds and pass rows are shown raw below and never averaged.

| Row | Arm A base median (min–max) | Arm B reverted median (min–max) | Direction and delta | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` (req/s) | 10017.25 (9955.50–10244.85) | 9961.20 (7867.48–13281.14) | B lower 2/3, higher 1/3; -0.56% | `serveH2` h2c route, 4 carriers; `-p h2c -m 8`; neither swapped crossing |
| `h1-dispatched-mailbox` (req/s) | 6547.75 (5843.88–6803.74) | 6640.83 (6309.63–6674.21) | B lower 2/5, higher 3/5; +1.42% | `serveDispatched` `.mailbox`, 1 carrier, 1 mailbox capacity 64; `--h1`; `Dispatch.Mailbox` |
| `bench-dispatcher baseline` (streams/s) | 5664.60 (5364.71–6280.17) | 5785.89 (5510.86–6037.16) | B lower 3/6, higher 3/6; +2.14% | base hand-rolled outbound `CommandMailbox`; fixed base-built `h2-serve` peer |
| `bench-dispatcher worker0-contention` (streams/s) | 648.36 (637.41–670.03) | 663.17 (643.08–678.49) | B lower 1/6, higher 5/6; +2.28% | base hand-rolled outbound `CommandMailbox` with calibrated parse-work saturator on the owner worker-0 pinned lane |

Reverted headline medians with min-max and direction: reverted `h2-serve-4` — Arm A median
10017.25 (9955.50-10244.85), Arm B median 9961.20 (7867.48-13281.14), B lower in 2/3 rounds,
median -0.56%, noise, not a regression. Reverted `h1-dispatched-mailbox` — Arm A median 6547.75
(5843.88-6803.74), Arm B median 6640.83 (6309.63-6674.21), B lower in 2/5 rounds and higher in
3/5, median +1.42%, no consistent regression. Reverted `bench-dispatcher` baseline — Arm A median
5664.60 (5364.71-6280.17), Arm B median 5785.89 (5510.86-6037.16), median +2.14%, restored to the
base range. Reverted `bench-dispatcher` worker0-contention — Arm A median 648.36 (637.41-670.03),
Arm B median 663.17 (643.08-678.49), median +2.28%, restored to the base range.

Per-round raw `h2-serve-4` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 10244.85 | 2.27ms | 4.63ms | 2.55 | 2.55 |
| 1 | B | 13281.14 | 2.33ms | 3.35ms | 2.55 | 2.55 |
| 2 | A | 9955.50 | 2.32ms | 6.97ms | 2.55 | 2.55 |
| 2 | B | 7867.48 | 3.53ms | 6.02ms | 2.55 | 2.55 |
| 3 | A | 10017.25 | 2.36ms | 4.59ms | 2.55 | 2.55 |
| 3 | B | 9961.20 | 3.15ms | 4.68ms | 2.55 | 2.55 |

Per-round raw `h1-dispatched-mailbox` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 6547.75 | 606us | 761us | 2.31 | 2.31 |
| 1 | B | 6309.63 | 638us | 744us | 2.31 | 2.31 |
| 2 | A | 5843.88 | 675us | 868us | 2.31 | 2.31 |
| 2 | B | 6674.21 | 596us | 673us | 2.31 | 2.31 |
| 3 | A | 6172.69 | 638us | 821us | 2.31 | 2.31 |
| 3 | B | 6667.49 | 588us | 773us | 2.13 | 2.13 |
| 4 | A | 6803.74 | 574us | 726us | 2.13 | 2.13 |
| 4 | B | 6640.83 | 599us | 686us | 2.13 | 2.13 |
| 5 | A | 6564.45 | 608us | 691us | 2.13 | 2.13 |
| 5 | B | 6600.34 | 589us | 732us | 2.13 | 2.13 |

Per-round raw `bench-dispatcher` baseline figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 5937.76 | 673.874us | 830.242us | 2.04 | 2.04 |
| 1 | A | 2 | 6280.17 | 622.657us | 765.949us | 2.04 | 2.04 |
| 1 | B | 1 | 5613.90 | 690.545us | 870.088us | 2.04 | 1.95 |
| 1 | B | 2 | 5852.39 | 666.199us | 933.088us | 2.04 | 1.95 |
| 2 | B | 1 | 5886.84 | 664.827us | 863.285us | 1.95 | 1.95 |
| 2 | B | 2 | 6037.16 | 664.125us | 851.182us | 1.95 | 1.95 |
| 2 | A | 1 | 5453.17 | 737.686us | 871.991us | 1.95 | 1.95 |
| 2 | A | 2 | 5364.71 | 728.388us | 1.058ms | 1.95 | 1.95 |
| 3 | A | 1 | 5647.64 | 718.860us | 862.905us | 1.95 | 1.95 |
| 3 | A | 2 | 5681.57 | 700.595us | 919.081us | 1.95 | 1.95 |
| 3 | B | 1 | 5719.39 | 684.454us | 888.653us | 1.95 | 1.95 |
| 3 | B | 2 | 5510.86 | 728.688us | 887.331us | 1.95 | 1.95 |

Per-round raw `bench-dispatcher` worker0-contention figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 641.03 | 6.060ms | 6.803ms | 2.04 | 2.04 |
| 1 | A | 2 | 653.89 | 6.094ms | 6.705ms | 2.04 | 2.04 |
| 1 | B | 1 | 659.85 | 6.035ms | 6.738ms | 2.04 | 1.95 |
| 1 | B | 2 | 663.95 | 6.024ms | 6.559ms | 2.04 | 1.95 |
| 2 | B | 1 | 662.39 | 6.047ms | 6.598ms | 1.95 | 1.95 |
| 2 | B | 2 | 667.50 | 5.929ms | 6.601ms | 1.95 | 1.95 |
| 2 | A | 1 | 658.35 | 6.008ms | 6.724ms | 1.95 | 1.95 |
| 2 | A | 2 | 670.03 | 5.952ms | 6.688ms | 1.95 | 1.95 |
| 3 | A | 1 | 637.41 | 6.278ms | 7.187ms | 1.95 | 1.95 |
| 3 | A | 2 | 642.82 | 6.181ms | 6.925ms | 1.95 | 1.95 |
| 3 | B | 1 | 678.49 | 5.848ms | 6.530ms | 1.95 | 1.95 |
| 3 | B | 2 | 643.08 | 6.177ms | 6.623ms | 1.95 | 1.95 |

**Reverted confirmation:** with only the dispatch mailbox pool retained, the dispatcher rows
return to the base range: baseline median 5664.60 -> 5785.89 streams/s (+2.14%, B lower in 3/6 and
higher in 3/6 pass rows, overlapping ranges) and worker0-contention median 648.36 -> 663.17
streams/s (+2.28%, B lower in 1/6 and higher in 5/6 pass rows, overlapping ranges), where the
earlier regression is absent. `h1-dispatched-mailbox` shows no consistent regression (median
6547.75 -> 6640.83 req/s, +1.42%, B lower in 2/5 rounds and higher in 3/5 with overlapping
ranges), and `h2-serve-4` is within noise (median 10017.25 -> 9961.20 req/s, -0.56%, B lower in
2/3 rounds and higher in 1/3, with B ranging 7867.48–13281.14). The final result is that the
dispatch mailbox crossing is adopted and the outbound mailbox crossing is examined and rejected on
measurement.

**Limits:** these are workstation development-loop baselines on a shared host with background
load (initial session 0.73-0.99; reverted session 1.95-2.55) and ambient noise; no CPU pinning
was used. In the initial paired run the two arms differ in both mailbox crossings at once and no
isolated one-crossing tree was measured, so the attribution of the dispatcher regression to the
outbound `CommandMailbox` rests on the code-path coverage above and the fixed base-built peer,
not on a factorial arm. The reverted confirmation removes only the outbound crossing and confirms
the attribution, but it ran in a separate later session at higher load. Samples are small: 3
`h2-serve-4` rounds, 5 `h1-dispatched-mailbox` rounds, and 6 pass rows per dispatcher arm across 3
rounds; the `h1-dispatched-mailbox` ranges overlap substantially in both runs, the reverted
`h2-serve-4` arm B range is wide, and the initial dispatcher baseline direction is not uniform
across rounds (B higher in both passes of round 1 and lower in both passes of rounds 2 and 3)
while the initial worker0-contention direction is uniform (6/6 with non-overlapping ranges). The
direction of the reverted `h2-serve-4` delta has no causal attribution. No cross-run causal
attribution beyond the paired numbers is claimed, the canonical reference-instance rows and
historical sections above are unchanged, and these values are development-loop baselines never
asserted in contracts.

**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes
first: any change to `packages/transport-leanin/TransportLeanin/H2/Outbound.lean`,
`packages/http-server-leanin/HttpServerLeanin/Dispatch.lean`, or their LeanIn runtime/wake
dependencies; or the next run on the leased reference gcloud instance, whose figures replace these
workstation baselines as the canonical rows (the workstation figures remain recorded here as the
development-loop baseline with this caveat). The Dispatch mailbox shape decision is re-evaluated
from the paired h1-dispatched-mailbox arm and the attributed guard arms whenever either crossing
changes.

## Paired workstation run: h2-serve-4 writer-bridge collapse (LeanIn v0.23.0)

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution beyond the paired numbers is claimed.

Construction: one same-session paired run on the same host, with no CPU pinning (`pinning=none`),
recorded at `2026-12-18T11:05:12Z`. Arm A is the exported W14 tree at commit
`587c848c684f129cf5158fe36364cf8062710f08` with LeanIn pin
`65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`, persistent owner-lane `Pinned` writer
child over a bounded FIFO channel); arm B is the collapsed tree at commit
`ade73e68ec12d529dbee3fcff2f5af59dd8d08df` with LeanIn pin
`60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`, writer child and handoff path retired;
`PinnedConn.sendAsync`/`sendAllAsync` awaited from the compiled connection machine). Both arms pin
`sc_tls` `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` (`v0.7.0`); each tree was exported outside the
repository with `git archive` and built with its own flake after materializing its own manifest
pin (`nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving'`). Host facts
from the driver metadata: `uname` `Linux 6.18.67` x86_64, CPU AMD Ryzen 9 7950X3D 16-Core
Processor, `nproc=32`, governor `performance`, Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), `h2load nghttp2/1.70.0`. The driver
(`bench/scripts/run-paired-h2-serve-4.sh`) runs a fresh
`bench-serving --mode h2-serve --workers 4` server per run driven by
`h2load -n 4000 -p h2c -m 8 -c 4` on loopback, one discard 1000-request warmup per arm, then 10
measured rounds alternating A then B; the host load average (`/proc/loadavg`, first field) was
recorded before and after every measured run and was high throughout the session
(load_before/load_after 10.60-14.63 on a shared host). Rounds are shown raw below and never
averaged; the headline is the median across the 10 rounds (the midpoint of the two central
values) with min–max. The tree B delta includes the LeanIn `v0.21.0` -> `v0.23.0` pin move
alongside the H2 writer-bridge collapse; these are workstation development-loop baselines whose
values are never asserted.

Headline: median req/s with min–max, and the direction counts comparing arm B to arm A. Rounds are
shown raw below and never averaged.

| Row | Arm A W14 median (min–max) | Arm B collapsed median (min–max) | Direction and delta | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` (req/s) | 4634.765 (3661.76–7195.40) | 7036.10 (5471.62–8206.90) | B higher 9/10, lower 1/10; +51.81% | `serveH2` h2c route, 4 carriers; `-p h2c -m 8`; persistent writer child retired to awaited `sendAsync`/`sendAllAsync` plus LeanIn `v0.21.0` -> `v0.23.0` |

Headline medians with min-max and direction: Arm A median 4634.765 (3661.76-7195.40), Arm B
median 7036.10 (5471.62-8206.90), B higher in 9/10 rounds and lower in 1/10 (round 10 B lower),
median +51.81%.

Per-round raw `h2-serve-4` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 5467.03 | 4.48ms | 10.68ms | 10.60 | 10.60 |
| 1 | B | 7094.39 | 3.37ms | 8.05ms | 10.60 | 10.60 |
| 2 | A | 4099.76 | 6.56ms | 14.07ms | 10.60 | 11.27 |
| 2 | B | 8206.90 | 3.72ms | 6.43ms | 11.27 | 11.27 |
| 3 | A | 4246.42 | 6.75ms | 13.07ms | 11.27 | 11.27 |
| 3 | B | 6752.24 | 4.45ms | 7.89ms | 11.27 | 11.27 |
| 4 | A | 4885.32 | 5.10ms | 11.93ms | 11.27 | 11.27 |
| 4 | B | 6977.81 | 4.38ms | 7.46ms | 11.57 | 11.57 |
| 5 | A | 4384.21 | 5.46ms | 15.24ms | 11.57 | 11.57 |
| 5 | B | 7439.37 | 3.23ms | 7.77ms | 11.57 | 11.57 |
| 6 | A | 6294.02 | 3.75ms | 9.59ms | 11.57 | 11.57 |
| 6 | B | 7859.92 | 3.20ms | 6.58ms | 11.57 | 11.57 |
| 7 | A | 3661.76 | 7.11ms | 27.80ms | 11.57 | 14.17 |
| 7 | B | 5851.84 | 4.48ms | 9.40ms | 14.17 | 14.17 |
| 8 | A | 5291.05 | 5.91ms | 10.57ms | 14.17 | 14.17 |
| 8 | B | 5471.62 | 5.82ms | 8.96ms | 14.17 | 14.17 |
| 9 | A | 4003.40 | 6.48ms | 13.46ms | 14.17 | 14.17 |
| 9 | B | 6769.48 | 3.81ms | 9.59ms | 14.17 | 14.63 |
| 10 | A | 7195.40 | 3.12ms | 6.31ms | 14.63 | 14.63 |
| 10 | B | 7126.95 | 3.31ms | 7.73ms | 14.63 | 14.63 |

**Clean runs:** all 20 measured runs completed 4000 succeeded with 0 failed, 0 errored and 0
timeout, and server exit 0. Arm B's 10 measured `workers=4` runs are 10 consecutive clean runs. On
the final collapsed bytes, the 40/40 multi-carrier reproduction (`workers=1`, `workers=2`,
`workers=4`, and `workers=8` ran 10 consecutive fresh server processes with FIFO-held stdin under
`timeout --kill-after=1s 10s h2load -n 200 -p h2c -m 8 -c 4`) was 40/40 clean (200 succeeded, 0
failed, 0 errored, 0 timeout, server exit 0); its `workers=4` ten runs cover the `>=10`
consecutive clean runs bar.

**Limits:** these are workstation development-loop numbers on a shared host with background load
(load_before/load_after 10.60-14.63 throughout the session) and ambient noise; no CPU pinning was
used. The paired session has 10 measured rounds per arm and each median is the midpoint of the two
central values; rounds are shown raw and are never averaged. Tree B's median delta includes the
LeanIn `v0.21.0` -> `v0.23.0` pin move alongside the H2 writer-bridge collapse, so no causal
attribution beyond these paired numbers is claimed for the collapse alone or for the pin move
separately. The canonical reference-instance rows and historical sections above are unchanged,
and these values are development-loop baselines never asserted in contracts.

**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes
first: any change to `packages/http-server-leanin/HttpServerLeanin/H2.lean` or the `serveH2` route,
or their LeanIn runtime dependency; or the next run on the leased reference gcloud instance,
whose figures replace these workstation baselines as the canonical rows (the workstation figures
remain recorded here as the development-loop baseline with this caveat).

## Paired workstation run: outbound CommandMailbox LaneHandoff wake path (LeanIn v0.23.0)

This is a workstation development-loop run, carrying the caveat: these are workstation
development-loop baselines; canonical figures come from the leased reference instance. The
canonical reference-instance rows and the historical sections above are unchanged; no cross-run
causal attribution beyond the paired numbers is claimed.

Construction: same-session paired runs on the same host, with no CPU pinning (`pinning=none`),
recorded at `2026-12-18T16:44:58Z` for the dispatcher pair and at `2026-12-18T16:43:50Z` and
`2026-12-18T16:44:00Z` for the guard runs. Arm A is the base tree at commit
`0a6aff1ac51929781a62809c5b51fc71c39e4638`; arm B is commit
`8d792e64bd8b7317572a7424904734a4f15c26b7`, which reworks the outbound `CommandMailbox` wake
path: a `LeanIn.Runtime.LaneHandoff.Mpsc` data ring of capacity 64 beside a capacity-1 control
ring carrying the outstanding read arm's typed outcome, a `PinnedConn.attachWake` registration
handed to `Mpsc.attachOwner` for owner-lane wake delivery, and a lane wait through
`PinnedConn.awaitLeaf` running `Mpsc.awaitOwner`; the per-drain `Task.Join` wake cell, the
per-read join cell, and the `Runtime.select` read/wake park are removed. Both arms pin LeanIn
`60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`) and `sc_tls`
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` (`v0.7.0`), and each tree was built with its own
flake (`nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'`). Host facts from the driver metadata: `uname` `Linux 6.18.67` x86_64, CPU AMD
Ryzen 9 7950X3D 16-Core Processor, `nproc=32`, governor `performance`, Lean `4.35.0` (commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`). The driver constructions: `bench-dispatcher` runs
`bench/scripts/run-paired-dispatcher.sh` with a fixed base-built `bench-serving --mode h2-serve`
peer per run and base-built versus after-built `bench-dispatcher --streams 200`, one discard
warmup plus two passes per arm in the order baseline pass 1, worker0-contention pass 1, baseline
pass 2, worker0-contention pass 2, over 10 paired rounds with tree order alternating A then B, B
then A; it exercises the outbound `CommandMailbox` and not `Dispatch.Mailbox`. `h2-serve-4` runs
`bench/scripts/run-paired-h2-serve-4.sh` with a fresh `bench-serving --mode h2-serve --workers 4`
server per run driven by `h2load -n 4000 -p h2c -m 8 -c 4` on loopback, 3 measured rounds
alternating A then B, and one discard 1000-request warmup per arm; it exercises neither mailbox
crossing. `h1-dispatched-mailbox` runs `bench/scripts/run-paired-serving.sh --mode h1-dispatched-mailbox --workers 1` with a fresh server per run under FIFO-held stdin driven by
`h2load --h1 -n 4000 -c 4`, 5 measured rounds alternating A then B, and one discard 1000-request
warmup per arm; it exercises `Dispatch.Mailbox` and not the outbound `CommandMailbox`. The host
load average (`/proc/loadavg`, first field) was recorded before and after every measured run:
12.93-15.14 for the dispatcher pair, 18.56-18.76 for the `h2-serve-4` guard, and 17.62-18.46 for
the `h1-dispatched-mailbox` guard. Raw rounds and pass rows are shown below and never averaged;
the dispatcher headline is the 20-pass-row median per arm (the midpoint of the two central
values), the `h2-serve-4` headline is the 3-round median, and the `h1-dispatched-mailbox`
headline is the 5-round median.

Headline: median req/s or streams/s with min-max, and the direction counts comparing arm B to
arm A. Rounds and pass rows are shown raw below and never averaged.

| Row | Arm A base median (min-max) | Arm B after median (min-max) | Direction and delta | Construction delta |
| --- | --- | --- | --- | --- |
| `h2-serve-4` (req/s) | 5552.63 (3877.27-6223.49) | 7116.74 (6283.31-7404.76) | B higher 3/3; +28.17% | `serveH2` h2c route, 4 carriers; `-p h2c -m 8`; neither mailbox crossing; guard only |
| `h1-dispatched-mailbox` (req/s) | 5546.67 (3648.73-5845.68) | 5673.20 (4200.26-6297.04) | B higher 3/5, lower 2/5; +2.28% | `serveDispatched` `.mailbox`, 1 carrier, 1 mailbox capacity 64; `--h1`; `Dispatch.Mailbox` unchanged |
| `bench-dispatcher baseline` (streams/s) | 5492.42 (3891.74-5994.18) | 5613.73 (4306.97-6154.04) | B higher 11/20, lower 9/20; +2.21% | outbound `CommandMailbox`; fixed base-built `h2-serve` peer |
| `bench-dispatcher worker0-contention` (streams/s) | 597.81 (543.52-635.81) | 703.68 (627.14-737.67) | B higher 20/20; +17.71% | outbound `CommandMailbox` with calibrated parse-work saturator on the owner worker-0 pinned lane |

Headline medians with min-max and direction: `h2-serve-4` — arm A median 5552.63
(3877.27-6223.49), arm B median 7116.74 (6283.31-7404.76), B higher in 3/3 rounds, median
+28.17%; the route exercises neither mailbox crossing, so no causal attribution beyond the
paired numbers is claimed. `h1-dispatched-mailbox` — arm A median 5546.67 (3648.73-5845.68), arm
B median 5673.20 (4200.26-6297.04), B higher in 3/5 rounds and lower in 2/5, median +2.28%, with
overlapping ranges; the dispatch mailbox pool is unchanged and the guard shows no consistent
regression. `bench-dispatcher baseline` — arm A median 5492.42 (3891.74-5994.18), arm B median
5613.73 (4306.97-6154.04), B higher in 11/20 pass-paired rows and lower in 9/20, median +2.21%,
with overlapping ranges; the baseline arm is flat-to-slightly-positive. `bench-dispatcher worker0-contention` — arm A median 597.81 (543.52-635.81), arm B median 703.68
(627.14-737.67), B higher in 20/20 pass-paired rows, median +17.71%; only one arm A row (635.81)
lies above one arm B row (627.14).

**Outbound wake-path decision:** The Mpsc owner-wake design is adopted on the paired measurement. The
`bench-dispatcher` arm exercises only the outbound `CommandMailbox` over a fixed base-built
`h2-serve` peer (no `Dispatch.Mailbox` path), so the 20/20 worker0-contention improvement
(+17.71%) and the flat-to-slightly-positive baseline (+2.21%, 11/20 rows higher) belong to the
outbound wake-path change. The guard arms show the unchanged dispatch mailbox pool within noise
(+2.28%, B higher 3/5) and the untouched `h2-serve-4` route higher (3/3, no causal attribution).
The earlier `Mpsc` + wake-bridge attempt recorded in the section above regressed the dispatcher
because its extra bridge hop and per-park join/cell churn cost more than the removed hand-rolled
mailbox; this design delivers owner work through the queue's own arm bit and `awaitOwner` path
and moves the single outstanding read outcome into the control ring, removing the per-drain and
per-read join allocations and the `Runtime.select` park. No consistent regression appears on
either outbound arm or either guard, so the design is accepted.

**Limits:** these are workstation development-loop baselines on a shared host with background
load (dispatcher load_before/load_after 12.93-15.14; `h2-serve-4` 18.56-18.76;
`h1-dispatched-mailbox` 17.62-18.46) and ambient noise; no CPU pinning was used. Two earlier
3-round dispatcher sessions on the same host under load 16.98-18.27 produced mixed baseline rows
(medians -6.23% and -5.05%, B lower in 4/6 and 5/6 pass rows) while the worker0-contention arm
improved in both (+17.25% with B higher 5/6, and +12.72% with B higher 6/6); two 5-round sessions
produced baseline +9.60% (B higher 7/10) and +2.42% (B higher 7/10) and contention +15.46% (B
higher 10/10) and +17.29% (B higher 9/10). The 10-round confirmation recorded here is the primary
construction for the decision; the earlier sessions expose shared-host load variance on the
baseline arm while worker0-contention improves consistently. The `h2-serve-4` guard's wide arm A
range and +28.17% delta carry no causal attribution because the route executes neither mailbox
path; the `h1-dispatched-mailbox` ranges overlap substantially and the dispatch pool is
unchanged. The canonical reference-instance rows and historical sections above are unchanged,
and these values are development-loop baselines never asserted in contracts.

**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes
first: any change to `packages/transport-leanin/TransportLeanin/H2/Outbound.lean` or its LeanIn
runtime/wake dependencies; or the next run on the leased reference gcloud instance, whose
figures replace these workstation baselines as the canonical rows (the workstation figures
remain recorded here as the development-loop baseline with this caveat). The outbound wake-path
shape decision is re-evaluated from the paired `bench-dispatcher` baseline and
worker0-contention arms alongside the `h1-dispatched-mailbox` and `h2-serve-4` guards whenever
the outbound crossing or its wake dependencies change.

Per-round raw `bench-dispatcher` baseline figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 5994.18 | 647.244us | 912.268us | 15.14 | 14.33 |
| 1 | A | 2 | 5634.74 | 690.256us | 1.024ms | 15.14 | 14.33 |
| 1 | B | 1 | 6154.04 | 627.846us | 848.717us | 14.33 | 14.33 |
| 1 | B | 2 | 5757.40 | 691.498us | 878.714us | 14.33 | 14.33 |
| 2 | B | 1 | 5860.18 | 685.556us | 904.623us | 14.33 | 14.33 |
| 2 | B | 2 | 6063.36 | 644.699us | 836.333us | 14.33 | 14.33 |
| 2 | A | 1 | 5309.60 | 721.756us | 1.188ms | 14.33 | 14.33 |
| 2 | A | 2 | 4996.58 | 792.019us | 1.276ms | 14.33 | 14.33 |
| 3 | A | 1 | 5378.72 | 733.337us | 1.052ms | 14.33 | 14.33 |
| 3 | A | 2 | 3891.74 | 833.007us | 4.612ms | 14.33 | 14.33 |
| 3 | B | 1 | 4521.20 | 834.880us | 1.549ms | 14.33 | 14.54 |
| 3 | B | 2 | 4651.48 | 780.698us | 1.427ms | 14.33 | 14.54 |
| 4 | B | 1 | 5361.64 | 705.744us | 1.157ms | 14.54 | 14.54 |
| 4 | B | 2 | 4306.97 | 801.156us | 4.096ms | 14.54 | 14.54 |
| 4 | A | 1 | 5543.92 | 682.530us | 1.469ms | 14.54 | 14.54 |
| 4 | A | 2 | 5878.54 | 671.439us | 956.202us | 14.54 | 14.54 |
| 5 | A | 1 | 5369.03 | 735.371us | 1.044ms | 14.54 | 14.54 |
| 5 | A | 2 | 5466.07 | 696.537us | 1.092ms | 14.54 | 14.54 |
| 5 | B | 1 | 5166.21 | 736.633us | 1.161ms | 14.54 | 14.54 |
| 5 | B | 2 | 5424.60 | 698.571us | 1.103ms | 14.54 | 14.54 |
| 6 | B | 1 | 5910.19 | 669.646us | 826.976us | 13.62 | 13.62 |
| 6 | B | 2 | 6004.51 | 664.717us | 862.593us | 13.62 | 13.62 |
| 6 | A | 1 | 5418.73 | 697.459us | 1.481ms | 13.62 | 13.62 |
| 6 | A | 2 | 5707.23 | 666.039us | 1.670ms | 13.62 | 13.62 |
| 7 | A | 1 | 5112.38 | 757.713us | 1.147ms | 13.62 | 13.62 |
| 7 | A | 2 | 5286.29 | 720.934us | 1.138ms | 13.62 | 13.62 |
| 7 | B | 1 | 5960.93 | 654.007us | 947.225us | 13.62 | 13.62 |
| 7 | B | 2 | 5715.73 | 693.521us | 1.059ms | 13.62 | 13.62 |
| 8 | B | 1 | 5259.43 | 734.089us | 1.083ms | 13.62 | 13.62 |
| 8 | B | 2 | 5562.25 | 691.087us | 1.160ms | 13.62 | 13.62 |
| 8 | A | 1 | 5527.78 | 694.182us | 1.268ms | 13.62 | 12.93 |
| 8 | A | 2 | 5681.52 | 687.881us | 1.063ms | 13.62 | 12.93 |
| 9 | A | 1 | 5471.87 | 714.792us | 1.074ms | 12.93 | 12.93 |
| 9 | A | 2 | 5540.57 | 704.762us | 966.041us | 12.93 | 12.93 |
| 9 | B | 1 | 5684.20 | 683.302us | 1.083ms | 12.93 | 12.93 |
| 9 | B | 2 | 4925.90 | 754.267us | 1.374ms | 12.93 | 12.93 |
| 10 | B | 1 | 5665.20 | 681.609us | 1.140ms | 12.93 | 12.93 |
| 10 | B | 2 | 5332.40 | 730.081us | 1.129ms | 12.93 | 12.93 |
| 10 | A | 1 | 5512.98 | 711.857us | 1.024ms | 12.93 | 12.93 |
| 10 | A | 2 | 5621.64 | 656.561us | 2.595ms | 12.93 | 12.93 |

Per-round raw `bench-dispatcher` worker0-contention figures bound to the same runs:

| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1 | 635.81 | 6.278ms | 6.838ms | 15.14 | 14.33 |
| 1 | A | 2 | 607.21 | 6.519ms | 7.134ms | 15.14 | 14.33 |
| 1 | B | 1 | 701.44 | 5.665ms | 7.115ms | 14.33 | 14.33 |
| 1 | B | 2 | 692.42 | 5.741ms | 6.252ms | 14.33 | 14.33 |
| 2 | B | 1 | 706.07 | 5.566ms | 7.031ms | 14.33 | 14.33 |
| 2 | B | 2 | 708.18 | 5.639ms | 7.619ms | 14.33 | 14.33 |
| 2 | A | 1 | 595.61 | 6.616ms | 7.780ms | 14.33 | 14.33 |
| 2 | A | 2 | 586.10 | 6.694ms | 8.971ms | 14.33 | 14.33 |
| 3 | A | 1 | 552.50 | 6.940ms | 10.349ms | 14.33 | 14.33 |
| 3 | A | 2 | 543.52 | 7.107ms | 9.758ms | 14.33 | 14.33 |
| 3 | B | 1 | 635.41 | 6.074ms | 8.573ms | 14.33 | 14.54 |
| 3 | B | 2 | 627.14 | 6.213ms | 9.394ms | 14.33 | 14.54 |
| 4 | B | 1 | 697.68 | 5.694ms | 6.305ms | 14.54 | 14.54 |
| 4 | B | 2 | 663.15 | 5.788ms | 7.830ms | 14.54 | 14.54 |
| 4 | A | 1 | 604.12 | 6.481ms | 7.798ms | 14.54 | 14.54 |
| 4 | A | 2 | 589.13 | 6.703ms | 9.082ms | 14.54 | 14.54 |
| 5 | A | 1 | 586.30 | 6.636ms | 8.653ms | 14.54 | 14.54 |
| 5 | A | 2 | 611.12 | 6.417ms | 8.551ms | 14.54 | 14.54 |
| 5 | B | 1 | 710.99 | 5.500ms | 6.755ms | 14.54 | 14.54 |
| 5 | B | 2 | 703.32 | 5.546ms | 6.652ms | 14.54 | 14.54 |
| 6 | B | 1 | 721.52 | 5.512ms | 6.127ms | 13.62 | 13.62 |
| 6 | B | 2 | 685.89 | 5.598ms | 9.214ms | 13.62 | 13.62 |
| 6 | A | 1 | 616.81 | 6.365ms | 7.498ms | 13.62 | 13.62 |
| 6 | A | 2 | 618.73 | 6.414ms | 6.920ms | 13.62 | 13.62 |
| 7 | A | 1 | 620.51 | 6.367ms | 7.484ms | 13.62 | 13.62 |
| 7 | A | 2 | 609.26 | 6.432ms | 7.534ms | 13.62 | 13.62 |
| 7 | B | 1 | 686.22 | 5.528ms | 8.940ms | 13.62 | 13.62 |
| 7 | B | 2 | 716.52 | 5.446ms | 7.867ms | 13.62 | 13.62 |
| 8 | B | 1 | 714.86 | 5.404ms | 7.758ms | 13.62 | 13.62 |
| 8 | B | 2 | 705.07 | 5.558ms | 6.559ms | 13.62 | 13.62 |
| 8 | A | 1 | 586.04 | 6.802ms | 7.873ms | 13.62 | 12.93 |
| 8 | A | 2 | 597.63 | 6.503ms | 8.192ms | 13.62 | 12.93 |
| 9 | A | 1 | 582.74 | 6.800ms | 9.182ms | 12.93 | 12.93 |
| 9 | A | 2 | 589.09 | 6.771ms | 7.508ms | 12.93 | 12.93 |
| 9 | B | 1 | 704.05 | 5.637ms | 7.249ms | 12.93 | 12.93 |
| 9 | B | 2 | 693.35 | 5.569ms | 7.702ms | 12.93 | 12.93 |
| 10 | B | 1 | 737.67 | 5.358ms | 6.443ms | 12.93 | 12.93 |
| 10 | B | 2 | 718.04 | 5.443ms | 7.080ms | 12.93 | 12.93 |
| 10 | A | 1 | 607.31 | 6.471ms | 7.289ms | 12.93 | 12.93 |
| 10 | A | 2 | 597.98 | 6.462ms | 7.933ms | 12.93 | 12.93 |

Per-round raw `h2-serve-4` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 5552.63 | 3.80ms | 19.31ms | 18.56 | 18.56 |
| 1 | B | 6283.31 | 3.86ms | 9.88ms | 18.56 | 18.56 |
| 2 | A | 6223.49 | 3.82ms | 10.31ms | 18.56 | 18.76 |
| 2 | B | 7116.74 | 3.34ms | 10.22ms | 18.76 | 18.76 |
| 3 | A | 3877.27 | 6.08ms | 24.44ms | 18.76 | 18.76 |
| 3 | B | 7404.76 | 3.25ms | 8.62ms | 18.76 | 18.76 |

Per-round raw `h1-dispatched-mailbox` figures bound to the same runs:

| Round | Arm | req/s | p50 | p99 | Load before | Load after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 5845.68 | 662us | 1.13ms | 18.46 | 18.46 |
| 1 | B | 5673.20 | 682us | 1.04ms | 18.46 | 18.46 |
| 2 | A | 5546.67 | 706us | 958us | 18.46 | 17.62 |
| 2 | B | 5884.29 | 681us | 947us | 17.62 | 17.62 |
| 3 | A | 5614.45 | 675us | 1.21ms | 17.62 | 17.62 |
| 3 | B | 6297.04 | 608us | 914us | 17.62 | 17.62 |
| 4 | A | 5467.57 | 712us | 1.11ms | 17.62 | 17.62 |
| 4 | B | 4200.26 | 751us | 2.97ms | 17.62 | 17.62 |
| 5 | A | 3648.73 | 894us | 3.64ms | 17.81 | 17.81 |
| 5 | B | 4340.94 | 864us | 2.04ms | 17.81 | 17.81 |

## Recorded workstation development-loop H1 fast-path adoption (LeanIn v0.25.0)

A same-host before/after callgrind comparison of the two H1 serving arms at the LeanIn `v0.25.0`
pin, recorded on 2026-12-18 from the #150 H1 verification fixture. The before tree is the item's
base commit `b6baef65a4f5a303dd19420b19807642d16de4d3` with LeanIn `v0.23.0`
(`60324d8bd10a4fc0bfa0fd84263dd098b84b6a16`), exported with `git archive` to a temporary
directory outside the repository and built there with its own flake; the after tree is the
worktree at commit `bdcf89e40049ad6b513270bb4a51acdf4654fc50` with LeanIn `v0.25.0`
(`b79cb0d482c651a50b30d4999c8f9fa90b429cb0`) and `sc_tls` `v0.7.0`
(`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`), built in place. The after tree's `serveShared`
route runs on LeanIn's single-owner direct route and schedules its compiled connection body on
worker 0's pinned lane; the H1 compatibility route keeps its compiled loop and uses the pinned
LeanIn VM no-scope path. The measured tree is the code state at `bdcf89e`; documentation edits
made after that commit do not alter the bench binaries or their sources.

Construction and host metadata, as printed by the fixture driver: `uname` `Linux 6.18.68`,
`nproc` 32, `cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor`, `governor=performance`, Lean
`4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), valgrind `3.27.1`, Node `v24.21.0`,
`server_cpu=2`, `client_cpu=3`, `pinning=taskset -c 2 server; taskset -c 3 client (disjoint)`,
`requests=200`, `path=/bench`, `valgrind_version=valgrind-3.27.1`; the server binaries are
`server_bin=bench/.lake/build/bin/bench-serving` for `h1-shared` and
`server_bin=bench/.lake/build/bin/bench-h1-compat` for `h1-compat`, with profiles
`profile=bench/results/h1-callgrind/callgrind.h1-shared.out` and
`profile=bench/results/h1-callgrind/callgrind.h1-compat.out`. The host load average
(`/proc/loadavg`) was 11.78 17.45 21.96 before the before runs, 9.51 15.91 21.16 between the
before and after runs, and 7.10 14.29 20.33 after the after runs. The four run timestamps were
`2026-12-18T23:14:26Z` (before `h1-shared`), `2026-12-18T23:14:34Z` (before `h1-compat`),
`2026-12-18T23:14:59Z` (after `h1-shared`), and `2026-12-18T23:15:28Z` (after `h1-compat`).
Each profile starts from server startup with `--instr-atstart=no`; instrumentation is on only
from `callgrind_control -i on` before `GO` until `callgrind_control -i off` after the client's
`DONE requests=200 completed=200 errors=0` row is validated while the connection remains open,
so connection setup and shutdown are excluded. The after profile's raw rows were printed by the
same summarizer as the before profile.

Exact commands, run from the respective repository root through the flake:

```bash
# Before tree (git archive b6baef65a4f5a303dd19420b19807642d16de4d3 extracted outside the repository)
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat

# After tree (worktree at bdcf89e40049ad6b513270bb4a51acdf4654fc50)
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
```

Raw `cg-meta` rows, all 18 printed fields for each run:

```text
# before h1-shared
cg-meta timestamp=2026-12-18T23:14:26Z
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

# before h1-compat
cg-meta timestamp=2026-12-18T23:14:34Z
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

# after h1-shared
cg-meta timestamp=2026-12-18T23:14:59Z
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

# after h1-compat
cg-meta timestamp=2026-12-18T23:15:28Z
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

Summary rows:

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `h1-shared` | before (`v0.23.0`) | 20,767,899 | 103,839.5 | 154,396 | 2,519,240 | 12,596.2 |
| `h1-shared` | after (`v0.25.0`) | 14,706,984 | 73,534.9 | 117,606 | 1,940,720 | 9,703.6 |
| `h1-compat` | before (`v0.23.0`) | 31,851,239 | 159,256.2 | 297,843 | 4,631,719 | 23,158.6 |
| `h1-compat` | after (`v0.25.0`) | 22,246,146 | 111,230.7 | 214,856 | 3,330,283 | 16,651.4 |

The observed `h1-shared` deltas are -6,060,915 Ir (-29.2%), -30,304.6 Ir/req (-29.2%), -36,790
allocation calls (-23.8%), and -578,520 allocation Ir (-23.0%, -2,892.6 Ir/req). The observed
`h1-compat` deltas are -9,605,093 Ir (-30.2%), -48,025.5 Ir/req (-30.2%), -82,987 allocation
calls (-27.9%), and -1,301,436 allocation Ir (-28.1%, -6,507.2 Ir/req). Both arms keep the same
`cg-meta caveat` line (`these are workstation development-loop baselines; values are recorded, never asserted`); the rows record one before/after pair each on a shared host and support no
timing or causal attribution beyond the instruction and allocation counts shown.

Raw `h1-shared` summary rows (top 10 alloc symbols and top 10 call symbols as printed):

```text
# before
cg Ir total=20767899 requests=200 ir_per_req=103839.5
cg category http ir=4038600 share_pct=19.4
cg category runtime ir=8646662 share_pct=41.6
cg category alloc ir=2519240 share_pct=12.1
cg category system ir=3360480 share_pct=16.2
cg category other ir=2202917 share_pct=10.6
cg alloc calls=154396 ir=2519240 ir_per_req=12596.2
cg alloc-symbol symbol=mi_free calls=62730 ir=1255000
cg alloc-symbol symbol=lean_alloc_small_object_core calls=49429 ir=843741
cg alloc-symbol symbol=mi_malloc calls=13301 ir=199077
cg alloc-symbol symbol=mi_free_size calls=13301 ir=13301
cg alloc-symbol symbol=lean_alloc_object calls=10499 ir=94491
cg alloc-symbol symbol=malloc calls=1202 ir=45601
cg alloc-symbol symbol=free calls=1201 ir=50442
cg alloc-symbol symbol=mi_bin(unsigned%20long) calls=1108 ir=10272
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=401 ir=4411
cg alloc-symbol symbol=operator%20delete(void*) calls=401 ir=802
cg call total_calls=728140 edges=1181
cg call-symbol symbol=lean_dec_ref_cold calls=76592 ir=1764436
cg call-symbol symbol=mi_free calls=62730 ir=1255000
cg call-symbol symbol=lean_alloc_small_object_core calls=49429 ir=843741
cg call-symbol symbol=lean_free_object calls=28974 ir=214983
cg call-symbol symbol=pthread_mutex_lock@@GLIBC_2.2.5 calls=25563 ir=894705
cg call-symbol symbol=__pthread_mutex_unlock_usercnt calls=25563 ir=613512
cg call-symbol symbol=pthread_mutex_unlock@@GLIBC_2.2.5 calls=25563 ir=76689
cg call-symbol symbol=l_Char_ofNat calls=21000 ir=189000
cg call-symbol symbol=uv_mutex_lock calls=14965 ir=104755
cg call-symbol symbol=uv_mutex_unlock calls=14965 ir=104755

# after
cg Ir total=14706984 requests=200 ir_per_req=73534.9
cg category http ir=4038600 share_pct=27.5
cg category runtime ir=5706629 share_pct=38.8
cg category alloc ir=1940720 share_pct=13.2
cg category system ir=1127190 share_pct=7.7
cg category other ir=1893845 share_pct=12.9
cg alloc calls=117606 ir=1940720 ir_per_req=9703.6
cg alloc-symbol symbol=mi_free calls=49232 ir=985440
cg alloc-symbol symbol=lean_alloc_small_object_core calls=39784 ir=680260
cg alloc-symbol symbol=mi_malloc calls=9448 ir=141356
cg alloc-symbol symbol=mi_free_size calls=9448 ir=9448
cg alloc-symbol symbol=lean_alloc_object calls=6648 ir=59832
cg alloc-symbol symbol=mi_bin(unsigned%20long) calls=1206 ir=10957
cg alloc-symbol symbol=malloc calls=601 ir=22779
cg alloc-symbol symbol=free calls=600 ir=25200
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=200 ir=2200
cg alloc-symbol symbol=operator%20delete(void*) calls=200 ir=400
cg call total_calls=467860 edges=943
cg call-symbol symbol=lean_dec_ref_cold calls=51956 ir=1372596
cg call-symbol symbol=mi_free calls=49232 ir=985440
cg call-symbol symbol=lean_alloc_small_object_core calls=39784 ir=680260
cg call-symbol symbol=l_Char_ofNat calls=21000 ir=189000
cg call-symbol symbol=lean_free_object calls=20076 ir=134624
cg call-symbol symbol=mi_malloc calls=9448 ir=141356
cg call-symbol symbol=mi_free_size calls=9448 ir=9448
cg call-symbol symbol=std::__1::basic_string<char,%20std::__1::char_traits<char>,%20std::__1::allocator<char>%20>::push_back(char) calls=9000 ir=270000
cg call-symbol symbol=unsigned%20int%20lean::push_unicode_scalar_core<std::__1::basic_string<char,%20std::__1::char_traits<char>,%20std::__1::allocator<char>%20>%20>(std::__1::basic_string<char,%20std::__1::char_traits<char>,%20std::__1::allocator<char>%20>&,%20unsigned%20int) calls=9000 ir=135000
cg call-symbol symbol=lean::push_unicode_scalar(std::__1::basic_string<char,%20std::__1::char_traits<char>,%20std::__1::allocator<char>%20>&,%20unsigned%20int) calls=9000 ir=9000
```

After `h1-shared`, the `pthread_mutex_*` and `uv_mutex_*` rows are not among the
printer's top 10 call symbols, so none appears in the after block above; the before block shows
their recorded counts, and the after block lists the printed top 10 as recorded.

Raw `h1-compat` summary rows (top 10 alloc symbols and top 10 call symbols as printed):

```text
# before
cg Ir total=31851239 requests=200 ir_per_req=159256.2
cg category http ir=3054431 share_pct=9.6
cg category runtime ir=16226027 share_pct=50.9
cg category alloc ir=4631719 share_pct=14.5
cg category system ir=5579095 share_pct=17.5
cg category other ir=2359967 share_pct=7.4
cg alloc calls=297843 ir=4631719 ir_per_req=23158.6
cg alloc-symbol symbol=mi_free calls=109384 ir=2188134
cg alloc-symbol symbol=lean_alloc_small_object_core calls=76057 ir=1296301
cg alloc-symbol symbol=mi_malloc calls=33332 ir=498990
cg alloc-symbol symbol=mi_free_size calls=33326 ir=33326
cg alloc-symbol symbol=lean_alloc_object calls=28872 ir=259848
cg alloc-symbol symbol=free calls=3856 ir=161952
cg alloc-symbol symbol=malloc calls=3856 ir=146293
cg alloc-symbol symbol=operator%20delete(void*) calls=2456 ir=4912
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=2455 ir=27005
cg alloc-symbol symbol=operator%20delete(void*,%20unsigned%20long) calls=2228 ir=2228
cg call total_calls=1179773 edges=1895
cg call-symbol symbol=lean_dec_ref_cold calls=130707 ir=2642525
cg call-symbol symbol=mi_free calls=109384 ir=2188134
cg call-symbol symbol=lean_alloc_small_object_core calls=76057 ir=1296301
cg call-symbol symbol=lean_free_object calls=55546 ir=428854
cg call-symbol symbol=pthread_mutex_lock@@GLIBC_2.2.5 calls=43138 ir=1509830
cg call-symbol symbol=__pthread_mutex_unlock_usercnt calls=43137 ir=1035288
cg call-symbol symbol=pthread_mutex_unlock@@GLIBC_2.2.5 calls=43137 ir=129411
cg call-symbol symbol=mi_malloc calls=33332 ir=498990
cg call-symbol symbol=mi_free_size calls=33326 ir=33326
cg call-symbol symbol=lean_alloc_object calls=28872 ir=259848

# after
cg Ir total=22246146 requests=200 ir_per_req=111230.7
cg category http ir=2823831 share_pct=12.7
cg category runtime ir=11323224 share_pct=50.9
cg category alloc ir=3330283 share_pct=15.0
cg category system ir=2683701 share_pct=12.1
cg category other ir=2085107 share_pct=9.4
cg alloc calls=214856 ir=3330283 ir_per_req=16651.4
cg alloc-symbol symbol=mi_free calls=80922 ir=1618840
cg alloc-symbol symbol=lean_alloc_small_object_core calls=55722 ir=949298
cg alloc-symbol symbol=mi_malloc calls=25206 ir=377282
cg alloc-symbol symbol=mi_free_size calls=25201 ir=25201
cg alloc-symbol symbol=lean_alloc_object calls=21951 ir=197559
cg alloc-symbol symbol=malloc calls=1853 ir=70307
cg alloc-symbol symbol=free calls=1851 ir=77742
cg alloc-symbol symbol=mi_bin(unsigned%20long) calls=924 ir=8723
cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=252 ir=2772
cg alloc-symbol symbol=operator%20delete(void*) calls=251 ir=502
cg call total_calls=783591 edges=1712
cg call-symbol symbol=lean_dec_ref_cold calls=101408 ir=1931200
cg call-symbol symbol=mi_free calls=80922 ir=1618840
cg call-symbol symbol=lean_alloc_small_object_core calls=55722 ir=949298
cg call-symbol symbol=lean_free_object calls=40482 ir=302924
cg call-symbol symbol=mi_malloc calls=25206 ir=377282
cg call-symbol symbol=mi_free_size calls=25201 ir=25201
cg call-symbol symbol=lean_alloc_object calls=21951 ir=197559
cg call-symbol symbol=pthread_mutex_lock@@GLIBC_2.2.5 calls=21652 ir=757820
cg call-symbol symbol=__pthread_mutex_unlock_usercnt calls=21652 ir=519648
cg call-symbol symbol=pthread_mutex_unlock@@GLIBC_2.2.5 calls=21652 ir=64956
```

Limits and cadence: both arms use a single loopback `127.0.0.1` connection, 200 sequential
keep-alive requests, one server process and one client, one host, and one before/after pair; the
values are workstation development-loop baselines recorded and never asserted, and the shared
host's load average was non-zero during the runs. Re-measure with the same fixture whenever the
H1 serving path or its LeanIn dependency changes; a later reference-instance run replaces these
baselines.

## Recorded workstation development-loop client facade benchmark (LeanIn v0.26.0)

A recorded workstation development-loop client facade benchmark run at LeanIn `v0.26.0`, recorded
on 2026-12-19T05:22:40Z. These are workstation development-loop baselines on a shared host, not
canonical reference-instance figures; the canonical figures come from the leased reference gcloud
instance, and the existing sections and figures above are unchanged. The benchmark script and the
client verification suites it accompanies are listed in `AGENTS.md`.

Construction: the run was captured with exit status 0 from the repository root through the flake:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
```

The measured tree was git HEAD `679dbb63d887bb725976f27e639366fa992d5899` over production code
base `86daaef9c15a0476fafadbd630285ec585670fce`. The captured run executed
`bench/contracts/client-facade-bench.sh` at sha256
`65855f47c6b4d8bc7113d7e9d900e45d297264c0ea877b9b6b90fcd5ee0d718d` (committed unchanged as
`9a68eec`); the current script removes the unused `--server-bin` option without changing the
default build-and-run path, and the captured run used that default path. Host metadata printed by
the run: timestamp `2026-12-19T05:22:40Z`, host `guanyin`,
kernel `6.18.68`, arch `x86_64`, `nproc` 32, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`,
governor `performance`, Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc` (`Release`,
`x86_64-unknown-linux-gnu`), LeanIn pin `v0.26.0`, `pinning=none`, and `/proc/loadavg` before
`44.42,23.76,15.05` and after `35.27,23.03,15.00`. No CPU pinning is used; all traffic is
loopback.

Inside the one dev-shell invocation, the script builds `bench-serving` once with
`(cd bench && lake build bench-serving)` and runs `bench/.lake/build/bin/bench-serving` directly
(no nested `nix develop`); it builds `TransportLeanin` once with
`(cd packages/transport-leanin && lake build TransportLeanin)`. Each arm starts one fresh server
mode (`h2-serve` for the HTTP/2 arms, `h1-shared` for the HTTP/1.1 arms) with `--workers 1` and
FIFO-held stdin, waits for the announced `PORT <n>`, and runs the generated driver against
`127.0.0.1:<port>`. The temporary Lean driver is written under
`packages/transport-leanin/.lake/build/client-facade-bench/`, runs through the package
`lake env lean` with the seven LeanIn `--load-dynlib` flags, uses public `TransportLeanin.Client` surfaces
plus public `Http.Client.Config`, `Http.Protocol`, `Http.Value`, `Http.Wire.Types`, and public
`LeanIn.Runtime`, `LeanIn.Sched.Executor`, and `LeanIn.Task` APIs, naming no private client, pool,
or connection state, and is removed with its directory by the EXIT/INT/TERM trap; no server is
left running. The script first validates its output-shape detector on synthetic good and malformed
samples (`good-sample`, `reject-malformed-row`, `reject-missing-key`, `reject-wrong-meta-order`,
`reject-wrong-row-order`, `reject-wrong-row-key-order`, `reject-p50-gt-p99`,
`reject-mismatched-arm-echo`, `reject-default-flag-mismatch`), then validates the live output
(`validate live-output`). Output shape is asserted; measured values are never asserted.

The fixed driver constants per row group:

- **(a) per-worker h2 connection/handshake overhead:** `N = 1, 2, 4` client workers. Each cold
  iteration opens a fresh h2c connection per worker (fresh `Standalone` construction through
  first bodyless GET, then closed), and the warm phase opens one connection per worker and
  reuses it; per worker one discarded warmup cold iteration, 5 measured cold iterations, one
  warmup warm request, then 10 measured warm requests per worker; `requests` is `N * 10` and the
  row's `connections` field is `N`. One row per arm.
- **(b) stream concurrency and backpressure:** the `h2-concurrency` arms use one worker h2c
  connection, offered concurrency `C = 1, 8, 32` bodyless GETs per batch, one discarded warmup
  batch, and 5 measured batches (`requests` is `5 * C`). The `backpressure` arm uses one worker
  h1.1 connection with `maxConnections = 1` and `pendingLimit = 16` above offered concurrency 8,
  one discarded warmup batch, and 5 measured batches of 8 concurrent bodyless GETs.
- **(c) h1.1 `maxConnections` sizing:** one worker h1.1 client with `maxConnections` omitted
  (default), `1`, `2`, and `4`, offered concurrency 8 bodyless GETs per measured batch, one
  discarded warmup batch, and 5 measured batches; the default arm prints
  `max_connections=default default=true`.
- Batch arms record per-request latency from submission through response and throughput from the
  first measured batch start to the last completion.

Raw `cfbench-meta` and `cfbench` rows as printed by the run:

```text
cfbench-meta timestamp=2026-12-19T05:22:40Z
cfbench-meta host=guanyin
cfbench-meta kernel=6.18.68
cfbench-meta arch=x86_64
cfbench-meta nproc=32
cfbench-meta cpu=AMD Ryzen 9 7950X3D 16-Core Processor
cfbench-meta governor=performance
cfbench-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cfbench-meta lean_commit=eb6cafb7290e8bd5f2937522d8d804f58f02bafc
cfbench-meta git_head=679dbb63d887bb725976f27e639366fa992d5899
cfbench-meta leanin_pin=v0.26.0
cfbench-meta pinning=none
cfbench-meta load_before=44.42,23.76,15.05
cfbench-meta load_after=35.27,23.03,15.00
cfbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
cfbench handshake workers=1 connections=1 iterations=5 warmup=1 requests=10 cold_p50_ns=1990871 cold_p99_ns=2286164 warm_p50_ns=1389216 warm_p99_ns=2194109
cfbench handshake workers=2 connections=2 iterations=5 warmup=1 requests=20 cold_p50_ns=2240888 cold_p99_ns=2683921 warm_p50_ns=1449741 warm_p99_ns=1599226
cfbench handshake workers=4 connections=4 iterations=5 warmup=1 requests=40 cold_p50_ns=2560276 cold_p99_ns=30805940 warm_p50_ns=1925868 warm_p99_ns=4307143
cfbench stream mode=h2-concurrency concurrency=1 workers=1 iterations=5 warmup=1 requests=5 req_s=601.19 p50_ns=1449190 p99_ns=2326941
cfbench stream mode=h2-concurrency concurrency=8 workers=1 iterations=5 warmup=1 requests=40 req_s=784.03 p50_ns=6600210 p99_ns=8437339
cfbench stream mode=h2-concurrency concurrency=32 workers=1 iterations=5 warmup=1 requests=160 req_s=769.52 p50_ns=26881476 p99_ns=31716504
cfbench backpressure mode=h1-concurrency max_connections=1 offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=992.92 p50_ns=4121880 p99_ns=8612563
cfbench h1max mode=h1-shared max_connections=default default=true offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=966.13 p50_ns=4387747 p99_ns=7551662
cfbench h1max mode=h1-shared max_connections=1 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=902.84 p50_ns=4898851 p99_ns=8928224
cfbench h1max mode=h1-shared max_connections=2 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1075.93 p50_ns=4072867 p99_ns=6822624
cfbench h1max mode=h1-shared max_connections=4 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1192.56 p50_ns=3964992 p99_ns=6133040
```

Summary (values copied from the raw rows above; the raw rows remain authoritative and are never
averaged):

| Workers | Connections | Requests | Cold p50_ns | Cold p99_ns | Warm p50_ns | Warm p99_ns |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 10 | 1990871 | 2286164 | 1389216 | 2194109 |
| 2 | 2 | 20 | 2240888 | 2683921 | 1449741 | 1599226 |
| 4 | 4 | 40 | 2560276 | 30805940 | 1925868 | 4307143 |

| Row | Mode | Setting | Requests | req_s | p50_ns | p99_ns |
| --- | --- | --- | --- | --- | --- | --- |
| `stream` | `h2-concurrency` | `concurrency=1` | 5 | 601.19 | 1449190 | 2326941 |
| `stream` | `h2-concurrency` | `concurrency=8` | 40 | 784.03 | 6600210 | 8437339 |
| `stream` | `h2-concurrency` | `concurrency=32` | 160 | 769.52 | 26881476 | 31716504 |
| `backpressure` | `h1-concurrency` | `max_connections=1 offered=8` | 40 | 992.92 | 4121880 | 8612563 |
| `h1max` | `h1-shared` | `max_connections=default offered=8` | 40 | 966.13 | 4387747 | 7551662 |
| `h1max` | `h1-shared` | `max_connections=1 offered=8` | 40 | 902.84 | 4898851 | 8928224 |
| `h1max` | `h1-shared` | `max_connections=2 offered=8` | 40 | 1075.93 | 4072867 | 6822624 |
| `h1max` | `h1-shared` | `max_connections=4 offered=8` | 40 | 1192.56 | 3964992 | 6133040 |

All batch rows use `workers=1`, `iterations=5`, `warmup=1`; the handshake rows also use
`iterations=5`, `warmup=1`, and `requests` is `N * 10`.

**Limits:** these figures are workstation development-loop baselines on a shared host under
non-zero load (load average before `44.42,23.76,15.05` and after `35.27,23.03,15.00`), with no CPU
pinning, loopback `127.0.0.1` traffic only, and the fixed 200-byte `bench-serving` response body.
Client-side latency and throughput include the loopback transport and server cost, so the rows are
not a server-only cost decomposition. The public client surface exposes no protocol or queue
diagnostic counters, so queue depth, overflow, flow-control backpressure, connection-count bounds
and per-worker negotiation shape are verified behaviorally by the loopback verification suites
`packages/transport-leanin/check/ClientVerificationContract.lean` and
`packages/transport-std/check/ClientStandaloneVerification.lean` (listed in `AGENTS.md`) rather
than measured as throughput counters here; in particular HTTP/2 flow-control backpressure is
verified behaviorally and not throughput-measured. Each arm runs one fresh `bench-serving` process,
and the HTTP/1.1 `maxConnections` connection bound under load is established by the verification
suites, not by a separate server-accepted counter in these rows.

The single `GAP CV11` row records known limitations rather than verified behavior: HTTP/1.1
cancel and deadline terminal await return a synthetic head response `ok status 200 body ""`
rather than a typed terminal failure; HTTP/2 `maxBodyBytes` is enforced after await/completion
rather than incrementally per DATA piece (typed `bodyTooLarge` outcome observed at await); and
HTTP/2 `ConnectionConfig` `limits` and `recvChunkSize` are part of `PoolKey` but not applied by
the HTTP/2 connection (inspection limitation). Separately, the suites record PASS observations
rather than `GAP` rows for a repeated GOAWAY with a lower `lastStreamId` being ignored while
draining (CV5; drain/no-overlap invariants hold and no replacement is accepted) and for idle
retention with no background reconnect by design (CV1; no HTTP/2 idle TTL or eviction is
claimed). Live TLS ALPN handshake is not re-run by the new no-`lake_exe` suite and remains
covered by the existing `transport-leanin-check` tls-alpn rows. `TransportStd.Client` has no
source-body route (`sendSource? := none`), so streaming source-body digest views are not claimed.

Re-measure with the same script whenever the client facade, the LeanIn runtime or pin, or the
`bench-serving` modes change; a later run on the leased reference gcloud instance replaces these
workstation development-loop baselines as the canonical client facade figures.

## Final workstation development-loop H1 verification (LeanIn v0.26.0)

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

## Final workstation development-loop client facade benchmark and verification (LeanIn v0.26.0)

This section records the final workstation development-loop client facade benchmark re-run and the
final verification contracts. The measured code state is
`5d6443d6fc0a3c42b9068834e38724ac36b1b2d4` over production code at LeanIn `v0.26.0` commit
`8e75510b78165c89c7d1f1207c4e1de42dc093f8`; documentation edits were made only after that commit
and do not change the benchmark script, bench binaries, or production sources. The historical
client facade benchmark section above is preserved as history and unchanged.

Construction: the benchmark ran from the repository root through the flake with exit status 0
over the run window `2026-12-19T07:23:55Z` to `2026-12-19T07:25:28Z`:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
```

The captured run executed `bench/contracts/client-facade-bench.sh` at sha256
`4a6a16f520559dccb11ff34f568d318bebc48f955759c5fe8a6b94746cc7e83b`. Inside the one dev-shell
invocation, the script builds `bench-serving` once and builds `TransportLeanin` once. Each arm
starts one fresh `bench-serving` process (`--mode h2-serve` for the HTTP/2 arms, `--mode h1-shared` for the HTTP/1.1 arms) with `--workers 1` and FIFO-held stdin, waits for the announced
`PORT <n>`, and runs the generated driver against `127.0.0.1:<port>` over the fixed `200-byte`
response body. The temporary Lean driver is written under
`packages/transport-leanin/.lake/build/client-facade-bench/` and is removed on exit with its
directory by the EXIT/INT/TERM trap; no server is left running. Output shape is asserted; measured
values are never asserted.

The fixed driver constants per row group: (a) per-worker h2 connection/handshake overhead uses
`N = 1, 2, 4` client workers, with `requests` equal to `N * 10`, one discarded warmup cold
iteration, 5 measured cold iterations, one warmup warm request, and 10 measured warm requests per
worker, using `iterations=5` and `warmup=1`; (b) stream concurrency and backpressure uses the
`h2-concurrency` arms with offered concurrency `C = 1, 8, 32` bodyless GETs per batch and
`requests` equal to `5 * C` over 5 measured batches, and the `backpressure` arm uses one worker
h1.1 connection with `maxConnections = 1` and `pendingLimit = 16` above offered concurrency 8 over
5 measured batches of 8 concurrent bodyless GETs; (c) h1.1 `maxConnections` sizing uses one worker
h1.1 client with `maxConnections` omitted (default), `1`, `2`, and `4`, offered concurrency 8
bodyless GETs per measured batch, over 5 measured batches; the default arm prints
`max_connections=default default=true`. All batch rows use `workers=1`, `iterations=5`,
`warmup=1`; the handshake rows also use `iterations=5`, `warmup=1`, and `requests` is `N * 10`;
batch arms record per-request latency from submission through response and throughput from the
first measured batch start to the last completion.

Host metadata printed by the run: timestamp `2026-12-19T07:25:11Z`, host `guanyin`,
`kernel=6.18.68`, `arch=x86_64`, `nproc=32`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`,
`governor=performance`, Lean
`Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)`,
`lean_commit=eb6cafb7290e8bd5f2937522d8d804f58f02bafc`,
`git_head=5d6443d6fc0a3c42b9068834e38724ac36b1b2d4`, `leanin_pin=v0.26.0`, `pinning=none`, and
`/proc/loadavg` before `load_before=5.64,4.33,3.28` and after
`load_after=5.25,4.32,3.30`. No CPU pinning is used; all traffic is loopback `127.0.0.1`.

Raw `cfbench-meta` and `cfbench` rows as printed by the run:

```text
cfbench-meta timestamp=2026-12-19T07:25:11Z
cfbench-meta host=guanyin
cfbench-meta kernel=6.18.68
cfbench-meta arch=x86_64
cfbench-meta nproc=32
cfbench-meta cpu=AMD Ryzen 9 7950X3D 16-Core Processor
cfbench-meta governor=performance
cfbench-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cfbench-meta lean_commit=eb6cafb7290e8bd5f2937522d8d804f58f02bafc
cfbench-meta git_head=5d6443d6fc0a3c42b9068834e38724ac36b1b2d4
cfbench-meta leanin_pin=v0.26.0
cfbench-meta pinning=none
cfbench-meta load_before=5.64,4.33,3.28
cfbench-meta load_after=5.25,4.32,3.30
cfbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
cfbench handshake workers=1 connections=1 iterations=5 warmup=1 requests=10 cold_p50_ns=1870684 cold_p99_ns=2775348 warm_p50_ns=1275580 warm_p99_ns=1350423
cfbench handshake workers=2 connections=2 iterations=5 warmup=1 requests=20 cold_p50_ns=1925750 cold_p99_ns=3987598 warm_p50_ns=1378426 warm_p99_ns=1438300
cfbench handshake workers=4 connections=4 iterations=5 warmup=1 requests=40 cold_p50_ns=5158078 cold_p99_ns=18784340 warm_p50_ns=1873760 warm_p99_ns=3776515
cfbench stream mode=h2-concurrency concurrency=1 workers=1 iterations=5 warmup=1 requests=5 req_s=562.36 p50_ns=1520868 p99_ns=2319519
cfbench stream mode=h2-concurrency concurrency=8 workers=1 iterations=5 warmup=1 requests=40 req_s=847.61 p50_ns=6011774 p99_ns=7474782
cfbench stream mode=h2-concurrency concurrency=32 workers=1 iterations=5 warmup=1 requests=160 req_s=825.07 p50_ns=24894153 p99_ns=29128600
cfbench backpressure mode=h1-concurrency max_connections=1 offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=962.90 p50_ns=4400724 p99_ns=8432457
cfbench h1max mode=h1-shared max_connections=default default=true offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=948.66 p50_ns=5004285 p99_ns=8655843
cfbench h1max mode=h1-shared max_connections=1 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=983.74 p50_ns=4669036 p99_ns=8089142
cfbench h1max mode=h1-shared max_connections=2 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1051.58 p50_ns=4393351 p99_ns=7216951
cfbench h1max mode=h1-shared max_connections=4 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1142.56 p50_ns=4797200 p99_ns=7281313
```

For the batch rows (`stream`, `backpressure`, `h1max`), `req_s` is requests per second over the
measured batch window: the row's measured `requests` divided by the batch duration in seconds,
where the window starts before the first measured batch and ends after the last measured batch
completes, excluding warmup batches, client construction, and close;
`bench/contracts/client-facade-bench.sh` computes it as `requests * 1_000_000_000 / duration_ns`
from the monotonic clock and reports it to two decimal places.

Summary (values copied from the raw rows above; the raw rows remain authoritative and are never
averaged):

| Workers | Connections | Requests | Cold p50_ns | Cold p99_ns | Warm p50_ns | Warm p99_ns |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 10 | 1870684 | 2775348 | 1275580 | 1350423 |
| 2 | 2 | 20 | 1925750 | 3987598 | 1378426 | 1438300 |
| 4 | 4 | 40 | 5158078 | 18784340 | 1873760 | 3776515 |

| Row | Mode | Setting | Requests | req_s | p50_ns | p99_ns | req_s unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `stream` | `h2-concurrency` | `concurrency=1` | 5 | 562.36 | 1520868 | 2319519 | requests/second = requests * 1_000_000_000 / duration_ns |
| `stream` | `h2-concurrency` | `concurrency=8` | 40 | 847.61 | 6011774 | 7474782 | requests/second = requests * 1_000_000_000 / duration_ns |
| `stream` | `h2-concurrency` | `concurrency=32` | 160 | 825.07 | 24894153 | 29128600 | requests/second = requests * 1_000_000_000 / duration_ns |
| `backpressure` | `h1-concurrency` | `max_connections=1 offered=8` | 40 | 962.90 | 4400724 | 8432457 | requests/second = requests * 1_000_000_000 / duration_ns |
| `h1max` | `h1-shared` | `max_connections=default offered=8` | 40 | 948.66 | 5004285 | 8655843 | requests/second = requests * 1_000_000_000 / duration_ns |
| `h1max` | `h1-shared` | `max_connections=1 offered=8` | 40 | 983.74 | 4669036 | 8089142 | requests/second = requests * 1_000_000_000 / duration_ns |
| `h1max` | `h1-shared` | `max_connections=2 offered=8` | 40 | 1051.58 | 4393351 | 7216951 | requests/second = requests * 1_000_000_000 / duration_ns |
| `h1max` | `h1-shared` | `max_connections=4 offered=8` | 40 | 1142.56 | 4797200 | 7281313 | requests/second = requests * 1_000_000_000 / duration_ns |

Final verification commands, all exited with exit status 0:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build && lake build http-server-leanin-h1-compat-fastpath-contract && lake exe http-server-leanin-h1-compat-fastpath-contract && lake build http-server-leanin-h1-shared-fastpath-contract && lake exe http-server-leanin-h1-shared-fastpath-contract && lake build http-server-leanin-h1-shared-loop-contract && lake exe http-server-leanin-h1-shared-loop-contract && lake build http-server-leanin-h1-fastpath-adoption-contract && lake exe http-server-leanin-h1-fastpath-adoption-contract && lake build http-server-leanin-h1-machine-contract && lake exe http-server-leanin-h1-machine-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-facade-contract && lake exe transport-leanin-client-facade-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_spsc.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libsync_core.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-client-stream-policy.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/duplex-peer" check/H2OutboundDuplexPeer.c &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
  timeout --kill-after=1s 60s lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_spsc.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libsync_core.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/ClientStreamPolicyContract.lean "$artifacts/duplex-peer" "$artifacts/profile-peer" "$artifacts/h2-peer"'
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean'
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'
```

Observed outcomes:

- H1 package contracts: `http-server-leanin-h1-compat-fastpath-contract`,
  `http-server-leanin-h1-shared-fastpath-contract`, `http-server-leanin-h1-shared-loop-contract`,
  `http-server-leanin-h1-fastpath-adoption-contract`, and
  `http-server-leanin-h1-machine-contract` observed `589 PASS`, `0 FAIL`, `0 GAP`, and
  `all assertions passed`, including row `f246-shared-route-direct-op-fast-path`.
- CF contract: `transport-leanin-client-facade-contract` observed `24 PASS` and `0 FAIL`: rows
  `CF1`, `CF2`, `CF3`, `CF4`, `CF5`, `CF6`, `CF7`, `CF8`, `CF9`, `CF10`, `CF11`, `CF11-client`,
  `CF12`, `CF13`, `CF13-h2`, `CF14`, `CF14-client`, `CF14-h2`, `CF15-profile`, `CF15-signer`,
  `CF15-retry`, `CF15-retry-buffered`, `CF16`, `CF17-preserve`.
- CV contract: `ClientVerificationContract.lean` observed `0 FAIL` with rows `CV1`, `CV2`, `CV3`,
  `CV4`, `CV5`, `CV6`, `CV7`, `CV8`, `CV9`, `CV10`, `CV11`, `CV12`, and the single `GAP CV11`
  known-limitations row (11 PASS, 1 GAP): HTTP/1.1 cancel and deadline terminal await return a
  synthetic head response `ok status 200 body ""` rather than a typed terminal failure; HTTP/2
  `maxBodyBytes` is enforced after await rather than incrementally per DATA piece; HTTP/2
  configuration `limits` and `recvChunkSize` application is an inspection limitation; and idle
  retention with no background reconnect is recorded as a PASS observation in CV1 rather than a
  GAP.
- CSP contract: `ClientStreamPolicyContract.lean` observed `17 PASS` and `0 FAIL`:
  `csp-unified-await-policy`, `csp-unified-duplex-policy`, `csp-unified-subscription-policy`,
  `csp-subscription-delivery-failure`, `csp-owner-guard-refusals`,
  `csp-unsupported-kind-and-raw-errors`, `csp-pool-owner-single-connection`,
  `csp-pool-owner-handle-refusal`, `csp-pool-idle-eviction-no-reconnect`,
  `csp-pool-goaway-vs-loss`, `csp-pool-closure-drain`,
  `csp-pool-duplex-and-unsupported-kind`, `csp-pool-policy-stream-limit`,
  `csp-h2pool-owner-lane`, `csp-loopback-duplex-unified-policy`,
  `csp-loopback-subscription-unified-policy`, and `csp-loopback-owner-guard`.
- STD CL contract: `ClientStandaloneContract.lean` observed `11 PASS` and `0 FAIL`: rows `CL1`,
  `CL2`, `CL3`, `CL4`, `CL5`, `CL6`, `CL7`, `CL8`, `CL9`, `CL10`, `CL11`.
- STD SV contract: `ClientStandaloneVerification.lean` observed `5 PASS` and `0 FAIL`: rows
  `SV1`, `SV2`, `SV3`, `SV4`, `SV5`.

**Limits:** these figures are workstation development-loop baselines on a shared host with no CPU
pinning, loopback `127.0.0.1` traffic only, and the fixed `200-byte` `bench-serving` response body;
the raw load averages were `5.64,4.33,3.28` before and `5.25,4.32,3.30` after. Client-side latency
and throughput include the loopback transport and server cost, so the rows are not a server-only
cost decomposition. The public client surface exposes no protocol or queue diagnostic counters, so
queue depth, overflow, flow-control backpressure, connection-count bounds and per-worker
negotiation shape are verified behaviorally by the loopback verification suites
`packages/transport-leanin/check/ClientVerificationContract.lean`,
`packages/transport-leanin/check/ClientStreamPolicyContract.lean`, and
`packages/transport-std/check/ClientStandaloneVerification.lean` (listed in `AGENTS.md`) rather
than measured as throughput counters here; in particular HTTP/2 flow-control backpressure is
verified behaviorally and not throughput-measured. Each arm runs one fresh `bench-serving`
process, and the HTTP/1.1 `maxConnections` connection bound under load is established by the
verification suites, not by a separate server-accepted counter in these rows.

Re-measure with the same script whenever the client facade, the LeanIn runtime or pin, or the
`bench-serving` modes change; a later run on the leased reference gcloud instance replaces these
workstation development-loop baselines as the canonical client facade figures.

## Focused carrier-group scaling harness

The focused scaling harness measures long-duration serving for the carrier-group and
single-topology serving shapes over fixed arms. The historical 20-arm short-run serving matrix
rows earlier in this document are preserved as history and are not re-run or replaced by this
harness. A corrected reference-instance baseline is recorded below, together with the driver's
fixed construction, metadata, route naming, and commands. Raw scaling output is never asserted as
a live invariant; the shape contract checks the recorded baseline rows below and the
driver/run structure.

### Axes and route mapping

Every route and focused arm is described on five axes: topology (`single` or `carrier-group`),
placement (`pinned` or `queued`), handler contract (`streaming` or `buffered`), protocol (`h1` or
`h2`), and worker/accept count `n`. On the placement axis, `pinned` means the accepted connection
body runs on its accepting owner lane, and `queued` means the accepted connection body is placed
on the runtime's shared work pool with no per-connection pinned delivery route installed. On the
handler-contract axis, `streaming` means the handler runs with a live body cursor, and `buffered`
means the complete request body is read before handler dispatch.

For carrier-group shapes the count convention is `n` workers = `n` carriers = `n` acceptors,
with one acceptor on each carrier/worker sharing one group-bound listener and port. For the single
shapes `serveH1SinglePinnedBuffered` and `serveH2SinglePinnedStreaming` the count convention is
one acceptor and one worker, with the acceptor on worker 0 on the caller-owned loop. For the
`h1-single-queued-buffered-n` arms the count convention is 1 dedicated acceptor on the
caller-owned loop plus `n` queued pool workers: the dedicated acceptor is not one of the `n` pool
workers, and the route starts `n` pool carriers at worker indices `0..n-1` on the caller's
executor. For the `h1-single-pinned-streaming-1` arm the count convention is 1 acceptor on the
caller-owned loop and worker 0 on that loop. The driver's `scaling-meta` output records this
convention in its `count_convention` line and records each arm's effective `workers` and
`acceptors` fields.

The driver runs only these seventeen fixed arms in this declared order:

```text
h1-carrier-group-queued-buffered-1 h1-carrier-group-queued-buffered-2 h1-carrier-group-queued-buffered-4 h1-carrier-group-queued-buffered-8 h1-carrier-group-pinned-buffered-1 h1-carrier-group-pinned-buffered-2 h1-carrier-group-pinned-buffered-4 h1-carrier-group-pinned-buffered-8 h1-single-queued-buffered-1 h1-single-queued-buffered-2 h1-single-queued-buffered-4 h1-single-queued-buffered-8 h1-single-pinned-streaming-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-4 h2-carrier-group-pinned-streaming-inline-8
```

| Arm | bench-serving mode | Route | Topology | Placement | Handler contract | Protocol | Workers | Acceptors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h1-carrier-group-queued-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-carrier-group-queued-buffered --workers n` | `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` | `carrier-group` | `queued` | `buffered` | `h1` | `n` | `n` |
| `h1-carrier-group-pinned-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-carrier-group-pinned-buffered --workers n` | `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` | `carrier-group` | `pinned` | `buffered` | `h1` | `n` | `n` |
| `h1-single-queued-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-single-queued-buffered --workers n` | `HttpServerLeanin.serveH1SingleQueuedBuffered` | `single` | `queued` | `buffered` | `h1` | `n` | `1` |
| `h1-single-pinned-streaming-1` | `--mode h1-single-pinned-streaming --workers 1` | `HttpServerLeanin.serveH1SinglePinnedStreaming` | `single` | `pinned` | `streaming` | `h1` | `1` | `1` |
| `h2-carrier-group-pinned-streaming-inline-n` (`n` in `{1,2,4,8}`) | `--mode h2-carrier-group-pinned-streaming-inline --workers n` | `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` | `carrier-group` | `pinned` | `streaming` | `h2` | `n` | `n` |

`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` is the carrier-group/queued/buffered/h1 route: `p` carriers
accept on one group-bound listener/port shared across the carriers, each accepted connection's
buffered request is placed on the shared work pool, the handler is the generic
`BufferedHandler Context` alias (`Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response`; the identifier names the handler type, not a placement), and
`onBodyFailure` contains per-connection failures while the route keeps serving. `h1-carrier-group-queued-buffered-n` for every `n` including `1` drives this route; `n = 1` is the one-worker = one-carrier =
one-acceptor instance of `serveH1CarrierGroupQueuedBuffered` and never uses `serveH1SinglePinnedBuffered`.

`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` is the carrier-group/pinned/buffered/h1 route: `p`
workers = `p` carriers = `p` acceptors, one acceptor per carrier/worker sharing one group-bound
listener/port (`p = 1` is its single-acceptor instance), each accepted connection a `PinnedConn`
body on the accepting carrier's owner lane through LeanIn's pinned group route
`Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`): request parsing, the buffered
request-body read, handler computation, buffered response preparation/drain and response write
stay on that owner lane, with no queued placement, no shared inject, no cross-carrier migration
and no route-owned blocking pool. The handler is the generic `BufferedHandler Context` alias
(`Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response`), the
compiled pinned-body connection machine runs through `PinnedConn.route.run`, reads through
`PinnedConn.recvWith?` under the resolved `ReadControls`, writes response chunks with
owner-lane machine-await `PinnedConn.sendAsync`/`PinnedConn.sendAllAsync` as one send batch, and
steps the handler `EAsync` on the owner lane through `PinnedConn.route` operation context/owner
push; unlike `serveH1SinglePinnedBuffered` it has no raw `Conn`/direct-view slot table and every write goes
through the pinned async send verbs. Buffered semantics match `serveH1SinglePinnedBuffered`, including the
head/trailer/framing/fixed-body/coding refusals before the handler, keep-alive reuse, at most one
final response, informational `101` refusal before any response byte, no handover, and
`204`/`205`/`HEAD`/no-body handling; `onBodyFailure` contains per-connection failures while the
route keeps serving, a callback error propagates as the route's exact error, and startup, accept
or close failures surface in the route result. A synchronous or scheduled raw throw after handler
outcome settlement becomes the route's exact `.error` without calling `onBodyFailure`. Because
there is no route-owned blocking pool, buffered response-source drain and preparation run on the
accepting owner lane, so a blocking response-body producer occupies its accepting carrier.
`onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on
its owner lane (`none` makes no observation call and changes no serving semantics); `count?` bounds
group accepts, `forceHandoff` selects LeanIn's single-acceptor fallback, `announce` reports the
bound address and listener route once, and `readControls` governs the head and buffered body reads
with an empty default using the route's own live clock, no per-read deadline and no stop arm.
`h1-carrier-group-pinned-buffered-n` for every `n` including `1` drives this route; `n = 1` is its
one-worker = one-carrier = one-acceptor instance. Its behavior is pinned by
`http-server-leanin-h1-pinned-buffered-group-contract` (178 PASS assertions across rows R1–R7,
no measured values asserted).

`HttpServerLeanin.serveH1SingleQueuedBuffered` is the single/queued/buffered/h1 route: topology is
`single` with one dedicated acceptor on the caller-owned loop, not one of the `n` queued pool
workers; placement is `queued`; handler contract is `buffered` over the generic
`BufferedHandler Context` alias; protocol is `h1`; and the count is `n` queued pool workers. The
caller supplies the `CarrierLoop`, an `Executor cap` with at least `n` workers, its own generic
handler `Context`, `n`, the address, a `BufferedHandler Context` handler, optional `RequestLimits`,
`count?`, `announce` and `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit`, and
calls the route on the loop's owning thread inside `Runtime.withCarrierLoop`; it returns
`IO (Carriers cap × Except IO.Error Unit)`. The acceptor is dedicated rather than one of the `n`
pool workers because the caller-owned loop owner must keep driving the loop; running handler
callbacks on the acceptor thread or parking the loop in a handler would stall it. The route binds
`address` on that loop through `Listener.bind`, announces once, runs one accept loop on a
route-owned single-worker acceptor executor through `Runtime.runOn`, and starts `n` pool carriers
at worker indices `0..n-1` on the caller's executor through `Runtime.startCarriersFrom`. Each
accepted connection is queued on the pool executor's shared inject with
`Runtime.spawnShared executor` and `Conn.serveBody`, so `Conn.serveBody` publishes the pool
executor's shared route on the connection before the body's first step and closes the connection
on exit; the buffered request and response semantics are `serveH1SinglePinnedBuffered`'s own
`serveSharedConnectionMachine`/`handleConnectionBuffered` machine. Refusals match `serveH1SinglePinnedBuffered`
(`431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap, `501`
unsupported final coding), with keep-alive reuse, at most one final response, and an informational
`101` refused before any response byte as a contained connection error reported once to
`onBodyFailure` with the exact user error `the response status 101 is informational; this route writes one final response` and zero response bytes, with no handover. A per-connection failure is
contained: the connection closes, the exact `IO.Error` is reported once to the required
`onBodyFailure`, and the route keeps serving with result `.ok ()`; a failure raised by
`onBodyFailure` becomes the route's exact error and stops accepting, and startup, accept or close
failures surface in the route result. `onAccepted? := some observe` calls public
`Conn.acceptedLoopId?` once per accepted connection on its pool body worker (`none` makes no call
and changes no serving semantics); `count?` bounds admits; `announce` reports the bound address
and listener route once; `n = 0`, `n` greater than the executor's worker count, an absent carrier
loop, or a supplied loop owned by another thread are rejected with named `IO.userError`s before
bind, announce or carrier start. The route stops and joins its pool carriers, stops the acceptor
executor, drains every admitted body, closes its listener once, and returns the stopped
`Carriers cap` capability with the serving outcome. No `ServerContext` or client pool is exposed:
the handler uses the caller's generic `Context` and may run on any pool worker, so a blocking
handler occupies one pool worker rather than the acceptor (`n = 1` serializes handlers on the one
pool worker; `n >= 2` lets another pool worker proceed). Post-terminal raw throws are not
separately claimed beyond the existing machine behavior. `h1-single-queued-buffered-n` for every `n`
including `1` drives this route; `n = 1` is one dedicated acceptor plus one pool worker, and
`n >= 2` distributes accepted connection bodies across the pool workers. Its behavior is pinned
by `http-server-leanin-h1-single-queued-contract` (215 PASS assertions across rows R1–R7, no
measured values asserted). `h1-single-queued-buffered-n` and `serveH1SingleQueuedBuffered` name the single-topology queued-buffered arm and route directly.

`HttpServerLeanin.serveH1SinglePinnedStreaming` is the single/pinned/streaming/h1 route: topology is
`single` with one acceptor on the caller-owned `CarrierLoop` and worker `0` on that same loop and
thread (`n = 1`), placement is `pinned`, handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and incremental `PinnedBodyReader` cursor plus an optional
streamed response body source over the route-owned width-4 blocking pool, and protocol is `h1`.
The caller creates and owns the loop, executor and generic handler context with
`Runtime.withCarrierLoop` on the loop's owning thread and calls the route there with the address,
`PinnedStreamingHandler Context`, optional `RequestLimits`, `count?`, `announce`, required
`onBodyFailure : IO.Error → IO Unit`, optional `onAccepted? : Option (Option Nat → IO Unit)` and
optional trailing `(readControls : ReadControls := {})`; it returns
`IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`. The route adopts LeanIn's public
`Runtime.servePinned`: the caller loop and executor are checked before any bind, the listener is
bound and announced on that loop, every accepted connection launches non-blockingly as a
`PinnedConn` body on worker `0`'s owner lane, and the runtime owns typed pre-start refusals,
stop-safe drain and listener close-once. No carrier group, carriers, queued placement
(`Runtime.spawnShared`, `Runtime.startCarriersFrom` and `serveGroupCarriers` are not used),
`ServerContext` or caller client pool is created or exposed; the route starts no loop and stops no
executor. Connection, request, body, handler, framing and send work stay on the owner lane while
the response body source's `openReader` and `next` pulls run on the width-4 blocking pool.
Request limits, refusals (`431` head/field count, `400` malformed/duplicate framing, `413` fixed
body over cap before dispatch, `501` unsupported final coding, and streaming chunked body/trailer
caps), keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'s. `count?` bounds accepts on the runtime
listener, `announce` reports the bound address and listener route once, `onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane, and
`readControls` governs the head and body reads with an empty default using the route's own live
clock, no per-read deadline and no stop arm. A connection-scoped failure is contained: it writes
no response byte before commitment, closes the connection through `PinnedConn.serve`'s
close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the
owner lane, and leaves the route serving with result `.ok ()`; a throw from `onBodyFailure` stops
accepting and returns `.error (.failed callbackError)`, and a throw from `onAccepted?` returns
`.error (.failed observeError)`. Typed `PinnedServeRefusal` values (`.nonOwner`,
`.unregisteredThread`, `.stoppedLane`) pass through unchanged. When an executor stop closes an
awaited operation in flight, that closed-settlement error is contained like any other
connection-scoped failure and reported once to `onBodyFailure`, and the route still returns
`.ok ()` after draining when no other error was recorded. After `Runtime.servePinned` returns or throws the route attempts its blocking pool's `shutdownAndWait` once; a shutdown failure is never swallowed (a throw becomes an outer `IO.userError` keeping the original failure primary, `.ok ()`
becomes `.error (.failed poolError)`, `.error (.failed cause)` becomes `.error (.failed ...)` with
the pool context appended, and a `.error (.refused refusal)` becomes an outer `IO.userError`
naming both the refusal and the shutdown failure), while with a successful shutdown the runtime's
result returns unchanged. `h1-single-pinned-streaming-1` drives this route and is its single fixed arm. Its
behavior is pinned by `http-server-leanin-h1-single-pinned-streaming-contract` (282 PASS assertions
across rows R1–R7, no measured values asserted). `h1-single-pinned-streaming-1` and `serveH1SinglePinnedStreaming` name the single-topology pinned-streaming arm and route directly.

`HttpServerLeanin.serveH1SinglePinnedBuffered` is the single/pinned/buffered/h1 route: one caller-owned loop with
1 acceptor and 1 worker, the acceptor being worker 0 on that loop, and the compiled connection
body scheduled on worker 0's pinned lane. The `bench-serving --mode h1-single-pinned-buffered` mode drives `serveH1SinglePinnedBuffered` and is preserved for the historical 20-arm serving matrix; it is not a scaling arm of this driver.

`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` is the carrier-group/pinned/streaming/h2 route: `n` workers =
`n` carriers = `n` acceptors, each accepted `PinnedConn` body on its accepting owner lane, fixed
inline dispatch, and an `H2StreamingHandler` that consumes the live `H2BodyReader` cursor.
`HttpServerLeanin.serveH2SinglePinnedStreaming` is the single/pinned/streaming/h2 caller-owned route on one
`CarrierLoop` with 1 acceptor on the caller loop and worker 0; it is not a scaling arm.
`serveH1CarrierGroupPinnedBuffered` is the driver's carrier-group/pinned/buffered/h1 arm,
`serveH1SingleQueuedBuffered` is the driver's single/queued/buffered/h1 arm, and
`serveH1SinglePinnedStreaming` is the driver's single/pinned/streaming/h1 arm; the single shapes `serveH1SinglePinnedBuffered` (single/pinned/buffered/h1) and `serveH2SinglePinnedStreaming` (single/pinned/streaming/h2) remain out of scope of this driver and are not scaling arms.

### Default construction

The driver defaults to `--rounds 5`, `--warmup-seconds 2`, `--measure-seconds 10`, `--clients 4`,
`--h2-streams 8`, and `--out bench/results/shared-scaling`. Each round runs all seventeen arms: odd
rounds (`1`, `3`, `5`) run the declared order and even rounds (`2`, `4`) run the exact reverse
order, giving 85 measured runs for the default five rounds. Each arm and round starts one fresh
`bench-serving` process with FIFO-held stdin and waits for its announced `PORT` line. One
`h2load` duration-mode invocation per arm and round runs a same-process discard warmup of 2
seconds followed by a fixed 10-second measured window (`-D 10 --warm-up-time=2`, with no `-n`
request-count flag): HTTP/1.1 arms run `--h1 -c 4`, and HTTP/2 arms run `-p h2c -m 8 -c 4`, all
against loopback `127.0.0.1` and the fixed 200-byte `bench-serving` response body. Warmup
requests are discarded from h2load's measured `requests:` line, while the `finished in` duration
includes the warmup window and is recorded separately as `h2load_finished_s` beside the
driver-observed invocation wall time `wall_s`.

### Reference-instance baseline rows

The corrected reference baseline is the focused run of `2026-12-19T13:53:03Z` at git head `e52bdc8`
(LeanIn v0.26.0) on a leased spot `c4-highcpu-8` (8 vCPU, 16 GB) in `europe-west9-a`, Linux
6.18.64, Intel Xeon Platinum 8581C CPU @ 2.30 GHz, 8 online CPUs (`nproc=8`, `nproc --all=8`,
`Cpus_allowed_list` 0-7), 4 cores x 2 SMT threads per core, with `OMP_NUM_THREADS` and
`LEAN_NUM_THREADS` unset. The run used the defaults above (`--rounds 5`, `--warmup-seconds 2`,
`--measure-seconds 10`, `--clients 4`, `--h2-streams 8`) inside one systemd scope capped at
`CPUQuota=750%` and `MemoryMax=14G`; server and h2load share that scope, and the 4 client
connections mean n=8 cannot occupy all 8 acceptors simultaneously (each round's
`scaling-connection` rows carry the accepted-loop distribution). All 40 measured runs completed
with zero failed, errored, or timed-out requests. These baseline rows cover the historical eight-arm run; no baseline is claimed here for the added `h1-carrier-group-pinned-buffered-n`, `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms.

The canonical focused arm names are `h1-carrier-group-queued-buffered-n`,
`h1-carrier-group-pinned-buffered-n`, `h1-single-queued-buffered-n`,
`h1-single-pinned-streaming-1` and `h2-carrier-group-pinned-streaming-inline-n`, with routes
`serveH1CarrierGroupQueuedBuffered`, `serveH1CarrierGroupPinnedBuffered`,
`serveH1SingleQueuedBuffered`, `serveH1SinglePinnedStreaming`,
`serveH1SinglePinnedBuffered` and `serveH2SinglePinnedStreaming`, and handler type
`BufferedHandler`. The historical baseline rows below keep their recorded old arm labels. The
matrix axes (`topology`, `placement`, `handler contract`, `protocol`, count) name their actual
shapes. In this section, `queued`/`pinned` describe placement and `buffered`/`streaming` describe
the handler contract.

| Arm | Median req/s (min-max) | Median p50 | Median p99 | Median server CPU | Median client CPU | vs n=1 |
| --- | --- | --- | --- | --- | --- | --- |
| `h1-shared-1` | 80177.50 (77567.40-81696.10) | 49 us | 61 us | 9.15 s | 5.65 s | 1.00x |
| `h1-shared-2` | 114973.10 (78692.80-127969.80) | 36 us | 50 us | 18.54 s | 6.96 s | 1.43x |
| `h1-shared-4` | 132041.30 (128913.20-134948.00) | 29 us | 44 us | 27.15 s | 7.92 s | 1.65x |
| `h1-shared-8` | 134531.70 (131088.70-136780.80) | 28 us | 43 us | 37.07 s | 7.94 s | 1.68x |
| `h2-shared-1` | 7824.40 (7570.50-8105.70) | 4020 us | 4560 us | 14.02 s | 0.93 s | 1.00x |
| `h2-shared-2` | 7344.70 (6661.20-7383.20) | 5640 us | 6510 us | 22.38 s | 1.14 s | 0.94x |
| `h2-shared-4` | 6463.80 (6269.90-7066.40) | 4940 us | 7000 us | 36.64 s | 1.33 s | 0.83x |
| `h2-shared-8` | 4619.70 (3808.70-5175.60) | 5610 us | 10630 us | 60.35 s | 1.31 s | 0.59x |

Per-round `req_s` values (alternating arm order; raw files under the run output directory):

| Arm | Round 1 | Round 2 | Round 3 | Round 4 | Round 5 |
| --- | --- | --- | --- | --- | --- |
| `h1-shared-1` | 81696.10 | 77696.70 | 77567.40 | 80177.50 | 81054.80 |
| `h1-shared-2` | 114973.10 | 110075.80 | 122743.30 | 78692.80 | 127969.80 |
| `h1-shared-4` | 134948.00 | 131977.90 | 128913.20 | 132041.30 | 133135.90 |
| `h1-shared-8` | 136780.80 | 133278.40 | 131088.70 | 134531.70 | 136718.40 |
| `h2-shared-1` | 8105.70 | 7965.20 | 7570.50 | 7752.00 | 7824.40 |
| `h2-shared-2` | 7383.20 | 6661.20 | 7344.70 | 7183.10 | 7361.20 |
| `h2-shared-4` | 6438.00 | 7066.40 | 6487.30 | 6463.80 | 6269.90 |
| `h2-shared-8` | 4619.70 | 4666.60 | 5175.60 | 4482.70 | 3808.70 |

The corrected baseline shows the expected carrier-group queued-buffered H1 scaling: `h1-carrier-group-queued-buffered-n`
rises from 80177.50 req/s at n=1 to 132041.30 at n=4 and 134531.70 at n=8 (1.65x and 1.68x over
n=1), saturating at the 4 physical cores while n=8 adds little over n=4. `h1-shared-2` has one
low outlier round (78692.80; median 114973.10, spread 42.9%) while n=4 and n=8 spreads are 4.6% and
4.2%. In contrast `h2-carrier-group-pinned-streaming-inline-n` declines with n: 7824.40 at n=1, 7344.70 at n=2, 6463.80 at n=4,
and 4619.70 at n=8 (0.59x n=1), while median server CPU rises from 14.02 s to 60.35 s and p50
rises from 4020 us to 5610 us; with only 4 client connections this is contention/overhead rather
than connection scaling and is the baseline for the following H2 investigation. Historical
20-arm short-run rows and the single caller-loop `h1-shared` rows remain preserved as history and
are not rewritten; the recorded `h1-shared-1` baseline row here is the carrier-group queued-buffered route, not the older
single caller-loop route.

### Recorded fields, metadata, and raw files

The driver prints keyed `scaling-meta`, `scaling`, and `scaling-connection` lines and writes raw
per-arm/round h2load files (`<arm>-r<round>.txt`) plus `metadata.txt` under the output directory.
Each `scaling` line records the round, arm, route, mode, axes (`topology`, `placement`,
`handler_contract`, `protocol`), `workers = n` and `acceptors = n` on carrier-group arms or
`acceptors = 1` on `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms, announced `url_port`, actual
measured-phase completed requests (`completed`), `req_s`, `p50`, `p99`, zero
`failed`/`errored`/`timeout`, `wall_s`, `h2load_finished_s`, `warmup_s`, `measure_s`, server CPU
seconds (`server_cpu_s`, from the server process's `/proc/<pid>/stat` utime+stime delta), client
CPU seconds (`client_cpu_s`, h2load user+system time), load average before and after
(`load_before`/`load_after`, first field of `/proc/loadavg`), `server_connections`, and
`client_connections`. Each `scaling-connection` line immediately after its `scaling` row records
one accepted-loop/worker identity (`accepted_loop=<nat|none>`, the accepting loop id) and its
`connections=<n>`, sorted by accepted-loop key, and the block's connections sum to the row's
`server_connections`.

`scaling-meta` records the timestamp, h2load, Lean, git head, and uname metadata; the arms,
rounds, warmup, measure, clients, h2-streams, alternation, mode/route mappings,
`count_convention`, `workers`, and `acceptors` fields; and the actual runtime topology, CPU
affinity, and thread environment sampled at run time: `nproc`, `nproc_all` (`nproc --all`),
`lscpu` summary fields, CPU online mask, process affinity `Cpus_allowed_list`, and
`OMP_NUM_THREADS` and `LEAN_NUM_THREADS` (recorded as `unset` when absent). No fixed `nproc`
number is assumed or documented here; the actual topology is whatever the run records, and
`metadata.txt` holds the raw sampled topology and thread-environment output. Figures and
snapshot values are never asserted by the contracts; only structure, bindings, and clean-run
relations are checked.

### Dry-run overrides and commands

Short-window local dry-runs accept `--rounds`, `--warmup-seconds`, `--measure-seconds`,
`--clients`, `--h2-streams`, and `--out` (positive integers for the numeric options; `--out`
names a directory); `--help` prints the usage and exits 0 without starting a server. A 2-round
short-window run executes all seventeen arms twice, producing 34 scaling rows, 34 duration-mode
`h2load` invocations, and 34 raw per-(arm, round) files plus `metadata.txt` (35 files). Run from the
repository root through the dev shell:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
  --rounds 2 --warmup-seconds 2 --measure-seconds 1 --out bench/results/shared-scaling-dry
```

The driver's shape contract and the updated serving-mode and usage contracts run through the
same flake:

```bash
nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh
nix develop "path:$PWD" -c bash bench/contracts/serving-modes.sh
nix develop "path:$PWD" -c bash bench/contracts/h2-serving-shape.sh
```

`shared-scaling-shape.sh` checks the fixed seventeen arms, their route/axis/count mapping, the
alternating order and per-arm/round h2load duration/warmup argv, metadata and connection-row
shape, raw files, and a bounded short-window dry-run. `serving-modes.sh` now includes the `h1-carrier-group-queued-buffered`, `h1-carrier-group-queued-buffered --workers 4`, `h1-carrier-group-pinned-buffered`, `h1-carrier-group-pinned-buffered --workers 4`, `h1-single-queued-buffered`, `h1-single-queued-buffered --workers 4` and `h1-single-pinned-streaming` rows with their `serve-connection` rows, and `h2-serving-shape.sh` includes the `h1-carrier-group-pinned-buffered`, `h1-carrier-group-queued-buffered`, `h1-single-queued-buffered` and `h1-single-pinned-streaming` usage tokens among the thirteen supported mode tokens. The
historical 20-arm matrix, its driver, contract, and recorded rows remain unchanged.

The driver remains a development-loop instrument on a shared host with no CPU pinning, loopback
`127.0.0.1` traffic only, and the fixed 200-byte `bench-serving` response body. The reference
baseline above was recorded on the leased reference gcloud instance; re-measure it when the
routes, the LeanIn runtime or pin, or `bench-serving` changes.

## Recorded workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)

This section records the paired workstation development-loop measurement of the opt-in HTTP/2
inline response fast path in `HttpServerLeanin` (`h2InlineResponseBufferLimit`, 4096 octets). The
benchmark arms `h2-inline` and `h2-shared` set `inlineResponsePrefetch := true` in
`bench/ServeBench.lean` to measure the opt-in bounded fast path; default routes
(`inlineResponsePrefetch := false`) remain streaming, and `h2-serve`'s `.mailbox` dispatch is
unchanged. The fast path preserves core HTTP/2 flow control: under a zero or insufficient peer
send window, an eligible opted-in response remains on the bounded fast path with its body of at
most `4096` octets buffered in the core response body and `DATA` withheld until `WINDOW_UPDATE`;
source-side gated or backpressured sources and ineligible shapes remain streaming under default
routes, and no send window is bypassed. The before tree is base commit
`9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92` and the after
tree is production commit `a4e8d26863c92e55efda3ad1c5e6d0bd1988879f`; both pin LeanIn `v0.26.0` at
commit `8e75510b78165c89c7d1f1207c4e1de42dc093f8` and `sc_tls` `v0.7.0` at commit
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. Documentation edits were made only after the measured
production commit and do not change the bench binaries or production sources. The dependencies
are not copied from the current checkout: each tree materializes them with `lake update` in its
own `bench` workspace at the pinned revisions, then pins and verifies them with
`git checkout --detach` and `git rev-parse` before building. All earlier sections above are
preserved as history and unchanged.

Host and tool metadata recorded by the paired and callgrind drivers: `uname=Linux 6.18.68`,
`nproc=32`, `cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor`, `governor=performance`,
`Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)`,
`h2load nghttp2/1.70.0`, `valgrind-3.27.1`, and `node_version=v24.21.0`. These are workstation
development-loop baselines: values are recorded, never asserted; throughput uses no CPU pinning;
the host load is shared and recorded per row; canonical figures come from the leased reference
gcloud instance. The `h2paired-meta` timestamps were `2026-12-19T15:50:01Z`
(`h2-shared --workers 4`), `2026-12-19T15:50:14Z` (`h2-inline --workers 1`), and
`2026-12-19T15:50:27Z` (`h2-shared --workers 1`).

Fresh-export preflight (run outside the build block to confirm `lake update` materializes both
pinned dependencies from the manifest):

```bash
TREE_PRE="$(mktemp -d)"
git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 | tar -x -C "$TREE_PRE"
(cd "$TREE_PRE" && nix develop "path:$TREE_PRE" -c bash -c 'cd bench && lake update')
git -C "$TREE_PRE/bench/.lake/packages/leanin" rev-parse HEAD
git -C "$TREE_PRE/bench/.lake/packages/sc_tls" rev-parse HEAD
```

Exact export, build, and measurement commands (run from the repository root through the flake):

```bash
# Export the before tree outside the repository and materialize each tree's manifest dependencies.
TREE_BEFORE="$(mktemp -d)"
git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 | tar -x -C "$TREE_BEFORE"
# Materialize each tree's bench manifest dependencies in that tree's own workspace.
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake update')
nix develop "path:$PWD" -c bash -c 'cd bench && lake update'
# Pin and verify the materialized dependencies at the recorded revisions.
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8
git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8
test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
# Build bench-serving on both trees.
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving')
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving'

# Paired throughput runs: h2-shared --workers 4, h2-shared --workers 1, h2-inline --workers 1.
nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
  --mode h2-shared --workers 4 --clients 4 --h2-streams 8 \
  --requests 4000 --warmup 1000 --rounds 3 \
  --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
  --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
  --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
  --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
  --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --out bench/results/paired-h2-serving-h2-shared-w4
nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
  --mode h2-shared --workers 1 --clients 4 --h2-streams 8 \
  --requests 4000 --warmup 1000 --rounds 3 \
  --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
  --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
  --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
  --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
  --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --out bench/results/paired-h2-serving-h2-shared-w1
nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
  --mode h2-inline --workers 1 --clients 4 --h2-streams 8 \
  --requests 4000 --warmup 1000 --rounds 3 \
  --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
  --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
  --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
  --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
  --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --out bench/results/paired-h2-serving-h2-inline-w1

# Gated callgrind runs: before and after for h2-shared and h2-inline.
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
  --arm h2-shared --workers 1 --requests 200 --path /bench \
  --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-before \
  --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
  --arm h2-inline --workers 1 --requests 200 --path /bench \
  --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-before \
  --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
  --arm h2-shared --workers 1 --requests 200 --path /bench \
  --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-after \
  --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
  --arm h2-inline --workers 1 --requests 200 --path /bench \
  --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-after \
  --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
```

### Paired throughput construction and rows

Paired throughput construction: each measured run starts one fresh `bench-serving` process per arm
per run with FIFO-held stdin and `--mode <mode> --workers <workers>`, driven by
`h2load -n 4000 -p h2c -m 8 -c 4` on loopback `127.0.0.1`; one discard 1000-request warmup
`h2load` run is made per arm (A then B) before round 1; one session alternates A then B per round
for 3 rounds; no CPU pinning is used. Every `h2paired` row records `round`, `arm`, `order`,
`url_port`, `mode`, `workers`, `clients`, `streams`, `completed`, `failed`, `errored`, `timeout`,
`req_s`, `p50`, `p99`, `wall_s`, `load_before`, `load_after`, `git_head`, `leanin_rev`, and the
server binding. The host load average is the first field of `/proc/loadavg`, read before and after
every measured run and recorded per row; `wall_s` is the elapsed seconds across the `h2load`
process invocation measured with `date +%s%N`. Raw per-(round, arm) `h2load` files (A-r1.txt
through B-r3.txt) are under `bench/results/paired-h2-serving-h2-shared-w4`,
`bench/results/paired-h2-serving-h2-shared-w1`, and
`bench/results/paired-h2-serving-h2-inline-w1`.

Raw `h2paired` rows as printed with the server path shown as `$TREE_BEFORE` or `$PWD`:

```text
h2paired round=1 arm=A order=1 url_port=34879 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=8553.26 p50=2.99ms p99=5.82ms wall_s=0.476 load_before=10.48 load_after=10.48 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=1 arm=B order=2 url_port=36665 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=13351.05 p50=2.19ms p99=4.11ms wall_s=0.309 load_before=10.48 load_after=10.48 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=A order=3 url_port=34921 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=9358.80 p50=2.64ms p99=6.28ms wall_s=0.436 load_before=10.48 load_after=10.48 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=B order=4 url_port=37321 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=11525.78 p50=2.20ms p99=5.21ms wall_s=0.356 load_before=10.20 load_after=10.20 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=A order=5 url_port=42723 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=9095.13 p50=2.69ms p99=5.53ms wall_s=0.448 load_before=10.20 load_after=10.20 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=B order=6 url_port=36881 mode=h2-shared workers=4 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=14199.10 p50=1.68ms p99=4.05ms wall_s=0.289 load_before=10.20 load_after=10.20 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=1 arm=A order=1 url_port=42781 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10443.76 p50=2.91ms p99=4.42ms wall_s=0.391 load_before=11.26 load_after=11.26 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=1 arm=B order=2 url_port=36687 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=16113.83 p50=2.06ms p99=2.59ms wall_s=0.257 load_before=11.26 load_after=11.26 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=A order=3 url_port=40239 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10543.63 p50=2.81ms p99=4.18ms wall_s=0.388 load_before=11.26 load_after=11.26 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=B order=4 url_port=37941 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=16557.32 p50=1.81ms p99=2.68ms wall_s=0.251 load_before=11.26 load_after=11.26 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=A order=5 url_port=37461 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10221.55 p50=2.97ms p99=4.31ms wall_s=0.400 load_before=11.26 load_after=11.26 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=B order=6 url_port=34785 mode=h2-inline workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=17851.56 p50=1.67ms p99=2.66ms wall_s=0.232 load_before=11.26 load_after=11.26 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=1 arm=A order=1 url_port=44059 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10454.05 p50=2.96ms p99=4.33ms wall_s=0.391 load_before=10.36 load_after=10.36 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=1 arm=B order=2 url_port=43929 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=17554.87 p50=1.80ms p99=2.29ms wall_s=0.236 load_before=10.36 load_after=10.36 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=A order=3 url_port=40827 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10861.51 p50=2.87ms p99=5.03ms wall_s=0.377 load_before=9.61 load_after=9.61 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=2 arm=B order=4 url_port=38261 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=17148.39 p50=1.74ms p99=2.55ms wall_s=0.241 load_before=9.61 load_after=9.61 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=A order=5 url_port=34737 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=10252.44 p50=3.05ms p99=4.08ms wall_s=0.399 load_before=9.61 load_after=9.61 git_head=9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$TREE_BEFORE/bench/.lake/build/bin/bench-serving
h2paired round=3 arm=B order=6 url_port=43055 mode=h2-shared workers=1 clients=4 streams=8 completed=4000 failed=0 errored=0 timeout=0 req_s=15469.70 p50=1.99ms p99=2.66ms wall_s=0.267 load_before=9.61 load_after=9.61 git_head=a4e8d26863c92e55efda3ad1c5e6d0bd1988879f leanin_rev=8e75510b78165c89c7d1f1207c4e1de42dc093f8 server=$PWD/bench/.lake/build/bin/bench-serving
```

Median, min-max, and delta table (values copied from the raw rows above; raw rows are
authoritative):

| Arm | Before median req/s (min-max) | After median req/s (min-max) | Median delta | req/s unit and construction |
| --- | --- | --- | --- | --- |
| `h2-shared --workers 4` | 9095.13 (8553.26-9358.80) | 13351.05 (11525.78-14199.10) | +46.79% | req/s = h2load printed `req_s` field; arm headline = median of the 3 raw rounds with min-max; delta = (after median - before median) / before median * 100% |
| `h2-inline --workers 1` | 10443.76 (10221.55-10543.63) | 16557.32 (16113.83-17851.56) | +58.54% | req/s = h2load printed `req_s` field; arm headline = median of the 3 raw rounds with min-max; delta = (after median - before median) / before median * 100% |
| `h2-shared --workers 1` | 10454.05 (10252.44-10861.51) | 17148.39 (15469.70-17554.87) | +64.04% | req/s = h2load printed `req_s` field; arm headline = median of the 3 raw rounds with min-max; delta = (after median - before median) / before median * 100% |

All three runs record arm B above arm A in all three rounds: `h2-shared --workers 4`,
`h2-inline --workers 1`, and `h2-shared --workers 1` each show the after arm's median above the
before arm's median with every round paired in the same direction. No causal attribution beyond
the recorded paired numbers is claimed.

### Callgrind construction and rows

Callgrind construction: each arm runs one `bench-serving --mode <arm> --workers 1` server and one
loopback connection with `taskset -c 2` for the server and `taskset -c 3` for the client (disjoint
CPUs), the server started under `valgrind --tool=callgrind --instr-atstart=no --callgrind-out-file=<profile>`. The Node client drives 200 sequential keep-alive `GET /bench`
requests over that one connection. Instrumentation is turned on with `callgrind_control -i on <pid>` before `GO` and off with `callgrind_control -i off <pid>` after `DONE` is validated while
the connection is still open, so connection setup and shutdown are excluded. Profiles are under
`bench/results/h2-callgrind-before/callgrind.h2-shared.out`,
`bench/results/h2-callgrind-before/callgrind.h2-inline.out`,
`bench/results/h2-callgrind-after/callgrind.h2-shared.out`, and
`bench/results/h2-callgrind-after/callgrind.h2-inline.out`.

Shared `cg-meta` fields printed by all four runs:

```text
cg-meta workers=1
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
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
```

Per-run `cg-meta` bindings (the server path is shown as `$TREE_BEFORE` or `$PWD`):

| Run | arm | mode | timestamp | profile | server_bin |
| --- | --- | --- | --- | --- | --- |
| before `h2-shared` | `h2-shared` | `h2-shared` | 2026-12-19T15:50:43Z | `bench/results/h2-callgrind-before/callgrind.h2-shared.out` | `$TREE_BEFORE/bench/.lake/build/bin/bench-serving` |
| before `h2-inline` | `h2-inline` | `h2-inline` | 2026-12-19T15:50:58Z | `bench/results/h2-callgrind-before/callgrind.h2-inline.out` | `$TREE_BEFORE/bench/.lake/build/bin/bench-serving` |
| after `h2-shared` | `h2-shared` | `h2-shared` | 2026-12-19T15:51:13Z | `bench/results/h2-callgrind-after/callgrind.h2-shared.out` | `$PWD/bench/.lake/build/bin/bench-serving` |
| after `h2-inline` | `h2-inline` | `h2-inline` | 2026-12-19T15:51:26Z | `bench/results/h2-callgrind-after/callgrind.h2-inline.out` | `$PWD/bench/.lake/build/bin/bench-serving` |

Callgrind summary (copied from the four runs above; the raw rows remain authoritative):

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared` | before | 130724535 | 653622.7 | 1174469 | 19177326 | 95886.6 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-shared` | after | 97161257 | 485806.3 | 910996 | 15020352 | 75101.8 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-inline` | before | 131346028 | 656730.1 | 1180580 | 19279837 | 96399.2 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-inline` | after | 97191871 | 485959.4 | 911608 | 15028889 | 75144.4 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

Category rows (instructions by category as printed by `bench/scripts/h1-callgrind-summarize.py`):

| arm | side | http Ir | runtime Ir | alloc Ir | system Ir | other Ir |
| --- | --- | --- | --- | --- | --- | --- |
| `h2-shared` | before | 14466099 | 67024860 | 19177326 | 6647962 | 23408288 |
| `h2-shared` | after | 14208422 | 47432418 | 15020352 | 4039806 | 16460259 |
| `h2-inline` | before | 14473449 | 67353337 | 19279837 | 6742990 | 23496415 |
| `h2-inline` | after | 14204720 | 47453110 | 15028889 | 4044175 | 16460977 |

`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is
allocation instructions per request: allocation `Ir` divided by `requests`. Each recorded callgrind
run used `requests=200`, and `bench/scripts/h1-callgrind-summarize.py` reports both ratios to one
decimal place, so every row's `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its
`alloc Ir / 200`.

Observed deltas (after minus before): for `h2-shared`, `-33,563,278 Ir (-25.67%)`,
`-167,816.4 Ir/req (-25.67%)`, `-263,473 allocation calls (-22.43%)`, `-4,156,974 allocation Ir (-21.68%, -20,784.8 Ir/req)`, `http Ir -257,677 (-1.78%)`, and `runtime Ir -19,592,442 (-29.23%)`;
for `h2-inline`, `-34,154,157 Ir (-26.00%)`, `-170,770.7 Ir/req (-26.00%)`, `-268,972 allocation calls (-22.78%)`, `-4,250,948 allocation Ir (-22.05%, -21,254.8 Ir/req)`, `http Ir -268,729 (-1.86%)`, and `runtime Ir -19,900,227 (-29.55%)`. Each percentage is the change relative to the
before value, `(after - before) / before * 100%`, rounded to two decimal places.

Limits and cadence: throughput rows are workstation development-loop baselines on a shared host
with no CPU pinning, loopback `127.0.0.1` traffic only, and the fixed 200-byte `bench-serving`
response body. The callgrind rows cover 200 sequential keep-alive requests over one loopback
connection with one 200-byte response body and one run of each command; connection setup and
shutdown are excluded, and the rows record observed instruction and allocation counts with no
timing or causal attribution beyond the recorded counts. Values are recorded and never asserted.
Re-measure this section whenever the inline HTTP/2 response delivery path, the LeanIn pin, or
`bench-serving` changes; a later run on the leased reference gcloud instance replaces these
workstation development-loop baselines as the canonical figures.

## Recorded workstation development-loop raw-op pin adoption (LeanIn v0.26.1)

This section records the workstation development-loop raw-op pin adoption measurements at LeanIn
`v0.26.1`. The historical sections above, including the `v0.26.0` baseline, H1 verification, and
client facade rows, remain preserved as history and are unchanged.

### Measured code state

- Base tree (before): exported with
  `git archive b80e4512cf383f37e5f4ea2b47c40b9726ac28d7` from commit
  `b80e4512cf383f37e5f4ea2b47c40b9726ac28d7`, with LeanIn `v0.26.0` at commit
  `8e75510b78165c89c7d1f1207c4e1de42dc093f8` and `sc_tls` `v0.8.0` at commit
  `766d720d0cc55416b634772b192f807265c2e6c2`.
- After tree: worktree at commit `fc41071acd10795aa6d59918845390f493a6ba0f`, with LeanIn
  `v0.26.1` at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87` and `sc_tls` `v0.8.0` at
  commit `766d720d0cc55416b634772b192f807265c2e6c2`.
- The before tree's `bench/.lake/packages/leanin` and `bench/.lake/packages/sc_tls` were seeded
  from a materialized bench workspace, copied into the exported tree, and detached to LeanIn
  `v0.26.0` (`8e75510...`) and `sc_tls` `v0.8.0` (`766d720...`). A minimal `.git` metadata
  directory at the before tree root holds `HEAD` set to the base commit and
  `objects/info/alternates` pointing at the repository object database (no commit and no identity
  written), so `run-shared-scaling.sh` reports `git_head=b80e451`. The after tree was built in
  place at `fc41071`.

### Host and construction

Host metadata reported by the runs: timestamps `2026-12-19T16:00:54Z` (callgrind before),
`2026-12-19T16:01:11Z` (callgrind after), `2026-12-19T16:01:41Z` (paired `h2-serve-4`),
`2026-12-19T16:02:22Z` (scaling before), and `2026-12-19T16:07:34Z` (scaling after); host
`guanyin`, `uname` `Linux 6.18.68`, `nproc` 32, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`,
governor `performance`, Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`,
`valgrind-3.27.1`, and `h2load nghttp2/1.70.0`. Callgrind pinned `taskset -c 2` on the server and
`taskset -c 3` on the client (disjoint); the paired `h2-serve-4` and scaling runs used no CPU
pinning (`pinning=none`; scaling `cpus_allowed_list=0-31`, `OMP_NUM_THREADS=unset`,
`LEAN_NUM_THREADS=unset`). All traffic was loopback `127.0.0.1` against the fixed 200-byte
`bench-serving` response body.

### Reproducible commands

Run from the repository root through the flake. The starting tree is built first so
`bench/.lake/packages` exists for copying; the before tree is built outside the repository; raw
output directories under `bench/results/` are ignored, uncommitted run state.

After-tree build:

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving'
```

Before-tree setup and build:

```bash
TREE_BEFORE=$(mktemp -d)
git archive b80e4512cf383f37e5f4ea2b47c40b9726ac28d7 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2
mkdir -p "$TREE_BEFORE/.git/objects/info" "$TREE_BEFORE/.git/refs"
printf '%s\n' b80e4512cf383f37e5f4ea2b47c40b9726ac28d7 > "$TREE_BEFORE/.git/HEAD"
printf '%s\n' "$(cd "$(git rev-parse --git-common-dir)" && pwd)/objects" > "$TREE_BEFORE/.git/objects/info/alternates"
nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving'
```

Callgrind, same-session before then after, over `bench-serving --mode h2-serve --workers 1` with
FIFO-held stdin:

```bash
run_callgrind_pin() {
  local label="$1" server_bin="$2" out="bench/results/raw-op-callgrind"
  local capture="$out/callgrind.$label.server.txt"
  local profile="$out/callgrind.$label.out"
  local fifo; fifo="$(mktemp -u)"
  mkdir -p "$out"
  mkfifo "$fifo"
  taskset -c 2 valgrind --tool=callgrind --instr-atstart=no \
    --callgrind-out-file="$profile" "$server_bin" --mode h2-serve --workers 1 \
    <"$fifo" >"$capture" 2>"$out/callgrind.$label.valgrind.txt" &
  local server_pid=$!
  exec 3>"$fifo"
  local port=""
  while [ -z "$port" ]; do
    port="$(sed -n 's/^PORT \([0-9][0-9]*\)$/\1/p' "$capture" | head -n 1)"
    [ -n "$port" ] || sleep 0.05
  done
  callgrind_control -i on "$server_pid" >>"$out/callgrind.$label.control.txt" 2>&1
  taskset -c 3 h2load -n 200 -p h2c -m 1 -c 1 "http://127.0.0.1:$port/bench" \
    >"$out/callgrind.$label.h2load.txt" 2>&1
  callgrind_control -i off "$server_pid" >>"$out/callgrind.$label.control.txt" 2>&1
  exec 3>&-
  wait "$server_pid"
  rm -f "$fifo"
  python3 bench/scripts/h1-callgrind-summarize.py \
    --profile "$profile" --requests 200 >"$out/callgrind.$label.summary.txt"
  callgrind_annotate --inclusive=no --auto=no "$profile" \
    >"$out/callgrind.$label.annotate.txt"
}
run_callgrind_pin before-v0.26.0 "$TREE_BEFORE/bench/.lake/build/bin/bench-serving"
run_callgrind_pin after-v0.26.1 "$PWD/bench/.lake/build/bin/bench-serving"
```

Paired `h2-serve-4` run (three rounds alternating A then B, one discard `1000`-request warmup per
arm, `h2load -n 4000 -p h2c -m 8 -c 4`, fresh server per run, no CPU pinning):

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
  --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
  --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
  --git-head-a b80e4512cf383f37e5f4ea2b47c40b9726ac28d7 \
  --git-head-b fc41071acd10795aa6d59918845390f493a6ba0f \
  --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
  --leanin-b 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87 \
  --rounds 3 --nrequests 4000 --warmup 1000 \
  --out bench/results/paired-h2-serve-4-raw-op
```

Focused shared-route scaling, before then after, with the driver defaults (`--warmup-seconds 2`,
`--measure-seconds 10`, `--clients 4`, `--h2-streams 8`) and `--rounds 3`:

```bash
(cd "$TREE_BEFORE" && nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
  --rounds 3 --out bench/results/shared-scaling-raw-op-before)
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
  --rounds 3 --out bench/results/shared-scaling-raw-op-after
```

### Callgrind instruction attribution

Callgrind ran `bench-serving --mode h2-serve --workers 1` under
`valgrind --tool=callgrind --instr-atstart=no --callgrind-out-file=<profile>` with FIFO-held
stdin, waited for the server `PORT` line, enabled `callgrind_control -i on <pid>` after `PORT`
and before `h2load`, ran
`taskset -c 3 h2load -n 200 -p h2c -m 1 -c 1 http://127.0.0.1:<port>/bench`, and ran
`callgrind_control -i off <pid>` immediately after `h2load` returned while the server was still
running. The instrumented window includes the HTTP/2 handshake and 200 requests on one
connection and excludes server startup and shutdown. Both runs recorded 200 succeeded, 0 failed,
0 errored, 0 timeout and identical traffic of 45030 bytes (1400 headers + 40000 data);
`h2load_exit=0` and `server_exit=0`. Recorded `/proc/loadavg` first-field loads were
`16.37 15.29 13.46` before / `15.01 15.03 13.39` after for the `v0.26.0` run and
`14.24 14.87 13.36` before / `13.58 14.72 13.32` after for the `v0.26.1` run.

Summary rows (values copied from `bench/scripts/h1-callgrind-summarize.py` and
`callgrind_annotate --inclusive=no --auto=no`; deltas are after minus before):

| Metric | Before (v0.26.0) | After (v0.26.1) | Delta | Unit and construction |
| --- | --- | --- | --- | --- |
| Total Ir | 153760755 | 135699558 | -18061197 (-11.75%) | Ir instructions counted over the instrumented window; one connection, HTTP/2 handshake and 200 requests, server startup/shutdown excluded |
| Ir/request | 768803.8 | 678497.8 | -90306.0 (-11.75%) | Ir/request = Ir total / 200 requests, reported to one decimal place by `bench/scripts/h1-callgrind-summarize.py` |
| Alloc calls | 1544964 | 1539091 | -5873 (-0.38%) | allocator call records counted by the callgrind summarizer over the instrumented window |
| Alloc Ir | 25399875 | 25311755 | -88120 (-0.35%) | self Ir attributed to allocator symbols by `bench/scripts/h1-callgrind-summarize.py` |
| Alloc Ir/request | 126999.4 | 126558.8 | -440.6 (-0.35%) | alloc Ir/request = alloc Ir / 200 requests, reported to one decimal place by the summarizer |
| `np_ctx_raw_take_t` self Ir | 17466955 (11.36% share) | 69575 (0.05% share) | -17397380 (-99.60%) | `callgrind_annotate --inclusive=no --auto=no` self Ir of `np_ctx_raw_take_t`; share = self Ir / total Ir of the same run |
| `np_ctx_raw_take_t` incoming calls | 1210 | 605 | -605 (-50.00%) | call records targeting `np_ctx_raw_take_t` in the raw callgrind profile (`calls=` on caller edges `cfn=(1196)`): before 605 + 202 + 1 + 402, after 202 + 1 + 402 |
| `withdrawRawCtx` self Ir | 38855 (20100 boxed + 18755 unboxed) | absent (0) | -38855 (-100.00%) | `callgrind_annotate --inclusive=no --auto=no` self Ir of the boxed and unboxed `LeanIn.Runtime.Io.withdrawRawCtx` symbols; absent from the after annotate output |

### Paired h2-serve-4 rows

The paired run used `bench/scripts/run-paired-h2-serve-4.sh` with
`bench-serving --mode h2-serve --workers 4`, `h2load -n 4000 -p h2c -m 8 -c 4`, one discard
1000-request warmup per arm, three rounds alternating A then B, a fresh server per run, no CPU
pinning (`pinning=none`), `clients=4`, and `h2_max_concurrent_streams=8`. Arm A is the before
tree at `b80e4512cf383f37e5f4ea2b47c40b9726ac28d7` / LeanIn
`8e75510b78165c89c7d1f1207c4e1de42dc093f8`; arm B is the after tree at
`fc41071acd10795aa6d59918845390f493a6ba0f` / LeanIn
`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`. Every run recorded 4000 succeeded and 0 failed,
0 errored, 0 timeout.

| Round | Arm | req_s | p50 | p99 | completed | failed/errored/timeout | Load before | Load after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 9456.22 | 2.57ms | 6.01ms | 4000 | 0/0/0 | 12.53 | 12.53 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |
| 1 | B | 11792.14 | 1.95ms | 5.29ms | 4000 | 0/0/0 | 12.53 | 12.53 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |
| 2 | A | 8084.48 | 3.31ms | 6.79ms | 4000 | 0/0/0 | 12.53 | 12.53 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |
| 2 | B | 9652.42 | 2.49ms | 5.78ms | 4000 | 0/0/0 | 12.53 | 12.24 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |
| 3 | A | 10087.51 | 2.62ms | 5.94ms | 4000 | 0/0/0 | 12.24 | 12.24 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |
| 3 | B | 3555.35 | 6.16ms | 21.24ms | 4000 | 0/0/0 | 12.24 | 12.24 | req/s = h2load reported requests/second; p50/p99 = h2load request latency; completed/failed/errored/timeout = h2load request counts; load = `/proc/loadavg` first field before/after the run |

Three-round summary (the median of three values is the middle sorted value; raw rows above
remain authoritative and are never averaged):

| Arm | req/s median (min-max) | p50 median | p99 median | Unit and construction |
| --- | --- | --- | --- | --- |
| A (v0.26.0) | 9456.22 (8084.48-10087.51) | 2.62ms | 6.01ms | 3-round median of the per-round h2load reported req/s, p50, and p99 rows above |
| B (v0.26.1) | 9652.42 (3555.35-11792.14) | 2.49ms | 5.78ms | 3-round median of the per-round h2load reported req/s, p50, and p99 rows above |

Round 3 arm B (`req_s=3555.35`, `p50=6.16ms`, `p99=21.24ms`) is a shared-host outlier; it is
recorded raw and no causal or timing claim is made from it.

### Focused h2-shared scaling rows

The focused scaling run used `bench/scripts/run-shared-scaling.sh --rounds 3 --out ...` with the
driver defaults (`--warmup-seconds 2`, `--measure-seconds 10`, `--clients 4`, `--h2-streams 8`).
The `h2-shared-1/2/4/8` arms target `HttpServerLeanin.serveH2Inline` on 1/2/4/8
workers/carriers/acceptors with one fresh `bench-serving` process per arm and round (FIFO-held
stdin), `h2load` duration mode `-D 10 --warm-up-time=2 -p h2c -m 8 -c 4` over loopback
`127.0.0.1` and the fixed 200-byte response body. Before-run metadata: timestamp
`2026-12-19T16:02:22Z`, `git_head=b80e451`; after-run metadata: timestamp
`2026-12-19T16:07:34Z`, `git_head=fc41071`. `scaling-meta` recorded `nproc=32`, `nproc_all=32`,
architecture `x86_64`, 32 CPUs with online mask `0-31`, 2 threads per core, 16 cores per socket,
1 socket, 1 NUMA node, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, `lscpu_cpu_max_mhz=5763.3560`,
`cpus_allowed_list=0-31`, `OMP_NUM_THREADS=unset`, `LEAN_NUM_THREADS=unset`. Every row recorded
`failed=0 errored=0 timeout=0`. The `h1-shared-1/2/4/8` arms also ran in both runs and their raw
outputs exist in the run output directories; this section's focus is the `h2-shared` arms, so no
`h1-shared` values are tabulated or claimed here.

Before raw rows (`v0.26.0`):

| Arm | Round | req_s | p50 | p99 | completed | server_cpu_s | client_cpu_s | load_before | load_after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared-1` | 1 | 9545.30 | 3.17ms | 5.38ms | 95453 | 14.580 | 1.943 | 20.68 | 20.15 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-1` | 2 | 9194.40 | 3.33ms | 5.73ms | 91944 | 14.670 | 1.889 | 15.53 | 15.32 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-1` | 3 | 9987.20 | 2.79ms | 11.08ms | 99872 | 13.450 | 1.650 | 16.50 | 15.99 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 1 | 9689.00 | 3.17ms | 6.88ms | 96890 | 23.810 | 1.974 | 20.15 | 18.51 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 2 | 8193.00 | 3.45ms | 9.41ms | 81930 | 22.870 | 2.094 | 14.17 | 15.53 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 3 | 9157.30 | 3.33ms | 8.69ms | 91573 | 23.700 | 2.144 | 15.99 | 15.77 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 1 | 11542.00 | 2.24ms | 6.65ms | 115420 | 40.440 | 2.420 | 18.51 | 16.03 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 2 | 8552.10 | 3.52ms | 7.59ms | 85521 | 38.940 | 2.046 | 14.98 | 14.17 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 3 | 8827.70 | 3.43ms | 8.49ms | 88277 | 38.780 | 2.126 | 15.77 | 19.05 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 1 | 5879.20 | 5.49ms | 7.07ms | 58792 | 60.320 | 1.539 | 16.03 | 15.26 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 2 | 5913.00 | 5.41ms | 8.22ms | 59130 | 60.270 | 1.589 | 15.26 | 14.98 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 3 | 4064.60 | 7.89ms | 15.15ms | 40646 | 53.270 | 1.072 | 19.05 | 19.48 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |

After raw rows (`v0.26.1`):

| Arm | Round | req_s | p50 | p99 | completed | server_cpu_s | client_cpu_s | load_before | load_after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared-1` | 1 | 10197.50 | 3.08ms | 4.69ms | 101975 | 14.880 | 1.856 | 13.23 | 12.65 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-1` | 2 | 9607.40 | 3.20ms | 5.75ms | 96074 | 14.870 | 1.935 | 25.81 | 26.22 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-1` | 3 | 12226.80 | 2.54ms | 3.69ms | 122268 | 14.400 | 1.814 | 16.03 | 14.56 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 1 | 9197.60 | 2.97ms | 6.28ms | 91976 | 23.740 | 2.097 | 12.65 | 13.23 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 2 | 7549.20 | 3.74ms | 9.28ms | 75492 | 21.410 | 1.891 | 22.79 | 25.81 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-2` | 3 | 12387.70 | 2.41ms | 5.00ms | 123877 | 23.910 | 2.257 | 14.56 | 13.57 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 1 | 10124.50 | 3.11ms | 6.86ms | 101245 | 39.240 | 2.183 | 13.23 | 13.04 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 2 | 7106.10 | 4.05ms | 12.51ms | 71061 | 31.800 | 1.908 | 22.12 | 22.79 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-4` | 3 | 8503.20 | 3.85ms | 7.93ms | 85032 | 37.320 | 1.705 | 13.57 | 12.86 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 1 | 3639.90 | 8.31ms | 18.40ms | 36399 | 35.460 | 1.235 | 13.04 | 21.42 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 2 | 4333.00 | 6.30ms | 14.58ms | 43330 | 54.000 | 1.344 | 21.42 | 22.12 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |
| `h2-shared-8` | 3 | 6018.70 | 5.33ms | 7.31ms | 60187 | 60.410 | 1.583 | 12.86 | 12.39 | req_s = h2load req/s; p50/p99 = h2load request latency; completed = measured requests; cpu_s = utime+stime seconds; load = `/proc/loadavg` first field before/after |

Per-arm medians (3-round median of the raw rows above; the median of three values is the middle
sorted value; raw rows remain authoritative and are never averaged):

| Side | Arm | Median req_s (min-max) | Median p50 | Median p99 | Median server CPU | Median client CPU | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before | `h2-shared-1` | 9545.30 (9194.40-9987.20) | 3.17ms | 5.73ms | 14.580 s | 1.889 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| Before | `h2-shared-2` | 9157.30 (8193.00-9689.00) | 3.33ms | 8.69ms | 23.700 s | 2.094 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| Before | `h2-shared-4` | 8827.70 (8552.10-11542.00) | 3.43ms | 7.59ms | 38.940 s | 2.126 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| Before | `h2-shared-8` | 5879.20 (4064.60-5913.00) | 5.49ms | 8.22ms | 60.270 s | 1.539 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| After | `h2-shared-1` | 10197.50 (9607.40-12226.80) | 3.08ms | 4.69ms | 14.870 s | 1.856 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| After | `h2-shared-2` | 9197.60 (7549.20-12387.70) | 2.97ms | 6.28ms | 23.740 s | 2.097 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| After | `h2-shared-4` | 8503.20 (7106.10-10124.50) | 3.85ms | 7.93ms | 37.320 s | 1.908 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |
| After | `h2-shared-8` | 4333.00 (3639.90-6018.70) | 6.30ms | 14.58ms | 54.000 s | 1.344 s | 3-round median of the per-round rows above; req/s median with min-max across rounds; p50/p99 in ms; CPU seconds from utime+stime |

### Decision, limits, and cadence

The deterministic callgrind instruction attribution shows the expected raw-take reduction: total
Ir fell by 18061197 (-11.75%), `np_ctx_raw_take_t` self Ir fell by 17397380 (-99.60%, share
11.36% to 0.05%), its incoming call count halved from 1210 to 605 (-50.00%), and the boxed plus
unboxed `withdrawRawCtx` self Ir of 38855 is absent in the after profile. Allocator calls fell
by 5873 (-0.38%) and allocator Ir by 88120 (-0.35%). The deterministic instruction counts are
the evidenced effect of the raw-op pin adoption.

The throughput rows are workstation development-loop baselines on a shared host with recorded
`/proc/loadavg` first-field loads roughly 12 to 26 across the runs and three rounds per arm;
they are noisy, are recorded raw, and are never asserted. No stable throughput claim, timing
claim, or causal throughput attribution is made from them. The callgrind instrumentation window
includes the HTTP/2 handshake and 200 requests on one connection and excludes server startup and
shutdown. The upstream residual race window between the C raw take and the Lean callback remains
(it is safe under exact-ticket validation and fast-out) and is not eliminated by this pin
adoption. Canonical rows belong to the leased reference gcloud instance; these are workstation
development-loop rows only.

Re-measure this section when the LeanIn raw-op behavior or pin changes, or when the bench path
changes. Raw output directories (`bench/results/raw-op-callgrind/`,
`bench/results/paired-h2-serve-4-raw-op/`, and the before/after
`bench/results/shared-scaling-raw-op-*` output directories) are ignored and uncommitted run
state; the recorded values live in this document.

## Focused client performance harness

The focused client performance harness is the pre-optimization client measurement harness before
client fast-path work. It measures the deployed client surfaces against a common fast peer per
protocol with fixed-duration measured windows, same-process warmup, multiple alternating rounds,
topology/CPU/pinning/load metadata, per-side client and server CPU, and peer headroom, and it
adds Node and hyper client anchors plus `TransportStd.Client` standalone coverage. No client
optimization is included in this change; the harness records the baseline that client fast-path
work will be compared against. The historical `bench/contracts/client-facade-bench.sh` `cfbench`
rows earlier in this document remain preserved as workstation development-loop smoke rows and
history and are not replaced by this harness. Raw focused-harness output is never asserted as a
live invariant; measured values are recorded, never asserted in contracts.

### Construction and outputs

`bench/scripts/run-client-perf.sh` runs from the repository root inside one dev-shell invocation
and never calls `nix develop` from inside the shell. It builds `TransportLeanin`, `TransportStd`,
and the `anchor-hyper` release binary once, copies the two owned templates
`bench/scripts/client-perf-leanin-driver.lean` and
`bench/scripts/client-perf-std-driver.lean` into the package build directories
`packages/transport-leanin/.lake/build/client-perf/` and
`packages/transport-std/.lake/build/client-perf/`, and removes the generated drivers and
temporary files on exit. For each scheduled job it starts one fresh `anchor-hyper` server peer on
loopback `127.0.0.1` with FIFO-held stdin, waits for its `PORT` line, selects the peer workload
mode, and passes `--max-streams 8` for HTTP/2 rows. The client invocation performs a same-process
discard warmup followed by a fixed-duration measured window, validates every response, writes its
raw 21-key `cperf-client` row (23-key for LeanIn HTTP/2 backpressure, with the two suffix keys
after `p99_ns`) to a per-job `.row` file under `--out`, and waits for stdin EOF so the orchestrator
can sample process CPU before it exits.

Stdout carries the leading 40-key `cperf-meta` block in fixed key order, then one 28-key `cperf`
row per scheduled job in declared job order on odd rounds and exact reverse order on even rounds,
and immediately after each `hyper-h1-multi` or `hyper-h2-multi` `cperf` row one 29-key
`cperf-headroom` row derived from that source row with `source_arm=hyper-<proto>-multi`
appended. A `cperf` row carries the 28 core keys in fixed order (`round arm client runtime protocol workload workers clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before load_after peer_port`), and LeanIn HTTP/2 backpressure rows carry 30
keys by appending `backpressure_prefix_bytes=98304 backpressure_cancel=true` after `peer_port`.
Raw metadata,
`lscpu`, CPU online and affinity output, load average, `uname`, and toolchain versions are written
to `<out>/metadata.txt`; the first 40 lines match the `cperf-meta` block. Defaults are `--rounds 3 --warmup-seconds 2 --measure-seconds 5 --out bench/results/client-perf`, all 13 arms and all 8
workloads, with `pinning=none` unless `--server-cpus` or `--client-cpus` is supplied. Options also
include `--arms` and `--workloads` comma-separated subsets and `-h`/`--help`.

### Declared arms and client surfaces

The driver runs these 13 arms in this declared order:

```text
lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone lean-originpool std-standalone node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi
```

| Arm | Client surface and construction |
| --- | --- |
| `lean-client-n1`, `lean-client-n2`, `lean-client-n4`, `lean-client-n8` | `TransportLeanin.Client.Client` per-worker facade on a benchmark-owned executor with `workers` equal to the suffix (`n=1,2,4,8`) and one client; offered concurrency is distributed across the worker lanes. H2 uses one connection per worker; H1 uses one pool per worker bounded by `maxConnections`, so row `connections` is `workers` for H2 and `workers` times the effective `max_connections` for H1. |
| `lean-standalone` | `TransportLeanin.Client.Standalone` bound to worker lane 0 with one connection (`workers=1`). |
| `lean-originpool` | `TransportLeanin.Client.OriginPool` shared by two `TransportLeanin.Client.Client` handles on worker lane 0 (`clients=2`, `workers=1`), resolving to the one shared `(worker, PoolKey)` entry. |
| `std-standalone` | `TransportStd.Client.Client` standalone HTTP/1.1 only: one serialized reusable connection (`workers=1`, `max_connections=1`, `m=1`, `connections=1`), offered concurrency serialized behind that connection, no streaming, duplex, subscription, or source-body route. |
| `node-h1`, `node-h2` | `bench/anchor-node/client.mjs` in one Node process: `node:http` keep-alive for H1 and `node:http2` h2c prior knowledge for H2, `runtime=single`, `workers=1`, `declared_workers=1`. |
| `hyper-h1-single`, `hyper-h2-single` | `bench/anchor-hyper --role client` with explicit Tokio current-thread runtime (`runtime=single`, `workers=1`). |
| `hyper-h1-multi`, `hyper-h2-multi` | `bench/anchor-hyper --role client` with explicit Tokio multi-thread runtime and fixed `--tokio-workers 4` (`runtime=multi`, `workers=4`, `declared_workers=4`). |

H1 configurable arms (`lean-client-n*`, `lean-standalone`, `lean-originpool`, `node-h1`,
`hyper-h1-single`, `hyper-h1-multi`) run `bodyless` with the `maxConnections` sweep
`default`/`1`/`2`/`4` at offered concurrency 8; `small`, `upload`, and `streaming` at concurrency
8; `handshake` cold and reuse at concurrency equal to the arm's workers; and `backpressure` at
`max_connections=1` and concurrency 8. `std-standalone` runs H1 rows at `max_connections=1`:
`bodyless`, `small`, `upload`, and `backpressure` at concurrency 8 and `handshake` cold/reuse at
concurrency 1; `streaming`, `duplex`, and `subscription` are not applicable to that surface and
produce no row. H2 arms (`lean-client-n*`, `lean-standalone`, `lean-originpool`,
`node-h2`, `hyper-h2-single`, `hyper-h2-multi`) run `m=8` rows with the `bodyless` concurrency
sweep `1`/`8`/`32`/`64`; `small` and `upload` at concurrency 8; `streaming` at concurrency 1;
`duplex` and `subscription` at concurrency 2; `handshake` cold and reuse at concurrency equal to
the arm's workers; and `backpressure` at concurrency 1. Lean arms record `pending_limit=64`
(at or above every offered concurrency, so smoke has `busy=0`); Node and hyper anchors record
`pending_limit` equal to the offered concurrency. `handshake=cold` constructs a fresh
connection/session per operation (LeanIn a fresh `Standalone` per operation, TransportStd a fresh
`Client` per operation, Node a fresh agent/session per request, hyper a fresh connection per
request); `handshake=reuse` retains the arm's configured connection or pool across requests.

### Workloads

The eight workloads in declared order are:

```text
bodyless small upload streaming duplex subscription handshake backpressure
```

The peer serves the same workload semantics through `anchor-hyper --role server --workload <mode>`:

- `bodyless`: GET `/`, status 200 with an empty body.
- `small`: GET `/`, status 200 with the fixed 200-byte `bench-serving` response body and its
  reference digest.
- `upload`: POST `/` with a fixed 4096-byte request body whose byte `k` is `k % 251`; the peer
  validates the body and returns status 200 with the fixed 200-byte body.
- `streaming`: GET `/`, status 200 streamed as eight 512-byte chunks (chunk `i` is 512 copies of
  `0x41 + i`); LeanIn HTTP/2 uses `openStream` with `.duplex` and incremental `next?` pulls,
  LeanIn HTTP/1.1 reads the whole buffered response, Node and hyper read chunks incrementally,
  and `std-standalone` has no streaming route.
- `duplex` (H2 only): POST `/` with a request body source of eight 512-byte pieces (piece `i` is
  512 copies of `0x31 + i`) and a response of eight 512-byte chunks (chunk `i` is 512 copies of
  `0x71 + i`); both sides stream and validate interleaved delivery. H1 and `std-standalone` do not
  run it. LeanIn H2 duplex rows carry the pre-optimization correctness finding recorded under
  **LeanIn H2 duplex receive-cancellation finding** below.
- `subscription` (H2 only): GET `/`, status 200 with eight 512-byte message chunks (chunk `i` is
  512 copies of `0x61 + i`); LeanIn receives `.message` events through `.subscription` and calls
  `complete`, while Node and hyper consume incremental response chunks. H1 and `std-standalone` do
  not run it.
- `handshake`: bodyless requests tagged `handshake=cold` or `handshake=reuse`, each as its own
  fixed-duration row; cold opens a fresh connection or session per operation and reuse retains the
  configured connection or pool.
- `backpressure`: a 256 KiB response sent in 512-byte chunks with byte `k` equal to `k % 251`.
  H1 arms, including LeanIn H1 and `std-standalone`, and Node/hyper H1/H2 arms consume and validate
  the full body. H2 LeanIn rows document a pre-optimization production limit: the production
  HTTP/2 core bounds one response at `Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024`
  frames, and when hyper splits 512-byte chunks into smaller frames at the 64 KiB HTTP/2 window, a
  full 256 KiB response ends in `Http.H2.ProtocolError.tooManyFrames 1024`; a cancelled stream
  also leaves in-flight frames that fragment the next stream's frames on a reused connection.
  LeanIn H2 backpressure therefore consumes and validates a fixed 98,304-byte (96 KiB) prefix,
  which crosses the 64 KiB window and stays below the frame cap, then cancels the stream; each
  operation uses a fresh arm-specific client instance for its worker lane (`Standalone` for
  `lean-standalone`, `Client` for `lean-client-n*`, and `OriginPool` with its two `Client`
  handles for `lean-originpool`, recorded as `handshake=cold`), and the row appends
  `backpressure_prefix_bytes=98304 backpressure_cancel=true`. This is a pre-optimization finding
  and limit, not harness success for a full-body response.

### LeanIn H2 duplex receive-cancellation finding

LeanIn H2 duplex rows expose a pre-optimization production correctness finding tracked as separate
bug issue #211, `http/lean-in client: concurrent H2 duplex receive cancellation drops in-flight HEADERS/DATA`. Production `TransportLeanin.Client.H2Connection.waitRead` arms `readStop?` with
`PinnedConn.recvWith?`, and `notifyWork` cancels that stop on queued `.bodyChunk` or `.pull`
commands; an in-flight native recv completion can be discarded, losing in-flight HEADERS or DATA.
The client-visible symptoms are `chunk N bytes mismatch` and
`Http.H2.ProtocolError.unexpectedFrame (FrameType.data)`. Server strace across failing runs showed
zero server frame errors: HEADERS preceded DATA, the exact `0x71..0x78` chunks arrived in order,
and no streams overlapped. `lean-client-n1`, `lean-client-n2`, `lean-standalone`, and
`lean-originpool` were stable, while `lean-client-n8` was intermittent under load, and server
pacing did not eliminate the failure. This is recorded as a pre-optimization correctness finding
and limit, not harness success or a fabricated pass; no production fix is included in this change.

The bounded contract `bench/contracts/client-perf-shape.sh` therefore exercises H2 duplex rows on
the stable Lean arms `lean-client-n1`, `lean-client-n2`, `lean-standalone`, and `lean-originpool`
(beside the Node and hyper anchors) and exempts exactly the two rows `lean-client-n4` H2 duplex
and `lean-client-n8` H2 duplex with the documented exemption naming the stable-arm scope and the
production race. The full harness and matrix in `bench/scripts/run-client-perf.sh` still support
all 13 arms and all 8 workloads, including `lean-client-n4` and `lean-client-n8` H2 duplex when
selected via `run-client-perf.sh`; the exemption narrows only the bounded shape contract coverage,
not the harness. No retry-as-pass or masking is used.

### Fast peer, headroom, CPU, and metadata

The common fast peer is `anchor-hyper` in server role for both protocols and every workload. Node
and hyper server anchors remain the existing serving-matrix anchors, and the Node server
`bench/anchor-node/server.mjs` is unchanged. Headroom is checked for both protocols: each
`hyper-h1-multi` and `hyper-h2-multi` `cperf` row is followed by one `cperf-headroom` row with
the same 28 core fields plus `source_arm=hyper-<proto>-multi`, derived from that client row with
no separate headroom process. Every row records client and server CPU seconds from process-tree
`utime+stime` deltas in `/proc/<pid>/stat` divided by `getconf CLK_TCK`, and host load before and
after from the first field of `/proc/loadavg`. Optional `--server-cpus` and `--client-cpus`
prefix the peer and client commands with `taskset -c <list>` and record `server_cpus`,
`client_cpus`, and `pinning` (`none` or `server=...; client=...`). The 40 `cperf-meta` keys
include host, kernel, architecture, `nproc`, `nproc --all`, CPU model and governor, `lscpu`
topology fields, CPU online mask, `cpus_allowed_list`, `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`,
Node/cargo/rustc/Lean versions, the hyper and tokio lockfile versions, git HEAD, LeanIn pin,
pinning, load, window and round settings, selected arms and workloads, output directory,
headroom construction, and the same-host loopback caveat; raw topology, affinity, load, `uname`,
and toolchain output are in `<out>/metadata.txt`. Hardware topology is sampled at run time, not
assumed.

### Commands

Run from the repository root through the dev shell:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh
nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh \
  --rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry
```

The bounded dry-run accepts `--arms` and `--workloads` subsets. The focused shape contract, the
anchor workload contract, and the preserved historical smoke benchmark run through the same flake:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh
nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
```

`client-perf-shape.sh` checks the declared 13 arms and 8 workloads, the 40-key metadata block,
the 28/30-key `cperf` and 29-key `cperf-headroom` rows, alternating round order, raw `.row` files,
`metadata.txt`, CPU/load/pinning fields, cleanup, parser controls, and a bounded dry-run, without
asserting measured values. Its bounded duplex selections exercise the stable Lean arms
`lean-client-n1`, `lean-client-n2`, `lean-standalone`, and `lean-originpool` and exempt exactly
`lean-client-n4` and `lean-client-n8` H2 duplex under the documented finding, while the full
harness keeps all 13 arms and 8 workloads and those rows selectable. `anchor-workloads.sh` checks
the `anchor-hyper` server workload modes
and Node/hyper client anchors on loopback. The historical `client-facade-bench.sh` smoke script
and its `cfbench` rows are preserved unchanged and are not replaced by this harness.

### Canonical pre-optimization reference baseline

The focused harness is ready for the canonical pre-optimization reference baseline, and no
reference-instance rows are recorded yet. The baseline run is owned outside this documentation
change and remains to be executed on the leased spot `c4-highcpu-8` reference instance after the
harness lands; its bounded selection runs all 13 arms for `bodyless`, `small`, `handshake`, and
`backpressure` plus representative arms for `upload`, `streaming`, `duplex`, and `subscription`,
with 3 rounds, 2 s warmup, and 5 s measure. The canonical reference baseline remains pending and
outside-owned; the reference-instance run owner chooses the stable duplex arms for the baseline
and records the issue #211 limitation with the baseline. The canonical rows will follow in a later
documentation commit; no rows or placeholders are recorded here. The prepared full default
matrix command is documented as an available run command, not a requirement for that baseline,
and the full matrix has not been run or recorded here:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh \
  --rounds 3 --warmup-seconds 2 --measure-seconds 5 \
  --out bench/results/client-perf-reference
```

Reference-instance needs: a fixed machine shape equivalent to the existing reference instance
(spot `c4-highcpu-8`, 8 vCPU and 16 GB, or a documented equivalent), no desktop session or
background load, the Lean toolchain from the copied store closure (`lean-toolchain` 4.35.0) with
materialized `leanin` `v0.26.1` (`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`) and `sc_tls` `v0.8.0`
(`766d720d0cc55416b634772b192f807265c2e6c2`) git dependencies, Node 24 and cargo/rustc from the
dev shell with the hyper anchor release build offline-capable, a writable untracked `--out`
path, and enough time for the bounded selection. The run records its actual git HEAD, LeanIn pin,
host and topology metadata, load before and after, commands, and raw output path with the
canonical baseline when recorded.

### Limits and cadence

Rows are same-host loopback client-and-peer measurements, so they include peer and client CPU
together and are not server-only attribution; the peer headroom rows exist to show whether the
peer is limiting a client arm, not to decompose per-side cost beyond the recorded client and
server CPU. The 13 arms cover the deployed client surfaces with the declared constructions
(per-worker `n=1,2,4,8`, single-worker `Standalone`/`OriginPool`, one serialized TransportStd
connection, single-process Node, and explicit single-thread or fixed `--tokio-workers 4`
multi-thread hyper), not every possible client configuration and no multi-process cluster or
worker-process client variants; H1 concurrency is bounded by the `maxConnections` sweep and H2
concurrency by `m=8` and the declared 1/8/32/64 sweep. The LeanIn
H2 backpressure rows are validated-prefix plus cancel rows, not full-body rows. The LeanIn H2
duplex rows are subject to the production receive-cancellation race documented under **LeanIn H2
duplex receive-cancellation finding**; bounded contract coverage uses the stable Lean arms and
exempts exactly `lean-client-n4` and `lean-client-n8` H2 duplex, while the full harness keeps all
13 arms and 8 workloads selectable. The full default matrix takes substantial time, so local
checks use bounded dry-runs or selected arms and workloads. Re-measure the focused rows when the
client facade, the LeanIn runtime or pin, the anchors, the peer, or `run-client-perf.sh` changes.
Revisit the duplex exemption only after a verified production fix for issue #211.

## Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)

This section records the paired workstation development-loop HTTP/2 inline connection overhead
measurement at LeanIn `v0.26.1` for `serveH2` with `.inline` dispatch, `serveH2Inline`, and
`serveH2Shared`, covering callgrind profiles, stage decomposition, and focused `h2-shared-n`
scaling rows. The before tree is base commit
`a26530314985d48f1e318b790d381ffb8439464a` (with LeanIn `v0.26.1` at commit
`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87` and `sc_tls` `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2`); the after tree is production commit
`56ed238b1a4249499c2045ac2b566796d2185fd0` (commits `075d3ae`, `41e1d61`, and `56ed238`) on
harness commit `2c0363cada3ab8d76b7ae00bdb5b0b0e9b3e1cd5` (`2c0363c`), with the same LeanIn
`v0.26.1` and `sc_tls` `v0.8.0` pins. Documentation edits were made only after the measured
production commit and do not change the bench binaries or production sources. All earlier
sections above are preserved as history and unchanged.

### Measured code state

- The measured production changes are owner-lane synchronous work performed in step in the
  compiled connection machine (`dispatchHeadIO`, `dispatchBodyIO`, `dispatchTrailersIO`,
  `publishStreamIO`, inline work consumption, and failure bookkeeping) instead of one
  stop-registered awaited operation each; the direct-read inline connection loop, where `.inline`
  reads directly through `PinnedConn.recvWith?` under the route's clock and read controls with no
  reader child and no event-channel crossing while `.mailbox` keeps its reader child and event
  channel; and the lazy inline request-body cursor and copy reductions. A bodyless
  `initialEndStream` cursor holds no progress ref and reports `.end` directly; a request with a
  body owns one cursor-owned progress ref whose state is created on first pull; the consumption
  queue advances by a head index without array copies, and buffer append/drop avoid copies when
  the buffer is empty or wholly consumed. Handler execution remains serialized per inline
  connection, and the full H2 flow-control, backpressure, ordering, multiplexing, trailers,
  `RST_STREAM`/`GOAWAY`, reset, stop, cancellation and typed-failure behavior is preserved.
- The `H2_STAGE_INSTRUMENT` spawn and channel counters are structural crossing counts. Each
  request sample starts its spawn counter at 0 and counts route-level per-request worker and
  blocking-pool spawn bumps; the per-connection reader-child spawn is not included for either
  dispatch, so the mailbox control's `spawns` moves 5 -> 4 relative to the base revision (which
  pre-seeded one reader-child count into every request sample) while the mailbox reader child is
  still spawned per connection. Every inline request sample reports `spawns=0` and `channel=0` (no
  per-stream worker, no reader child on the inline path, and no event-channel crossing for
  connection reads or inline delivery); a `.mailbox` request sample reports `spawns>=1` (the
  per-stream mailbox worker spawn and response-source blocking-pool spawn bumps) and `channel>=1`
  (its event-channel crossings; 6 in the recorded rows). The instrument records only and changes
  no response bytes or behavior.
- The retained response path still sends every response body source through the route's
  blocking-pool hop (one blocking-pool action for an eligible opted-in `inlineResponsePrefetch := true` response; per-pull streaming otherwise, with the default `false` unchanged). The awaited
  handler computation, blocking-pool response action, `PinnedConn.sendAsync`/`sendAllAsync`
  writes and `PinnedConn.recvWith?` reads remain pinned route awaits and still settle through
  LeanIn `v0.26.1`'s foreign `commitStop` stop registration and carrier wake; no public
  owner-origin await or restart-free handler probe exists at that pin.
- The before tree was exported with
  `git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"`, its
  dependencies materialized with `lake update` in its own `bench` workspace, detached and
  verified at LeanIn `v0.26.1` (`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`) and `sc_tls` `v0.8.0`
  (`766d720d0cc55416b634772b192f807265c2e6c2`), and `bench-serving` and `bench-h2-stage` built
  with its own flake. A minimal detached `.git` metadata at the before tree root held `HEAD` at
  `a26530314985d48f1e318b790d381ffb8439464a` (no commit and no identity written) so scaling
  metadata resolved; the commands also pass the revisions explicitly. The after tree rebuilt
  `bench-serving` and `bench-h2-stage` (`cd bench && lake build bench-serving bench-h2-stage`,
  exit 0, 384 jobs) at harness commit `2c0363c`.

### Host and construction

Host and tool metadata recorded by the runs: all commands ran inside the mandatory user cgroup
scope `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c ...`; the scope reported `nproc=4` and caps total CPU at 4 cores, while
the host `lscpu` reports 32 CPUs (`nproc_all=32`), CPU `AMD Ryzen 9 7950X3D 16-Core Processor`,
governor `performance`, `uname=Linux 6.18.68` (host `guanyin`), `cpus_allowed_list=0-31`,
`OMP_NUM_THREADS=unset`, `LEAN_NUM_THREADS=unset`, `clk_tck=100`, Lean `4.35.0` commit `eb6cafb7`
(`Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)`), `h2load nghttp2/1.70.0`, `valgrind-3.27.1`,
and `node_version=v24.21.0`. All traffic was loopback `127.0.0.1` against the fixed 200-byte
`bench-serving` response body. These are workstation development-loop baselines: values are
recorded, never asserted, the host load is shared and recorded per row, and canonical figures
come from the leased reference gcloud instance.

### Reproducible commands

Run from the repository root through the flake; raw output directories under `bench/results/`
are ignored, uncommitted run state. The before tree is exported outside the repository and each
tree materializes its own dependencies with `lake update` in its own `bench` workspace at the
pinned revisions; no `bench/.lake/packages` copy is used.

```bash
TREE_BEFORE="$(mktemp -d)"
git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake update')
nix develop "path:$PWD" -c bash -c 'cd bench && lake update'
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2
git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2
test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage'
```

Paired callgrind commands (each a separate `systemd-run` scope invocation; before and after in
the same session):

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-shared --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
    --out bench/results/h2c-callgrind-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
    --out bench/results/h2c-callgrind-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-shared --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
    --out bench/results/h2c-callgrind-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
    --out bench/results/h2c-callgrind-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
```

Paired stage decomposition commands (`h2-inline`, `h2-shared`, and the mailbox control
`h2-serve`, each before then after):

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head a26530314985d48f1e318b790d381ffb8439464a
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-shared --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head a26530314985d48f1e318b790d381ffb8439464a
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-shared --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-serve --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head a26530314985d48f1e318b790d381ffb8439464a
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
    --mode h2-serve --workers 1 --requests 400 --passes 1 --sample-rate 1 \
    --out bench/results/h2c-stage-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
    --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
```

Paired focused `h2-shared-n` scaling command (paired mode options `--arms`, `--server-a`,
`--server-b`, `--git-head-a`, `--git-head-b`, `--leanin-a`, `--leanin-b`):

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
  nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
    --arms h2-shared-1,h2-shared-2,h2-shared-4,h2-shared-8 \
    --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 \
    --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
    --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
    --git-head-a a26530314985d48f1e318b790d381ffb8439464a \
    --git-head-b 56ed238b1a4249499c2045ac2b566796d2185fd0 \
    --leanin-a 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87 \
    --leanin-b 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87 \
    --out bench/results/h2c-shared-scaling-paired
```

Shape contract commands:

```bash
nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh
nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh
nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh
nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh
```

### Callgrind construction and rows

Callgrind construction: each arm runs one `bench-serving --mode <arm> --workers 1` server and one
loopback connection with `taskset -c 2` for the server and `taskset -c 3` for the client (disjoint
CPUs), the server started under `valgrind --tool=callgrind --instr-atstart=no`, with
`callgrind_control -i on` before `GO` and `-i off` after `DONE` while the connection stays open;
connection setup and shutdown are excluded. Each run sends 200 sequential keep-alive `GET /bench`
requests on one connection. `cg-meta` timestamps: before `h2-shared` `2026-12-19T19:59:37Z`,
before `h2-inline` `2026-12-19T19:59:42Z`, after `h2-shared` `2026-12-19T19:59:46Z`, after
`h2-inline` `2026-12-19T19:59:51Z`. Raw profiles:
`bench/results/h2c-callgrind-before/callgrind.h2-shared.out`,
`bench/results/h2c-callgrind-before/callgrind.h2-inline.out`,
`bench/results/h2c-callgrind-after/callgrind.h2-shared.out`, and
`bench/results/h2c-callgrind-after/callgrind.h2-inline.out`.

| Arm | Side | Ir total | Ir/req | Alloc calls | Alloc Ir | Alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared` | before | 86250227 | 431251.1 | 918937 | 15158400 | 75792.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-shared` | after | 65410583 | 327052.9 | 710051 | 11822799 | 59114.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-inline` | before | 86256258 | 431281.3 | 919067 | 15159203 | 75796.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| `h2-inline` | after | 65294472 | 326472.4 | 708586 | 11800950 | 59004.8 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is
allocation instructions per request: allocation `Ir` divided by `requests`. Each run used
`requests=200`, so every row's `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its
`alloc Ir / 200`. Each percentage is the change relative to the before value,
`(after - before) / before * 100%`, rounded to two decimal places.

Category rows (Ir and share):

| Arm | Side | http Ir (share) | runtime Ir (share) | alloc Ir (share) | system Ir (share) | other Ir (share) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared` | before | 14201315 (16.5%) | 47786449 (55.4%) | 15158400 (17.6%) | 4078792 (4.7%) | 5025271 (5.8%) | category Ir and share = category Ir / total Ir of the same run |
| `h2-shared` | after | 14049657 (21.5%) | 32417198 (49.6%) | 11822799 (18.1%) | 3230891 (4.9%) | 3890038 (5.9%) | category Ir and share = category Ir / total Ir of the same run |
| `h2-inline` | before | 14208449 (16.5%) | 47786542 (55.4%) | 15159203 (17.6%) | 4074743 (4.7%) | 5027321 (5.8%) | category Ir and share = category Ir / total Ir of the same run |
| `h2-inline` | after | 14046144 (21.5%) | 32361164 (49.6%) | 11800950 (18.1%) | 3209827 (4.9%) | 3876387 (5.9%) | category Ir and share = category Ir / total Ir of the same run |

Observed deltas (after minus before): for `h2-shared`, `-20,839,644 Ir (-24.16%)`,
`Ir/req -104,198.2`, `alloc calls -208,886 (-22.73%)`, `alloc Ir -3,335,601 (-22.00%)`,
`runtime Ir -15,369,251 (-32.16%)`, and `http Ir -151,658 (-1.07%)`; for `h2-inline`,
`-20,961,786 Ir (-24.30%)`, `Ir/req -104,808.9`, `alloc calls -210,481 (-22.90%)`,
`alloc Ir -3,358,253 (-22.15%)`, `runtime Ir -15,425,378 (-32.28%)`, and `http Ir -162,305 (-1.14%)`.

Deterministic symbol call counts (callgrind incoming call records, identical for both arms):

| Symbol | Before calls | After calls | Before self Ir | After self Ir | Unit and construction |
| --- | --- | --- | --- | --- | --- |
| `Executor.onStopItem` (all variants) | 2400 | 1200 | 660000 | 330000 | call records targeting the symbol; self Ir of the same symbol |
| `Executor.commitStopItemCore` (all variants) | 2400 | 1200 | 1147200 | 573600 | call records targeting the symbol; self Ir of the same symbol |
| `PinnedConn.pinnedAwaitOp` (all variants) | 1800 | 800 | 390600 | 173600 | call records targeting the symbol; self Ir of the same symbol |
| `Executor.removeStopHook` (all variants) | 8600 | 2800 | 1698000 | 554400 | call records targeting the symbol; self Ir of the same symbol |
| `PinnedConn.sendAsyncCore` | 10000 | 10000 | 805200 | 805200 | call records targeting the symbol; self Ir of the same symbol |
| `PinnedConn.recvWith?` | 11000 | 11000 | 881600 | 881600 | call records targeting the symbol; self Ir of the same symbol |

### Stage decomposition construction and rows

Stage construction: 400 sequential requests per run (`--workers 1 --requests 400 --passes 1 --sample-rate 1`), `H2_STAGE_INSTRUMENT=<dump>|1` (`sample_rate=1`), mode `h2-inline`, `h2-shared`,
and the mailbox control `h2-serve`. `stage-driver-meta` timestamps
`2026-12-19T19:59:56Z`-`2026-12-19T19:59:57Z`, loadavg `10.51 9.25 10.01`, `cpu_count=4`,
`pinning=none`, and 400/400 records in every run. Raw dumps, loads, analyses and server output:
`bench/results/h2c-stage-before/h2-{inline,shared,serve}-pass1.{dump,h2load,analysis.txt,server.txt}`
and
`bench/results/h2c-stage-after/h2-{inline,shared,serve}-pass1.{dump,h2load,analysis.txt,server.txt}`.

p50 latency (us; before -> after):

| Mode | Stage | Before p50 (us) | After p50 (us) | Unit and construction |
| --- | --- | --- | --- | --- |
| `h2-inline` | route-span | 65.886 | 66.386 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | response-encode->write-complete | 49.133 | 51.498 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | read->decode | 8.366 | 8.166 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | stream-open->handler-start | 4.519 | 2.034 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | handler-start->done | 1.783 | 2.514 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | handler-done->response-encode | 1.042 | 1.162 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | decode->stream-open | 0.862 | 0.922 | p50 in microseconds (us) from the stage record timestamps |
| `h2-inline` | connection-setup | 135.538 | 86.855 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | route-span | 67.809 | 62.960 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | response-encode->write-complete | 50.806 | 48.363 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | read->decode | 8.356 | 7.936 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | stream-open->handler-start | 4.529 | 1.894 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | handler-start->done | 1.813 | 2.335 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | handler-done->response-encode | 1.072 | 1.102 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | decode->stream-open | 0.831 | 0.832 | p50 in microseconds (us) from the stage record timestamps |
| `h2-shared` | connection-setup | 120.239 | 82.397 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | route-span | 85.843 | 79.622 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | response-encode->write-complete | 59.723 | 57.790 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | read->decode | 9.699 | 9.188 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | stream-open->handler-start | 10.560 | 6.983 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | handler-start->done | 0.551 | 0.521 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | handler-done->response-encode | 1.733 | 1.853 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | decode->stream-open | 2.815 | 2.906 | p50 in microseconds (us) from the stage record timestamps |
| `h2-serve` (mailbox control) | connection-setup | 133.564 | 117.283 | p50 in microseconds (us) from the stage record timestamps |

Crossings (mean; min and max recorded where printed): for `h2-inline`, spawns `1.00 (1,1)` ->
`0.00 (0,0)`, channel `0.00` -> `0.00`, outcome-awaits `1.00` -> `1.00`; for `h2-shared`, spawns
`1.00` -> `0.00`, channel `0.00` -> `0.00`, outcome-awaits `1.00` -> `1.00`; for `h2-serve`,
spawns `5.00 (5,5)` -> `4.00 (4,4)`, channel `6.00 (6,6)` -> `6.00 (6,6)`, outcome-awaits `1.00`
-> `1.00`.

| Mode | Counter | Before mean | After mean | Unit and construction |
| --- | --- | --- | --- | --- |
| `h2-inline` | spawns | 1.00 | 0.00 | mean over the 400 sampled requests |
| `h2-inline` | channel | 0.00 | 0.00 | mean over the 400 sampled requests |
| `h2-inline` | outcome-awaits | 1.00 | 1.00 | mean over the 400 sampled requests |
| `h2-shared` | spawns | 1.00 | 0.00 | mean over the 400 sampled requests |
| `h2-shared` | channel | 0.00 | 0.00 | mean over the 400 sampled requests |
| `h2-shared` | outcome-awaits | 1.00 | 1.00 | mean over the 400 sampled requests |
| `h2-serve` (mailbox control) | spawns | 5.00 | 4.00 | mean over the 400 sampled requests |
| `h2-serve` (mailbox control) | channel | 6.00 | 6.00 | mean over the 400 sampled requests |
| `h2-serve` (mailbox control) | outcome-awaits | 1.00 | 1.00 | mean over the 400 sampled requests |

### Paired h2-shared scaling construction and rows

Paired scaling construction: `run-shared-scaling.sh` paired mode requires both `--server-a` and
`--server-b` and skips the build; `--arms h2-shared-1,h2-shared-2,h2-shared-4,h2-shared-8` selects
the four arms; 3 rounds, 2 s discard warmup, 5 s measured window, 4 clients, 8 streams (`h2load -D 5 --warm-up-time=2 -p h2c -m 8 -c 4`), one fresh `bench-serving` process per (arm, side, round)
with FIFO-held stdin, loopback `127.0.0.1` and the fixed 200-byte response body. Odd rounds run
side A then side B and even rounds run side B then side A; the selected arms run in the order
given on odd rounds and the exact reverse on even rounds. `scaling-meta` timestamp
`2026-12-19T19:59:58Z`; `metadata.txt` records `nproc=4`, `nproc_all=32`, online CPUs `0-31`,
`cpus_allowed_list=0-31`, `OMP_NUM_THREADS=unset`, `LEAN_NUM_THREADS=unset`, `clk_tck=100`, the
`server_a` and `server_b` bindings, `git_head_a` =
`a26530314985d48f1e318b790d381ffb8439464a`, `git_head_b` =
`56ed238b1a4249499c2045ac2b566796d2185fd0`, `leanin_a` = `leanin_b` =
`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`, arms, side alternation
(`odd rounds run server A then server B; even rounds run server B then server A`), mode `h2-shared`
(`serveH2Inline`, carrier-group/pinned/streaming/h2, 4 connections, m=8), 3 rounds, warmup 2s,
measure 5s, arm order declared odd / reverse even. Every row completed with `failed=0 errored=0 timeout=0`, `server_connections=4`, and `client_connections=4`. The driver's printed
`scaling-pair` and `scaling-connection` rows are captured in
`bench/results/h2c-shared-scaling-paired/scaling.log`; raw per-run h2load outputs are in
`bench/results/h2c-shared-scaling-paired/h2-shared-{1,2,4,8}-{A,B}-r{1,2,3}.txt`, and run metadata
in `bench/results/h2c-shared-scaling-paired/metadata.txt`.

Raw `scaling-pair` rows (24 rows in 3 rounds x 4 arms x 2 sides):

```text
scaling-pair round=1 arm=h2-shared-1 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=35259 req_s=17727.20 p50=1.79ms p99=2.47ms completed=88636 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=7.720 client_cpu_s=1.096 load_before=10.51 load_after=11.03 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-1 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=44013 req_s=24265.60 p50=1.27ms p99=2.02ms completed=121328 failed=0 errored=0 timeout=0 wall_s=7.015 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=7.960 client_cpu_s=1.524 load_before=11.03 load_after=11.35 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-2 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=37005 req_s=16218.60 p50=2.01ms p99=4.43ms completed=81093 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=13.360 client_cpu_s=1.189 load_before=11.35 load_after=11.24 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-2 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=45539 req_s=29439.60 p50=989us p99=1.83ms completed=147198 failed=0 errored=0 timeout=0 wall_s=7.017 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=14.380 client_cpu_s=2.023 load_before=11.24 load_after=11.80 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-4 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=38367 req_s=14030.00 p50=2.14ms p99=4.89ms completed=70150 failed=0 errored=0 timeout=0 wall_s=7.012 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=21.730 client_cpu_s=1.120 load_before=11.80 load_after=11.41 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-4 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=41779 req_s=29318.80 p50=996us p99=2.07ms completed=146594 failed=0 errored=0 timeout=0 wall_s=7.018 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=23.800 client_cpu_s=2.067 load_before=11.41 load_after=11.19 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-8 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=34257 req_s=7889.80 p50=3.28ms p99=25.15ms completed=39449 failed=0 errored=0 timeout=0 wall_s=7.010 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=27.420 client_cpu_s=0.661 load_before=11.19 load_after=11.33 server_connections=4 client_connections=4
scaling-pair round=1 arm=h2-shared-8 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=33743 req_s=13364.00 p50=1.56ms p99=27.69ms completed=66820 failed=0 errored=0 timeout=0 wall_s=7.034 h2load_finished_s=7.02 warmup_s=2 measure_s=5 server_cpu_s=27.100 client_cpu_s=1.041 load_before=11.33 load_after=12.82 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-8 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=34989 req_s=15424.40 p50=1.52ms p99=28.30ms completed=77122 failed=0 errored=0 timeout=0 wall_s=7.012 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=26.960 client_cpu_s=1.221 load_before=12.82 load_after=12.67 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-8 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=39103 req_s=7006.80 p50=3.16ms p99=28.60ms completed=35034 failed=0 errored=0 timeout=0 wall_s=7.011 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=27.550 client_cpu_s=0.627 load_before=12.67 load_after=13.20 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-4 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=38553 req_s=22291.00 p50=1.52ms p99=2.77ms completed=111455 failed=0 errored=0 timeout=0 wall_s=7.015 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=21.260 client_cpu_s=1.649 load_before=13.20 load_after=12.87 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-4 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=33797 req_s=11961.60 p50=2.66ms p99=6.07ms completed=59808 failed=0 errored=0 timeout=0 wall_s=7.012 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=21.100 client_cpu_s=0.922 load_before=12.87 load_after=12.72 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-2 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=36167 req_s=33866.00 p50=1.03ms p99=1.91ms completed=169330 failed=0 errored=0 timeout=0 wall_s=7.019 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=14.500 client_cpu_s=2.073 load_before=12.72 load_after=12.86 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-2 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=45971 req_s=14195.00 p50=2.15ms p99=6.14ms completed=70975 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=13.430 client_cpu_s=1.246 load_before=12.86 load_after=13.59 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-1 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=35983 req_s=22035.20 p50=1.35ms p99=2.43ms completed=110176 failed=0 errored=0 timeout=0 wall_s=7.019 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=8.260 client_cpu_s=1.663 load_before=13.59 load_after=13.96 server_connections=4 client_connections=4
scaling-pair round=2 arm=h2-shared-1 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=35917 req_s=14672.60 p50=2.04ms p99=3.42ms completed=73363 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=8.040 client_cpu_s=1.158 load_before=13.96 load_after=16.29 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-1 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=43061 req_s=16587.20 p50=1.88ms p99=2.81ms completed=82936 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=7.960 client_cpu_s=1.132 load_before=16.29 load_after=15.99 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-1 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=1 acceptors=1 url_port=37379 req_s=23281.40 p50=1.33ms p99=1.87ms completed=116407 failed=0 errored=0 timeout=0 wall_s=7.016 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=8.190 client_cpu_s=1.538 load_before=15.99 load_after=15.75 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-2 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=44699 req_s=17371.60 p50=2.00ms p99=4.07ms completed=86858 failed=0 errored=0 timeout=0 wall_s=7.014 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=13.600 client_cpu_s=1.328 load_before=15.75 load_after=15.97 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-2 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=2 acceptors=2 url_port=33585 req_s=26590.60 p50=1.20ms p99=2.80ms completed=132953 failed=0 errored=0 timeout=0 wall_s=7.016 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=14.330 client_cpu_s=2.019 load_before=15.97 load_after=15.65 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-4 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=45611 req_s=11139.80 p50=2.79ms p99=6.48ms completed=55699 failed=0 errored=0 timeout=0 wall_s=7.011 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=20.860 client_cpu_s=0.963 load_before=15.65 load_after=15.18 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-4 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=4 acceptors=4 url_port=46349 req_s=28674.60 p50=1.04ms p99=2.22ms completed=143373 failed=0 errored=0 timeout=0 wall_s=7.016 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=24.080 client_cpu_s=2.236 load_before=15.18 load_after=15.16 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-8 side=A route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=37659 req_s=7036.40 p50=3.25ms p99=27.20ms completed=35182 failed=0 errored=0 timeout=0 wall_s=7.009 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=27.440 client_cpu_s=0.581 load_before=15.16 load_after=15.15 server_connections=4 client_connections=4
scaling-pair round=3 arm=h2-shared-8 side=B route=serveH2Inline mode=h2-shared topology=carrier-group placement=pinned handler_contract=streaming protocol=h2 workers=8 acceptors=8 url_port=44447 req_s=12213.00 p50=1.73ms p99=26.04ms completed=61065 failed=0 errored=0 timeout=0 wall_s=7.013 h2load_finished_s=7.00 warmup_s=2 measure_s=5 server_cpu_s=27.150 client_cpu_s=0.999 load_before=15.15 load_after=14.79 server_connections=4 client_connections=4
```

Per-(arm, side) medians and min-max (3 rounds; median = middle sorted value):

| Arm | Side | req/s median (min-max) | p50 median (min-max ms) | p99 median (min-max ms) | server CPU s median (min-max) | Delta vs A | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `h2-shared-1` | A before | 16587.20 (14672.60-17727.20) | 1.88 (1.79-2.04) | 2.81 (2.47-3.42) | 7.960 (7.720-8.040) | - | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-1` | B after | 23281.40 (22035.20-24265.60) | 1.33 (1.27-1.35) | 2.02 (1.87-2.43) | 8.190 (7.960-8.260) | +40.36% | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-2` | A before | 16218.60 (14195.00-17371.60) | 2.01 (2.00-2.15) | 4.43 (4.07-6.14) | 13.430 (13.360-13.600) | - | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-2` | B after | 29439.60 (26590.60-33866.00) | 1.03 (0.989-1.20) | 1.91 (1.83-2.80) | 14.380 (14.330-14.500) | +81.52% | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-4` | A before | 11961.60 (11139.80-14030.00) | 2.66 (2.14-2.79) | 6.07 (4.89-6.48) | 21.100 (20.860-21.730) | - | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-4` | B after | 28674.60 (22291.00-29318.80) | 1.04 (0.996-1.52) | 2.22 (2.07-2.77) | 23.800 (21.260-24.080) | +139.72% | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-8` | A before | 7036.40 (7006.80-7889.80) | 3.25 (3.16-3.28) | 27.20 (25.15-28.60) | 27.440 (27.420-27.550) | - | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |
| `h2-shared-8` | B after | 13364.00 (12213.00-15424.40) | 1.56 (1.52-1.73) | 27.69 (26.04-28.30) | 27.100 (26.960-27.150) | +89.93% | 3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100% |

Connection distribution observed per run is in the raw `scaling-connection` rows captured in
`bench/results/h2c-shared-scaling-paired/scaling.log`: `h2-shared-1` has 4 connections on 1 loop
every run; `h2-shared-2` has 2 loops (3+1 or 2+2) every run; `h2-shared-4` has 2-3 loops (3+1 or
1+1+2) every run; `h2-shared-8` has 3-4 loops (four 1s or 2+1+1) every run.

### Analysis, limits, and cadence

- All runs used the mandatory user cgroup scope with `MemoryMax=6G`, `MemorySwapMax=0`, and
  `CPUQuota=400%`; the scope reported `nproc=4` and caps total CPU at 4 cores, so n=8 runs are
  CPU-bound near the cap. Shared-host loadavg was ~10.5-16.3 across the scaling rows.
- Deterministic callgrind counts show the intended reductions: total Ir -24.16% (`h2-shared`) and
  -24.30% (`h2-inline`), runtime Ir -32.16%/-32.28%, alloc calls -22.73%/-22.90%, alloc Ir
  -22.00%/-22.15%; route `pinnedAwaitOp` calls 1800 -> 800, stop-hook registrations/commits
  2400 -> 1200, and `removeStopHook` calls 8600 -> 2800. HttpClient/HPACK Http Ir is nearly
  unchanged (-1.07%/-1.14%), so its share rises to 21.5%.
- Stage counters show inline spawns 1 -> 0 and channel stays 0 (the inline direct-read path has no
  reader child or event-channel crossing); mailbox control spawns 5 -> 4 and channel 6 unchanged
  (`spawns>=1` and `channel>=1`). Request samples start the spawn counter at 0 and count
  route-level per-request worker/pool spawns; the per-connection reader child is not counted for
  either dispatch (mailbox still spawns it), so the mailbox 5 -> 4 shift reflects the accounting
  change rather than a removed reader child. Stream-open->handler-start p50
  halved for both inline arms; the response stage (response-encode->write-complete, ~48-51us p50)
  remains ~73-78% of route span, dominated by the retained blocking-pool response prefetch hop and
  coalesced write completion.
- Paired scaling medians: n=1 +40.36%, n=2 +81.52%, n=4 +139.72%, n=8 +89.93% (after vs before
  median req/s). The before arm declines n=1 16587.20 -> n=8 7036.40 (-57.58%); the after arm
  rises n=1 23281.40 -> n=2 29439.60 (+26.45%), is roughly flat n=2 29439.60 -> n=4 28674.60
  (-2.60%), and declines n=4 28674.60 -> n=8 13364.00 (-53.39%) under the 4-core CPUQuota cap
  with 4 connections on 4 carriers and server CPU near 3.9 cores; across the full range the after
  arm declines n=1 23281.40 -> n=8 13364.00 (-42.60%). Raw rows are recorded as observed; no
  causal throughput claim beyond the deterministic callgrind/topology/row observations is made.
- Retained limitations: awaited handler, blocking-pool response prefetch, and LeanIn internal
  `sendAsync`/`recvWith?` stop settlements still go through LeanIn v0.26.1 pinned route awaits
  (foreign `commitStop`); no attested synchronous response-source API exists so the prepopulated
  blocking-pool hop stays; the `.inline` path remains serialized per connection by design;
  mailbox path unchanged. Values are recorded and never asserted.
- Cadence: re-measure this section whenever the inline HTTP/2 connection/delivery path, the
  LeanIn pin, or `bench-serving` changes; a later run on the leased reference gcloud instance
  replaces these workstation development-loop baselines as the canonical figures.

## Historical benchmark naming

Historical benchmark records in this document preserve measured values, row labels, host
metadata, section headings, and command lines verbatim: do not rewrite them. Legacy tokens shown
in historical commands are a deprecated input alias; legacy invocations run the same bench shape
and emit canonical tokens in rows and metadata. In current/prospective prose this document uses
canonical tokens and canonical route names. The canonical route-matrix glossary, axes, count
conventions, and full old-to-canonical mapping live in `packages/http-server-leanin/README.md`.

Disambiguation of the old shared labels: the matrix arm `h1-shared` maps to `h1-single-pinned-buffered` (route `serveH1SinglePinnedBuffered`, single pinned buffered).
The focused-scaling arm `h1-shared-n` maps to `h1-carrier-group-queued-buffered` (route `serveH1CarrierGroupQueuedBuffered`, carrier-group queued buffered).

Legacy mode and arm tokens are a deprecated input alias; canonical tokens are emitted by current drivers.

Canonical route functions: `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`,
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade`,
`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered`,
`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered`,
`HttpServerLeanin.serveH1CarrierGroupPinnedDispatch`,
`HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport`,
`HttpServerLeanin.serveH1SinglePinnedBuffered`,
`HttpServerLeanin.serveH1SinglePinnedStreaming`,
`HttpServerLeanin.serveH1SingleQueuedBuffered`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreaming`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline`,
`HttpServerLeanin.serveH2SinglePinnedStreaming`,
`HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming`,
`HttpServerLeanin.Compat.serveH1SinglePinnedBuffered`, and the low-level helper
`HttpServerLeanin.serveGroupCarriersPinned`.

Canonical mode tokens: `h1-carrier-group-pinned-streaming`, `h1-single-pinned-buffered`,
`h1-carrier-group-queued-buffered`, `h1-carrier-group-pinned-buffered`,
`h1-single-pinned-streaming`, `h1-single-queued-buffered`,
`h1-carrier-group-pinned-dispatch-inline-1`, `h1-carrier-group-pinned-dispatch-inline-4`,
`h1-carrier-group-pinned-dispatch-mailbox`, `h2-carrier-group-pinned-streaming`,
`h2-carrier-group-pinned-streaming-dispatch-inline`, `h2-carrier-group-pinned-streaming-inline`,
and `h1-carrier-group-pinned-streaming-upgrade` (the WebSocket upgrade mode
`bench-serving --mode h1-carrier-group-pinned-streaming-upgrade`; the h2 paired mode
`bench-serving --mode h2-carrier-group-pinned-streaming --workers 4`).

Canonical handler and control type names: `BufferedHandler`, `PinnedStreamingHandler`,
`PinnedStreamingUpgradeHandler`, `H2StreamingHandler`, and `ReadControls`.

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

For the LeanIn `v0.21.0` workstation run recorded above, the bench package's `leanin` dependency
was verified materialized under `bench/.lake/packages/leanin` at
`65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`) and `sc_tls` at `bc21224` (`v0.7.0`),
matching the bench manifest, before measuring; the commands ran inside the dev shell through the
flake.

- Paired `h2-serve-4` run (two trees exported outside the repository with
  `git archive <rev> | tar -x -C "$TREE"` at their commits, each with
  `bench/.lake/packages/leanin` materialized at its manifest pin and `bench/.lake/packages/sc_tls`
  at `bc21224`, and each built with
  `nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving'`; the driver
  alternates the two server binaries A then B for each round with a fresh server per run, one
  discard warmup per arm, `bench-serving --mode h2-serve --workers 4` and
  `h2load -n 4000 -p h2c -m 8 -c 4`, and prints `paired-meta` lines, one `paired` line per run
  with load before and after, and raw files under the output directory):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
    --server-a "$TREE_A/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_B/bench/.lake/build/bin/bench-serving" \
    --git-head-a 397cca4896bb801d9da01a222d12e454639e60c8 \
    --git-head-b 028bf276b7141a1f05ea0bdd4460bb70129289a7 \
    --leanin-a b9ec88b8493b9e88fd1b176dc33f65e44a869aac \
    --leanin-b 65072940b3526cebdc3ae7163676362059f760ce \
    --rounds 3 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h2-serve-4
  ```

- Three-arm paired `h2-serve-4` run (each tree exported outside the repository with
  `git archive`, its `bench/.lake/packages/leanin` materialized at its manifest pin and
  `bench/.lake/packages/sc_tls` at `bc21224`, and each built with its own flake
  `nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving'`; the driver
  rotates the three server binaries A, B, C per round with a fresh server per run, one discard
  warmup per arm, `bench-serving --mode h2-serve --workers 4` and
  `h2load -n 4000 -p h2c -m 8 -c 4`, and writes raw per-(round, arm) files under the output
  directory):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
    --server-a "$TREE_RETENTION/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_FLIP/bench/.lake/build/bin/bench-serving" \
    --server-c "$TREE_FIX/bench/.lake/build/bin/bench-serving" \
    --git-head-a a90b7cb \
    --git-head-b 028bf27 \
    --git-head-c 4452bc993ea9e28e735420d2730e02fe8196d49d \
    --leanin-a 65072940b3526cebdc3ae7163676362059f760ce \
    --leanin-b 65072940b3526cebdc3ae7163676362059f760ce \
    --leanin-c 65072940b3526cebdc3ae7163676362059f760ce \
    --rounds 10 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h2-serve-4-w14
  ```

- Paired writer-bridge collapse `h2-serve-4` run (arm A is the W14 tree at
  `587c848c684f129cf5158fe36364cf8062710f08` with LeanIn pin
  `65072940b3526cebdc3ae7163676362059f760ce` (`v0.21.0`) and arm B is the collapsed tree at
  `ade73e68ec12d529dbee3fcff2f5af59dd8d08df` with LeanIn pin
  `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`), both with `sc_tls` pin
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`; the setup command below exports each tree outside
  the repository with `git archive <rev> | tar -x -C "$TREE"`, materializes each tree's own
  `bench/.lake/packages/leanin` and `bench/.lake/packages/sc_tls` manifest pins with `lake update`
  in that tree's `bench` workspace, and builds `bench-serving` with that tree's own flake
  (`nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving'` run from the
  tree). The driver alternates the two server binaries A then B for 10 measured rounds with a
  fresh `bench-serving --mode h2-serve --workers 4` server per run, one discard 1000-request
  warmup per arm, and `h2load -n 4000 -p h2c -m 8 -c 4` on loopback, writing raw files under
  `bench/results/paired-h2-serve-4-sendasync`):

  ```bash
  TREE_W14="$(mktemp -d)"
  TREE_COLLAPSED="$(mktemp -d)"
  git archive 587c848c684f129cf5158fe36364cf8062710f08 | tar -x -C "$TREE_W14"
  git archive ade73e68ec12d529dbee3fcff2f5af59dd8d08df | tar -x -C "$TREE_COLLAPSED"
  (cd "$TREE_W14" && nix develop "path:$PWD" -c bash -c 'cd bench && lake update && lake build bench-serving')
  (cd "$TREE_COLLAPSED" && nix develop "path:$PWD" -c bash -c 'cd bench && lake update && lake build bench-serving')
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
    --server-a "$TREE_W14/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_COLLAPSED/bench/.lake/build/bin/bench-serving" \
    --git-head-a 587c848c684f129cf5158fe36364cf8062710f08 \
    --git-head-b ade73e68ec12d529dbee3fcff2f5af59dd8d08df \
    --leanin-a 65072940b3526cebdc3ae7163676362059f760ce \
    --leanin-b 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --rounds 10 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h2-serve-4-sendasync
  ```

- Paired LaneHandoff mailbox run (three exported trees: arm A base at
  `83a423e3ad321f13e5a42c25b731d78f18943d02`, initial arm B at
  `ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb`, and reverted arm B at
  `599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5`. Each tree is exported outside the repository with
  `git archive <rev> | tar -x -C "$TREE"` and built with its own flake; all arms pin LeanIn
  `cc6a4c3987580e1473dd51e3fe70974e92933d1b` (`v0.22.1`) and `sc_tls`
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`, with the verified materialized
  `bench/.lake/packages/leanin` and `bench/.lake/packages/sc_tls` copies used before the per-tree
  build. The three drivers print keyed metadata, per-run load before and after, and raw
  per-(round, arm) or per-(round, tree) files under the output directory. The reverted confirmation
  commands below compare base against `$TREE_REVERTED`):

  ```bash
  TREE_BASE="$(mktemp -d)"
  TREE_INITIAL="$(mktemp -d)"
  TREE_REVERTED="$(mktemp -d)"
  export_tree() {
    TREE="$1"
    git archive "$2" | tar -x -C "$TREE"
    mkdir -p "$TREE/bench/.lake/packages"
    cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE/bench/.lake/packages/"
    nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'
  }
  export_tree "$TREE_BASE" 83a423e3ad321f13e5a42c25b731d78f18943d02
  export_tree "$TREE_INITIAL" ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb
  export_tree "$TREE_REVERTED" 599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
    --server-a "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_REVERTED/bench/.lake/build/bin/bench-serving" \
    --git-head-a 83a423e3ad321f13e5a42c25b731d78f18943d02 \
    --git-head-b 599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5 \
    --leanin-a cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --leanin-b cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --rounds 3 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h2-serve-4-lanehandoff-reverted

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-serving.sh \
    --mode h1-carrier-group-pinned-dispatch-mailbox --workers 1 \
    --server-a "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_REVERTED/bench/.lake/build/bin/bench-serving" \
    --git-head-a 83a423e3ad321f13e5a42c25b731d78f18943d02 \
    --git-head-b 599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5 \
    --leanin-a cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --leanin-b cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --rounds 5 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h1-dispatched-mailbox-reverted

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-dispatcher.sh \
    --peer "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --client-a "$TREE_BASE/bench/.lake/build/bin/bench-dispatcher" \
    --client-b "$TREE_REVERTED/bench/.lake/build/bin/bench-dispatcher" \
    --git-head-a 83a423e3ad321f13e5a42c25b731d78f18943d02 \
    --git-head-b 599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5 \
    --leanin-a cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --leanin-b cc6a4c3987580e1473dd51e3fe70974e92933d1b \
    --rounds 3 --streams 200 \
    --out bench/results/paired-dispatcher-reverted
  ```

  The initial paired run uses the same three commands with `$TREE_INITIAL` in place of
  `$TREE_REVERTED`, `--git-head-b ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb`, and `--out`
  directories `bench/results/paired-h2-serve-4-lanehandoff-initial`,
  `bench/results/paired-h1-dispatched-mailbox-initial`, and
  `bench/results/paired-dispatcher-initial`.

- Paired outbound `CommandMailbox` wake-path run (arm A base at
  `0a6aff1ac51929781a62809c5b51fc71c39e4638` and arm B at
  `8d792e64bd8b7317572a7424904734a4f15c26b7`, both with LeanIn pin
  `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`v0.23.0`) and `sc_tls` pin
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`; each tree is exported outside the repository with
  `git archive <rev> | tar -x -C "$TREE"`, has the verified `bench/.lake/packages/leanin` and
  `bench/.lake/packages/sc_tls` copies materialized, and is built with its own flake. The driver
  prints keyed metadata, per-run load before and after, and raw per-(round, arm) or
  per-(round, tree) files under the output directory. The dispatcher pair uses 10 rounds, the
  `h2-serve-4` guard 3 rounds, and the `h1-dispatched-mailbox` guard 5 rounds):

  ```bash
  TREE_BASE="$(mktemp -d)"
  TREE_WAKE="$(mktemp -d)"
  export_tree() {
    TREE="$1"
    git archive "$2" | tar -x -C "$TREE"
    mkdir -p "$TREE/bench/.lake/packages"
    cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE/bench/.lake/packages/"
    nix develop "path:$TREE" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'
  }
  export_tree "$TREE_BASE" 0a6aff1ac51929781a62809c5b51fc71c39e4638
  export_tree "$TREE_WAKE" 8d792e64bd8b7317572a7424904734a4f15c26b7

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-dispatcher.sh \
    --peer "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --client-a "$TREE_BASE/bench/.lake/build/bin/bench-dispatcher" \
    --client-b "$TREE_WAKE/bench/.lake/build/bin/bench-dispatcher" \
    --git-head-a 0a6aff1ac51929781a62809c5b51fc71c39e4638 \
    --git-head-b 8d792e64bd8b7317572a7424904734a4f15c26b7 \
    --leanin-a 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --leanin-b 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --rounds 10 --streams 200 \
    --out bench/results/paired-dispatcher-outbound-wake

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
    --server-a "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_WAKE/bench/.lake/build/bin/bench-serving" \
    --git-head-a 0a6aff1ac51929781a62809c5b51fc71c39e4638 \
    --git-head-b 8d792e64bd8b7317572a7424904734a4f15c26b7 \
    --leanin-a 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --leanin-b 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --rounds 3 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h2-serve-4-outbound-wake

  nix develop "path:$PWD" -c bash bench/scripts/run-paired-serving.sh \
    --mode h1-carrier-group-pinned-dispatch-mailbox --workers 1 \
    --server-a "$TREE_BASE/bench/.lake/build/bin/bench-serving" \
    --server-b "$TREE_WAKE/bench/.lake/build/bin/bench-serving" \
    --git-head-a 0a6aff1ac51929781a62809c5b51fc71c39e4638 \
    --git-head-b 8d792e64bd8b7317572a7424904734a4f15c26b7 \
    --leanin-a 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --leanin-b 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16 \
    --rounds 5 --nrequests 4000 --warmup 1000 \
    --out bench/results/paired-h1-dispatched-mailbox-outbound-wake
  ```

- WebSocket echo and throughput run (builds `bench-serving` and `bench-websocket`, compiles
  `bench/scripts/ws-ceiling-peer.c` into a temporary directory, starts
  `bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` with FIFO-held stdin and the raw TCP octet echo peer on loopback,
  and runs `bench-websocket` against both, printing keyed `wsbench-meta`, `wsbench validation`,
  and raw per-round measured lines while writing the output log under the `--out` directory):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --out bench/results/websocket
  ```

  The concurrent arms add `--connections N`, `--in-flight N`, and `--workers N` with defaults
  `4`, `4`, and `4`; the recorded concurrent run uses:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4 --out bench/results/websocket-concurrent
  ```

- Focused scaling harness (fixed arms `h1-carrier-group-queued-buffered-1`, `h1-carrier-group-queued-buffered-2`, `h1-carrier-group-queued-buffered-4`, `h1-carrier-group-queued-buffered-8`, `h1-carrier-group-pinned-buffered-1`, `h1-carrier-group-pinned-buffered-2`, `h1-carrier-group-pinned-buffered-4`, `h1-carrier-group-pinned-buffered-8`, `h1-single-queued-buffered-1`, `h1-single-queued-buffered-2`, `h1-single-queued-buffered-4`, `h1-single-queued-buffered-8`, `h1-single-pinned-streaming-1`, `h2-carrier-group-pinned-streaming-inline-1`, `h2-carrier-group-pinned-streaming-inline-2`, `h2-carrier-group-pinned-streaming-inline-4`, `h2-carrier-group-pinned-streaming-inline-8`; default 5 alternating rounds with 2 s discard warmup and 10 s measured window; `h1-carrier-group-queued-buffered-n` drives `serveH1CarrierGroupQueuedBuffered` through `bench-serving --mode h1-carrier-group-queued-buffered`, `h1-carrier-group-pinned-buffered-n` drives `serveH1CarrierGroupPinnedBuffered` through `bench-serving --mode h1-carrier-group-pinned-buffered`, `h1-single-queued-buffered-n` drives `serveH1SingleQueuedBuffered` through `bench-serving --mode h1-single-queued-buffered --workers n` (one dedicated acceptor on the caller-owned loop + `n` queued pool workers), `h1-single-pinned-streaming-1` drives `serveH1SinglePinnedStreaming` through `bench-serving --mode h1-single-pinned-streaming --workers 1` (one acceptor on the caller-owned loop and worker 0 on that loop), and `h2-carrier-group-pinned-streaming-inline-n` drives `serveH2CarrierGroupPinnedStreamingInline` through `bench-serving --mode h2-carrier-group-pinned-streaming-inline`, while existing `h1-single-pinned-buffered`/`serveH1SinglePinnedBuffered` is preserved for the historical 20-arm matrix (legacy `h1-shared`/`serveShared`) and the single shapes `serveH1SinglePinnedBuffered` and `serveH2SinglePinnedStreaming` are not scaling arms; the corrected reference-instance baseline rows cover the historical eight-arm run and no baseline is claimed for the added `h1-carrier-group-pinned-buffered-n`, `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh
  nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
    --rounds 2 --warmup-seconds 2 --measure-seconds 1 --out bench/results/shared-scaling-dry
  nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh
  ```

- HTTP/2 inline response fast-path measurement (paired throughput for `h2-carrier-group-pinned-streaming-inline --workers 4`, `h2-carrier-group-pinned-streaming-inline --workers 1`, and `h2-carrier-group-pinned-streaming-dispatch-inline --workers 1` with one fresh server per arm per run and FIFO-held stdin, one discard 1000-request warmup per arm before round 1, `h2load -n 4000 -p h2c -m 8 -c 4`, and 3 alternating rounds, plus gated before/after callgrind profiles for `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline` with `taskset -c 2 server; taskset -c 3 client (disjoint)`, `requests=200`, `path=/bench`, `--instr-atstart=no`, and `callgrind_control -i on` before `GO` and `-i off` after `DONE` while the connection is open; the before tree is exported with `git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92`, each tree materializes its dependencies with `lake update` in its own `bench` workspace at LeanIn
  `8e75510b78165c89c7d1f1207c4e1de42dc093f8` (`v0.26.0`) and `sc_tls`
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` (`v0.7.0`), verified with `git rev-parse`, and both trees build `bench-serving` with
  their own flake; the recorded rows, host metadata, limits, and cadence are under **Recorded
  workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)**):

  ```bash
  TREE_BEFORE="$(mktemp -d)"
  git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 | tar -x -C "$TREE_BEFORE"
  (cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake update')
  nix develop "path:$PWD" -c bash -c 'cd bench && lake update'
  git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8
  git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
  git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8
  git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
  test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8
  test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
  test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8
  test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
  (cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving')
  nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving'
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
    --mode h2-carrier-group-pinned-streaming-inline --workers 4 --clients 4 --h2-streams 8 \
    --requests 4000 --warmup 1000 --rounds 3 \
    --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
    --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
    --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
    --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
    --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --out bench/results/paired-h2-serving-h2-shared-w4
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
    --mode h2-carrier-group-pinned-streaming-inline --workers 1 --clients 4 --h2-streams 8 \
    --requests 4000 --warmup 1000 --rounds 3 \
    --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
    --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
    --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
    --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
    --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --out bench/results/paired-h2-serving-h2-shared-w1
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serving.sh \
    --mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --clients 4 --h2-streams 8 \
    --requests 4000 --warmup 1000 --rounds 3 \
    --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
    --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
    --git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 \
    --git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f \
    --leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8 \
    --out bench/results/paired-h2-serving-h2-inline-w1
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench \
    --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench \
    --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-before \
    --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench \
    --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
  nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
    --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench \
    --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind-after \
    --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
  nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serving-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh
  ```

- Focused client performance harness (pre-optimization client harness over the declared 13 arms
  and 8 workloads against a fresh `anchor-hyper` peer per job; no reference-instance rows are
  recorded yet and the canonical pre-optimization baseline remains to be run on the leased
  reference instance; the historical client facade smoke rows are preserved):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh \
    --rounds 3 --warmup-seconds 2 --measure-seconds 5 \
    --out bench/results/client-perf-reference
  nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh \
    --rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry
  nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh
  ```

- Serving matrix (defaults: 3 rounds, 10000 requests, all 16 arms, warmup on `h1-carrier-group-pinned-streaming`;
  `--rounds N` and `--nrequests N` select other sizes and `--skip-arm NAME` omits one declared arm,
  recorded as `skipped_arms` in the matrix metadata; the seam-migration runs used `--rounds 2 --nrequests 4000`, with `--skip-arm h2-carrier-group-pinned-streaming-4` for the head that recorded that arm separately):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh
  ```

  The driver prints `matrix-meta ...` lines and one `matrix <round> <arm> ...` line per (arm,
  round), and writes raw per-(arm, round) h2load output to `bench/results/`.

- Outbound dispatcher at the recorded size, against a `bench-serving --mode h2-carrier-group-pinned-streaming` peer started
  with FIFO-held stdin:

  ```bash
  peer_out="$(mktemp)"
  peer_fifo="$(mktemp -u)"
  mkfifo "$peer_fifo"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-carrier-group-pinned-streaming' \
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

- Serving-cost decomposition, against a `bench-serving --mode h2-carrier-group-pinned-streaming` peer started with
  FIFO-held stdin:

  ```bash
  peer_out="$(mktemp)"
  peer_fifo="$(mktemp -u)"
  mkfifo "$peer_fifo"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-carrier-group-pinned-streaming' \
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

- HTTP/1.1 serving-cost decomposition, against a `bench-serving --mode h1-single-pinned-buffered` peer started
  with FIFO-held stdin:

  ```bash
  peer_out="$(mktemp)"
  peer_fifo="$(mktemp -u)"
  mkfifo "$peer_fifo"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h1-single-pinned-buffered' \
    <"$peer_fifo" >"$peer_out" 2>&1 &
  peer_pid=$!
  exec 3>"$peer_fifo"
  until grep -q '^PORT [0-9]' "$peer_out"; do sleep 0.1; done
  port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" | head -n 1)"
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-h1-decomp --port "$1"' _ "$port"
  exec 3>&-
  wait "$peer_pid"
  rm -f "$peer_fifo" "$peer_out"
  ```

  The instrument prints `h1-decomp-meta ...` lines, keyed `h1-decomp validation`,
  `h1-decomp component`, `h1-decomp cycle`, and `h1-decomp remainder` lines.

- Client facade benchmark (builds `bench-serving` and `TransportLeanin` once inside the dev
  shell, starts one fresh `bench-serving --mode h2-carrier-group-pinned-streaming` or `--mode h1-single-pinned-buffered --workers 1`
  server per arm with FIFO-held stdin, generates a temporary Lean driver under
  `packages/transport-leanin/.lake/build/client-facade-bench` that is removed on exit, and prints
  keyed `cfbench-meta` and `cfbench` rows while asserting output shape only and never asserting
  measured values):

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
  ```

- H1 verification fixture (final old-shape table and gated before/after callgrind comparison; the
  final-tree build first materializes the current tree's `bench/.lake/packages/leanin` and
  `bench/.lake/packages/sc_tls` clones and builds the final binaries; the before tree is then
  exported with `git archive b6baef65a4f5a303dd19420b19807642d16de4d3`, its
  `bench/.lake/packages/leanin` is detached at `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16`
  (`v0.23.0`) and its `bench/.lake/packages/sc_tls` at
  `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472` (`v0.7.0`) using the repository copies, and the
  before tree builds `bench-serving` and `bench-h1-compat` with its own flake; the driver asserts
  output shape only and never asserts measured values):

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
  TREE_BEFORE="$(mktemp -d)"
  git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
  mkdir -p "$TREE_BEFORE/bench/.lake/packages"
  cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
  git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
  git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
  nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
  nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
  nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
  nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh
  ```

- Stage decomposition-v2 (the route's `H2_STAGE_INSTRUMENT` dump plus the raw `h2load` output,
  analyzed by `bench-h2-stage`):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh
  ```

- Socket-write resolution (loopback and same-host non-loopback draining peers):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-socket-write.sh
  ```

- CPU-burn versus waiting split (`perf stat -p` with disjoint `taskset` pinning; accept
  `--server-bin <path> --git-head <rev>` for an isolated base checkout):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-cpu-split.sh
  ```

- LeanIn metered-counter diagnostics (diagnostic only, never headline throughput):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-metered-diagnostics.sh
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
  nix develop "path:$PWD" -c bash bench/contracts/serving-matrix-build-failure.sh
  nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serve-4-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/paired-serving-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/paired-dispatcher-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/anchor-servers.sh
  nix develop "path:$PWD" -c bash bench/contracts/dispatcher-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/decomp-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/h1-decomp-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/websocket-shape.sh
  nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh
  ```

- HTTP/2 inline connection overhead measurement (paired callgrind profiles for `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline`, stage decomposition for `h2-carrier-group-pinned-streaming-dispatch-inline`, `h2-carrier-group-pinned-streaming-inline`, and `h2-carrier-group-pinned-streaming`, and focused `h2-carrier-group-pinned-streaming-inline-n` n=1,2,4,8 scaling rows under the `MemoryMax=6G`, `MemorySwapMax=0`, and `CPUQuota=400%` scope; the before tree is exported with `git archive a26530314985d48f1e318b790d381ffb8439464a` and each tree materializes its dependencies with `lake update` in its own `bench` workspace at LeanIn `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87` (`v0.26.1`) and `sc_tls` `766d720d0cc55416b634772b192f807265c2e6c2` (`v0.8.0`), verified with `git rev-parse`, and both trees build `bench-serving` and `bench-h2-stage` with their own flake; paired scaling options are `--arms`, `--server-a`, `--server-b`, `--git-head-a`, `--git-head-b`, `--leanin-a`, and `--leanin-b`, and `run-stage-decomposition.sh` accepts `--server-bin`, `--no-build`, and `--git-head`; the recorded rows, host metadata, limits, and cadence are under **Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)**):

  ```bash
  TREE_BEFORE="$(mktemp -d)"
  git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"
  (cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake update')
  nix develop "path:$PWD" -c bash -c 'cd bench && lake update'
  git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
  git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2
  git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
  git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2
  test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
  test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2
  test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87
  test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2
  (cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')
  nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage'
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
      --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
      --out bench/results/h2c-callgrind-before \
      --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
      --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
      --out bench/results/h2c-callgrind-before \
      --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
      --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
      --out bench/results/h2c-callgrind-after \
      --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh \
      --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 \
      --out bench/results/h2c-callgrind-after \
      --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-before \
      --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head a26530314985d48f1e318b790d381ffb8439464a
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-after \
      --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-before \
      --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head a26530314985d48f1e318b790d381ffb8439464a
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-after \
      --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-before \
      --server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head a26530314985d48f1e318b790d381ffb8439464a
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
      --mode h2-carrier-group-pinned-streaming --workers 1 --requests 400 --passes 1 --sample-rate 1 \
      --out bench/results/h2c-stage-after \
      --server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build \
      --git-head 56ed238b1a4249499c2045ac2b566796d2185fd0
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
      --arms h2-carrier-group-pinned-streaming-inline-1,h2-carrier-group-pinned-streaming-inline-2,h2-carrier-group-pinned-streaming-inline-4,h2-carrier-group-pinned-streaming-inline-8 \
      --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 \
      --server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" \
      --server-b "$PWD/bench/.lake/build/bin/bench-serving" \
      --git-head-a a26530314985d48f1e318b790d381ffb8439464a \
      --git-head-b 56ed238b1a4249499c2045ac2b566796d2185fd0 \
      --leanin-a 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87 \
      --leanin-b 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87 \
      --out bench/results/h2c-shared-scaling-paired
  nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh
  ```
