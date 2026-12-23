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
The current LeanIn pin is `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`. A recorded H1P owner-lane adoption run at LeanIn `v0.30.0` is recorded under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**; earlier sections are preserved as history. The earlier `v0.30.0` pin at commit `6d07ef3f43296b257f7798846d05a051069c976c`, `v0.29.3` pin at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`, `v0.29.2` pin at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55`, `v0.29.1` pin at commit `1141cf43eb44188f6f35176e4cd71dced090b129`, `v0.29.0` pin at commit `494592a7937e45527a676d200f78b5e298e671c5`, `v0.28.1` pin at commit `4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3`, `v0.26.1` pin at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`
and `v0.26.0` pin at commit `8e75510b78165c89c7d1f1207c4e1de42dc093f8` are preserved as history,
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
development-loop HTTP/2 inline connection overhead measurement at LeanIn `v0.26.1`, covering
paired `h2-carrier-group-pinned-streaming-inline` and
`h2-carrier-group-pinned-streaming-dispatch-inline` callgrind profiles, stage decomposition rows,
and focused `h2-carrier-group-pinned-streaming-inline-n` scaling rows, is recorded under
**Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn
v0.26.1)**. A measured client facade per-request performance investigation at LeanIn `v0.26.1`,
covering native compiled client execution beside interpreted `lake env lean --run` comparison
rows, callgrind attribution, and Node/hyper comparisons, is recorded under **Client facade
per-request performance investigation (LeanIn v0.26.1)**; native compiled clients are measured
separately from interpreted `lake env lean --run` rows.
A paired client fast-path implementation and measurement run at LeanIn `v0.26.1`, covering HTTP/2 buffered and lane fast paths, HTTP/1.1 pool and request dispatch fast paths, and HTTP/2 stream-pull fast paths beside native timing and canonical interpreted rows with preserved contracts and fallback controls, is recorded under **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**; raw paired outputs stay untracked under `bench/results/client-fastpath-ab/` and measured values are recorded, never asserted. The current `sc_tls` pin is `v0.8.0`
at commit `766d720d0cc55416b634772b192f807265c2e6c2`; earlier recorded rows naming
`v0.7.0`/`bc21224` are history and are not rewritten or re-measured.
A recorded workstation development-loop client scaling and cluster-anchor campaign at LeanIn
`v0.26.1`, covering per-worker client scaling, `maxConnections` and HTTP/2 concurrency sweeps,
standalone and origin-pool comparisons, `TransportStd.Client`, Node cluster and hyper
runtime-thread anchors, handshake cold/reuse, workloads, duplex, and bounded backpressure, is
recorded under **Client scaling and cluster anchors (LeanIn v0.26.1)**; its shape contract is
`bench/contracts/client-scaling-shape.sh`, and no reference-instance rows are recorded yet. A
recorded workstation development-loop matched-client reference matrix measured at the
working-tree production state landed as commit
`9a8967575164034bc15c97887319cff37f3a58e0` (run metadata `git_head` recorded the preceding
commit `2e237c19616f0ec0ce7f6679edb3f77584a47df7`; metadata timestamp `2026-12-22T11:01:30Z`),
covering the `--matrix matched` client-vs-anchor and loadgen-anchor-server-ceiling rows with
standardized wall and CPU metrics, is recorded under **Recorded workstation development-loop
matched-client reference matrix (2026-12-22)**.

A final workstation development-loop verification at LeanIn `v0.26.1` with sc_tls `v0.8.0`, covering the measured code state, host and cgroup construction, exact commands, incomplete shared-scaling rows under issue `#217`, H1 old-shape and callgrind rows, H2 callgrind and stage attribution, paired client fast-path and client scaling rows, and limitations, is recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**; earlier final sections are preserved as history. A recorded LeanIn v0.28.1 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.28.1 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.29.0 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.29.0 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.29.1 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.29.1 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.29.2 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.29.2 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.29.3 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.29.3 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.30.0 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.30.0 pin adoption and runtime verification**; earlier sections are preserved as history. A recorded LeanIn v0.34.0 pin adoption and runtime verification run is recorded under **Recorded LeanIn v0.34.0 pin adoption and runtime verification**; earlier sections are preserved as history.

## Construction

In this Construction section, route names and bench mode tokens are written in their current canonical form; the legacy token used in a recorded run is an accepted input alias for the same route or mode. The recorded rows, section headings, and historical commands below preserve their original labels, with old-to-canonical annotations in **Historical benchmark naming**.

Earlier recorded rows in this document that compare servers with different request-processing
worker/thread counts (the single-process Node anchor, hyper's unsized default multi-thread runtime,
and Lean's 1- or 4-worker routes) are diagnostic-only: they are not equal-thread comparisons and
are never headline or acceptance evidence. The dated **Recorded workstation development-loop
matched-worker serving matrix (2026-12-21)** section supersedes them for equal-thread comparisons;
all historical rows, figures, headings, and annotations remain preserved as recorded.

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
  across every HTTP serving arm: all thirteen HTTP bench-serving modes and both anchors on both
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

Rows below that compare different server worker/thread counts are diagnostic-only and are never
headline or acceptance evidence; the dated **Recorded workstation development-loop matched-worker
serving matrix (2026-12-21)** section records the equal-thread matched-worker comparisons, while
these historical rows remain preserved as recorded. The recorded route behavior and prose in
these historical rows describe the code at each run's head; current HTTP/2 response delivery also
includes the attested eager fast path and the bodyless mailbox direct-worker shortcut described
in `README.md` and `packages/http-server-leanin/README.md`.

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

Historical scope: the crossing counts kept above were recorded at `2026-12-17T12:35:28Z` before
the bodyless mailbox and attested eager response fast paths. On the current code a `.mailbox`
bodyless request sample records `spawns=1` and `channel=1` when its response is an eligible
attested eager source, `spawns=4` and `channel=5` for a non-attested streaming response,
`spawns=0` and `channel=0` when reset retires it before its worker starts, `spawns=1` and
`channel=0` for a reset after handler start or an active-stream `failAll` row, `spawns=1` and
`channel=1` for a bodyless handler failure, and a bodyful mailbox control records `spawns>=1`
and `channel>=1`; an attested eager or head-only inline request sample reports `spawns=0` and
`channel=0`, and a non-attested inline streaming response keeps `spawns=0` and `channel=0`
through its owner-lane pump (`BlockingPool.spawnBlockingDirect` continuations returning to the
owner lane), with `outcome-awaits`/`ring`/`targeted-wakes` reporting its continuations and
handoff wakes; the `h2-stage` record carries 23 fields (the original 15 plus `locks`, `waits`,
`wake-alls`, `owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`),
where `locks`/`waits`/`wake-alls` count H2 route-level operations only and report zero on the
eager inline path. The `h2-inline-fastpath-contract` also pins H2FP21–H2FP23: the synchronous owner-lane fast path and deferred-handler bounded handoff, gated prefetch and default-false generic fallback including reset suppression, and the v0.30.0 eager/controlled-read path. The recorded rows and annotations above are preserved as history.

Current H2 inline acceptance scope (LeanIn v0.30.0): The approved inline owner-lane acceptance
scope is the eager/ready fast path: attested eager/fixed response sources, already-buffered or
bodyless requests, and ready owner-lane send/receive carry no per-request route/runtime mutex,
condvar, global registry/stop-table lock, or wake-all, with bounded owner-targeted handoff only for
gated/off-owner work. Sequential empty-buffer receive fallback remains a documented residual
(#319): stop-registration/commit basemutex ~5/req, global `Leaf.watchCancel` observer locks (3/req,
8 wrapper-inclusive), `pinnedTaken` 2/req, and downstream inline `Task.Cancel.new` token-mint
allocations (2 `Std.Mutex` allocs/req, downstream); H2 non-eager `pthread_mutex` and
`CarrierLoop.notePoll` costs remain (`pthread_mutex_lock` increment 0.381/req; `CarrierLoop.notePoll`
increment 0.127/req, floor 3). Adverse rows are disclosed: inline allocator calls/req 1138.93→1195.36
and dispatch-inline 1151.93→1195.05 (with
Ir/req 196,155.1→141,093.3 and 198,503.8→141,050.6). Mailbox route adoption and speedups remain
deferred (#302/#298/#316) and are not claimed lock-free. No strict lock-free
sequential-empty-buffer, zero-allocation, or speedup claim is made.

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
connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync`
machine): it reads through `PinnedConn.recvWithPinned` under the resolved `ReadControls` and
per-call controls, writes response chunks through `PinnedConn.sendOnDeliverRoute` or one
coalesced `PinnedConn.sendAllOnDeliverRoute` batch, keeps per-connection state in one unpublished
`OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping, and binds its handler owner context once
per connection so the handler's `EAsync` steps on that owner lane; unlike `serveH1SinglePinnedBuffered` it has no raw `Conn`/direct-view slot table. Buffered semantics match `serveH1SinglePinnedBuffered`, including the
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
thread (`n = 1`), placement is `pinned`, handler contract is `streaming` over
`PinnedStreamingHandler Context` with a live `PinnedRequest` and a lazy `PinnedBodyReader` cursor
(bodyless reports `.end` without allocation and bodyful is live) plus an optional response body
source that takes the exact attested eager fixed fast path or streams over the route-owned width-4
blocking pool, and protocol is `h1`.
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
executor. Connection, request, body, handler, framing and send work stay on the owner lane: a
bodyless request takes the lazy request-body cursor whose next observation is `.end` without
allocating a cursor or owner-lane bookkeeping, request reads use `PinnedConn.recvWithPinned` and writes use
`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, an exact attested eager fixed response sends its
head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane
without opening a reader or using the blocking pool, and a generic, mismatched, unknown-length,
chunked or close-delimited response source runs its `openReader` and `next` pulls on the width-4 blocking pool.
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
behavior is pinned by `http-server-leanin-h1-single-pinned-streaming-contract` (346 PASS assertions
across rows R1–R8, no measured values asserted). `h1-single-pinned-streaming-1` and `serveH1SinglePinnedStreaming` name the single-topology pinned-streaming arm and route directly. The streaming-response-sink sibling routes `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH1SinglePinnedStreamingSink`, `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink` and `HttpServerLeanin.serveH2SinglePinnedStreamingSink` are pinned by `http-server-leanin-proxy-streaming-sink-contract` (1316 assertions across PS1–PS10, no measured values asserted). The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted.

`HttpServerLeanin.serveH1SinglePinnedBuffered` is the single/pinned/buffered/h1 route: one caller-owned loop with
1 acceptor and 1 worker, the acceptor being worker 0 on that loop, and the compiled connection
body scheduled on worker 0's pinned lane. The `bench-serving --mode h1-single-pinned-buffered` mode drives `serveH1SinglePinnedBuffered` and is preserved for the historical 20-arm serving matrix; it is not a scaling arm of this driver.

`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` is the carrier-group/pinned/streaming/h2 route: `n` workers =
`n` carriers = `n` acceptors, each accepted `PinnedConn` body on its accepting owner lane, fixed
inline dispatch, and an `H2StreamingHandler` that consumes the live `H2BodyReader` cursor. A
`.mailbox` route spawns one compiled connection reader child on the owner lane feeding the
connection event channel; an `.inline` route uses a Pinned-native owner-lane connection loop
reading through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writing
through `PinnedConn.send`/`sendAll` with no fixed/eager reader child or event channel. Inline
handlers run one at a time on the owner lane until return, while a non-fast inline streaming
response's body pump runs as an owner-lane `BlockingPool.spawnBlockingDirect` continuation
returning to the owner so the owner observes a peer reset during a live response. Non-attested
response body sources run on the route's H2 blocking pool at width `serveH2SharedPoolWidth`
(16); every streaming pump is credit-bounded by `Http.H2.Server.maxResponsePendingBytes` (65536)
through `State.responseCredit` (a per-stream capacity-1 credit channel on `.mailbox`, direct
owner-lane slicing on `.inline`); and every non-head-only trailer-free response uses uniform
non-final DATA plus one empty final DATA `END_STREAM` framing. The trailer-aware sibling
`serveH2CarrierGroupPinnedStreamingInlineTrailers` takes an `H2TrailerStreamingHandler` over
`H2Response`, whose nonempty trailers flow through `Http.H2.Server.Event.responseTrailers` and
`encodeResponseTrailers` as a trailing HEADERS block with `END_STREAM` after the body drains; a
head-only response with nonempty trailers is a pre-byte stream-local refusal.
`HttpServerLeanin.serveH2SinglePinnedStreaming` is the single/pinned/streaming/h2 caller-owned route on one
`CarrierLoop` with 1 acceptor on the caller loop and worker 0; it uses the same Pinned-native
owner-lane connection loop, width-16 response-source pool, credit bound, uniform framing
and trailer-aware sibling `serveH2SinglePinnedStreamingTrailers`, and it is not a scaling arm.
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
historical 20-arm list, order, and recorded rows remain unchanged.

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

Historical scope: these recorded rows describe the measured v0.26.0 code state. Since that
measurement the bench handler's fixed 200-byte `BodySource.ofBytes` response is a strict attested
eager response, so every H2 bench arm takes the attested fast path regardless of
`inlineResponsePrefetch` (owner-lane action batch inline, one response batch event on `.mailbox`);
the option selects the bounded prefetch path for non-attested inline sources, non-attested
mailbox responses stream unchanged and ignore the option, and bodyless mailbox requests use the
direct worker with a constant `.end` reader and no per-stream mailbox channel, work item, pending
queue or close drain.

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
raw `cperf-client` row to a per-job `.row` file under `--out`, and waits for stdin EOF so the
orchestrator can sample process CPU before it exits. The raw row is the legacy 21-key
(22-token) row for `std-standalone`, Node, and hyper; the LeanIn perf driver writes 30 keys
(31 tokens) by appending `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`,
`max_ns`, `sampler_kind=bounded-log-histogram`, `sampler_buckets=514`, `task_count`, and
`lane_loops` after `p99_ns`, and a LeanIn HTTP/2 backpressure row writes 32 keys (33 tokens)
with `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after `lane_loops`.

Stdout carries the leading 40-key `cperf-meta` block in fixed key order, then one 40-key `cperf`
row per scheduled job in declared job order on odd rounds and exact reverse order on even rounds,
and immediately after each `hyper-h1-multi` or `hyper-h2-multi` `cperf` row one 41-key
`cperf-headroom` row derived from that source row with `source_arm=hyper-<proto>-multi`
appended last. A `cperf` row carries the 28 legacy core keys in fixed order (`round arm client runtime protocol workload workers clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before load_after peer_port`) followed by the 12 standardized tail keys in this exact order (`total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s client_process_model client_role server_construction server_cpu_construction match_class matched_against diagnostic_reason cpu_construction`), and LeanIn HTTP/2 backpressure rows carry 42 keys by appending `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after `cpu_construction`.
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
the same 40 keys plus `source_arm=hyper-<proto>-multi` last, derived from that client row with
no separate headroom process. Every row carries the standardized timing fields inline:
`wall_s` is the measured-window wall seconds; `client_cpu_s` equals `window_cpu_s` on every row
and is the measured-window process CPU seconds; `pre_window_cpu_s` is process CPU from process
start through warmup; `total_cpu_s` is process CPU at measure end; and `total_wall_s` is
driver-entry-to-row wall seconds. `cpu_construction` is `client-window-self` for LeanIn, Node,
and hyper rows and `std-invocation-proc-tree` for `std-standalone` (external process-tree
invocation CPU as `window_cpu_s`/`total_cpu_s` with `pre_window_cpu_s=0.000` and external
spawn-to-row wall as `total_wall_s`). `server_cpu_s` is the peer process-tree from before client
start through the row, with `server_cpu_construction=peer-proc-tree-invocation`. LeanIn rows
report the driver's per-phase CPU from `/proc/self/stat` utime+stime ticks; Node and hyper
anchors write `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and
`measure_wall_s` to a single three-decimal-line metrics file in the opt-in `ANCHOR_METRICS_DIR`
sidecar while their default 21-key `cperf-client` stdout row is unchanged, and `measure_wall_s`
must equal the raw row's `wall_s` with no sidecar written when the environment variable is
unset. The harness composes `client_process_model` from client and runtime
(`single-process-carrier-threads` for LeanIn, `single-process-client-facade` for
`std-standalone`, `single-process-event-loop` for Node, `single-process-current-thread-runtime`
for hyper single, `single-process-multi-thread-tokio-runtime` for hyper multi),
`client_role=client-vs-anchor`, `server_construction` from the peer's `serve-server` line
(`anchor-hyper;runtime=...;workers=...;declared_workers=...;workload=...;max_streams=...`),
`match_class=diagnostic-only`, `matched_against=none`, and
`diagnostic_reason=focused-client-harness`. The LeanIn perf driver uses a fixed 514-bucket
bounded log histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`; bucket 0
holds zero, 16 linear sub-buckets per octave over `[1, 2^32)`, and a fixed overflow bucket) and
reports `max_ns`, `task_count`, and per-lane `lane_loops`, and it separates warmup and measured
phases so an in-flight warmup operation cannot consume the measured window. `completed=0` is
rejected and strict `completed>0` is retained; the earlier `completed=0` observation under
issue #225 came from warmup in-flight work consuming the measured window and is fixed by the
separate warmup and measure phases. Host load before and after comes from the first field of
`/proc/loadavg`. Optional `--server-cpus` and `--client-cpus`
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
the 40/42-key `cperf` rows with the 12-key standardized tail and H2 backpressure suffix last,
the 41-key `cperf-headroom` rows with `source_arm` last, raw 30/32-key LeanIn and 21-key legacy
std/node/hyper `.row` files, the opt-in `ANCHOR_METRICS_DIR` five-key sidecars with
`measure_wall_s==wall_s`, alternating round order, `metadata.txt`, CPU/load/pinning fields,
cleanup, parser controls, and a bounded dry-run, without asserting measured values. The paired
fast-path wrapper `bench/scripts/run-client-fastpath-ab.sh` accepts both the legacy 28/30-key
`cperf` rows and the standardized 40/42-key rows and both the legacy 44-key and standardized
50-key `cinv-timing` rows, pairing mixed legacy-base/standardized-optimized runs. Its bounded duplex selections exercise the stable Lean arms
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
  channel (historical at LeanIn v0.26.1; on the current code `.mailbox` keeps its compiled reader
  child on the owner lane feeding the connection event channel while `.inline` uses a Pinned-native
  owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute` or
  `PinnedConn.recvWithPinned` with no fixed/eager reader child or event channel, and a non-fast
  inline streaming response's pump runs as an owner-lane `BlockingPool.spawnBlockingDirect`
  continuation returning to the owner so the owner observes a peer reset during a live response);
  and the lazy inline request-body cursor and copy reductions. A bodyless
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
  still spawned per connection. Historical at LeanIn v0.26.1: Every inline request sample reports
  `spawns=0` and `channel=0` (no per-stream worker, no reader child on the inline path, and no
  event-channel crossing for connection reads or inline delivery); on the current code an
  attested eager or head-only inline request sample reports `spawns=0` and `channel=0`, and a
  non-attested inline streaming response keeps `spawns=0` and `channel=0` through its owner-lane
  pump (the 23-field `h2-stage` record adds `locks`, `waits`, `wake-alls`, `owner-stops`,
  `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`; `locks`/`waits`/`wake-alls`
  count H2 route-level operations only and report zero on the eager inline path); a `.mailbox`
  request sample reports
  `spawns>=1` (the per-stream mailbox worker spawn and response-source blocking-pool spawn bumps)
  and `channel>=1` (its event-channel crossings; 6 in the recorded rows). The instrument records only and changes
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

Historical scope: the stage crossing counts and retained response-path statements above describe
the measured code state `56ed238`. On the current code, an attested eager or head-only inline
request sample reports `spawns=0` and `channel=0`, and a non-attested inline streaming response
keeps `spawns=0` and `channel=0` through its owner-lane pump; a `.mailbox` bodyless request
sample records `spawns=1` and `channel=1` for an eligible
attested eager response, `spawns=4` and `channel=5` for a non-attested streaming response,
`spawns=0` and `channel=0` when reset retires it before its worker starts, `spawns=1` and
`channel=0` for a reset after handler start or an active-stream `failAll` row, `spawns=1` and
`channel=1` for a bodyless handler failure, and a bodyful mailbox control records `spawns>=1`
and `channel>=1`. An eligible strict attested eager response is delivered from its attested
bytes without a reader open or blocking-pool hop on both dispatch selections, and non-attested
response body sources run on the route's H2 blocking pool at width `serveH2SharedPoolWidth` (16)
with credit-bounded pulls bounded by `Http.H2.Server.maxResponsePendingBytes` (65536) through
`State.responseCredit`; every non-head-only trailer-free response uses uniform non-final DATA
plus one empty final DATA `END_STREAM` framing, and response trailers flow through
`Http.H2.Server.Event.responseTrailers`/`encodeResponseTrailers` with a head-only nonempty-trailer
pre-byte stream-local refusal. The recorded rows and annotations above are preserved as history.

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
- Stage counters show inline spawns 1 -> 0 and channel stays 0 (historical at LeanIn v0.26.1: the
  measured inline direct-read path then had no reader child or event-channel crossing; on the
  current code attested eager and head-only inline request samples report `spawns=0` and
  `channel=0`, and a non-attested inline streaming response keeps `spawns=0` and `channel=0`
  through its owner-lane pump); mailbox control spawns
  5 -> 4 and channel 6 unchanged (`spawns>=1` and `channel>=1`; the current code records
  `spawns=4` and `channel=5` for a mailbox bodyless non-attested streaming response). Request
  samples start the spawn counter at 0 and count route-level per-request worker/pool spawns; the
  per-connection reader child is not counted for either dispatch (mailbox still spawns it), so the
  mailbox 5 -> 4 shift reflects the accounting change rather than a removed reader child. Stream-open->handler-start p50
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
  (foreign `commitStop`); this section was recorded at commit
  `56ed238b1a4249499c2045ac2b566796d2185fd0`, when no attested synchronous response-source API
  existed so the prepopulated blocking-pool hop stayed. The attested eager/fixed-bytes `BodySource`
  API (`BodySource.ofBytes`, `BodySource.eagerBytes?`) is now adopted by the H1 routes in `E1` (a
  lazy bodyless request cursor, one coalesced head-and-body send on eligible pinned responses, and
  fused dispatch/mailbox bookkeeping), while the H2 inline response route adoption remains `H2R`;
  the `.inline` path remains serialized per connection by design; mailbox path unchanged.
  Values are recorded and never asserted.
- Cadence: re-measure this section whenever the inline HTTP/2 connection/delivery path, the
  LeanIn pin, or `bench-serving` changes; a later run on the leased reference gcloud instance
  replaces these workstation development-loop baselines as the canonical figures.

## Client facade per-request performance investigation (LeanIn v0.26.1)

This section records a measured client facade per-request investigation at LeanIn `v0.26.1` over
loopback against the same fast `anchor-hyper` peer, covering native compiled client execution,
interpreted `lake env lean --run` comparison rows, gated client-process callgrind attribution,
fixed-window timing and per-side CPU, Node and hyper comparison rows, transport surface
comparisons, ranked fix candidates, and LeanIn upstream asks. No production client code is
changed and no optimization is included. All rows are workstation development-loop measurements
on a shared host, recorded as printed and never asserted; raw outputs stay untracked under
`bench/results/client-investigation/`.

### Host, toolchain, and command construction

Host and toolchain metadata read from the raw run metadata and `metadata.txt` files:

- Host `guanyin`, kernel `6.18.68`, `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`
  with `2` threads per core, `16` cores per socket, `1` socket, `1` NUMA node, and `32` online
  CPUs (`0-31`), governor `performance`.
- Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, LeanIn `v0.26.1` at
  revision `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`, sc_tls `v0.8.0` at revision
  `766d720d0cc55416b634772b192f807265c2e6c2`, Node `v24.21.0`, cargo `1.98.0`, rustc
  `1.98.1`, and valgrind `3.27.1`.
- Measured code state: base revision `25194973f851c24cdd6f4aa3c6055d0f6ad9abb1` with
  investigation script commits `ddb5568e03d943142e6a34953e6ae8e249051213` and
  `0d1287e1471fa8cfd2646b7e44b92cd062b85477`. Campaign 1 profile and timing raw metadata
  records `git_head=ddb5568e03d943142e6a34953e6ae8e249051213`; campaign 2 handshake profile and
  timing raw metadata and the compare metadata record
  `git_head=0d1287e1471fa8cfd2646b7e44b92cd062b85477`. Campaign 3 native timing and profile
  raw metadata records `git_head=5864fc1dd36f7a18afa47f950bb28c89820bdda5` with the working-tree
  script fixes for per-run driver directories and native dependency pin validation; client,
  runtime, protocol and driver code are identical across the campaigns. Campaign 4 native
  profile raw metadata records `git_head=f6944ec05f3a287ebb046385cee2782111661bc3` and
  `native_provenance=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6`
  with client CPUs `25-28`; client, runtime, protocol and driver code are identical across the
  campaigns. Note: campaign1
  profiles/timing ran before the handshake mapping correction commit, campaign2 handshake runs
  after; runtime code identical.
- Every measurement command ran through
  `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash ...`;
  the scope reports `nproc=4` and caps total CPU at 4 cores (`CPUQuota=400%`). Server CPU is
  pinned to CPU `24`; the client is pinned to CPU `25` for single-worker rows and CPUs `25-28`
  for multi-worker rows. Load averages observed before and after rows span `8.6-12.1` for
  timing and profile rows and `6.9-16.2` for compare rows.
- Raw outputs are under untracked `bench/results/client-investigation/`: `campaign/`,
  `campaign2/`, `compare/`, and `timing/`, with combined raw logs `campaign-inner.log`,
  `campaign2-inner.log`, and `compare-inner.log`; `campaign3/` holds the additional native
  timing and profile logs and their per-run directories; `campaign4/` holds the 6 additional
  native `lean-client-n2`/`n4`/`n8` h1/h2 `bodyless` profiles and their per-run directories,
  logs, rows and metadata. No raw artifacts are committed.
- The investigation script is `bench/scripts/run-client-investigation.sh` with `profile`,
  `timing`, and `compare` modes; `profile` gates a callgrind request window with
  `READY`/`GO`/`DONE` and `callgrind_control -i on/off` around exactly the requested number of
  operations, `timing` runs fixed warmup/measure windows with in-window process CPU and stage
  timers, and `compare` is a passthrough to `bench/scripts/run-client-perf.sh`. The default
  execution is interpreted `lake env lean --run`; `--native` builds and runs a scratch native
  Lake executable under `bench/results/client-investigation/native-build/`; each interpreted
  invocation copies its driver into a unique per-run directory
  `.lake/build/client-investigation/run.XXXXXX/Driver.lean` under the needed package and
  removes only that directory (and the parent when it created it and it is empty). Before
  reusing the cached dependency
  copies it validates the materialized and cached `leanin`/`sc_tls` git HEADs against the
  adapter manifest revisions and refreshes any stale cached dependency. The generated
  LeanIn scratch `lake-manifest.json` carries LeanIn's inherited `«leanin-core»` entry when
  the pinned adapter manifest declares it, and the copied `leanin` checkout is checked for
  the manifest-derived `leanin-core` package file. After each native build
  the script stores a deterministic provenance fingerprint (driver `Main.lean`/template,
  `lean-toolchain`, adapter `TransportLeanin`/`TransportStd` `.lean` files plus package
  `lakefile.lean`/`lake-manifest.json`, root `Http` `.lean` source, and dependency pins) at
  `bench/results/client-investigation/native-build/<pkg>/.lake/cinv-provenance`; the native
  `--no-build` path recomputes and compares it and refuses with a nonzero diagnostic before
  starting a peer or driver when the file is missing or stale. The fingerprint also includes
  the generated scratch `lakefile.lean` and `lake-manifest.json` build configuration and a
  build-recipe marker; dependency validation requires both materialized and cached
  `leanin`/`sc_tls` worktrees to have clean tracked files at the manifest revision
  (`--untracked-files=no`), where a dirty tracked source fails validation, a dirty cached copy
  is removed and re-copied from the clean source, and changed source or build configuration
  causes `--no-build` provenance refusal. It also hashes repository-root `lakefile.lean`,
  `lake-manifest.json`, and `lean-toolchain`, which the scratch build's `http` path dependency
  consumes, so changed root/config source causes `--no-build` provenance refusal. All metadata,
  rows, and
  summaries record `execution=interpreted|native`; `cinv-meta` additionally records
  `native_provenance=` immediately after `execution=` (full 64-hex digest for native rows,
  `none` for interpreted rows).
- Timings use `--warmup-seconds 0.2 --measure-seconds 0.8` for campaign rows and
  `--warmup-seconds 0.2 --measure-seconds 1.0 --rounds 1` for compare rows. `window_cpu_s` is
  the client process-tree CPU delta inside the measured window; `pre_window_cpu_s` is the
  startup/driver elaboration CPU before the window; `total_cpu_s` is their sum. The focused
  client harness's `client_cpu_s` instead spans the whole invocation, including startup
  elaboration. The investigation drivers use public client entry points and
  `Controls.withoutStop`; they do not install production stop/deadline controls.
- Representative commands (each prefixable with the `systemd-run` wrapper above):

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh timing \
  --native --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.2 --measure-seconds 0.8 --concurrency 1 \
  --server-cpus 24 --client-cpus 25 --out bench/results/client-investigation/timing
nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh profile \
  --native --arm lean-standalone --protocol h1 --workload bodyless \
  --requests 100 --warmup-requests 20 --server-cpus 24 --client-cpus 25 \
  --out bench/results/client-investigation/profile
nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh compare \
  --rounds 1 --warmup-seconds 0.2 --measure-seconds 1.0 \
  --server-cpus 24 --client-cpus 25-28 --workloads bodyless \
  --out bench/results/client-investigation/compare
nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh
```

The profile rows used these exact selections: `lean-standalone` h1/h2 `bodyless` concurrency 1
(`100` requests, `20` warmup), `std-standalone` h1 `bodyless` concurrency 1 (`100`/`20`),
`lean-client-n1` h1/h2 `bodyless` concurrency 8 (`80`/`20`), `lean-standalone` h1 `upload`
(`60`/`10`), `lean-standalone` h2 `streaming` (`60`/`10`), `lean-originpool` h2 `bodyless`
concurrency 1 (`60`/`10`), and `lean-standalone` h1/h2 and `std-standalone` h1 `handshake`
`cold` (`25`/`10`); campaign 3 adds `lean-standalone` h2 `upload` (`60`/`10`), `lean-standalone`
h1 `streaming` (`60`/`10`), `lean-standalone` h1/h2 `handshake` `reuse` (`50`/`10`),
`lean-client-n1` h1/h2 `upload` and `streaming` (`60`/`10`), `lean-client-n1` h1/h2 `handshake`
`cold` (`25`/`10`) and `reuse` (`50`/`10`), `std-standalone` h1 `upload` (`60`/`10`), and
`std-standalone` h1 `handshake` `reuse` (`50`/`10`); campaign 4 adds `lean-client-n2`, `n4`
and `n8` h1/h2 `bodyless` concurrency 8 (`80`/`20`); together the campaigns cover 31 native
profiles (11 from campaigns 1-2, 14 from campaign 3, and 6 from campaign 4) plus 2 interpreted
baselines, 33 profiles in total. The two interpreted baselines used `lean-standalone` h1/h2
`bodyless` concurrency 1 with `3` requests and `1` warmup. Campaigns 1-3 profile rows are
pinned `server=24;client=25`; campaign 4 profiles are pinned `server=24;client=25-28`.
The compare rows ran selected arm/workload groups into `compare/h1-bodyless`,
`compare/h2-bodyless`, `compare/handshake`, `compare/small`, `compare/streaming`, and
`compare/subscription`, with server CPU `24` and client CPUs `25-28`.

### Execution mode: interpreted Lean IR versus native compiled clients

The crucial execution-mode finding is that `lake env lean --run Driver.lean` executes Lean client
code in the Lean IR interpreter, while `--native` compiles the driver into a native executable.
The focused client harness and the historical `cfbench` rows use the interpreted path by default;
the interpreted callgrind rows below show why that matters.

| Profile | Requests | Ir total | Ir/req | runtime-other share | http-protocol / h1-pool-queue / stream-dispatch / body-source-reader Ir/req | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- |
| interpreted `lean-standalone` h1 `bodyless` c1 | 3 | 47,004,845 | 15,668,281.7 | 92.6% | 0.0 / 0.0 / 0.0 / 0.0 (awaited-send-recv 2,384.0) | `Ir/req = Ir total / 3`; `runtime-other share = runtime-other Ir / Ir total * 100%`; bucket cells are `bucket Ir / 3 requests` |
| interpreted `lean-standalone` h2 `bodyless` c1 | 3 | 123,342,381 | 41,114,127.0 | 91.4% | 0.0 / 0.0 / 0.0 / 0.0 (awaited-send-recv 8,071.0) | `Ir/req = Ir total / 3`; `runtime-other share = runtime-other Ir / Ir total * 100%`; bucket cells are `bucket Ir / 3 requests` |
| native `lean-standalone` h1 `bodyless` c1 | 100 | 80,093,415 | 800,934.2 | 34.3% bucket share (69.2% runtime category) | 72,061.5 / 4,153.8 / 0.0 / 0.0 | `Ir/req = Ir total / 100`; `runtime-other share = runtime-other Ir / Ir total * 100%`; bucket cells are `bucket Ir / 100 requests` |
| native `lean-standalone` h2 `bodyless` c1 | 100 | 81,168,953 | 811,689.5 | 40.3% bucket share (75.5% runtime category) | 22,843.0 / 0.0 / 22,496.0 / 0.0 | `Ir/req = Ir total / 100`; `runtime-other share = runtime-other Ir / Ir total * 100%`; bucket cells are `bucket Ir / 100 requests` |

Campaign 3's 14 additional native profiles (`upload`, `streaming`, `handshake` cold/reuse
across `lean-standalone`, `lean-client-n1` and `std-standalone`) show no interpreted
`runtime-other` dominance or Lean IR interpreter frames: their `http-protocol` share is
`1.0-16.7%` across thirteen of the fourteen profiles and `23.3%` on `std-standalone` h1
`handshake` reuse, `body-source-reader` is nonzero on upload profiles (`771.0` Ir/req h2 LeanIn,
`1,594.0` Ir/req std h1), and stream dispatch is `105,507.1` Ir/req on h2 upload.

Native compiled execution is `19.6x` fewer Ir per request than interpreted on h1 `bodyless`
(`15,668,281.7 / 800,934.2 = 19.6`) and `50.6x` fewer on h2 `bodyless`
(`41,114,127.0 / 811,689.5 = 50.6`). The top interpreted self symbols are the Lean IR
interpreter: for h1, `lean::ir::interpreter::eval_body` `2,292.3` calls/req and `3,007,680.7`
Ir/req, `lean::ir::interpreter::call` `12,256.7` calls/req and `2,249,400.7` Ir/req, and
`lean::ir::interpreter::eval_expr` `24,976.3` calls/req and `1,034,131.0` Ir/req; for h2,
`eval_body` `6,016.7` calls/req and `7,690,220.3` Ir/req, `call` `26,817.7` calls/req and
`5,218,628.0` Ir/req, and `eval_expr` `69,416.7` calls/req and `2,857,621.3` Ir/req. The
interpreted `http-protocol`, `h1-pool-queue`, `stream-dispatch`, and `body-source-reader`
buckets are `0.0` Ir/req because interpreter frames classify as `runtime-other`; the interpreted
`awaited-send-recv` bucket is small (`2,384.0` h1 / `8,071.0` h2 Ir/req). In the native rows the
HTTP protocol bucket is nonzero (`72,061.5` h1 / `22,843.0` h2 Ir/req), so the native attribution
measures the actual client code paths.

Timing shows the same execution-mode separation:

| Row | Execution | Requests | req/s | p50 (us) | p99 (us) | pre-window CPU (s) | window CPU (s) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 `bodyless` c1 | native | 5,644 | 7,055.000 | 122.674 | 193.548 | 0.180 | 0.700 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; CPU seconds are process-tree deltas in the named window |
| `lean-standalone` h1 `bodyless` c1 | interpreted | 677 | 846.250 | 1,129.841 | 2,002.533 | 2.010 | 0.780 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; pre-window CPU is driver elaboration |
| `lean-standalone` h2 `bodyless` c1 | native | 3,764 | 4,705.000 | 208.537 | 269.313 | 0.200 | 0.760 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; CPU seconds are process-tree deltas in the named window |
| `lean-standalone` h2 `bodyless` c1 | interpreted | 395 | 493.750 | 1,922.560 | 3,929.352 | 1.880 | 0.780 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; pre-window CPU is driver elaboration |
| `lean-standalone` h1 `upload` c1 | native | 2,677 | 3,346.250 | 250.687 | 1,302.950 | 0.140 | 0.610 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; `source` counters are driver body-source calls |
| `lean-standalone` h1 `upload` c1 | interpreted | 74 | 92.500 | 10,853.906 | 13,482.681 | 2.070 | 0.800 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; pre-window CPU is driver elaboration |
| `lean-standalone` h2 `streaming` c1 | native | 1,046 | 1,307.500 | 686.056 | 2,331.159 | 0.180 | 0.700 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; `h2_open`/`h2_pull` stage p50 values are separate |
| `lean-standalone` h2 `streaming` c1 | interpreted | 139 | 173.750 | 5,512.506 | 8,786.570 | 2.040 | 0.770 | `req/s` and `p50`/`p99` printed by the driver; `p50 (us) = p50_ns / 1000`; pre-window CPU is driver elaboration |

Native/interpreted throughput ratios (`native req/s / interpreted req/s`): `8.3x` h1 `bodyless`
(`7,055.000 / 846.250`), `9.5x` h2 `bodyless` (`4,705.000 / 493.750`), `36.2x` h1 `upload`
(`3,346.250 / 92.500`), and `7.5x` h2 `streaming` (`1,307.500 / 173.750`). The interpreted rows
in the table above record `pre_window_cpu_s` of `2.010`, `1.880`, `2.070`, and `2.040` s versus
`0.140-0.210` s for the single-worker native rows, and the focused harness's `client_cpu_s` is
`2.8-3.3` s over about `1.2` s wall for interpreted LeanIn rows. That `client_cpu_s` includes
Lean driver elaboration startup and must not be divided by completed requests as per-request
CPU. The `~1.0-1.5` ms per-request floor in the focused client harness and historical
interpreted rows is dominated by Lean IR interpreter service time per request; native compiled
clients run at `122.7` us p50 h1 and `208.5` us p50 h2 in the single-worker rows.

### Native timing: throughput, latency, and concurrency

Single-worker native timing rows (campaign 1 plus campaign 2 handshake rows plus campaign 3 upload, streaming and handshake rows); `CPU/req = window_cpu_s * 1,000,000 / completed`, `CPU/wall = window_cpu_s / wall_s`:

| Row (arm, protocol, workload, concurrency, maxConnections, m) | Requests | req/s | p50 (us) | p99 (us) | wall (s) | window CPU (s) | pre-window CPU (s) | server CPU (s) | CPU/req (us) | CPU/wall | load before -> after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless c1 mc1 m1 | 5,644 | 7,055.000 | 122.674 | 193.548 | 0.800 | 0.700 | 0.180 | 0.060 | 124.0 | 0.875 | 11.11 -> 10.86 | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.700 * 1e6 / 5,644`; `CPU/wall = 0.700 / 0.800` |
| `lean-standalone` h1 bodyless c8 mc1 m1 | 6,366 | 7,957.500 | 944.298 | 1,807.721 | 0.801 | 0.730 | 0.190 | 0.060 | 114.7 | 0.911 | 10.86 -> 10.86 | `CPU/req = 0.730 * 1e6 / 6,366`; `CPU/wall = 0.730 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-standalone` h1 bodyless c8 mc4 m1 | 8,635 | 10,793.750 | 754.647 | 959.918 | 0.801 | 0.760 | 0.210 | 0.070 | 88.0 | 0.949 | 10.86 -> 10.86 | `CPU/req = 0.760 * 1e6 / 8,635`; `CPU/wall = 0.760 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 bodyless c1 mc1 m1 | 5,527 | 6,908.750 | 126.110 | 296.445 | 0.800 | 0.730 | 0.190 | 0.050 | 132.1 | 0.913 | 10.86 -> 10.71 | `CPU/req = 0.730 * 1e6 / 5,527`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 bodyless c8 mc1 m1 | 5,861 | 7,326.250 | 126.551 | 218.526 | 0.800 | 0.720 | 0.200 | 0.050 | 122.8 | 0.900 | 10.71 -> 10.71 | `CPU/req = 0.720 * 1e6 / 5,861`; p50/p99 = raw ns / 1000 |
| `lean-client-n4` h1 bodyless c8 mc1 m1 | 6,008 | 7,510.000 | 128.134 | 5,864.586 | 0.801 | 0.770 | 0.200 | 0.060 | 128.2 | 0.961 | 10.71 -> 10.71 | `CPU/req = 0.770 * 1e6 / 6,008`; single pinned client CPU 25; p50/p99 = raw ns / 1000 |
| `lean-client-n8` h1 bodyless c8 mc1 m1 | 5,814 | 7,267.500 | 131.741 | 18,093.490 | 0.801 | 0.770 | 0.210 | 0.050 | 132.4 | 0.961 | 10.71 -> 10.73 | `CPU/req = 0.770 * 1e6 / 5,814`; single pinned client CPU 25; p50/p99 = raw ns / 1000 |
| `lean-originpool` h1 bodyless c8 mc1 m1 | 6,504 | 8,130.000 | 964.396 | 1,522.920 | 0.801 | 0.760 | 0.200 | 0.060 | 116.9 | 0.949 | 10.73 -> 10.73 | `CPU/req = 0.760 * 1e6 / 6,504`; p50/p99 = raw ns / 1000 |
| `std-standalone` h1 bodyless c1 mc1 m1 | 3,897 | 4,871.250 | 202.786 | 324.217 | 0.800 | 0.760 | 0.190 | 0.040 | 195.0 | 0.950 | 10.73 -> 10.73 | `CPU/req = 0.760 * 1e6 / 3,897`; p50/p99 = raw ns / 1000 |
| `std-standalone` h1 bodyless c8 mc1 m1 | 3,544 | 4,430.000 | 1,593.223 | 5,842.424 | 0.804 | 0.730 | 0.190 | 0.040 | 206.0 | 0.908 | 10.73 -> 10.73 | `CPU/req = 0.730 * 1e6 / 3,544`; p50/p99 = raw ns / 1000 |
| `lean-standalone` h2 bodyless c1 mc1 m8 | 3,764 | 4,705.000 | 208.537 | 269.313 | 0.800 | 0.760 | 0.200 | 0.060 | 201.9 | 0.950 | 10.73 -> 10.43 | `CPU/req = 0.760 * 1e6 / 3,764`; p50/p99 = raw ns / 1000 |
| `lean-standalone` h2 bodyless c8 mc1 m8 | 4,432 | 5,540.000 | 1,400.186 | 2,622.483 | 0.801 | 0.770 | 0.210 | 0.080 | 173.7 | 0.961 | 10.43 -> 10.43 | `CPU/req = 0.770 * 1e6 / 4,432`; p50/p99 = raw ns / 1000 |
| `lean-standalone` h2 bodyless c32 mc1 m8 | 4,192 | 5,240.000 | 6,188.112 | 9,335.444 | 0.803 | 0.760 | 0.200 | 0.060 | 181.3 | 0.946 | 10.43 -> 10.43 | `CPU/req = 0.760 * 1e6 / 4,192`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 bodyless c1 mc1 m8 | 3,613 | 4,516.250 | 204.700 | 340.549 | 0.800 | 0.750 | 0.190 | 0.060 | 207.6 | 0.938 | 10.43 -> 10.40 | `CPU/req = 0.750 * 1e6 / 3,613`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 bodyless c8 mc1 m8 | 3,713 | 4,641.250 | 209.409 | 315.069 | 0.800 | 0.760 | 0.200 | 0.050 | 204.7 | 0.950 | 10.40 -> 10.40 | `CPU/req = 0.760 * 1e6 / 3,713`; p50/p99 = raw ns / 1000 |
| `lean-client-n4` h2 bodyless c8 mc1 m8 | 4,477 | 5,596.250 | 167.669 | 6,617.239 | 0.801 | 0.750 | 0.210 | 0.060 | 167.5 | 0.936 | 10.40 -> 10.40 | `CPU/req = 0.750 * 1e6 / 4,477`; single pinned client CPU 25; p50/p99 = raw ns / 1000 |
| `lean-client-n8` h2 bodyless c8 mc1 m8 | 4,393 | 5,491.250 | 159.854 | 20,306.653 | 0.804 | 0.780 | 0.210 | 0.060 | 177.6 | 0.970 | 10.40 -> 12.13 | `CPU/req = 0.780 * 1e6 / 4,393`; single pinned client CPU 25; p50/p99 = raw ns / 1000 |
| `lean-originpool` h2 bodyless c8 mc1 m8 | 4,168 | 5,210.000 | 1,382.532 | 4,258.057 | 0.801 | 0.720 | 0.190 | 0.060 | 172.7 | 0.899 | 12.13 -> 12.13 | `CPU/req = 0.720 * 1e6 / 4,168`; p50/p99 = raw ns / 1000 |
| `lean-standalone` h1 handshake cold c1 mc1 m1 | 2,373 | 2,966.250 | 315.822 | 461.830 | 0.800 | 0.710 | 0.180 | 0.130 | 299.2 | 0.888 | 10.93 -> 10.93 | `CPU/req = 0.710 * 1e6 / 2,373`; cold opens a fresh connection per operation; p50/p99 = raw ns / 1000 |
| `lean-standalone` h1 handshake reuse c1 mc1 m1 | 6,220 | 7,775.000 | 123.536 | 151.860 | 0.800 | 0.750 | 0.200 | 0.080 | 120.6 | 0.938 | 10.93 -> 10.93 | `CPU/req = 0.750 * 1e6 / 6,220`; reuse retains the connection or pool; p50/p99 = raw ns / 1000 |
| `lean-standalone` h2 handshake cold c1 mc1 m8 | 1,841 | 2,301.250 | 386.487 | 1,118.804 | 0.800 | 0.670 | 0.150 | 0.170 | 363.9 | 0.838 | 10.93 -> 10.45 | `CPU/req = 0.670 * 1e6 / 1,841`; cold opens a fresh session per operation; p50/p99 = raw ns / 1000 |
| `lean-standalone` h2 handshake reuse c1 mc1 m8 | 3,864 | 4,830.000 | 202.657 | 267.219 | 0.800 | 0.760 | 0.190 | 0.070 | 196.7 | 0.950 | 10.45 -> 10.45 | `CPU/req = 0.760 * 1e6 / 3,864`; reuse retains the connection or pool; p50/p99 = raw ns / 1000 |
| `std-standalone` h1 handshake cold c1 mc1 m1 | 1,986 | 2,482.500 | 393.740 | 518.229 | 0.800 | 0.750 | 0.180 | 0.130 | 377.6 | 0.938 | 10.45 -> 10.45 | `CPU/req = 0.750 * 1e6 / 1,986`; cold opens a fresh client per operation; p50/p99 = raw ns / 1000 |
| `std-standalone` h1 handshake reuse c1 mc1 m1 | 4,148 | 5,185.000 | 194.431 | 269.785 | 0.800 | 0.780 | 0.190 | 0.040 | 188.0 | 0.975 | 10.45 -> 10.58 | `CPU/req = 0.780 * 1e6 / 4,148`; reuse retains the connection; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 subscription c1 mc1 m8 | 1,078 | 1,347.500 | 637.003 | 2,364.452 | 0.801 | 0.670 | 0.190 | 0.150 | 621.5 | 0.837 | 11.07 -> 11.07 | `CPU/req = 0.670 * 1e6 / 1,078`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 upload c1 mc1 m1 | 2,702 | 3,377.500 | 253.153 | 1,030.593 | 0.800 | 0.640 | 0.180 | 0.140 | 236.9 | 0.800 | 10.51 -> 10.51 | `CPU/req = 0.640 * 1e6 / 2,702`; `CPU/wall = 0.640 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 upload c1 mc1 m8 | 970 | 1,212.500 | 751.091 | 2,988.252 | 0.800 | 0.700 | 0.180 | 0.080 | 721.6 | 0.875 | 10.51 -> 10.23 | `CPU/req = 0.700 * 1e6 / 970`; `CPU/wall = 0.700 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 streaming c1 mc1 m1 | 1,338 | 1,672.500 | 389.743 | 1,997.344 | 0.801 | 0.410 | 0.160 | 0.030 | 306.4 | 0.512 | 10.23 -> 10.23 | `CPU/req = 0.410 * 1e6 / 1,338`; `CPU/wall = 0.410 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 streaming c1 mc1 m8 | 764 | 955.000 | 901.066 | 3,526.277 | 0.801 | 0.620 | 0.170 | 0.130 | 811.5 | 0.774 | 10.23 -> 10.23 | `CPU/req = 0.620 * 1e6 / 764`; `CPU/wall = 0.620 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 handshake cold c1 mc1 m1 | 1,456 | 1,820.000 | 447.101 | 3,166.842 | 0.800 | 0.590 | 0.170 | 0.130 | 405.2 | 0.737 | 10.23 -> 10.23 | `CPU/req = 0.590 * 1e6 / 1,456`; `CPU/wall = 0.590 / 0.800`; cold opens a fresh connection per operation; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h1 handshake reuse c1 mc1 m1 | 4,187 | 5,233.750 | 154.233 | 1,036.735 | 0.800 | 0.640 | 0.190 | 0.060 | 152.9 | 0.800 | 11.17 -> 11.17 | `CPU/req = 0.640 * 1e6 / 4,187`; `CPU/wall = 0.640 / 0.800`; reuse retains the connection or pool; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 handshake cold c1 mc1 m8 | 1,143 | 1,428.750 | 572.871 | 3,500.538 | 0.804 | 0.590 | 0.160 | 0.150 | 516.2 | 0.734 | 11.17 -> 11.17 | `CPU/req = 0.590 * 1e6 / 1,143`; `CPU/wall = 0.590 / 0.804`; cold opens a fresh session per operation; p50/p99 = raw ns / 1000 |
| `lean-client-n1` h2 handshake reuse c1 mc1 m8 | 3,037 | 3,796.250 | 225.520 | 1,492.814 | 0.800 | 0.660 | 0.200 | 0.080 | 217.3 | 0.825 | 11.17 -> 11.17 | `CPU/req = 0.660 * 1e6 / 3,037`; `CPU/wall = 0.660 / 0.800`; reuse retains the connection or pool; p50/p99 = raw ns / 1000 |
| `std-standalone` h1 upload c1 mc1 m1 | 20 | 25.000 | 41,871.877 | 44,096.194 | 0.840 | 0.020 | 0.000 | 0.000 | 1,000.0 | 0.024 | 11.32 -> 11.32 | `CPU/req = 0.020 * 1e6 / 20`; `CPU/wall = 0.020 / 0.840`; source upload path records a `~41.9` ms p50; p50/p99 = raw ns / 1000 |
| `lean-standalone` h1 streaming c1 mc1 m1 | 3,664 | 4,580.000 | 200.171 | 417.515 | 0.800 | 0.750 | 0.180 | 0.040 | 204.7 | 0.938 | 11.32 -> 11.32 | `CPU/req = 0.750 * 1e6 / 3,664`; `CPU/wall = 0.750 / 0.800`; buffered H1 response; p50/p99 = raw ns / 1000 |

Campaign 2 multi-worker native rows (client CPUs `25-28`, one connected `anchor-hyper` server on
CPU `24`, scope `CPUQuota=400%`; `CPU/req = window_cpu_s * 1e6 / completed`, `CPU/wall` is the
multi-core client process-tree CPU ratio and can exceed 1):

| Row (arm, protocol, bodyless, concurrency, m) | Requests | req/s | p50 (us) | p99 (us) | wall (s) | window CPU (s) | pre-window CPU (s) | server CPU (s) | CPU/req (us) | CPU/wall | load before -> after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-client-n2` h1 c8 m1 | 9,534 | 11,917.500 | 142.081 | 994.166 | 0.800 | 1.310 | 0.330 | 0.070 | 137.4 | 1.638 | 10.83 -> 10.83 | `CPU/req = 1.310 * 1e6 / 9,534`; `CPU/wall = 1.310 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n4` h1 c8 m1 | 15,572 | 19,465.000 | 178.320 | 996.771 | 0.800 | 2.600 | 0.520 | 0.120 | 167.0 | 3.250 | 10.36 -> 10.36 | `CPU/req = 2.600 * 1e6 / 15,572`; `CPU/wall = 2.600 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n8` h1 c8 m1 | 13,766 | 17,207.500 | 409.060 | 1,725.681 | 0.801 | 2.600 | 0.570 | 0.100 | 188.9 | 3.246 | 10.36 -> 10.36 | `CPU/req = 2.600 * 1e6 / 13,766`; `CPU/wall = 2.600 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n2` h2 c8 m8 | 6,741 | 8,426.250 | 210.922 | 996.981 | 0.800 | 1.390 | 0.330 | 0.080 | 206.2 | 1.738 | 10.36 -> 10.36 | `CPU/req = 1.390 * 1e6 / 6,741`; `CPU/wall = 1.390 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n4` h2 c8 m8 | 11,578 | 14,472.500 | 261.599 | 575.648 | 0.800 | 2.730 | 0.680 | 0.180 | 235.8 | 3.413 | 10.36 -> 10.57 | `CPU/req = 2.730 * 1e6 / 11,578`; `CPU/wall = 2.730 / 0.800`; p50/p99 = raw ns / 1000 |
| `lean-client-n8` h2 c8 m8 | 11,004 | 13,755.000 | 546.853 | 1,118.553 | 0.801 | 2.920 | 0.730 | 0.150 | 265.4 | 3.645 | 10.57 -> 10.57 | `CPU/req = 2.920 * 1e6 / 11,004`; `CPU/wall = 2.920 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n4` h2 c32 m8 | 10,905 | 13,631.250 | 250.788 | 894.255 | 0.801 | 2.560 | 0.710 | 0.140 | 234.8 | 3.196 | 10.57 -> 10.57 | `CPU/req = 2.560 * 1e6 / 10,905`; `CPU/wall = 2.560 / 0.801`; p50/p99 = raw ns / 1000 |
| `lean-client-n8` h2 c32 m8 | 11,390 | 14,237.500 | 538.907 | 962.115 | 0.801 | 2.940 | 0.690 | 0.140 | 258.1 | 3.670 | 10.57 -> 10.93 | `CPU/req = 2.940 * 1e6 / 11,390`; `CPU/wall = 2.940 / 0.801`; p50/p99 = raw ns / 1000 |

Campaign 1 single-CPU-pinned `n4`/`n8` rows did not scale (`7,510`/`7,267.5` req/s h1 and
`5,596.25`/`5,491.25` req/s h2) because client CPUs `25-28` were not used; campaign 2 corrected
the pinning and records the multi-core rows above under the 4-core scope quota. Campaign 2 also
repeated the single-worker `lean-standalone` h1/h2 `bodyless` c1 rows: `7,852.500` req/s p50
`122.083` us (h1) and `4,743.750` req/s p50 `205.041` us (h2), within the recorded run-to-run
spread under load `10.58` before and `11.09` after.

Campaign 3 fills the single-worker `lean-client-n1` and `std-standalone` gaps for
`upload`, `streaming`, and `handshake`. `lean-client-n1` h1 `upload` (`3,377.5` req/s, p50
`253.2` us) is within `1%` of `lean-standalone` h1 `upload` (`3,346.25` req/s, p50 `250.7` us),
while `lean-client-n1` h2 `upload` (`1,212.5` req/s, p50 `751.1` us) is `14.4%` slower than
`lean-standalone` h2 `upload` (`1,416.25` req/s, p50 `684.7` us). `std-standalone` h1 `upload`
recorded only `20` requests at `25.000` req/s with p50 `41,871.9` us while its driver source
calls remain cheap (`source_open_ns` `6,675`, `source_next_ns` `41,762` over `20`/`180` calls);
the cause of that wall-time gap is not isolated by these rows and is recorded as an observed
limitation. `lean-standalone` h1 `streaming` (`4,580` req/s, p50 `200.2` us) is faster than
`lean-client-n1` h1 `streaming` (`1,672.5` req/s, p50 `389.7` us); for h2, `lean-standalone`
`streaming` is `1,307.5` req/s (p50 `686.1` us) versus `lean-client-n1` `955.0` req/s (p50
`901.1` us). `lean-client-n1` h1 `handshake` cold is `1,820` req/s (p50 `447.1` us, CPU/req
`405.2` us) versus reuse `5,233.75` req/s (p50 `154.2` us, CPU/req `152.9` us), a `2.9x`
throughput penalty; h2 cold is `1,428.75` req/s (p50 `572.9` us, CPU/req `516.2` us) versus
reuse `3,796.25` req/s (p50 `225.5` us, CPU/req `217.3` us), a `2.7x` penalty. The
`lean-client-n1` cold rows are lower than the corresponding `lean-standalone` cold rows
(`1,820` versus `2,966.25` h1; `1,428.75` versus `2,301.25` h2), and reuse is also lower
(`5,233.75` versus `7,775` h1; `3,796.25` versus `4,830` h2).

### Node, hyper, interpreted LeanIn, and TransportStd comparison

These rows come from the compare passthrough to `bench/scripts/run-client-perf.sh`:
`1` round, `0.2` s warmup, `1.0` s measure, `--server-cpus 24 --client-cpus 25-28`, group
`h1-bodyless` for h1 rows and group `h2-bodyless` for h2 rows. LeanIn and TransportStd rows are
interpreted; `client_cpu_s` includes Lean driver elaboration startup and Node/hyper process
startup, so it is not per-request CPU. `p50 (us) = p50_ns / 1000`.

| Group / arm | protocol | maxConnections / concurrency (m) | completed | req/s | p50 (us) | client CPU (s) | server CPU (s) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `h1-bodyless` `lean-client-n1` | h1 | default / 8 | 748 | 748.000 | 10,206.521 | 3.120 | 0.010 | `req/s` and `p50` printed by cperf (`p50_ns / 1000`); `client_cpu_s` whole invocation including startup; one 0.2 s warmup + 1.0 s measured window |
| `h1-bodyless` `lean-client-n1` | h1 | 1 / 8 | 644 | 644.000 | 11,214.002 | 3.330 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; `client_cpu_s` includes Lean elaboration |
| `h1-bodyless` `lean-client-n1` | h1 | 4 / 8 | 833 | 833.000 | 9,323.915 | 3.190 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; `client_cpu_s` includes Lean elaboration |
| `h1-bodyless` `lean-client-n4` | h1 | default / 8 | 1,911 | 1,911.000 | 4,072.371 | 4.970 | 0.020 | `p50 (us) = p50_ns / 1000`; `req/s` printed; 4 client workers pinned 25-28 |
| `h1-bodyless` `lean-client-n4` | h1 | 1 / 8 | 2,309 | 2,309.000 | 2,828.668 | 5.600 | 0.020 | `p50 (us) = p50_ns / 1000`; `req/s` printed; 4 client workers pinned 25-28 |
| `h1-bodyless` `lean-client-n4` | h1 | 4 / 8 | 2,061 | 2,061.000 | 3,653.763 | 4.960 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; 4 client workers pinned 25-28 |
| `h1-bodyless` `lean-standalone` | h1 | default / 8 | 804 | 804.000 | 9,431.518 | 2.950 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; interpreted LeanIn |
| `h1-bodyless` `lean-standalone` | h1 | 1 / 8 | 824 | 824.000 | 9,585.411 | 2.870 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; interpreted LeanIn |
| `h1-bodyless` `lean-standalone` | h1 | 4 / 8 | 821 | 821.000 | 8,718.436 | 3.140 | 0.000 | `p50 (us) = p50_ns / 1000`; `req/s` printed; interpreted LeanIn |
| `h1-bodyless` `std-standalone` | h1 | 1 / 8 | 1,140 | 1,140.000 | 6,341.770 | 2.100 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; TransportStd single serialized connection |
| `h1-bodyless` `node-h1` | h1 | default / 8 | 21,904 | 21,904.000 | 316.134 | 1.040 | 0.180 | `p50 (us) = p50_ns / 1000`; Node single process; `client_cpu_s` includes Node startup |
| `h1-bodyless` `node-h1` | h1 | 1 / 8 | 21,707 | 21,707.000 | 323.046 | 1.030 | 0.170 | `p50 (us) = p50_ns / 1000`; `req/s` printed; Node single process |
| `h1-bodyless` `node-h1` | h1 | 4 / 8 | 42,199 | 42,199.000 | 148.343 | 1.150 | 0.320 | `p50 (us) = p50_ns / 1000`; `req/s` printed; Node single process |
| `h1-bodyless` `hyper-h1-single` | h1 | default / 8 | 54,263 | 54,263.000 | 125.830 | 0.450 | 0.400 | `p50 (us) = p50_ns / 1000`; hyper current-thread runtime, one Tokio worker |
| `h1-bodyless` `hyper-h1-single` | h1 | 1 / 8 | 62,228 | 62,228.000 | 124.798 | 0.490 | 0.440 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper single runtime |
| `h1-bodyless` `hyper-h1-single` | h1 | 4 / 8 | 153,949 | 153,949.000 | 28.865 | 0.860 | 0.830 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper single runtime |
| `h1-bodyless` `hyper-h1-multi` | h1 | default / 8 | 58,191 | 58,191.000 | 126.261 | 0.460 | 0.400 | `p50 (us) = p50_ns / 1000`; hyper multi-thread runtime, 4 Tokio workers |
| `h1-bodyless` `hyper-h1-multi` | h1 | 1 / 8 | 58,171 | 58,171.000 | 126.551 | 0.480 | 0.410 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper multi runtime |
| `h1-bodyless` `hyper-h1-multi` | h1 | 4 / 8 | 141,875 | 141,875.000 | 44.996 | 1.030 | 0.790 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper multi runtime |
| `h2-bodyless` `lean-client-n1` | h2 | default / 1 | 466 | 466.000 | 1,976.281 | 2.960 | 0.000 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c1 |
| `h2-bodyless` `lean-client-n1` | h2 | default / 8 | 576 | 576.000 | 13,618.302 | 2.980 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c8 |
| `h2-bodyless` `lean-client-n1` | h2 | default / 32 | 510 | 510.000 | 61,867.942 | 2.900 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c32 |
| `h2-bodyless` `lean-client-n4` | h2 | default / 1 | 398 | 398.000 | 2,216.308 | 3.260 | 0.000 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c1 |
| `h2-bodyless` `lean-client-n4` | h2 | default / 8 | 1,344 | 1,344.000 | 5,630.431 | 6.090 | 0.020 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c8, 4 workers |
| `h2-bodyless` `lean-client-n4` | h2 | default / 32 | 1,381 | 1,381.000 | 19,053.548 | 5.380 | 0.020 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c32, 4 workers |
| `h2-bodyless` `lean-standalone` | h2 | default / 1 | 465 | 465.000 | 1,932.386 | 2.970 | 0.010 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c1 |
| `h2-bodyless` `lean-standalone` | h2 | default / 8 | 563 | 563.000 | 14,004.133 | 2.980 | 0.000 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c8 |
| `h2-bodyless` `lean-standalone` | h2 | default / 32 | 535 | 535.000 | 60,145.378 | 2.870 | 0.000 | `p50 (us) = p50_ns / 1000`; `req/s` printed; m=8, c32 |
| `h2-bodyless` `node-h2` | h2 | default / 1 | 16,798 | 16,798.000 | 46.258 | 1.000 | 0.270 | `p50 (us) = p50_ns / 1000`; Node single process; one connection m=8 |
| `h2-bodyless` `node-h2` | h2 | default / 8 | 56,147 | 56,147.000 | 101.563 | 1.520 | 0.390 | `p50 (us) = p50_ns / 1000`; `req/s` printed; Node single process |
| `h2-bodyless` `node-h2` | h2 | default / 32 | 64,166 | 64,166.000 | 381.167 | 1.570 | 0.400 | `p50 (us) = p50_ns / 1000`; `req/s` printed; Node single process |
| `h2-bodyless` `hyper-h2-single` | h2 | default / 1 | 43,021 | 43,021.000 | 20.138 | 0.500 | 0.430 | `p50 (us) = p50_ns / 1000`; hyper single runtime, one connection m=8 |
| `h2-bodyless` `hyper-h2-single` | h2 | default / 8 | 147,431 | 147,431.000 | 56.969 | 0.990 | 0.950 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper single runtime |
| `h2-bodyless` `hyper-h2-single` | h2 | default / 32 | 148,217 | 148,217.000 | 219.048 | 1.000 | 0.950 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper single runtime |
| `h2-bodyless` `hyper-h2-multi` | h2 | default / 1 | 42,889 | 42,889.000 | 21.682 | 0.850 | 0.430 | `p50 (us) = p50_ns / 1000`; hyper multi runtime, 4 Tokio workers |
| `h2-bodyless` `hyper-h2-multi` | h2 | default / 8 | 136,958 | 136,958.000 | 58.171 | 1.380 | 0.890 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper multi runtime |
| `h2-bodyless` `hyper-h2-multi` | h2 | default / 32 | 124,202 | 124,202.000 | 228.636 | 1.240 | 0.830 | `p50 (us) = p50_ns / 1000`; `req/s` printed; hyper multi runtime |

The same-session compare log records a second selection for some LeanIn rows (rows carrying
`protocol=h2` in the `h1-bodyless` group, and h1 rows in the `h2-bodyless` group):
`lean-standalone` h2 c1 `518` req/s p50 `1,885.568` us, c8 `576` req/s p50 `13,487.777` us,
c32 `527` req/s p50 `60,364.753` us; `lean-client-n1` h2 c8 `503` req/s p50 `15,288.919` us;
`lean-client-n4` h2 c8 `1,265` req/s p50 `5,691.802` us and c32 `1,449` req/s p50 `18,943.449`
us; `lean-client-n4` h1 default `2,194`, mc1 `2,221`, mc2 `2,316`, and mc4 `2,447` req/s
(p50 `2,705.812`/`2,710.280`/`2,610.720`/`2,718.737` us), and `lean-standalone` h1 default `854`,
mc1 `847`, mc2 `845`, and mc4 `910` req/s. Together the two selections span `1,911-2,447` req/s
for `lean-client-n4` h1 and `1,265-1,344` req/s for its h2 c8 row (with `1,381-1,449` at c32).
The repeats show the shared-host spread; they do not change the per-surface conclusions.
Interpreted LeanIn rows are about `8.4x` slower than native
single-worker h1/h2 rows in throughput (`824` versus `7,055` req/s h1, `563` versus `4,705` req/s
h2), and the `client_cpu_s` column is `2.8-6.1` s for interpreted LeanIn over about `1.2` s
wall because of driver elaboration (`2.01`-`2.06` s pre-window CPU), compared with `0.45-1.57` s
for Node/hyper. `server_cpu_s` is `0.00-0.02` s on LeanIn rows and `0.17-0.95` s on Node/hyper
rows, so the peer is not the limiting side for the LeanIn rows.

### Handshake, upload, streaming, subscription, and metered observations

The cold/reuse handshake timing and callgrind rows separate connection setup from warm reuse:

| Profile | Requests | Ir/req | Ir/req delta vs bodyless | alloc calls/req | pinned/stop Ir/req | refcount Ir/req | http Ir/req | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| native `lean-standalone` h1 `handshake` cold c1 | 25 | 1,466,734.5 | +665,800.3 | 16,726.5 | 52,242.9 | 397,417.6 | 75,319.9 | `Ir/req = 36,668,362 / 25`; delta = `1,466,734.5 - 800,934.2`; `alloc calls/req = 418,163 / 25`; bucket values are bucket Ir / 25 |
| native `lean-standalone` h2 `handshake` cold c1 | 25 | 2,014,353.3 | +1,202,663.8 | 22,107.0 | 35,676.9 | 468,470.4 | 225,274.1 | `Ir/req = 50,358,832 / 25`; delta = `2,014,353.3 - 811,689.5`; `alloc calls/req = 552,676 / 25`; bucket values are bucket Ir / 25 |
| native `std-standalone` h1 `handshake` cold c1 | 25 | 403,096.8 | +93,347.6 | 4,042.8 | 0.0 | 54,550.8 | 76,328.9 | `Ir/req = 10,077,419 / 25`; delta = `403,096.8 - 309,749.2`; `alloc calls/req = 101,069 / 25`; bucket values are bucket Ir / 25 |
| native `lean-standalone` h1 `handshake` reuse c1 | 50 | 802,904.7 | +1,970.5 | 9,017.9 | 24,104.0 | 203,850.3 | 72,081.0 | `Ir/req = 40,145,233 / 50`; delta = `802,904.7 - 800,934.2`; `alloc calls/req = 450,897 / 50`; bucket values are bucket Ir / 50 |
| native `lean-standalone` h2 `handshake` reuse c1 | 50 | 807,657.2 | -4,032.3 | 8,907.0 | 12,000.4 | 205,681.4 | 24,942.4 | `Ir/req = 40,382,858 / 50`; delta = `807,657.2 - 811,689.5`; `alloc calls/req = 445,351 / 50`; bucket values are bucket Ir / 50 |
| native `lean-client-n1` h1 `handshake` cold c1 | 25 | 1,472,795.6 | +666,025.0 | 16,793.4 | 52,336.9 | 399,538.7 | 75,319.9 | `Ir/req = 36,819,891 / 25`; delta = `1,472,795.6 - 806,770.6` using `lean-client-n1` h1 bodyless c8 profile; `alloc calls/req = 419,835 / 25`; bucket values are bucket Ir / 25 |
| native `lean-client-n1` h1 `handshake` reuse c1 | 50 | 808,970.2 | +2,199.6 | 9,086.4 | 24,168.5 | 206,013.5 | 71,515.0 | `Ir/req = 40,448,509 / 50`; delta = `808,970.2 - 806,770.6` using `lean-client-n1` h1 bodyless c8 profile; `alloc calls/req = 454,322 / 50`; bucket values are bucket Ir / 50 |
| native `lean-client-n1` h2 `handshake` cold c1 | 25 | 2,022,660.0 | +1,206,418.7 | 22,178.9 | 35,770.9 | 472,343.8 | 225,103.4 | `Ir/req = 50,566,499 / 25`; delta = `2,022,660.0 - 816,241.3` using `lean-client-n1` h2 bodyless c8 profile; `alloc calls/req = 554,472 / 25`; bucket values are bucket Ir / 25 |
| native `lean-client-n1` h2 `handshake` reuse c1 | 50 | 814,676.1 | -1,565.2 | 8,985.3 | 12,041.7 | 208,289.6 | 24,374.6 | `Ir/req = 40,733,805 / 50`; delta = `814,676.1 - 816,241.3` using `lean-client-n1` h2 bodyless c8 profile; `alloc calls/req = 449,266 / 50`; bucket values are bucket Ir / 50 |
| native `std-standalone` h1 `handshake` reuse c1 | 50 | 312,963.4 | +3,214.2 | 3,146.9 | 0.0 | 44,159.6 | 72,958.0 | `Ir/req = 15,648,171 / 50`; delta = `312,963.4 - 309,749.2`; `alloc calls/req = 157,346 / 50`; bucket values are bucket Ir / 50 |

Campaign 3 handshake profiles confirm the cold/reuse split on `lean-client-n1`: cold adds
`+666,025.0` Ir/req h1 and `+1,206,418.7` Ir/req h2 (using the same-arm bodyless profile
baselines), close to the `lean-standalone` cold deltas (`+665,800.3` h1 / `+1,202,663.8` h2),
while reuse sits near bodyless (`+2,199.6` h1 / `-1,565.2` h2 n1; `+1,970.5` / `-4,032.3`
`lean-standalone`; `+3,214.2` std). `std-standalone` h1 reuse drops from `403,096.8` cold to
`312,963.4` Ir/req, close to its `309,749.2` bodyless baseline. The `lean-client-n1` timing
penalty is `2.9x` h1 (`5,233.75 / 1,820`) and `2.7x` h2 (`3,796.25 / 1,428.75`), with cold
client window CPU `405.2` us h1 and `516.2` us h2 versus reuse `152.9` and `217.3` us.

Connection setup adds `~167-190` us client window CPU per request in the native timing rows:
h1 `handshake` cold `299.2` us/req versus reuse `120.6` us/req (delta `178.6` us/req); h2 cold
`363.9` us/req versus reuse `196.7` us/req (delta `167.2` us/req); `std-standalone` cold
`377.6` us/req versus reuse `188.0` us/req (delta `189.6` us/req). The throughput penalty is
`2.6x` h1 (`7,775 / 2,966.25`), `2.1x` h2 (`4,830 / 2,301.25`), and `2.1x` TransportStd
(`5,185 / 2,482.5`), and the p50 difference is `192.3` us h1, `183.8` us h2, and `199.3` us
TransportStd. The compare rows show the same relative setup cost on the other clients from
`p50(cold) - p50(reuse)`: Node h1 `82.0` us (`118.987 - 36.981`), Node h2 `122.0` us
(`159.414 - 37.422`), `hyper-h1-single` `36.0` us (`51.317 - 15.349`), `hyper-h2-single`
`62.8` us (`82.687 - 19.897`), `hyper-h1-multi` `50.9` us (`113.627 - 62.740`), and
`hyper-h2-multi` `178.8` us (`210.762 - 31.971`).

Upload, streaming, subscription, and metered native rows:

| Workload / row | Requests | req/s | p50 (us) | p99 (us) | window CPU (s) | CPU/req (us) | stage or source detail | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 `upload` c1 | 2,677 | 3,346.250 | 250.687 | 1,302.950 | 0.610 | 227.9 | `source_open_calls=2,677`, `source_next_calls=24,093`, `source_open_ns=329,304` total (`123.0` ns/op), `source_next_ns=2,720,394` total (`112.9` ns/op) | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.610 * 1e6 / 2,677`; source times are raw totals divided by their call counts |
| `lean-standalone` h2 `upload` c1 | 1,133 | 1,416.250 | 684.685 | 1,001.600 | 0.740 | 653.1 | `source_open_calls=1,133`, `source_next_calls=10,197`, `source_open_ns=575,114` total (`507.7` ns/op), `source_next_ns=1,965,985` total (`192.8` ns/op) | `CPU/req = 0.740 * 1e6 / 1,133`; source times are raw totals divided by their call counts |
| `lean-standalone` h2 `streaming` c1 | 1,046 | 1,307.500 | 686.056 | 2,331.159 | 0.700 | 669.2 | `h2_open_p50=66,366` ns (`66.4` us), `h2_pull_p50=608,278` ns (`608.3` us); pull is `9.2x` open p50 | `CPU/req = 0.700 * 1e6 / 1,046`; `h2_pull_p50 / h2_open_p50 = 608,278 / 66,366`; stage p50 values are stage ns / 1000 |
| `lean-client-n1` h2 `subscription` c1 | 1,078 | 1,347.500 | 637.003 | 2,364.452 | 0.670 | 621.5 | `h2_open_p50=66,416` ns (`66.4` us), `h2_pull_p50=568,458` ns (`568.5` us) | `CPU/req = 0.670 * 1e6 / 1,078`; stage p50 values are stage ns / 1000 |
| `lean-client-n1` h1 `upload` c1 | 2,702 | 3,377.500 | 253.153 | 1,030.593 | 0.640 | 236.9 | `source_open_calls=2,702`, `source_next_calls=24,318`, `source_open_ns=335,447` total (`124.1` ns/op), `source_next_ns=2,803,533` total (`115.3` ns/op) | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.640 * 1e6 / 2,702`; source times are raw totals divided by their call counts |
| `lean-client-n1` h2 `upload` c1 | 970 | 1,212.500 | 751.091 | 2,988.252 | 0.700 | 721.6 | `source_open_calls=970`, `source_next_calls=8,730`, `source_open_ns=550,533` total (`567.6` ns/op), `source_next_ns=1,845,238` total (`211.4` ns/op) | `CPU/req = 0.700 * 1e6 / 970`; source times are raw totals divided by their call counts |
| `std-standalone` h1 `upload` c1 | 20 | 25.000 | 41,871.877 | 44,096.194 | 0.020 | 1,000.0 | `source_open_calls=20`, `source_next_calls=180`, `source_open_ns=6,675` total (`333.8` ns/op), `source_next_ns=41,762` total (`232.0` ns/op) | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.020 * 1e6 / 20`; source times are raw totals divided by their call counts; wall gap not isolated |
| `lean-standalone` h1 `streaming` c1 | 3,664 | 4,580.000 | 200.171 | 417.515 | 0.750 | 204.7 | buffered H1 response (`run` total includes body read) | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.750 * 1e6 / 3,664`; H1 body read inside `run` |
| `lean-client-n1` h1 `streaming` c1 | 1,338 | 1,672.500 | 389.743 | 1,997.344 | 0.410 | 306.4 | buffered H1 response (`run` total includes body read) | `p50/p99 (us) = ns / 1000`; `CPU/req = 0.410 * 1e6 / 1,338`; H1 body read inside `run` |
| `lean-client-n1` h2 `streaming` c1 | 764 | 955.000 | 901.066 | 3,526.277 | 0.620 | 811.5 | `h2_open_p50=85,873` ns (`85.9` us), `h2_pull_p50=812,338` ns (`812.3` us); pull is `9.5x` open p50 | `CPU/req = 0.620 * 1e6 / 764`; `h2_pull_p50 / h2_open_p50 = 812,338 / 85,873`; stage p50 values are stage ns / 1000 |
| `lean-standalone` h1 `bodyless` c1 `--metered` diagnostic | 5,851 | 7,313.750 | 129.376 | 241.529 | 0.740 | 126.5 | `cinv-meter`: carriers 1, fired 238,565, busy_s 0.751 (`751,418,486` ns), poll_count 14,779, ready 0, parked 0 | diagnostic only, never headline; `CPU/req = 0.740 * 1e6 / 5,851`; metered executor adds per-item clock/lock overhead |
| `lean-standalone` h2 `bodyless` c8 `--metered` diagnostic | 4,360 | 5,450.000 | 1,389.456 | 3,328.136 | 0.770 | 176.6 | `cinv-meter`: carriers 1, fired 189,472, busy_s 0.847 (`846,597,972` ns), poll_count 7,343, ready 0, parked 0 | diagnostic only, never headline; `CPU/req = 0.770 * 1e6 / 4,360` |
| `lean-client-n4` h2 `bodyless` c8 `--metered` diagnostic | 4,738 | 5,922.500 | 166.798 | 6,716.247 | 0.760 | 160.4 | `cinv-meter`: carriers 4, fired 313,261, busy_s 2.960 (`2,959,928,760` ns), poll_count 13,342, ready 0, parked 0 | diagnostic only, never headline; `CPU/req = 0.760 * 1e6 / 4,738`; 4 workers pinned 25-28 |

The h1 `upload` profile confirms the source calls are cheap individually but add work per
request: `body-source-reader` is `0.0` Ir/req for `bodyless` and `771.0` Ir/req (`46,260` Ir
total over 60 requests, `22.0` calls/req) for `upload`; `upload` Ir/req rises to `1,256,194.2`
(`+455,260.0` over `bodyless`), `alloc calls/req` rises to `14,262.1`, `alloc Ir/req` rises to
`218,584.0` (`139,052.2` bodyless), and `refcount-mark` rises to `310,387.2` Ir/req. For h2
`streaming`, `Ir/req` rises to `3,334,259.5` versus `811,689.5` bodyless (`+2,522,570.0` Ir/req);
`alloc calls/req` is `36,311.9` (versus `8,886.9` bodyless), `refcount-mark` `19,935.2`
calls/req, `pinned-entry-stop-item` `1,135.6` calls/req, `io-ref-latch` `1,890.8` calls/req,
`machine-cell-join` `2,455.7` calls/req, `stream-dispatch` `1,416.0` calls/req, and
`body-source-reader` `50.0` calls/req (`6,632.0` Ir/req); the eight response pulls per request
dominate (`h2_pull_p50` `608.3` us versus `h2_open_p50` `66.4` us, `9.2x`). The `h2` `upload`
at concurrency 8 produced no driver row in the timed attempt (empty stdout and stderr) and is
recorded as an unverified limitation, not a pass; an earlier short 0.1/0.2 s probe emitted a row
(`261` requests at `1,305.000` req/s) but is not used as a verified concurrency comparison. The
stable-arm h2 `duplex` timing row hit the known #211 race in one campaign row despite an earlier
probe passing: the driver emitted `completed=605 failed=1` and stderr
`Http.Session.StreamPolicyFailure.stream (Http.Session.StreamFailure.transport (TransportLeanin.Client.Error.connectionLost "HTTP/2 protocol refusal: Http.H2.ProtocolError.unexpectedFrame (Http.H2.Codec.FrameType.data) 121"))`; no duplex
performance claim is made from that row and no retry-as-pass is used. H2 `backpressure` is
refused by the investigation drivers and remains covered by the focused client harness's
validated-prefix rows.

Campaign 3 adds the h2 `upload`, h1 `streaming`, and `lean-client-n1`/`std-standalone` workload
profiles. `lean-standalone` h2 `upload` is `3,023,905.1` Ir/req (`181,434,305 / 60`) versus
`811,689.5` h2 bodyless (`+2,212,215.6`), `lean-client-n1` h2 `upload` is `3,033,842.3` Ir/req,
`lean-client-n1` h1 `upload` is `1,267,217.4` Ir/req, and `std-standalone` h1 `upload` is
`448,835.2` Ir/req versus `309,749.2` bodyless (`+139,086.0`); the std upload profile records
`body-source-reader` `1,594.0` Ir/req (`4.0` calls/req), `machine-cell-join` `977.0` Ir/req and
`h1-pool-queue` `1,335.0` Ir/req, while both LeanIn h2 upload profiles record
`stream-dispatch` `105,470.5-105,507.1` Ir/req and `body-source-reader` `771.0` Ir/req
(`22.0` calls/req). `lean-standalone` h1 `streaming` is `2,083,072.9` Ir/req versus `800,934.2`
h1 bodyless (`+1,282,138.7`), `lean-client-n1` h1 `streaming` is `2,091,589.4` Ir/req, and
`lean-client-n1` h2 `streaming` is `3,346,910.2` Ir/req versus `816,241.3` h2 bodyless
(`+2,530,668.9`); `h2_pull_p50` `812,338` ns versus `h2_open_p50` `85,873` ns on `n1` is `9.5x`,
matching the standalone pull/open ratio (`9.2x`). The campaign 3 profiles use `25-60` requests
per gated window and all show native symbol distributions rather than interpreted IR frames.
Campaign 4 adds six 80-request native profiles (`lean-client-n2`, `n4`, `n8`, h1/h2
`bodyless`, concurrency 8): their `Ir/req` ranges from `843,383.9` (`n2` h1) to `1,132,563.5`
(`n8` h2), with `alloc calls/req` `9,392.3-10,629.4` and refcount calls/req
`4,540.0-5,305.7`; `http-protocol` shares `2.9-8.5%` and `other` shares `1.9-8.0%` remain
distinct per protocol/arm rather than interpreter-dominated.

### Native callgrind attribution across profiles

The callgrind rows below are the 31 successful native compiled profiles (the two interpreted
profiles are shown separately above, 33 successful profiles in total); each row is a
request-window profile with warmup outside
the `callgrind_control -i on/off` gate. `Ir` is the total instruction count printed by the
summarizer; every category and bucket row is allocated exactly once by the summarizer's
first-match symbol rule table, and the bucket totals plus `other` equal `Ir total`.

Native profile summary:

| Profile (arm, protocol, workload, execution, requests) | Ir total | Ir/req | alloc calls/req | alloc Ir/req | alloc share | system share | http share | runtime share | other share | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 `bodyless` native c1 (100) | 80,093,415 | 800,934.2 | 8,991.6 | 139,052.2 | 17.4% | 3.5% | 9.0% | 69.2% | 0.9% | `Ir/req = 80,093,415 / 100`; `alloc calls/req = 899,163 / 100`; `alloc Ir/req = 13,905,225 / 100`; share = category Ir / 80,093,415 * 100% |
| `lean-client-n1` h1 `bodyless` native c8 (80) | 64,541,649 | 806,770.6 | 9,061.6 | 140,036.5 | 17.4% | 3.5% | 8.9% | 69.3% | 1.0% | `Ir/req = 64,541,649 / 80`; `alloc calls/req = 724,927 / 80`; `alloc Ir/req = 11,202,922 / 80`; shares over 64,541,649 |
| `lean-client-n1` h2 `bodyless` native c8 (80) | 65,299,308 | 816,241.3 | 8,958.5 | 131,203.1 | 16.1% | 4.5% | 2.8% | 75.5% | 1.1% | `Ir/req = 65,299,308 / 80`; `alloc calls/req = 716,676 / 80`; `alloc Ir/req = 10,496,248 / 80`; shares over 65,299,308 |
| `lean-originpool` h2 `bodyless` native c1 (60) | 48,733,600 | 812,226.7 | 8,947.9 | 131,078.1 | 16.1% | 4.6% | 2.9% | 75.2% | 1.2% | `Ir/req = 48,733,600 / 60`; `alloc calls/req = 536,873 / 60`; `alloc Ir/req = 7,864,688 / 60`; shares over 48,733,600 |
| `lean-standalone` h1 `upload` native c1 (60) | 75,371,651 | 1,256,194.2 | 14,262.1 | 218,584.0 | 17.4% | 4.4% | 5.9% | 71.1% | 1.2% | `Ir/req = 75,371,651 / 60`; `alloc calls/req = 855,725 / 60`; `alloc Ir/req = 13,115,039 / 60`; shares over 75,371,651 |
| `lean-standalone` h2 `bodyless` native c1 (100) | 81,168,953 | 811,689.5 | 8,886.9 | 130,098.5 | 16.0% | 4.5% | 2.8% | 75.5% | 1.2% | `Ir/req = 81,168,953 / 100`; `alloc calls/req = 888,694 / 100`; `alloc Ir/req = 13,009,846 / 100`; shares over 81,168,953 |
| `lean-standalone` h2 `streaming` native c1 (60) | 200,055,570 | 3,334,259.5 | 36,311.9 | 516,714.4 | 15.5% | 5.3% | 1.0% | 76.9% | 1.3% | `Ir/req = 200,055,570 / 60`; `alloc calls/req = 2,178,712 / 60`; `alloc Ir/req = 31,002,865 / 60`; shares over 200,055,570 |
| `std-standalone` h1 `bodyless` native c1 (100) | 30,974,921 | 309,749.2 | 3,138.5 | 54,092.9 | 17.5% | 9.4% | 23.5% | 48.4% | 1.2% | `Ir/req = 30,974,921 / 100`; `alloc calls/req = 313,851 / 100`; `alloc Ir/req = 5,409,289 / 100`; shares over 30,974,921 |
| `lean-standalone` h1 `handshake` cold native c1 (25) | 36,668,362 | 1,466,734.5 | 16,726.5 | 255,534.5 | 17.4% | 4.8% | 5.1% | 71.6% | 1.1% | `Ir/req = 36,668,362 / 25`; `alloc calls/req = 418,163 / 25`; `alloc Ir/req = 6,388,363 / 25`; shares over 36,668,362 |
| `lean-standalone` h2 `handshake` cold native c1 (25) | 50,358,832 | 2,014,353.3 | 22,107.0 | 333,094.9 | 16.5% | 4.6% | 11.2% | 66.4% | 1.2% | `Ir/req = 50,358,832 / 25`; `alloc calls/req = 552,676 / 25`; `alloc Ir/req = 8,327,373 / 25`; shares over 50,358,832 |
| `std-standalone` h1 `handshake` cold native c1 (25) | 10,077,419 | 403,096.8 | 4,042.8 | 71,082.2 | 17.6% | 14.2% | 18.9% | 48.1% | 1.1% | `Ir/req = 10,077,419 / 25`; `alloc calls/req = 101,069 / 25`; `alloc Ir/req = 1,777,054 / 25`; shares over 10,077,419 |
| `lean-standalone` h2 `upload` native c1 (60) | 181,434,305 | 3,023,905.1 | 32,803.2 | 492,162.5 | 16.3% | 6.0% | 1.4% | 74.6% | 1.7% | `Ir/req = 181,434,305 / 60`; `alloc calls/req = 1,968,189 / 60`; `alloc Ir/req = 29,529,753 / 60`; share = category Ir / 181,434,305 * 100% |
| `lean-standalone` h1 `streaming` native c1 (60) | 124,984,373 | 2,083,072.9 | 26,849.0 | 487,450.3 | 23.4% | 4.2% | 4.4% | 67.4% | 0.6% | `Ir/req = 124,984,373 / 60`; `alloc calls/req = 1,610,942 / 60`; `alloc Ir/req = 29,247,018 / 60`; share = category Ir / 124,984,373 * 100% |
| `lean-standalone` h1 `handshake` reuse native c1 (50) | 40,145,233 | 802,904.7 | 9,017.9 | 139,404.3 | 17.4% | 3.6% | 9.0% | 69.1% | 0.9% | `Ir/req = 40,145,233 / 50`; `alloc calls/req = 450,897 / 50`; `alloc Ir/req = 6,970,216 / 50`; share = category Ir / 40,145,233 * 100% |
| `lean-standalone` h2 `handshake` reuse native c1 (50) | 40,382,858 | 807,657.2 | 8,907.0 | 130,538.6 | 16.2% | 4.6% | 3.1% | 75.0% | 1.2% | `Ir/req = 40,382,858 / 50`; `alloc calls/req = 445,351 / 50`; `alloc Ir/req = 6,526,929 / 50`; share = category Ir / 40,382,858 * 100% |
| `lean-client-n1` h1 `upload` native c1 (60) | 76,033,041 | 1,267,217.4 | 14,365.9 | 220,169.1 | 17.4% | 4.4% | 5.8% | 71.3% | 1.2% | `Ir/req = 76,033,041 / 60`; `alloc calls/req = 861,951 / 60`; `alloc Ir/req = 13,210,144 / 60`; share = category Ir / 76,033,041 * 100% |
| `lean-client-n1` h2 `upload` native c1 (60) | 182,030,539 | 3,033,842.3 | 32,869.9 | 493,775.6 | 16.3% | 6.0% | 1.5% | 74.6% | 1.7% | `Ir/req = 182,030,539 / 60`; `alloc calls/req = 1,972,196 / 60`; `alloc Ir/req = 29,626,536 / 60`; share = category Ir / 182,030,539 * 100% |
| `lean-client-n1` h1 `streaming` native c1 (60) | 125,495,367 | 2,091,589.4 | 26,928.1 | 490,588.1 | 23.5% | 4.2% | 4.3% | 67.4% | 0.7% | `Ir/req = 125,495,367 / 60`; `alloc calls/req = 1,615,685 / 60`; `alloc Ir/req = 29,435,288 / 60`; share = category Ir / 125,495,367 * 100% |
| `lean-client-n1` h2 `streaming` native c1 (60) | 200,814,614 | 3,346,910.2 | 36,388.8 | 518,316.6 | 15.5% | 5.2% | 1.0% | 77.1% | 1.2% | `Ir/req = 200,814,614 / 60`; `alloc calls/req = 2,183,326 / 60`; `alloc Ir/req = 31,098,996 / 60`; share = category Ir / 200,814,614 * 100% |
| `lean-client-n1` h1 `handshake` cold native c1 (25) | 36,819,891 | 1,472,795.6 | 16,793.4 | 256,499.6 | 17.4% | 4.8% | 5.1% | 71.6% | 1.1% | `Ir/req = 36,819,891 / 25`; `alloc calls/req = 419,835 / 25`; `alloc Ir/req = 6,412,491 / 25`; share = category Ir / 36,819,891 * 100% |
| `lean-client-n1` h1 `handshake` reuse native c1 (50) | 40,448,509 | 808,970.2 | 9,086.4 | 140,364.6 | 17.4% | 3.6% | 8.8% | 69.3% | 1.0% | `Ir/req = 40,448,509 / 50`; `alloc calls/req = 454,322 / 50`; `alloc Ir/req = 7,018,228 / 50`; share = category Ir / 40,448,509 * 100% |
| `lean-client-n1` h2 `handshake` cold native c1 (25) | 50,566,499 | 2,022,660.0 | 22,178.9 | 334,273.3 | 16.5% | 4.6% | 11.1% | 66.5% | 1.2% | `Ir/req = 50,566,499 / 25`; `alloc calls/req = 554,472 / 25`; `alloc Ir/req = 8,356,832 / 25`; share = category Ir / 50,566,499 * 100% |
| `lean-client-n1` h2 `handshake` reuse native c1 (50) | 40,733,805 | 814,676.1 | 8,985.3 | 131,726.7 | 16.2% | 4.6% | 3.0% | 75.1% | 1.1% | `Ir/req = 40,733,805 / 50`; `alloc calls/req = 449,266 / 50`; `alloc Ir/req = 6,586,333 / 50`; share = category Ir / 40,733,805 * 100% |
| `std-standalone` h1 `upload` native c1 (60) | 26,930,111 | 448,835.2 | 4,246.1 | 73,699.6 | 16.4% | 18.7% | 16.7% | 47.2% | 1.0% | `Ir/req = 26,930,111 / 60`; `alloc calls/req = 254,763 / 60`; `alloc Ir/req = 4,421,975 / 60`; share = category Ir / 26,930,111 * 100% |
| `std-standalone` h1 `handshake` reuse native c1 (50) | 15,648,171 | 312,963.4 | 3,146.9 | 54,343.4 | 17.4% | 9.7% | 23.3% | 48.4% | 1.2% | `Ir/req = 15,648,171 / 50`; `alloc calls/req = 157,346 / 50`; `alloc Ir/req = 2,717,171 / 50`; share = category Ir / 15,648,171 * 100% |
| `lean-client-n2` h1 `bodyless` native c8 (80) | 67,470,710 | 843,383.9 | 9,394.0 | 144,943.6 | 17.2% | 4.1% | 8.5% | 68.3% | 1.9% | `Ir/req = 67,470,710 / 80`; `alloc calls/req = 751,520 / 80`; `alloc Ir/req = 11,595,487 / 80`; share = category Ir / 67,470,710 * 100% |
| `lean-client-n4` h1 `bodyless` native c8 (80) | 71,739,934 | 896,749.2 | 9,594.9 | 148,285.7 | 16.5% | 5.4% | 8.0% | 66.8% | 3.3% | `Ir/req = 71,739,934 / 80`; `alloc calls/req = 767,589 / 80`; `alloc Ir/req = 11,862,853 / 80`; share = category Ir / 71,739,934 * 100% |
| `lean-client-n8` h1 `bodyless` native c8 (80) | 79,846,395 | 998,079.9 | 9,955.7 | 154,504.5 | 15.5% | 7.3% | 7.2% | 64.2% | 5.9% | `Ir/req = 79,846,395 / 80`; `alloc calls/req = 796,454 / 80`; `alloc Ir/req = 12,360,362 / 80`; share = category Ir / 79,846,395 * 100% |
| `lean-client-n2` h2 `bodyless` native c8 (80) | 69,096,586 | 863,707.3 | 9,392.3 | 137,777.7 | 16.0% | 5.4% | 2.9% | 73.4% | 2.3% | `Ir/req = 69,096,586 / 80`; `alloc calls/req = 751,381 / 80`; `alloc Ir/req = 11,022,215 / 80`; share = category Ir / 69,096,586 * 100% |
| `lean-client-n4` h2 `bodyless` native c8 (80) | 76,725,886 | 959,073.6 | 9,902.7 | 146,869.3 | 15.3% | 6.9% | 4.2% | 69.1% | 4.5% | `Ir/req = 76,725,886 / 80`; `alloc calls/req = 792,215 / 80`; `alloc Ir/req = 11,749,544 / 80`; share = category Ir / 76,725,886 * 100% |
| `lean-client-n8` h2 `bodyless` native c8 (80) | 90,605,077 | 1,132,563.5 | 10,629.4 | 160,056.3 | 14.1% | 9.3% | 5.3% | 63.3% | 8.0% | `Ir/req = 90,605,077 / 80`; `alloc calls/req = 850,350 / 80`; `alloc Ir/req = 12,804,506 / 80`; share = category Ir / 90,605,077 * 100% |

Native bucket Ir/request (all 14 buckets; each cell is `bucket Ir / requests`, in Ir per
request):

| Profile (requests) | awaited-send-recv | pinned-entry-stop-item | io-ref-latch | refcount-mark | alloc | body-source-reader | machine-cell-join | stream-dispatch | h1-pool-queue | driver-schedule-wait | http-protocol | runtime-other | system | other | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless (100) | 12,021.0 | 24,083.5 | 9,962.3 | 204,957.1 | 139,052.2 | 0.0 | 22,684.8 | 0.0 | 4,153.8 | 1,542.0 | 72,061.5 | 274,586.0 | 28,399.2 | 7,430.8 | `bucket Ir/req = bucket Ir / 100`; `alloc Ir/req = 13,905,225 / 100` |
| `lean-client-n1` h1 bodyless c8 (80) | 12,021.0 | 24,128.9 | 10,210.0 | 206,474.4 | 140,036.5 | 0.0 | 22,719.4 | 0.0 | 4,320.3 | 1,582.5 | 71,500.4 | 277,433.8 | 28,612.7 | 7,730.8 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 11,202,922 / 80` |
| `lean-client-n1` h2 bodyless c8 (80) | 8,888.0 | 12,011.8 | 11,483.1 | 212,969.9 | 131,203.1 | 0.0 | 16,641.9 | 22,496.0 | 164.0 | 1,636.4 | 22,777.9 | 329,899.2 | 36,928.3 | 9,141.8 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 10,496,248 / 80` |
| `lean-originpool` h2 bodyless (60) | 8,888.0 | 11,994.0 | 11,689.2 | 208,078.9 | 131,078.1 | 0.0 | 16,635.1 | 22,496.0 | 425.0 | 1,799.1 | 23,626.7 | 328,808.6 | 37,163.7 | 9,544.3 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 7,864,688 / 60` |
| `lean-standalone` h1 upload (60) | 26,157.0 | 40,918.2 | 19,899.3 | 310,387.2 | 218,584.0 | 771.0 | 36,240.8 | 0.0 | 4,158.3 | 5,046.9 | 74,110.5 | 450,059.4 | 55,267.5 | 14,594.2 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 13,115,039 / 60` |
| `lean-standalone` h2 bodyless (100) | 8,888.0 | 11,981.2 | 11,238.0 | 212,561.1 | 130,098.5 | 0.0 | 16,624.2 | 22,496.0 | 0.0 | 1,591.9 | 22,843.0 | 327,198.0 | 36,745.8 | 9,423.8 | `bucket Ir/req = bucket Ir / 100`; `alloc Ir/req = 13,009,846 / 100` |
| `lean-standalone` h2 streaming (60) | 17,007.0 | 60,188.0 | 49,407.7 | 829,724.8 | 516,714.4 | 6,632.0 | 84,786.1 | 91,968.9 | 0.0 | 7,987.0 | 34,992.0 | 1,415,740.7 | 175,499.4 | 43,611.4 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 31,002,865 / 60` |
| `std-standalone` h1 bodyless (100) | 579.0 | 0.0 | 738.9 | 44,111.2 | 54,092.9 | 0.0 | 342.5 | 0.0 | 478.0 | 823.6 | 72,938.5 | 102,714.3 | 29,257.4 | 3,672.9 | `bucket Ir/req = bucket Ir / 100`; `alloc Ir/req = 5,409,289 / 100` |
| `lean-standalone` h1 handshake cold (25) | 20,058.0 | 52,242.9 | 22,161.0 | 397,417.6 | 255,534.5 | 0.0 | 43,854.6 | 0.0 | 7,083.0 | 1,963.4 | 75,319.9 | 504,770.5 | 69,737.0 | 16,592.2 | `bucket Ir/req = bucket Ir / 25`; `alloc Ir/req = 6,388,363 / 25` |
| `lean-standalone` h2 handshake cold (25) | 17,158.0 | 35,676.9 | 27,026.6 | 468,470.4 | 333,094.9 | 0.0 | 42,774.4 | 35,832.0 | 0.0 | 2,082.2 | 225,274.1 | 708,998.8 | 92,831.3 | 25,133.8 | `bucket Ir/req = bucket Ir / 25`; `alloc Ir/req = 8,327,373 / 25` |
| `std-standalone` h1 handshake cold (25) | 577.0 | 0.0 | 1,325.7 | 54,550.8 | 71,082.2 | 0.0 | 569.2 | 0.0 | 794.4 | 880.4 | 76,328.9 | 135,321.1 | 57,270.8 | 4,396.2 | `bucket Ir/req = bucket Ir / 25`; `alloc Ir/req = 1,777,054 / 25` |
| `lean-standalone` h2 upload (60) | 23,866.8 | 47,609.1 | 49,607.6 | 730,686.3 | 492,162.5 | 771.0 | 65,606.0 | 105,507.1 | 34.0 | 5,509.8 | 41,326.8 | 1,226,699.4 | 182,577.1 | 51,941.6 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 29,529,753 / 60` |
| `lean-standalone` h1 streaming (60) | 13,023.0 | 25,422.2 | 10,390.9 | 272,481.3 | 487,450.3 | 0.0 | 24,096.8 | 0.0 | 4,158.3 | 1,775.4 | 91,402.5 | 1,052,525.4 | 87,045.9 | 13,301.0 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 29,247,018 / 60` |
| `lean-standalone` h1 handshake reuse (50) | 12,021.0 | 24,104.0 | 9,999.6 | 203,850.3 | 139,404.3 | 0.0 | 22,705.3 | 0.0 | 4,160.5 | 1,851.2 | 72,081.0 | 276,405.9 | 28,916.8 | 7,404.7 | `bucket Ir/req = bucket Ir / 50`; `alloc Ir/req = 6,970,216 / 50` |
| `lean-standalone` h2 handshake reuse (50) | 8,888.0 | 12,000.4 | 11,247.8 | 205,681.4 | 130,538.6 | 0.0 | 16,640.5 | 22,496.0 | 0.0 | 1,689.6 | 24,942.4 | 326,888.2 | 36,971.3 | 9,673.0 | `bucket Ir/req = bucket Ir / 50`; `alloc Ir/req = 6,526,929 / 50` |
| `lean-client-n1` h1 upload (60) | 26,157.0 | 40,971.9 | 20,148.3 | 314,710.3 | 220,169.1 | 771.0 | 36,280.3 | 0.0 | 4,323.4 | 5,053.2 | 73,544.5 | 454,630.8 | 55,397.2 | 15,060.4 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 13,210,144 / 60` |
| `lean-client-n1` h2 upload (60) | 23,303.9 | 47,217.3 | 49,620.2 | 734,209.9 | 493,775.6 | 771.0 | 65,485.4 | 105,470.5 | 198.0 | 5,545.6 | 44,151.7 | 1,230,610.2 | 182,253.6 | 51,229.3 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 29,626,536 / 60` |
| `lean-client-n1` h1 streaming (60) | 13,023.0 | 25,475.9 | 10,653.8 | 274,627.7 | 490,588.1 | 0.0 | 24,143.6 | 0.0 | 4,323.4 | 1,733.3 | 90,836.5 | 1,055,278.1 | 87,161.1 | 13,744.9 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 29,435,288 / 60` |
| `lean-client-n1` h2 streaming (60) | 17,007.0 | 60,222.4 | 49,792.1 | 837,367.4 | 518,316.6 | 6,632.0 | 84,804.2 | 92,403.9 | 328.0 | 7,910.8 | 31,809.5 | 1,424,591.5 | 175,696.1 | 40,028.7 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 31,098,996 / 60` |
| `lean-client-n1` h1 handshake cold (25) | 20,058.0 | 52,336.9 | 22,232.5 | 399,538.7 | 256,499.6 | 0.0 | 43,899.0 | 0.0 | 7,083.0 | 2,244.7 | 75,319.9 | 506,935.4 | 70,011.8 | 16,636.0 | `bucket Ir/req = bucket Ir / 25`; `alloc Ir/req = 6,412,491 / 25` |
| `lean-client-n1` h1 handshake reuse (50) | 12,021.0 | 24,168.5 | 10,244.7 | 206,013.5 | 140,364.6 | 0.0 | 22,752.8 | 0.0 | 4,325.9 | 1,801.4 | 71,515.0 | 279,030.0 | 29,010.8 | 7,722.1 | `bucket Ir/req = bucket Ir / 50`; `alloc Ir/req = 7,018,228 / 50` |
| `lean-client-n1` h2 handshake cold (25) | 17,158.0 | 35,770.9 | 27,030.4 | 472,343.8 | 334,273.3 | 0.0 | 42,792.6 | 35,832.0 | 0.0 | 2,386.4 | 225,103.4 | 712,227.4 | 93,192.0 | 24,549.8 | `bucket Ir/req = bucket Ir / 25`; `alloc Ir/req = 8,356,832 / 25` |
| `lean-client-n1` h2 handshake reuse (50) | 8,888.0 | 12,041.7 | 11,522.6 | 208,289.6 | 131,726.7 | 0.0 | 16,664.4 | 22,496.0 | 164.0 | 1,871.3 | 24,374.6 | 330,117.9 | 37,346.1 | 9,173.3 | `bucket Ir/req = bucket Ir / 50`; `alloc Ir/req = 6,586,333 / 50` |
| `std-standalone` h1 upload (60) | 579.0 | 0.0 | 2,294.7 | 62,835.1 | 73,699.6 | 1,594.0 | 977.0 | 0.0 | 1,335.0 | 4,069.6 | 74,993.5 | 138,142.3 | 83,783.1 | 4,532.4 | `bucket Ir/req = bucket Ir / 60`; `alloc Ir/req = 4,421,975 / 60` |
| `std-standalone` h1 handshake reuse (50) | 579.0 | 0.0 | 779.5 | 44,159.6 | 54,343.4 | 0.0 | 339.4 | 0.0 | 477.7 | 852.2 | 72,958.0 | 104,411.8 | 30,419.7 | 3,643.2 | `bucket Ir/req = bucket Ir / 50`; `alloc Ir/req = 2,717,171 / 50` |
| `lean-client-n2` h1 bodyless c8 (80) | 12,021.0 | 24,203.7 | 10,690.8 | 211,547.2 | 144,943.6 | 0.0 | 23,356.0 | 0.0 | 4,330.3 | 1,806.3 | 71,500.4 | 288,430.1 | 34,773.8 | 15,780.7 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 11,595,487 / 80` |
| `lean-client-n4` h1 bodyless c8 (80) | 12,021.0 | 24,310.6 | 11,241.4 | 218,997.9 | 148,285.7 | 0.0 | 24,591.8 | 0.0 | 4,348.9 | 2,984.9 | 71,500.4 | 300,903.0 | 48,177.3 | 29,386.3 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 11,862,853 / 80` |
| `lean-client-n8` h1 bodyless c8 (80) | 12,021.0 | 24,562.5 | 12,108.8 | 232,703.0 | 154,504.5 | 0.0 | 26,900.8 | 0.0 | 4,386.2 | 3,216.6 | 71,500.4 | 324,534.7 | 73,104.0 | 58,537.5 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 12,360,362 / 80` |
| `lean-client-n2` h2 bodyless c8 (80) | 8,979.1 | 12,118.3 | 11,947.5 | 215,891.6 | 137,777.7 | 0.0 | 16,696.3 | 22,502.1 | 164.0 | 1,685.1 | 25,380.2 | 344,017.0 | 46,265.7 | 20,282.7 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 11,022,215 / 80` |
| `lean-client-n4` h2 bodyless c8 (80) | 9,161.4 | 12,331.4 | 12,345.1 | 224,331.5 | 146,869.3 | 0.0 | 16,944.3 | 22,514.3 | 164.0 | 1,697.1 | 40,344.4 | 362,970.1 | 66,368.6 | 43,032.1 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 11,749,544 / 80` |
| `lean-client-n8` h2 bodyless c8 (80) | 9,525.9 | 12,770.2 | 12,748.9 | 243,080.2 | 160,056.3 | 0.0 | 17,253.2 | 22,538.8 | 164.0 | 1,692.6 | 60,385.4 | 396,922.4 | 105,046.0 | 90,379.5 | `bucket Ir/req = bucket Ir / 80`; `alloc Ir/req = 12,804,506 / 80` |

Bucket shares for the native `lean-standalone` h1 `bodyless` row are: refcount-mark `25.6%`
(`20,495,715 / 80,093,415`), alloc `17.4%` (`13,905,225 / 80,093,415`), runtime-other `34.3%`
(`27,458,595 / 80,093,415`), http-protocol `9.0%` (`7,206,148 / 80,093,415`), pinned/stop `3.0%`
(`2,408,352 / 80,093,415`), machine-cell `2.8%` (`2,268,483 / 80,093,415`), awaited send/recv
`1.5%` (`1,202,100 / 80,093,415`), io-ref `1.2%` (`996,230 / 80,093,415`), h1-pool `0.5%`
(`415,376 / 80,093,415`), driver-schedule-wait `0.2%` (`154,196 / 80,093,415`), system `3.5%`
(`2,839,920 / 80,093,415`), and other `0.9%` (`743,075 / 80,093,415`); body-source-reader and
stream-dispatch are `0.0` for that row. For `std-standalone` h1 `bodyless`, `Ir/req` is
`309,749.2` with `alloc Ir/req` `54,092.9`, `refcount-mark` `44,111.2`, `http-protocol`
`72,938.5` (`23.5%`), `pinned-entry-stop-item` `0.0`, `awaited-send-recv` `579.0`, and
`system` `29,257.4`.

### Top symbols and per-request call/syscall counts

Top self symbols per request (symbols are the summarizer's percent-decoded raw symbols; `calls/req = calls / requests`, `Ir/req = Ir / requests`):

| Profile (requests) | Symbol | calls/req | Ir/req | Unit and construction |
| --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless (100) | `lean_dec_ref_cold` | 3,370.4 | 91,416.1 | `calls/req = 337,039 / 100`; `Ir/req = 9,141,605 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean_mark_mt` | 176.2 | 80,250.1 | `calls/req = 17,619 / 100`; `Ir/req = 8,025,009 / 100` |
| `lean-standalone` h1 bodyless (100) | `mi_free` | 3,085.8 | 61,725.4 | `calls/req = 308,578 / 100`; `Ir/req = 6,172,544 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean_alloc_small_object_core` | 2,025.2 | 34,489.4 | `calls/req = 202,525 / 100`; `Ir/req = 3,448,945 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean::lean_del_core_other` | 667.7 | 31,579.1 | `calls/req = 66,767 / 100`; `Ir/req = 3,157,912 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean_apply_1` | 606.0 | 24,725.6 | `calls/req = 60,599 / 100`; `Ir/req = 2,472,562 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean_apply_3'2` | 386.4 | 19,257.6 | `calls/req = 38,640 / 100`; `Ir/req = 1,925,756 / 100` |
| `lean-standalone` h1 bodyless (100) | `lp_http_Http_Wire_isCrlfAt` | 510.0 | 15,922.0 | `calls/req = 51,000 / 100`; `Ir/req = 1,592,200 / 100` |
| `lean-standalone` h1 bodyless (100) | `mi_malloc` | 1,060.6 | 15,869.9 | `calls/req = 106,061 / 100`; `Ir/req = 1,586,987 / 100` |
| `lean-standalone` h1 bodyless (100) | `lean_apply_2'2` | 274.3 | 12,781.4 | `calls/req = 27,431 / 100`; `Ir/req = 1,278,139 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_mark_mt` | 129.1 | 96,430.8 | `calls/req = 12,914 / 100`; `Ir/req = 9,643,075 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_dec_ref_cold` | 3,608.1 | 77,439.2 | `calls/req = 360,814 / 100`; `Ir/req = 7,743,917 / 100` |
| `lean-standalone` h2 bodyless (100) | `mi_free` | 2,811.9 | 56,244.0 | `calls/req = 281,188 / 100`; `Ir/req = 5,624,396 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean::lean_del_core_other` | 514.5 | 37,608.5 | `calls/req = 51,452 / 100`; `Ir/req = 3,760,851 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_apply_1` | 757.4 | 34,032.1 | `calls/req = 75,736 / 100`; `Ir/req = 3,403,213 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean::fix_args` | 389.0 | 28,593.0 | `calls/req = 38,902 / 100`; `Ir/req = 2,859,296 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_alloc_small_object_core` | 1,522.2 | 25,964.0 | `calls/req = 152,217 / 100`; `Ir/req = 2,596,401 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_apply_3'2` | 522.2 | 25,028.4 | `calls/req = 52,222 / 100`; `Ir/req = 2,502,844 / 100` |
| `lean-standalone` h2 bodyless (100) | `mi_malloc` | 1,315.8 | 19,640.0 | `calls/req = 131,581 / 100`; `Ir/req = 1,964,001 / 100` |
| `lean-standalone` h2 bodyless (100) | `lean_apply_2'2` | 425.1 | 18,811.3 | `calls/req = 42,515 / 100`; `Ir/req = 1,881,130 / 100` |
| `lean-standalone` h2 streaming (60) | `lean_mark_mt` | 604.2 | 363,124.0 | `calls/req = 36,254 / 60`; `Ir/req = 21,787,439 / 60` |
| `lean-standalone` h2 streaming (60) | `lean_dec_ref_cold` | 16,665.2 | 310,367.8 | `calls/req = 999,915 / 60`; `Ir/req = 18,622,068 / 60` |
| `lean-standalone` h2 streaming (60) | `mi_free` | 11,629.7 | 232,619.9 | `calls/req = 697,783 / 60`; `Ir/req = 13,957,194 / 60` |
| `lean-standalone` h2 streaming (60) | `lean_apply_1` | 3,503.3 | 156,837.5 | `calls/req = 210,198 / 60`; `Ir/req = 9,410,247 / 60` |
| `lean-standalone` h2 streaming (60) | `lean::lean_del_core_other` | 2,279.7 | 148,191.9 | `calls/req = 136,779 / 60`; `Ir/req = 8,891,513 / 60` |
| `lean-standalone` h2 streaming (60) | `lean::fix_args` | 1,674.0 | 123,246.3 | `calls/req = 100,442 / 60`; `Ir/req = 7,394,776 / 60` |
| `lean-standalone` h2 streaming (60) | `lean_apply_3'2` | 2,344.4 | 113,555.1 | `calls/req = 140,662 / 60`; `Ir/req = 6,813,304 / 60` |
| `lean-standalone` h2 streaming (60) | `lean_alloc_small_object_core` | 5,790.0 | 98,736.6 | `calls/req = 347,401 / 60`; `Ir/req = 5,924,197 / 60` |
| `lean-standalone` h2 streaming (60) | `mi_malloc` | 5,851.0 | 87,359.7 | `calls/req = 351,058 / 60`; `Ir/req = 5,241,582 / 60` |
| `std-standalone` h1 bodyless (100) | `lean_dec_ref_cold` | 445.5 | 30,931.4 | `calls/req = 44,546 / 100`; `Ir/req = 3,093,140 / 100` |
| `std-standalone` h1 bodyless (100) | `mi_free` | 1,185.7 | 23,652.0 | `calls/req = 118,568 / 100`; `Ir/req = 2,365,200 / 100` |
| `std-standalone` h1 bodyless (100) | `lean_alloc_small_object_core` | 993.5 | 16,938.7 | `calls/req = 99,351 / 100`; `Ir/req = 1,693,871 / 100` |
| `std-standalone` h1 bodyless (100) | `lp_http_Http_Wire_isCrlfAt` | 510.0 | 15,922.0 | `calls/req = 51,000 / 100`; `Ir/req = 1,592,200 / 100` |
| `std-standalone` h1 bodyless (100) | `lp_http___private_Init_While_0__repeatM_erased___at___00Http_Wire_findHeadEnd_spec__0___redArg` | 4.0 | 10,644.0 | `calls/req = 400 / 100`; `Ir/req = 1,064,400 / 100` |
| `std-standalone` h1 bodyless (100) | `l_ByteArray_toList_loop` | 35.0 | 9,660.0 | `calls/req = 3,500 / 100`; `Ir/req = 966,000 / 100` |
| `std-standalone` h1 bodyless (100) | `lp_http___private_Init_While_0__repeatM_erased___at___00Http_Wire_splitCrlf_spec__0___redArg` | 3.0 | 9,552.0 | `calls/req = 300 / 100`; `Ir/req = 955,200 / 100` |
| `std-standalone` h1 bodyless (100) | `l_List_reverseAux___redArg` | 56.1 | 7,201.4 | `calls/req = 5,606 / 100`; `Ir/req = 720,138 / 100` |
| `std-standalone` h1 bodyless (100) | `lp_http___private_Init_While_0__repeatM_erased___at___00Http_Wire_hasBareLf_spec__0___redArg` | 3.0 | 6,579.0 | `calls/req = 300 / 100`; `Ir/req = 657,900 / 100` |
| `lean-client-n2` h1 bodyless c8 (80) | `lean_dec_ref_cold` | 3,577.8 | 95,300.0 | `calls/req = 286,221 / 80`; `Ir/req = 7,623,998 / 80` |
| `lean-client-n2` h1 bodyless c8 (80) | `lean_mark_mt` | 178.6 | 81,188.6 | `calls/req = 14,289 / 80`; `Ir/req = 6,495,090 / 80` |
| `lean-client-n2` h1 bodyless c8 (80) | `mi_free` | 3,210.1 | 64,192.4 | `calls/req = 256,806 / 80`; `Ir/req = 5,135,389 / 80` |
| `lean-client-n4` h1 bodyless c8 (80) | `lean_dec_ref_cold` | 3,725.9 | 99,256.4 | `calls/req = 298,073 / 80`; `Ir/req = 7,940,515 / 80` |
| `lean-client-n4` h1 bodyless c8 (80) | `lean_mark_mt` | 187.0 | 84,592.6 | `calls/req = 14,961 / 80`; `Ir/req = 6,767,411 / 80` |
| `lean-client-n4` h1 bodyless c8 (80) | `mi_free` | 3,287.3 | 65,725.9 | `calls/req = 262,987 / 80`; `Ir/req = 5,258,072 / 80` |
| `lean-client-n8` h1 bodyless c8 (80) | `lean_dec_ref_cold` | 3,963.7 | 106,153.0 | `calls/req = 317,098 / 80`; `Ir/req = 8,492,242 / 80` |
| `lean-client-n8` h1 bodyless c8 (80) | `lean_mark_mt` | 201.4 | 91,055.8 | `calls/req = 16,115 / 80`; `Ir/req = 7,284,463 / 80` |
| `lean-client-n8` h1 bodyless c8 (80) | `mi_free` | 3,425.6 | 68,459.9 | `calls/req = 274,048 / 80`; `Ir/req = 5,476,796 / 80` |
| `lean-client-n2` h2 bodyless c8 (80) | `lean_mark_mt` | 130.0 | 93,902.0 | `calls/req = 10,399 / 80`; `Ir/req = 7,512,160 / 80` |
| `lean-client-n2` h2 bodyless c8 (80) | `lean_dec_ref_cold` | 3,886.2 | 82,969.1 | `calls/req = 310,900 / 80`; `Ir/req = 6,637,526 / 80` |
| `lean-client-n2` h2 bodyless c8 (80) | `mi_free` | 2,998.0 | 59,947.6 | `calls/req = 239,842 / 80`; `Ir/req = 4,795,806 / 80` |
| `lean-client-n4` h2 bodyless c8 (80) | `lean_mark_mt` | 132.7 | 96,125.4 | `calls/req = 10,613 / 80`; `Ir/req = 7,690,031 / 80` |
| `lean-client-n4` h2 bodyless c8 (80) | `lean_dec_ref_cold` | 4,121.1 | 89,250.8 | `calls/req = 329,690 / 80`; `Ir/req = 7,140,065 / 80` |
| `lean-client-n4` h2 bodyless c8 (80) | `mi_free` | 3,223.2 | 64,443.4 | `calls/req = 257,859 / 80`; `Ir/req = 5,155,474 / 80` |
| `lean-client-n8` h2 bodyless c8 (80) | `lean_mark_mt` | 136.3 | 103,593.1 | `calls/req = 10,905 / 80`; `Ir/req = 8,287,445 / 80` |
| `lean-client-n8` h2 bodyless c8 (80) | `lean_dec_ref_cold` | 4,486.1 | 99,943.9 | `calls/req = 358,892 / 80`; `Ir/req = 7,995,513 / 80` |
| `lean-client-n8` h2 bodyless c8 (80) | `mi_free` | 3,539.1 | 70,725.4 | `calls/req = 283,129 / 80`; `Ir/req = 5,658,031 / 80` |
| `lean-standalone` h2 upload (60) | `lean_mark_mt` | 517.5 | 319,629.2 | `calls/req = 31,048 / 60`; `Ir/req = 19,177,750 / 60` |
| `lean-standalone` h2 upload (60) | `lean_dec_ref_cold` | 14,656.6 | 279,760.0 | `calls/req = 879,397 / 60`; `Ir/req = 16,785,598 / 60` |
| `lean-standalone` h2 upload (60) | `mi_free` | 10,361.3 | 207,103.2 | `calls/req = 621,678 / 60`; `Ir/req = 12,426,191 / 60` |
| `lean-standalone` h1 streaming (60) | `mi_free` | 11,704.1 | 234,120.0 | `calls/req = 702,248 / 60`; `Ir/req = 14,047,202 / 60` |
| `lean-standalone` h1 streaming (60) | `lean_alloc_small_object_core` | 10,503.5 | 178,681.2 | `calls/req = 630,207 / 60`; `Ir/req = 10,720,875 / 60` |
| `lean-standalone` h1 streaming (60) | `l_List_toArrayAux___redArg` | 3.0 | 149,585.1 | `calls/req = 182 / 60`; `Ir/req = 8,975,104 / 60` |
| `lean-standalone` h1 handshake reuse (50) | `lean_dec_ref_cold` | 3,372.7 | 91,495.1 | `calls/req = 168,633 / 50`; `Ir/req = 4,574,755 / 50` |
| `lean-standalone` h1 handshake reuse (50) | `lean_mark_mt` | 176.3 | 79,304.5 | `calls/req = 8,817 / 50`; `Ir/req = 3,965,225 / 50` |
| `lean-standalone` h1 handshake reuse (50) | `mi_free` | 3,094.4 | 61,897.2 | `calls/req = 154,719 / 50`; `Ir/req = 3,094,858 / 50` |
| `lean-standalone` h2 handshake reuse (50) | `lean_mark_mt` | 129.3 | 91,646.7 | `calls/req = 6,464 / 50`; `Ir/req = 4,582,335 / 50` |
| `lean-standalone` h2 handshake reuse (50) | `lean_dec_ref_cold` | 3,614.3 | 77,684.3 | `calls/req = 180,714 / 50`; `Ir/req = 3,884,217 / 50` |
| `lean-standalone` h2 handshake reuse (50) | `mi_free` | 2,831.6 | 56,637.8 | `calls/req = 141,578 / 50`; `Ir/req = 2,831,890 / 50` |
| `lean-client-n1` h1 upload (60) | `lean_dec_ref_cold` | 6,129.5 | 140,119.1 | `calls/req = 367,769 / 60`; `Ir/req = 8,407,148 / 60` |
| `lean-client-n1` h1 upload (60) | `lean_mark_mt` | 332.6 | 122,385.9 | `calls/req = 19,954 / 60`; `Ir/req = 7,343,151 / 60` |
| `lean-client-n1` h1 upload (60) | `mi_free` | 4,978.1 | 99,590.1 | `calls/req = 298,683 / 60`; `Ir/req = 5,975,407 / 60` |
| `lean-client-n1` h2 upload (60) | `lean_mark_mt` | 514.8 | 320,952.3 | `calls/req = 30,888 / 60`; `Ir/req = 19,257,141 / 60` |
| `lean-client-n1` h2 upload (60) | `lean_dec_ref_cold` | 14,735.7 | 282,069.2 | `calls/req = 884,143 / 60`; `Ir/req = 16,924,149 / 60` |
| `lean-client-n1` h2 upload (60) | `mi_free` | 10,406.1 | 208,001.2 | `calls/req = 624,367 / 60`; `Ir/req = 12,480,073 / 60` |
| `lean-client-n1` h1 streaming (60) | `mi_free` | 11,727.6 | 234,589.4 | `calls/req = 703,656 / 60`; `Ir/req = 14,075,363 / 60` |
| `lean-client-n1` h1 streaming (60) | `lean_alloc_small_object_core` | 10,518.8 | 178,954.8 | `calls/req = 631,129 / 60`; `Ir/req = 10,737,289 / 60` |
| `lean-client-n1` h1 streaming (60) | `l_List_toArrayAux___redArg` | 3.0 | 149,585.1 | `calls/req = 182 / 60`; `Ir/req = 8,975,104 / 60` |
| `lean-client-n1` h2 streaming (60) | `lean_mark_mt` | 604.4 | 366,184.1 | `calls/req = 36,263 / 60`; `Ir/req = 21,971,047 / 60` |
| `lean-client-n1` h2 streaming (60) | `lean_dec_ref_cold` | 16,813.4 | 314,010.8 | `calls/req = 1,008,803 / 60`; `Ir/req = 18,840,647 / 60` |
| `lean-client-n1` h2 streaming (60) | `mi_free` | 11,677.5 | 233,574.5 | `calls/req = 700,647 / 60`; `Ir/req = 14,014,473 / 60` |
| `lean-client-n1` h1 handshake cold (25) | `lean_mark_mt` | 368.2 | 169,366.5 | `calls/req = 9,206 / 25`; `Ir/req = 4,234,163 / 25` |
| `lean-client-n1` h1 handshake cold (25) | `lean_dec_ref_cold` | 6,523.3 | 163,006.8 | `calls/req = 163,082 / 25`; `Ir/req = 4,075,169 / 25` |
| `lean-client-n1` h1 handshake cold (25) | `mi_free` | 5,629.7 | 112,612.4 | `calls/req = 140,743 / 25`; `Ir/req = 2,815,311 / 25` |
| `lean-client-n1` h1 handshake reuse (50) | `lean_dec_ref_cold` | 3,417.6 | 92,385.9 | `calls/req = 170,880 / 50`; `Ir/req = 4,619,296 / 50` |
| `lean-client-n1` h1 handshake reuse (50) | `lean_mark_mt` | 176.7 | 80,082.8 | `calls/req = 8,834 / 50`; `Ir/req = 4,004,141 / 50` |
| `lean-client-n1` h1 handshake reuse (50) | `mi_free` | 3,116.4 | 62,337.6 | `calls/req = 155,820 / 50`; `Ir/req = 3,116,879 / 50` |
| `lean-client-n1` h2 handshake cold (25) | `lean_mark_mt` | 334.0 | 200,135.5 | `calls/req = 8,349 / 25`; `Ir/req = 5,003,387 / 25` |
| `lean-client-n1` h2 handshake cold (25) | `lean_dec_ref_cold` | 8,692.0 | 190,779.3 | `calls/req = 217,300 / 25`; `Ir/req = 4,769,482 / 25` |
| `lean-client-n1` h2 handshake cold (25) | `mi_free` | 7,683.4 | 153,686.0 | `calls/req = 192,084 / 25`; `Ir/req = 3,842,149 / 25` |
| `lean-client-n1` h2 handshake reuse (50) | `lean_mark_mt` | 129.5 | 92,626.9 | `calls/req = 6,474 / 50`; `Ir/req = 4,631,347 / 50` |
| `lean-client-n1` h2 handshake reuse (50) | `lean_dec_ref_cold` | 3,667.3 | 78,826.1 | `calls/req = 183,366 / 50`; `Ir/req = 3,941,307 / 50` |
| `lean-client-n1` h2 handshake reuse (50) | `mi_free` | 2,860.8 | 57,223.0 | `calls/req = 143,041 / 50`; `Ir/req = 2,861,151 / 50` |
| `std-standalone` h1 upload (60) | `lean_dec_ref_cold` | 660.9 | 36,283.8 | `calls/req = 39,656 / 60`; `Ir/req = 2,177,029 / 60` |
| `std-standalone` h1 upload (60) | `mi_free` | 1,552.4 | 30,873.7 | `calls/req = 93,146 / 60`; `Ir/req = 1,852,419 / 60` |
| `std-standalone` h1 upload (60) | `lean_alloc_small_object_core` | 1,278.3 | 21,793.7 | `calls/req = 76,696 / 60`; `Ir/req = 1,307,624 / 60` |
| `std-standalone` h1 handshake reuse (50) | `lean_dec_ref_cold` | 444.9 | 30,939.0 | `calls/req = 22,245 / 50`; `Ir/req = 1,546,951 / 50` |
| `std-standalone` h1 handshake reuse (50) | `mi_free` | 1,187.0 | 23,677.4 | `calls/req = 59,351 / 50`; `Ir/req = 1,183,868 / 50` |
| `std-standalone` h1 handshake reuse (50) | `lean_alloc_small_object_core` | 993.8 | 16,938.8 | `calls/req = 49,690 / 50`; `Ir/req = 846,942 / 50` |
| `lean-standalone` h1 upload (60) | `lean_dec_ref_cold` | 6,045.5 | 138,068.6 | `calls/req = 362,732 / 60`; `Ir/req = 8,284,117 / 60` |
| `lean-standalone` h1 upload (60) | `lean_mark_mt` | 332.3 | 120,588.9 | `calls/req = 19,937 / 60`; `Ir/req = 7,235,335 / 60` |
| `lean-standalone` h1 upload (60) | `mi_free` | 4,939.9 | 98,827.8 | `calls/req = 296,396 / 60`; `Ir/req = 5,929,666 / 60` |
| `lean-standalone` h1 upload (60) | `lean_alloc_small_object_core` | 3,189.4 | 54,308.6 | `calls/req = 191,367 / 60`; `Ir/req = 3,258,515 / 60` |
| `lean-standalone` h1 handshake cold (25) | `lean_mark_mt` | 367.9 | 168,374.6 | `calls/req = 9,197 / 25`; `Ir/req = 4,209,366 / 25` |
| `lean-standalone` h1 handshake cold (25) | `lean_dec_ref_cold` | 6,491.8 | 162,066.8 | `calls/req = 162,295 / 25`; `Ir/req = 4,051,669 / 25` |
| `lean-standalone` h1 handshake cold (25) | `pthread_mutex_lock@@GLIBC_2.2.5` | 645.2 | 22,580.6 | `calls/req = 16,129 / 25`; `Ir/req = 564,515 / 25` |
| `lean-standalone` h2 handshake cold (25) | `lean_mark_mt` | 333.8 | 198,217.4 | `calls/req = 8,345 / 25`; `Ir/req = 4,955,435 / 25` |
| `lean-standalone` h2 handshake cold (25) | `lean_dec_ref_cold` | 8,637.8 | 188,937.6 | `calls/req = 215,944 / 25`; `Ir/req = 4,723,441 / 25` |
| `lean-standalone` h2 handshake cold (25) | `lp_http___private_Init_Data_Array_Basic_0__Array_forIn_x27Unsafe_loop___at___00__private_Http_H2_Codec_Hpack_Huffman_0__Http_H2_Codec_Hpack_Huffman_lookupTrie_spec__0` | 57.0 | 111,478.2 | `calls/req = 1,425 / 25`; `Ir/req = 2,786,954 / 25` |

Bucket call counts per request (`calls/req = bucket calls / requests`; this is the call count
attributed to each bucket by the summarizer's first-match classifier):

| Profile (requests) | awaited-send-recv | pinned-entry-stop-item | io-ref-latch | refcount-mark | alloc | body-source-reader | machine-cell-join | stream-dispatch | h1-pool-queue | driver-schedule-wait | http-protocol | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless (100) | 251.0 | 448.4 | 375.0 | 4,292.6 | 8,991.6 | 0.0 | 534.8 | 0.0 | 65.1 | 36.6 | 951.0 | `bucket calls/req = bucket calls / 100` |
| `lean-client-n1` h1 bodyless c8 (80) | 251.0 | 449.2 | 381.5 | 4,339.2 | 9,061.6 | 0.0 | 535.5 | 0.0 | 67.2 | 37.1 | 948.0 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n1` h2 bodyless c8 (80) | 121.0 | 235.9 | 410.6 | 4,358.7 | 8,958.5 | 0.0 | 510.8 | 326.0 | 2.0 | 39.9 | 211.9 | `bucket calls/req = bucket calls / 80` |
| `lean-originpool` h2 bodyless (60) | 121.0 | 235.6 | 413.6 | 4,365.1 | 8,947.9 | 0.0 | 510.7 | 326.0 | 11.0 | 44.4 | 215.8 | `bucket calls/req = bucket calls / 60` |
| `lean-standalone` h1 upload (60) | 512.0 | 707.6 | 734.4 | 7,586.6 | 14,262.1 | 22.0 | 845.1 | 0.0 | 65.2 | 122.5 | 970.0 | `bucket calls/req = bucket calls / 60` |
| `lean-standalone` h2 bodyless (100) | 121.0 | 235.3 | 404.1 | 4,302.8 | 8,886.9 | 0.0 | 510.4 | 326.0 | 0.0 | 39.2 | 212.5 | `bucket calls/req = bucket calls / 100` |
| `lean-standalone` h2 streaming (60) | 284.0 | 1,135.6 | 1,890.8 | 19,935.2 | 36,311.9 | 50.0 | 2,455.7 | 1,416.0 | 0.0 | 168.1 | 374.5 | `bucket calls/req = bucket calls / 60` |
| `std-standalone` h1 bodyless (100) | 4.0 | 0.0 | 32.4 | 707.9 | 3,138.5 | 0.0 | 18.0 | 0.0 | 12.6 | 10.2 | 959.0 | `bucket calls/req = bucket calls / 100` |
| `lean-standalone` h1 handshake cold (25) | 415.0 | 968.4 | 812.0 | 8,313.6 | 16,726.5 | 0.0 | 1,040.5 | 0.0 | 125.0 | 62.0 | 991.1 | `bucket calls/req = bucket calls / 25` |
| `lean-standalone` h2 handshake cold (25) | 250.0 | 662.4 | 1,011.3 | 10,431.6 | 22,107.0 | 0.0 | 1,228.9 | 564.0 | 0.0 | 69.4 | 1,208.1 | `bucket calls/req = bucket calls / 25` |
| `std-standalone` h1 handshake cold (25) | 4.0 | 0.0 | 65.0 | 850.4 | 4,042.8 | 0.0 | 29.4 | 0.0 | 22.4 | 10.7 | 1,000.1 | `bucket calls/req = bucket calls / 25` |
| `lean-standalone` h2 upload (60) | 360.6 | 894.8 | 1,757.0 | 17,403.4 | 32,803.2 | 22.0 | 2,002.0 | 1,485.6 | 1.0 | 157.2 | 370.7 | `bucket calls/req = bucket calls / 60` |
| `lean-standalone` h1 streaming (60) | 273.0 | 475.6 | 397.6 | 4,650.6 | 26,849.0 | 0.0 | 565.1 | 0.0 | 65.2 | 56.3 | 1,150.0 | `bucket calls/req = bucket calls / 60` |
| `lean-standalone` h1 handshake reuse (50) | 251.0 | 448.8 | 379.3 | 4,296.3 | 9,017.9 | 0.0 | 535.3 | 0.0 | 65.2 | 55.0 | 951.0 | `bucket calls/req = bucket calls / 50` |
| `lean-standalone` h2 handshake reuse (50) | 121.0 | 235.7 | 405.0 | 4,310.6 | 8,907.0 | 0.0 | 510.8 | 326.0 | 0.0 | 42.7 | 222.0 | `bucket calls/req = bucket calls / 50` |
| `lean-client-n1` h1 upload (60) | 512.0 | 708.6 | 740.7 | 7,674.1 | 14,365.9 | 22.0 | 845.9 | 0.0 | 67.2 | 120.8 | 967.0 | `bucket calls/req = bucket calls / 60` |
| `lean-client-n1` h2 upload (60) | 353.1 | 888.8 | 1,755.8 | 17,471.2 | 32,869.9 | 22.0 | 1,998.4 | 1,485.4 | 3.0 | 157.6 | 383.5 | `bucket calls/req = bucket calls / 60` |
| `lean-client-n1` h1 streaming (60) | 273.0 | 476.6 | 404.5 | 4,702.8 | 26,928.1 | 0.0 | 566.2 | 0.0 | 67.2 | 51.2 | 1,147.0 | `bucket calls/req = bucket calls / 60` |
| `lean-client-n1` h2 streaming (60) | 284.0 | 1,136.2 | 1,899.4 | 20,091.5 | 36,388.8 | 50.0 | 2,456.1 | 1,421.0 | 4.0 | 160.6 | 363.7 | `bucket calls/req = bucket calls / 60` |
| `lean-client-n1` h1 handshake cold (25) | 415.0 | 969.8 | 817.8 | 8,348.0 | 16,793.4 | 0.0 | 1,041.4 | 0.0 | 125.0 | 80.8 | 991.1 | `bucket calls/req = bucket calls / 25` |
| `lean-client-n1` h1 handshake reuse (50) | 251.0 | 450.0 | 384.7 | 4,345.2 | 9,086.4 | 0.0 | 536.3 | 0.0 | 67.2 | 49.3 | 948.0 | `bucket calls/req = bucket calls / 50` |
| `lean-client-n1` h2 handshake cold (25) | 250.0 | 663.8 | 1,012.3 | 10,484.8 | 22,178.9 | 0.0 | 1,228.6 | 564.0 | 0.0 | 89.8 | 1,208.1 | `bucket calls/req = bucket calls / 25` |
| `lean-client-n1` h2 handshake reuse (50) | 121.0 | 236.4 | 414.6 | 4,367.5 | 8,985.3 | 0.0 | 511.4 | 326.0 | 2.0 | 53.2 | 219.0 | `bucket calls/req = bucket calls / 50` |
| `std-standalone` h1 upload (60) | 4.0 | 0.0 | 102.8 | 1,136.0 | 4,246.1 | 4.0 | 51.0 | 0.0 | 35.9 | 81.3 | 979.0 | `bucket calls/req = bucket calls / 60` |
| `std-standalone` h1 handshake reuse (50) | 4.0 | 0.0 | 35.2 | 708.7 | 3,146.9 | 0.0 | 17.9 | 0.0 | 12.8 | 10.4 | 959.0 | `bucket calls/req = bucket calls / 50` |
| `lean-client-n2` h1 bodyless c8 (80) | 251.0 | 450.7 | 421.2 | 4,540.0 | 9,394.0 | 0.0 | 545.9 | 0.0 | 67.3 | 41.6 | 948.0 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n4` h1 bodyless c8 (80) | 251.0 | 452.6 | 448.1 | 4,700.5 | 9,594.9 | 0.0 | 568.7 | 0.0 | 67.6 | 48.5 | 948.0 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n8` h1 bodyless c8 (80) | 251.0 | 457.3 | 478.7 | 4,959.4 | 9,955.7 | 0.0 | 607.2 | 0.0 | 68.2 | 48.7 | 948.0 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n2` h2 bodyless c8 (80) | 122.2 | 237.6 | 463.8 | 4,639.7 | 9,392.3 | 0.0 | 512.4 | 326.1 | 2.0 | 42.5 | 223.8 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n4` h2 bodyless c8 (80) | 124.6 | 241.1 | 493.7 | 4,907.9 | 9,902.7 | 0.0 | 521.8 | 326.2 | 2.0 | 41.6 | 294.9 | `bucket calls/req = bucket calls / 80` |
| `lean-client-n8` h2 bodyless c8 (80) | 129.5 | 248.3 | 518.2 | 5,305.7 | 10,629.4 | 0.0 | 532.0 | 326.4 | 2.0 | 37.9 | 389.8 | `bucket calls/req = bucket calls / 80` |

Key syscall call counts per request (`calls/req = syscall calls / requests`; `-` means the raw
summary emitted no row for that symbol):

| Profile (requests) | read | write | uv_mutex_lock | uv_mutex_unlock | uv_async_send | uv_timer_start | uv_timer_stop | uv\_\_io_poll | uv\_\_hrtime | uv_run | uv_cond_signal | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless (100) | 3.1 | 3.0 | 123.1 | 123.1 | 33.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 100`; read 308, write 301, mutex 12,310, async 3,302, timer_start 202, io_poll 202 |
| `lean-client-n1` h1 bodyless c8 (80) | 3.1 | 3.0 | 123.4 | 123.4 | 33.1 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 80`; read 248, write 241, mutex 9,869, async 2,649 |
| `lean-client-n1` h2 bodyless c8 (80) | 3.1 | 3.0 | 209.2 | 209.2 | 53.1 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 80`; mutex 16,733, async 4,245, uv\_\_write 160, uv\_\_stream_io 160 |
| `lean-originpool` h2 bodyless (60) | 3.1 | 3.0 | 209.0 | 209.0 | 53.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 60`; mutex 12,540, async 3,180, uv\_\_write 120, uv\_\_stream_io 120 |
| `lean-standalone` h2 bodyless (100) | 3.1 | 3.0 | 209.0 | 209.0 | 53.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 100`; mutex 20,900, async 5,300, uv\_\_write 200, uv\_\_stream_io 200 |
| `lean-standalone` h1 upload (60) | 11.1 | 19.0 | 187.1 | 187.1 | 51.0 | 10.0 | 20.0 | 10.0 | 20.0 | 10.0 | - | `calls/req = syscall calls / 60`; read 668, write 1,141, mutex 11,228, async 3,062, syscall 2,404 |
| `lean-standalone` h2 streaming (60) | 19.1 | 35.0 | 897.0 | 897.0 | 223.0 | 18.0 | 36.0 | 18.0 | 36.0 | 18.0 | - | `calls/req = syscall calls / 60`; read 1,148, write 2,101, mutex 53,820, async 13,380, uv\_\_write 2,040, uv\_\_stream_io 1,080, syscall 4,264 |
| `std-standalone` h1 bodyless (100) | 4.9 | 4.8 | 10.5 | 12.2 | 3.9 | - | - | 6.6 | 14.0 | 6.6 | 5.6 | `calls/req = syscall calls / 100`; read 488, write 481, mutex 1,051, unlock 1,224, async 391, io_poll 661, uv\_\_stream_io 300, uv\_\_write 200 |
| `lean-standalone` h1 handshake cold (25) | 6.5 | 7.0 | 268.2 | 268.2 | 68.0 | 6.2 | 13.4 | 5.2 | 10.3 | 5.2 | 1.0 | `calls/req = syscall calls / 25`; mutex 6,704, async 1,700, timer_start 154, timer_stop 334, io_poll 129, read 162, write 176 |
| `lean-standalone` h2 handshake cold (25) | 11.6 | 12.0 | 483.2 | 483.2 | 120.0 | 9.2 | 19.5 | 8.2 | 16.7 | 8.2 | 1.0 | `calls/req = syscall calls / 25`; mutex 12,081, async 3,000, timer_start 231, timer_stop 488, io_poll 206, read 289, write 301, uv\_\_write 200, uv\_\_stream_io 200 |
| `std-standalone` h1 handshake cold (25) | 9.9 | 9.6 | 24.6 | 27.2 | 8.8 | - | - | 12.9 | 27.1 | 12.9 | 11.4 | `calls/req = syscall calls / 25`; read 247, write 240, mutex 616, unlock 681, async 220, io_poll 322, uv\_\_stream_io 125, uv\_\_write 75 |
| `lean-standalone` h2 upload (60) | 15.6 | 26.4 | 805.3 | 805.3 | 198.4 | 14.4 | 28.9 | 14.4 | 28.9 | 14.4 | - | `calls/req = syscall calls / 60`; read 934, write 1,587, uv_mutex_lock 48,318, uv_async_send 11,902, uv_timer_start 866, uv\_\_io_poll 866 |
| `lean-standalone` h1 streaming (60) | 3.1 | 3.0 | 131.1 | 131.1 | 35.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 60`; read 188, write 181, uv_mutex_lock 7,868, uv_async_send 2,102, uv_timer_start 120, uv\_\_io_poll 120 |
| `lean-standalone` h1 handshake reuse (50) | 3.2 | 3.0 | 123.2 | 123.2 | 33.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 50`; read 158, write 151, uv_mutex_lock 6,158, uv_async_send 1,652, uv_timer_start 100, uv\_\_io_poll 100 |
| `lean-standalone` h2 handshake reuse (50) | 3.2 | 3.0 | 209.0 | 209.0 | 53.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 50`; read 158, write 151, uv_mutex_lock 10,450, uv_async_send 2,650, uv_timer_start 100, uv\_\_io_poll 100 |
| `lean-client-n1` h1 upload (60) | 11.1 | 19.0 | 187.5 | 187.5 | 51.1 | 10.0 | 20.0 | 10.0 | 20.0 | 10.0 | - | `calls/req = syscall calls / 60`; read 668, write 1,141, uv_mutex_lock 11,248, uv_async_send 3,069, uv_timer_start 600, uv\_\_io_poll 600 |
| `lean-client-n1` h2 upload (60) | 15.5 | 26.4 | 803.4 | 803.4 | 198.0 | 14.3 | 28.7 | 14.3 | 28.7 | 14.3 | - | `calls/req = syscall calls / 60`; read 928, write 1,581, uv_mutex_lock 48,202, uv_async_send 11,878, uv_timer_start 861, uv\_\_io_poll 861 |
| `lean-client-n1` h1 streaming (60) | 3.1 | 3.0 | 131.5 | 131.5 | 35.1 | 2.1 | 4.2 | 2.1 | 4.1 | 2.1 | - | `calls/req = syscall calls / 60`; read 188, write 181, uv_mutex_lock 7,892, uv_async_send 2,109, uv_timer_start 124, uv\_\_io_poll 124 |
| `lean-client-n1` h2 streaming (60) | 19.1 | 35.0 | 897.2 | 897.2 | 223.1 | 18.0 | 36.0 | 18.0 | 36.0 | 18.0 | - | `calls/req = syscall calls / 60`; read 1,148, write 2,101, uv_mutex_lock 53,833, uv_async_send 13,385, uv_timer_start 1,080, uv\_\_io_poll 1,080 |
| `lean-client-n1` h1 handshake cold (25) | 6.5 | 7.0 | 268.8 | 268.8 | 68.2 | 6.2 | 13.4 | 5.2 | 10.3 | 5.2 | 1.0 | `calls/req = syscall calls / 25`; read 162, write 176, uv_mutex_lock 6,720, uv_async_send 1,705, uv_timer_start 154, uv\_\_io_poll 129 |
| `lean-client-n1` h1 handshake reuse (50) | 3.2 | 3.0 | 123.6 | 123.6 | 33.2 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 50`; read 158, write 151, uv_mutex_lock 6,178, uv_async_send 1,659, uv_timer_start 100, uv\_\_io_poll 100 |
| `lean-client-n1` h2 handshake cold (25) | 11.4 | 12.0 | 483.8 | 483.8 | 120.2 | 9.0 | 19.0 | 8.0 | 16.0 | 8.0 | 1.0 | `calls/req = syscall calls / 25`; read 284, write 301, uv_mutex_lock 12,094, uv_async_send 3,005, uv_timer_start 225, uv\_\_io_poll 200 |
| `lean-client-n1` h2 handshake reuse (50) | 3.2 | 3.0 | 209.3 | 209.3 | 53.1 | 2.0 | 4.1 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 50`; read 158, write 151, uv_mutex_lock 10,464, uv_async_send 2,655, uv_timer_start 101, uv\_\_io_poll 101 |
| `std-standalone` h1 upload (60) | 12.8 | 20.7 | 33.8 | 35.5 | 12.3 | - | - | 21.5 | 43.2 | 21.5 | 14.0 | `calls/req = syscall calls / 60`; read 769, write 1,242, uv_mutex_lock 2,030, uv_async_send 740, uv\_\_io_poll 1,291 |
| `std-standalone` h1 handshake reuse (50) | 4.9 | 4.8 | 10.4 | 11.9 | 4.0 | - | - | 6.4 | 13.5 | 6.4 | 5.6 | `calls/req = syscall calls / 50`; read 247, write 240, uv_mutex_lock 519, uv_async_send 201, uv\_\_io_poll 319 |
| `lean-client-n2` h1 bodyless c8 (80) | 3.1 | 3.0 | 186.2 | 186.2 | 64.5 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 14,892, uv_mutex_unlock 14,892, uv_async_send 5,156, uv_timer_stop 324, uv\_\_hrtime 320, read 248, write 241, uv\_\_io_poll 160, uv_run 160, uv_timer_start 160 |
| `lean-client-n4` h1 bodyless c8 (80) | 3.1 | 3.0 | 312.9 | 312.9 | 127.7 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 25,032, uv_mutex_unlock 25,032, uv_async_send 10,216, uv_timer_stop 324, uv\_\_hrtime 320, read 248, write 241, uv\_\_io_poll 160, uv_run 160, uv_timer_start 160 |
| `lean-client-n8` h1 bodyless c8 (80) | 3.1 | 3.0 | 571.8 | 571.8 | 256.9 | 2.0 | 4.1 | 2.0 | 4.0 | 2.0 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 45,744, uv_mutex_unlock 45,744, uv_async_send 20,552, uv_timer_stop 330, uv\_\_hrtime 320, read 248, write 241, uv\_\_io_poll 160, uv_run 160, uv_timer_start 160 |
| `lean-client-n2` h2 bodyless c8 (80) | 3.1 | 3.0 | 310.0 | 310.0 | 103.4 | 2.0 | 4.2 | 2.1 | 4.1 | 2.1 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 24,802, uv_mutex_unlock 24,802, uv_async_send 8,269, uv_timer_stop 332, uv\_\_hrtime 328, read 250, write 243, uv\_\_io_poll 165, uv_run 165, uv_timer_start 164 |
| `lean-client-n4` h2 bodyless c8 (80) | 4.4 | 4.3 | 514.4 | 514.4 | 204.6 | 3.4 | 7.0 | 3.5 | 6.8 | 3.5 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 41,150, uv_mutex_unlock 41,150, uv_async_send 16,371, uv_timer_stop 559, uv\_\_hrtime 548, read 355, write 348, uv\_\_io_poll 277, uv_run 277, uv_timer_start 275 |
| `lean-client-n8` h2 bodyless c8 (80) | 5.4 | 5.3 | 926.9 | 926.9 | 410.0 | 4.4 | 9.1 | 4.5 | 8.8 | 4.5 | - | `calls/req = syscall calls / 80`; uv_mutex_lock 74,152, uv_mutex_unlock 74,152, uv_async_send 32,799, uv_timer_stop 725, uv\_\_hrtime 706, read 430, write 423, uv\_\_io_poll 359, uv_run 359, uv_timer_start 352 |

### Blocking-pool attribution

`blocking-pool` is a cross-cutting sub-attribution independent of the 14-bucket partition;
matching symbols keep their own bucket classification (the real `Std_Mutex.atomically` helpers
match the earlier `std_mutex` rule and classify in `io-ref-latch`, while other matching
`BlockingPool`/`spawnBlocking` symbols fall in `runtime-other`); the 14-bucket partition and
sums are unchanged. Only
`Std_Mutex.atomically` helpers specialized at the `LeanIn.Runtime.BlockingPool.take` spec appear
(with `Std_Mutex.atomicallyOnce`/`Std_Condvar.waitUntil` in the same helper cluster on the two
h2 `upload` profiles): native profiles show `17.0-195.3` calls/req and `0.045-0.362%` Ir; all
`std-standalone` profiles are `0.0` calls/req and `0.000%` Ir; interpreted baselines are
`27.3-36.0` calls/req and `0.003-0.007%` Ir. No separate `BlockingPool.submit`,
`BlockingPool.take`, or `spawnBlocking` body self-symbols appear in the client instrumented
window (inlined or under `runtime-other` if any), so blocking-pool hot-path attribution is
small; body-source `openReader`/`next` work is separately measured by the driver wrapper and
the `body-source-reader` bucket. Values are the summarizer's `blocking-pool` aggregate and
`blocking-pool-symbol` rows over the same raw profiles, verified against every raw profile.

| Profile (execution, requests) | blocking-pool calls/req | blocking-pool Ir/req | blocking-pool share | Unit and construction |
| --- | --- | --- | --- | --- |
| interpreted `lean-standalone` h1 `bodyless` c1 (3) | 27.3 | 1060.3 | 0.007% | `calls/req = 82 / 3`; `Ir/req = 3,181 / 3`; `share = blocking-pool Ir / total Ir * 100%` |
| interpreted `lean-standalone` h2 `bodyless` c1 (3) | 36.0 | 1404.0 | 0.003% | `calls/req = 108 / 3`; `Ir/req = 4,212 / 3`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h1 `bodyless` c8 (80) | 21.0 | 1152.8 | 0.143% | `calls/req = 1,682 / 80`; `Ir/req = 92,222 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h2 `bodyless` c8 (80) | 31.0 | 1521.0 | 0.186% | `calls/req = 2,480 / 80`; `Ir/req = 121,680 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-originpool` h2 `bodyless` c1 (60) | 31.0 | 1521.0 | 0.187% | `calls/req = 1,860 / 60`; `Ir/req = 91,260 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h1 `bodyless` c1 (100) | 17.0 | 936.4 | 0.117% | `calls/req = 1,702 / 100`; `Ir/req = 93,642 / 100`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h1 `upload` c1 (60) | 17.0 | 937.4 | 0.075% | `calls/req = 1,022 / 60`; `Ir/req = 56,242 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h2 `bodyless` c1 (100) | 27.0 | 1305.0 | 0.161% | `calls/req = 2,700 / 100`; `Ir/req = 130,500 / 100`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h2 `streaming` c1 (60) | 137.0 | 6252.0 | 0.188% | `calls/req = 8,220 / 60`; `Ir/req = 375,120 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `std-standalone` h1 `bodyless` c1 (100) | 0.0 | 0.0 | 0.000% | `calls/req = 0 / 100`; `Ir/req = 0 / 100`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h1 `handshake` cold c1 (25) | 31.0 | 1786.0 | 0.122% | `calls/req = 775 / 25`; `Ir/req = 44,650 / 25`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h2 `handshake` cold c1 (25) | 56.0 | 2677.0 | 0.133% | `calls/req = 1,400 / 25`; `Ir/req = 66,925 / 25`; `share = blocking-pool Ir / total Ir * 100%` |
| `std-standalone` h1 `handshake` cold c1 (25) | 0.0 | 0.0 | 0.000% | `calls/req = 0 / 25`; `Ir/req = 0 / 25`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h1 `handshake` cold c1 (25) | 31.0 | 1786.0 | 0.121% | `calls/req = 775 / 25`; `Ir/req = 44,650 / 25`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h1 `handshake` reuse c1 (50) | 21.0 | 1153.8 | 0.143% | `calls/req = 1,052 / 50`; `Ir/req = 57,692 / 50`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h1 `streaming` c1 (60) | 21.0 | 1153.4 | 0.055% | `calls/req = 1,262 / 60`; `Ir/req = 69,202 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h1 `upload` c1 (60) | 21.0 | 1153.4 | 0.091% | `calls/req = 1,262 / 60`; `Ir/req = 69,202 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h2 `handshake` cold c1 (25) | 56.0 | 2677.0 | 0.132% | `calls/req = 1,400 / 25`; `Ir/req = 66,925 / 25`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h2 `handshake` reuse c1 (50) | 31.0 | 1521.0 | 0.187% | `calls/req = 1,550 / 50`; `Ir/req = 76,050 / 50`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h2 `streaming` c1 (60) | 144.0 | 6613.0 | 0.198% | `calls/req = 8,640 / 60`; `Ir/req = 396,780 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n1` h2 `upload` c1 (60) | 195.3 | 10977.4 | 0.362% | `calls/req = 11,718 / 60`; `Ir/req = 658,646 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h1 `handshake` reuse c1 (50) | 17.0 | 937.8 | 0.117% | `calls/req = 852 / 50`; `Ir/req = 46,892 / 50`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h1 `streaming` c1 (60) | 17.0 | 937.4 | 0.045% | `calls/req = 1,022 / 60`; `Ir/req = 56,242 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h2 `handshake` reuse c1 (50) | 27.0 | 1305.0 | 0.162% | `calls/req = 1,350 / 50`; `Ir/req = 65,250 / 50`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-standalone` h2 `upload` c1 (60) | 191.5 | 10762.3 | 0.356% | `calls/req = 11,488 / 60`; `Ir/req = 645,736 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `std-standalone` h1 `handshake` reuse c1 (50) | 0.0 | 0.0 | 0.000% | `calls/req = 0 / 50`; `Ir/req = 0 / 50`; `share = blocking-pool Ir / total Ir * 100%` |
| `std-standalone` h1 `upload` c1 (60) | 0.0 | 0.0 | 0.000% | `calls/req = 0 / 60`; `Ir/req = 0 / 60`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n2` h1 `bodyless` c8 (80) | 21.1 | 1,154.5 | 0.137% | `calls/req = 1,684 / 80`; `Ir/req = 92,364 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n4` h1 `bodyless` c8 (80) | 21.1 | 1,158.1 | 0.129% | `calls/req = 1,688 / 80`; `Ir/req = 92,648 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n8` h1 `bodyless` c8 (80) | 21.2 | 1,165.2 | 0.117% | `calls/req = 1,696 / 80`; `Ir/req = 93,216 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n2` h2 `bodyless` c8 (80) | 31.0 | 1,521.9 | 0.176% | `calls/req = 2,482 / 80`; `Ir/req = 121,754 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n4` h2 `bodyless` c8 (80) | 31.1 | 1,523.8 | 0.159% | `calls/req = 2,486 / 80`; `Ir/req = 121,902 / 80`; `share = blocking-pool Ir / total Ir * 100%` |
| `lean-client-n8` h2 `bodyless` c8 (80) | 31.2 | 1,527.5 | 0.135% | `calls/req = 2,494 / 80`; `Ir/req = 122,198 / 80`; `share = blocking-pool Ir / total Ir * 100%` |

### Per-surface comparison

Native timing and callgrind attribution for the client surfaces on the same peer; the callgrind
column is the matching native profile row (the n1 bodyless profiles are concurrency 8, while
timing rows are c1 unless noted; campaign 3 n1 upload/streaming/handshake profiles are c1 and
their rows state the request count; campaign 4 n2/n4/n8 bodyless profiles are concurrency 8
matching their timing rows). `CPU/req = window_cpu_s * 1e6 / completed`.

| Surface / arm | Protocol | Timing row | req/s | p50 (us) | CPU/req (us) | callgrind Ir/req | alloc calls/req | refcount calls/req | pinned calls/req | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` | h1 | bodyless c1 mc1 | 7,055.000 | 122.674 | 124.0 | 800,934.2 | 8,991.6 | 4,292.6 | 448.4 | timing: `CPU/req = 0.700 * 1e6 / 5,644`; callgrind: stand h1 bodyless 100 requests, `Ir/req = 80,093,415 / 100` |
| `lean-standalone` | h2 | bodyless c1 mc1 m8 | 4,705.000 | 208.537 | 201.9 | 811,689.5 | 8,886.9 | 4,302.8 | 235.3 | timing: `CPU/req = 0.760 * 1e6 / 3,764`; callgrind: stand h2 bodyless 100 requests |
| `lean-client-n1` | h1 | bodyless c1 mc1 | 6,908.750 | 126.110 | 132.1 | 806,770.6 | 9,061.6 | 4,339.2 | 449.2 | timing c1; callgrind is n1 h1 bodyless c8 profile (80 requests), `806,770.6 = 64,541,649 / 80` |
| `lean-client-n1` | h2 | bodyless c1 mc1 m8 | 4,516.250 | 204.700 | 207.6 | 816,241.3 | 8,958.5 | 4,358.7 | 235.9 | timing c1; callgrind is n1 h2 bodyless c8 profile (80 requests), `816,241.3 = 65,299,308 / 80` |
| `lean-client-n2` | h1 | bodyless c8 m1, CPUs 25-28 | 11,917.500 | 142.081 | 137.4 | 843,383.9 | 9,394.0 | 4,540.0 | 450.7 | timing: `CPU/req = 1.310 * 1e6 / 9,534`; callgrind campaign 4: `Ir/req = 67,470,710 / 80`; alloc calls/req = `751,520 / 80`; refcount calls/req = `363,200 / 80`; pinned calls/req = `36,053 / 80` |
| `lean-client-n2` | h2 | bodyless c8 m8, CPUs 25-28 | 8,426.250 | 210.922 | 206.2 | 863,707.3 | 9,392.3 | 4,639.7 | 237.6 | timing: `CPU/req = 1.390 * 1e6 / 6,741`; callgrind campaign 4: `Ir/req = 69,096,586 / 80`; alloc calls/req = `751,381 / 80`; refcount calls/req = `371,177 / 80`; pinned calls/req = `19,010 / 80` |
| `lean-client-n4` | h1 | bodyless c8 m1, CPUs 25-28 | 19,465.000 | 178.320 | 167.0 | 896,749.2 | 9,594.9 | 4,700.5 | 452.6 | timing: `CPU/req = 2.600 * 1e6 / 15,572`; callgrind campaign 4: `Ir/req = 71,739,934 / 80`; alloc calls/req = `767,589 / 80`; refcount calls/req = `376,041 / 80`; pinned calls/req = `36,209 / 80`; single-CPU campaign 1 row was 7,510.000 req/s |
| `lean-client-n4` | h2 | bodyless c8 m8, CPUs 25-28 | 14,472.500 | 261.599 | 235.8 | 959,073.6 | 9,902.7 | 4,907.9 | 241.1 | timing: `CPU/req = 2.730 * 1e6 / 11,578`; callgrind campaign 4: `Ir/req = 76,725,886 / 80`; alloc calls/req = `792,215 / 80`; refcount calls/req = `392,631 / 80`; pinned calls/req = `19,288 / 80`; single-CPU campaign 1 row was 5,596.250 req/s |
| `lean-client-n8` | h1 | bodyless c8 m1, CPUs 25-28 | 17,207.500 | 409.060 | 188.9 | 998,079.9 | 9,955.7 | 4,959.4 | 457.3 | timing: `CPU/req = 2.600 * 1e6 / 13,766`; callgrind campaign 4: `Ir/req = 79,846,395 / 80`; alloc calls/req = `796,454 / 80`; refcount calls/req = `396,755 / 80`; pinned calls/req = `36,584 / 80`; single-CPU campaign 1 row was 7,267.500 req/s |
| `lean-client-n8` | h2 | bodyless c8 m8, CPUs 25-28 | 13,755.000 | 546.853 | 265.4 | 1,132,563.5 | 10,629.4 | 5,305.7 | 248.3 | timing: `CPU/req = 2.920 * 1e6 / 11,004`; callgrind campaign 4: `Ir/req = 90,605,077 / 80`; alloc calls/req = `850,350 / 80`; refcount calls/req = `424,453 / 80`; pinned calls/req = `19,865 / 80`; single-CPU campaign 1 row was 5,491.250 req/s |
| `lean-originpool` | h1 | bodyless c8 mc1 | 8,130.000 | 964.396 | 116.9 | not profiled | not profiled | not profiled | not profiled | timing: `CPU/req = 0.760 * 1e6 / 6,504`; callgrind selection profiled originpool h2 only |
| `lean-originpool` | h2 | bodyless c8 mc1 m8 | 5,210.000 | 1,382.532 | 172.7 | 812,226.7 | 8,947.9 | 4,365.1 | 235.6 | timing: `CPU/req = 0.720 * 1e6 / 4,168`; callgrind: origin h2 bodyless 60 requests, `Ir/req = 48,733,600 / 60` |
| `std-standalone` | h1 | bodyless c1 mc1 | 4,871.250 | 202.786 | 195.0 | 309,749.2 | 3,138.5 | 707.9 | 0.0 | timing: `CPU/req = 0.760 * 1e6 / 3,897`; callgrind: std h1 bodyless 100 requests, `Ir/req = 30,974,921 / 100` |
| `std-standalone` | h1 | bodyless c8 mc1 | 4,430.000 | 1,593.223 | 206.0 | 309,749.2 | 3,138.5 | 707.9 | 0.0 | timing: `CPU/req = 0.730 * 1e6 / 3,544`; callgrind is the c1 profile row |
| `lean-client-n1` | h1 | h1 `upload` c1 mc1 | 3,377.500 | 253.153 | 236.9 | 1,267,217.4 | 14,365.9 | 7,674.1 | 708.6 | timing: `CPU/req = 0.640 * 1e6 / 2,702`; callgrind: `Ir/req = 76,033,041 / 60` |
| `lean-client-n1` | h2 | h2 `upload` c1 mc1 m8 | 1,212.500 | 751.091 | 721.6 | 3,033,842.3 | 32,869.9 | 17,471.2 | 888.8 | timing: `CPU/req = 0.700 * 1e6 / 970`; callgrind: `Ir/req = 182,030,539 / 60` |
| `lean-client-n1` | h1 | h1 `streaming` c1 mc1 | 1,672.500 | 389.743 | 306.4 | 2,091,589.4 | 26,928.1 | 4,702.8 | 476.6 | timing: `CPU/req = 0.410 * 1e6 / 1,338`; callgrind: `Ir/req = 125,495,367 / 60` |
| `lean-client-n1` | h2 | h2 `streaming` c1 mc1 m8 | 955.000 | 901.066 | 811.5 | 3,346,910.2 | 36,388.8 | 20,091.5 | 1,136.2 | timing: `CPU/req = 0.620 * 1e6 / 764`; callgrind: `Ir/req = 200,814,614 / 60` |
| `lean-client-n1` | h1 | h1 `handshake` cold c1 mc1 | 1,820.000 | 447.101 | 405.2 | 1,472,795.6 | 16,793.4 | 8,348.0 | 969.8 | timing: `CPU/req = 0.590 * 1e6 / 1,456`; callgrind: `Ir/req = 36,819,891 / 25` |
| `lean-client-n1` | h1 | h1 `handshake` reuse c1 mc1 | 5,233.750 | 154.233 | 152.9 | 808,970.2 | 9,086.4 | 4,345.2 | 450.0 | timing: `CPU/req = 0.640 * 1e6 / 4,187`; callgrind: `Ir/req = 40,448,509 / 50` |
| `lean-client-n1` | h2 | h2 `handshake` cold c1 mc1 m8 | 1,428.750 | 572.871 | 516.2 | 2,022,660.0 | 22,178.9 | 10,484.8 | 663.8 | timing: `CPU/req = 0.590 * 1e6 / 1,143`; callgrind: `Ir/req = 50,566,499 / 25` |
| `lean-client-n1` | h2 | h2 `handshake` reuse c1 mc1 m8 | 3,796.250 | 225.520 | 217.3 | 814,676.1 | 8,985.3 | 4,367.5 | 236.4 | timing: `CPU/req = 0.660 * 1e6 / 3,037`; callgrind: `Ir/req = 40,733,805 / 50` |
| `std-standalone` | h1 | h1 `upload` c1 mc1 | 25.000 | 41,871.877 | 1000.0 | 448,835.2 | 4,246.1 | 1,136.0 | 0.0 | timing: `CPU/req = 0.020 * 1e6 / 20`; callgrind: `Ir/req = 26,930,111 / 60` |
| `lean-standalone` | h1 | h1 `streaming` c1 mc1 | 4,580.000 | 200.171 | 204.7 | 2,083,072.9 | 26,849.0 | 4,650.6 | 475.6 | timing: `CPU/req = 0.750 * 1e6 / 3,664`; callgrind: `Ir/req = 124,984,373 / 60` |

`TransportStd` executes `2.6x` fewer instructions per request than LeanIn h1 `bodyless`
(`800,934.2 / 309,749.2 = 2.6`) and has fewer alloc calls/req (`3,138.5` versus `8,991.6`),
refcount calls/req (`707.9` versus `4,292.6`), pinned calls/req (`0.0` versus `448.4`), and
awaited calls/req (`4.0` versus `251.0`), with `http-protocol` at `23.5%` of its Ir versus
`9.0%` for `lean-standalone` h1. Its wall CPU/request is nevertheless higher (`~195` us versus
`~124` us for `lean-standalone` h1 c1: `0.760 / 3,897` versus `0.700 / 5,644`). Instruction
count and CPU time are not proportional, TransportStd uses a single serialized connection, and
no production fix is claimed from this comparison; the `Ir` counts explain where the client
instructions go, while the timing rows give wall-clock CPU and latency.

Campaign 3 adds the non-bodyless surface comparisons. `lean-client-n1` `upload` is close to
`lean-standalone` `upload` in callgrind Ir/req (`1,267,217.4` versus `1,256,194.2` h1;
`3,033,842.3` versus `3,023,905.1` h2) and in h1 timing (`3,377.5` versus `3,346.25` req/s),
while its h2 timing is lower (`1,212.5` versus `1,416.25` req/s) despite matching instruction
counts. `lean-client-n1` `streaming` likewise matches `lean-standalone` `streaming` in
Ir/req (`2,091,589.4` versus `2,083,072.9` h1; `3,346,910.2` versus `3,334,259.5` h2), but its
single-worker timing is lower (`1,672.5` versus `4,580` req/s h1, p50 `389.7` versus `200.2`
us, CPU/req `306.4` versus `204.7` us; `955` versus `1,307.5` req/s h2, p50 `901.1` versus
`686.1` us), so the h1 h2 streaming timing gap is not explained by instruction count alone.
`std-standalone` h1 `upload` is `448,835.2` Ir/req (`1.45x` its `309,749.2` bodyless row) with
`alloc calls/req` `4,246.1` versus `3,138.5` and `body-source-reader` `1,594.0` versus `0.0`;
its timing p50 `41,871.9` us over only `20` completed requests is an observed wall-time gap
whose cause is not isolated by these rows and is recorded as a limitation. No production fix is
claimed from these comparisons.

Campaign 4 fills the `n2`/`n4`/`n8` instruction columns with 80-request native profiles at
concurrency 8. `lean-client-n2` records `843,383.9` h1 / `863,707.3` h2 Ir/req; `n4` records
`896,749.2` h1 / `959,073.6` h2; `n8` records `998,079.9` h1 / `1,132,563.5` h2. Relative to
the concurrency-8 `n1` profiles, `n4` uses `896,749.2 / 806,770.6 = 1.11x` h1 and
`959,073.6 / 816,241.3 = 1.18x` h2 Ir/req (and versus `lean-standalone` c1 bodyless
`896,749.2 / 800,934.2 = 1.12x` h1 / `959,073.6 / 811,689.5 = 1.18x` h2), while its timing
rows reach `19,465.000 / 6,908.750 = 2.8x` h1 and `14,472.500 / 4,516.250 = 3.2x` h2 the
single-worker `n1` req/s under CPUs `25-28`; `n8` records `998,079.9 / 896,749.2 = 1.11x` h1
and `1,132,563.5 / 959,073.6 = 1.18x` h2 the `n4` Ir/req while its timing throughput is
`17,207.500 / 19,465.000 = 0.88x` h1 and `13,755.000 / 14,472.500 = 0.95x` h2 of `n4` under
the 4-core quota. The higher `n4`/`n8` Ir/req appears in `runtime-other` (`300,903.0` /
`362,970.1` Ir/req for `n4` h1/h2 versus `277,433.8` / `329,899.2` for `n1`), refcount-mark,
and system shares; these are recorded measurements and no causal claim is made.

### Explanation of the per-request floor and concurrency behavior

The `~1.0-1.5` ms per-request floor in the focused client harness and historical interpreted
rows is largely the Lean IR interpreter's service time per request. The interpreted profiles
attribute `92.6%` (h1) and `91.4%` (h2) of Ir to `runtime-other` with the interpreter's
`eval_body`/`call`/`eval_expr` at the top, and show `15,668,281.7` h1 / `41,114,127.0` h2
Ir/req. Native compilation removes that interpreter frame (`800,934.2` h1 / `811,689.5` h2
Ir/req, `19.6x`/`50.6x` fewer Ir) and moves timing to `122.7` us h1 / `208.5` us h2 p50 at
single-worker `7,055`/`4,705` req/s. The interpreted timing rows (`846.25` h1 / `493.75` h2
req/s, `1,129.8`/`1,922.6` us p50) confirm that the floor follows execution mode, not a
client network or protocol limit.

A native single-worker client is CPU-bound on one owner lane at `~124` us h1 and `~202` us h2
of client CPU per request (`window_cpu_s * 1e6 / completed`), with `window_cpu_s / wall_s` at
`0.87-0.96` for the single-worker rows. Offered concurrency queues on that lane: for h2
`lean-standalone` c1 -> c8 -> c32 throughput is `4,705` -> `5,540` -> `5,240` req/s (roughly
flat, `+17.8%` at c8 and `-5.4%` at c32) while p50 rises `208.5` -> `1,400.2` -> `6,188.1` us;
`m=8` streams do not add throughput on one worker because all stream work shares the same owner
lane. For h1, `c1` -> `c8` (`maxConnections=1`) moves `7,055` -> `7,957.5` req/s with p50
`122.7` -> `944.3` us; `maxConnections=4` at c8 raises throughput to `10,793.75` req/s
(`+35.6%` over `mc1`) and lowers p50 to `754.6` us, consistent with less waiting on the one
connection queue while the same owner lane remains the CPU bound. Multi-worker lanes do scale
under the 4-core quota: `n2` -> `n4` reaches `11,917.5` -> `19,465` req/s h1 and `8,426.25` ->
`14,472.5` req/s h2, while `n8` is lower (`17,207.5` h1 / `13,755` h2) under the 4-core cap
(`13,631.25` vs `14,237.5` h2 at c32). Campaign 1's single-CPU pinning produced no `n4`/`n8`
scaling (`7,510`/`7,267.5` h1 and `5,596.25`/`5,491.25` h2). The remaining gap to Node and hyper
is real native per-request cost rather than interpreter overhead: the single-worker native h1
client is `3.1x` slower than Node h1 default (`21,904 / 7,055`), `6.0x` slower than Node h1
mc4 (`42,199 / 7,055`), and `7.7x` slower than `hyper-h1-single` default (`54,263 / 7,055`);
the `n4` h1 client (`19,465` req/s) is `1.1x` below Node default, `2.2x` below Node mc4, and
`7.9x` below `hyper-h1-single` mc4 (`153,949`); on h2, `n4` (`14,472.5`) is `4.4x` below
Node-H2 c32 (`64,166`) and `10.2x` below `hyper-h2-single` c32 (`148,217`). These ratios are
same-session workstation compare rows and include shared-host noise; they show the remaining
gap is in the native client path (allocations, refcounts, stream dispatch, awaited operations,
and connection setup), not in the interpreter.

### Ranked fix candidates

Ranked by expected impact and risk from the recorded evidence; these are candidates only, not
implemented in this change.

| Rank | Candidate | Expected impact | Risk | Evidence anchors |
| --- | --- | --- | --- | --- |
| 1 | Move client benchmark rows to native compiled drivers and separate in-window CPU from startup | Measurement validity: native `lean-standalone` c1 is `15,668,281.7` interpreted h1 `bodyless` Ir/req / `800,934.2` native h1 `bodyless` Ir/req = `19.6x` fewer Ir/req (`41,114,127.0` interpreted h2 `bodyless` Ir/req / `811,689.5` native h2 `bodyless` Ir/req = `50.6x` h2), `3,346.250` native h1 `upload` c1 req/s / `92.500` interpreted h1 `upload` c1 req/s = `36.2x` faster throughput, and timing p50 drops from `1,129.841` us interpreted h1 `bodyless` c1 (`1,129.841` interpreted us / `122.674` native us = `9.2x`) to `122.674` us native h1 and from `1,922.560` us interpreted h2 `bodyless` c1 (`1,922.560` interpreted us / `208.537` native us = `9.2x`) to `208.537` us native h2; fixes baseline claims that otherwise attribute interpreter time to the client | Low | Execution-mode tables above; native `pre_window_cpu_s` `0.14-0.21` s (campaign rows) vs interpreted `~1.88-2.09` s; compare `client_cpu_s` `2.8-6.1` s; `--native` drivers and `execution=interpreted\|native` metadata |
| 2 | Cut per-request Lean allocations and refcounts in the client/Http path (records, closures, arrays, Join/latch cells; header parse/encode `isCrlfAt`/`repeat` loops) | `alloc` + `refcount-mark` are `17.4% + 25.6% = 43.0%` of native h1 `bodyless` Ir (`13,905,225 / 80,093,415 = 17.4%` alloc, `20,495,715 / 80,093,415 = 25.6%` refcount-mark), with `8,991.6 = 899,163 / 100` alloc calls/req and `4,292.6 = 429,255 / 100` refcount calls/req; streaming reaches `36,311.9 = 2,178,712 / 60` alloc calls/req and `19,935.2 = 1,196,110 / 60` refcount calls/req; `http-protocol` is `72,061.5 = 7,206,148 / 100` Ir/req h1, with `isCrlfAt` `15,922.0 = 1,592,200 / 100` Ir/req and `repeat` helpers `26,775.0 = (1,064,400 + 955,200 + 657,900) / 100` Ir/req in std; high impact on all workloads | Medium | Native summary/bucket tables; top-symbol table (`lean_dec_ref_cold`, `lean_mark_mt`, `mi_free`, `lean_alloc_small_object_core`, `isCrlfAt`, `repeat`); `Http/Wire.lean` parse/encode symbols |
| 3 | Client direct/compiled raw-leaf/coalesced-write fast path mirroring serving fast paths, reducing awaited raw send/recv `PinnedEntry`/stop, `IO.Ref`/latch, machine-cell, and uv mutex/async/timer operations | The wait/control buckets sum to `7,444,737 / 80,093,415 = 9.3%` of h1 `bodyless` Ir (`awaited 1,202,100 / 80,093,415 = 1.50% + pinned/stop 2,408,352 / 80,093,415 = 3.01% + io-ref 996,230 / 80,093,415 = 1.24% + machine-cell 2,268,483 / 80,093,415 = 2.83% + h1-pool 415,376 / 80,093,415 = 0.52% + driver 154,196 / 80,093,415 = 0.19%`), and h2 wait/control is `5,032,338 / 81,168,953 = 6.20%` or `7,281,936 / 81,168,953 = 8.97%` with stream-dispatch `2,249,598 / 81,168,953 = 2.77%`; mutex locks are `123.1 = 12,310 / 100` h1 and `209.0 = 20,900 / 100` h2 per request, streaming `897.0 = 53,820 / 60` mutex locks and `18.0 = 1,080 / 60` timer starts per request; moderate bodyless, high streaming/subscription impact; preserves flow control, ordering, cancel, and #211 semantics | Medium/High | `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:384-414` (`PinnedEntry`), `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:419-451` (`Latch`/`IO.Ref`/`Join.onReady`), `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:494-495` (`newStopTask`); `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:300-331` (`runPinnedMachine`/`recvWithMachine`/`recvWith?`), `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:533-700` (`openReader`/`pullNext`/event actions); bucket/syscall tables above |
| 4 | Streaming and subscription pull fast path (batch/coalesce response pulls, reduce per-pull allocation and dispatch) | 8 pulls per request dominate: `h2_pull_p50` `608.3` us vs `h2_open_p50` `66.4` us (`608,278 / 66,366 = 9.2x`); `Ir/req` `3,334,259.5 = 200,055,570 / 60` vs `811,689.5 = 81,168,953 / 100` bodyless (difference `+2,522,570.0`); `36,311.9 = 2,178,712 / 60` alloc calls/req; streaming/subscription `1,307.5`/`1,347.5` req/s; high impact on streaming, subscription, and duplex | Medium/High | Streaming stage/source timing and profile rows; `stream-dispatch` bucket `91,968.9 = 5,518,134 / 60` Ir/req / `1,416.0 = 84,960 / 60` calls/req; `body-source-reader` `6,632.0 = 397,920 / 60` Ir/req; `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:533-700` `openReader`/`pullNext` |
| 5 | Connection setup cold path (reuse setup artifacts, avoid repeated connection/session bookkeeping, HPACK/header initialization) | Cold `handshake` adds `1,466,734.5` h1 `handshake` cold Ir/req - `800,934.2` h1 `bodyless` Ir/req = `+665,800.3` h1 Ir/req, `2,014,353.3` h2 `handshake` cold Ir/req - `811,689.5` h2 `bodyless` Ir/req = `+1,202,663.8` h2 Ir/req, and `403,096.8` std h1 `handshake` cold Ir/req - `309,749.2` std h1 `bodyless` Ir/req = `+93,347.6` std Ir/req (campaign 3 `lean-client-n1` adds `1,472,795.6` h1 `handshake` cold Ir/req - `808,970.2` h1 `handshake` reuse Ir/req = `+663,825.4` n1 h1 Ir/req and `2,022,660.0` h2 `handshake` cold Ir/req - `814,676.1` h2 `handshake` reuse Ir/req = `+1,207,983.9` n1 h2 Ir/req), and `299.2` h1 cold us/req - `120.6` h1 reuse us/req = `178.6` h1 us/req, `363.9` h2 cold us/req - `196.7` h2 reuse us/req = `167.2` h2 us/req, `377.6` std h1 cold us/req - `188.0` std h1 reuse us/req = `189.6` std us/req, `405.2` n1 h1 cold us/req - `152.9` n1 h1 reuse us/req = `252.3` n1 h1 us/req, `516.2` n1 h2 cold us/req - `217.3` n1 h2 reuse us/req = `298.9` n1 h2 us/req client CPU; throughput penalty `7,775.000` h1 `handshake` reuse req/s / `2,966.250` h1 `handshake` cold req/s = `2.6x` (`lean-standalone` c1), `4,830.000` h2 `handshake` reuse req/s / `2,301.250` h2 `handshake` cold req/s = `2.1x` (`lean-standalone` c1), `5,185.000` std h1 `handshake` reuse req/s / `2,482.500` std h1 `handshake` cold req/s = `2.1x`, `5,233.750` `lean-client-n1` h1 `handshake` reuse req/s / `1,820.000` `lean-client-n1` h1 `handshake` cold req/s = `2.9x`, `3,796.250` `lean-client-n1` h2 `handshake` reuse req/s / `1,428.750` `lean-client-n1` h2 `handshake` cold req/s = `2.7x`; high impact on handshake/cold workloads | Medium | Handshake cold/reuse timing and callgrind tables; `stand-h2-handshake-cold` top HPACK loop symbol; compare cold/reuse rows |
| 6 | H1 pool/`maxConnections` tuning and multi-worker defaults | `h1-pool-queue` is only `415,376` h1 `bodyless` Ir / `80,093,415` total h1 `bodyless` Ir = `0.5%` of h1 `bodyless` Ir, but `maxConnections=4` at c8 improves single-lane throughput `(10,793.750` h1 `bodyless` c8 `maxConnections=4` req/s - `7,957.500` h1 `bodyless` c8 `maxConnections=1` req/s) / `7,957.500` h1 `bodyless` c8 `maxConnections=1` req/s = `35.6%` (`7,957.5` -> `10,793.75` req/s) and lowers p50 `944.3` h1 `bodyless` c8 `maxConnections=1` us - `754.6` h1 `bodyless` c8 `maxConnections=4` us = `189.7` us; `n4` lanes reach `19,465` h1 / `14,472.5` h2 under the 4-core quota (`19,465.000` `lean-client-n4` h1 `bodyless` c8 timing req/s / `6,908.750` `lean-client-n1` h1 `bodyless` c1 timing req/s = `2.8x` h1, and `14,472.500` `lean-client-n4` h2 `bodyless` c8 timing req/s / `4,516.250` `lean-client-n1` h2 `bodyless` c1 timing req/s = `3.2x` h2), with measured `n4` Ir/req `896,749.2` h1 / `959,073.6` h2 vs `n1` c8 `806,770.6` / `816,241.3` (`896,749.2` `lean-client-n4` h1 `bodyless` c8 Ir/req / `806,770.6` `lean-client-n1` h1 `bodyless` c8 Ir/req = `1.11x` h1; `959,073.6` `lean-client-n4` h2 `bodyless` c8 Ir/req / `816,241.3` `lean-client-n1` h2 `bodyless` c8 Ir/req = `1.18x` h2); `n8` is quota-limited (`17,207.500` `lean-client-n8` h1 `bodyless` c8 timing req/s / `19,465.000` `lean-client-n4` h1 `bodyless` c8 timing req/s = `0.88x` h1; `13,755.000` `lean-client-n8` h2 `bodyless` c8 timing req/s / `14,472.500` `lean-client-n4` h2 `bodyless` c8 timing req/s = `0.95x` h2) | Low/Medium | Native timing campaign 1/2 tables; campaign 4 native profiles and per-surface rows; compare h1 `default`/`1`/`4` rows; `packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:171-210` (lane queue/wake), `packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:243-304` (acquire/queue); caller/benchmark configuration guidance |
| 7 | Smaller: reduce driver request construction and schedule-wait overhead in benchmark drivers | `driver-schedule-wait` is `154,196 / 80,093,415 = 0.2%` of h1 bodyless Ir; not a production lever, included only to keep driver overhead distinct from client work | Low | Native bucket table; `driver-schedule-wait` calls/req `36.6 = 3,665 / 100` h1 / `39.2 = 3,917 / 100` h2; benchmark driver templates under `bench/scripts/` |

### LeanIn upstream asks coordinated with #261 A/B

These are upstream requests, not changes in this report; no private patch or LeanIn version
change is included, and the coordinate anchor is LeanIn `v0.26.1` (`9d091e61...`) with the
#261 A/B work:

- #261 A was adopted in `v0.26.1` and already cut the server raw-take Ir; the deferred #261 B
  remains open. Coordinate the client asks with the B part rather than forking the pin.
- Ask for fewer and cheaper awaited raw-op stop-item, `Latch`, `IO.Ref`, and machine-cell
  allocations per awaited send/recv and per response pull, and for fewer uv mutex/async/timer
  operations on those paths (recorded `123.1`/`209.0` mutex locks per request on h1/h2
  bodyless, `897.0` mutex locks and `18.0` timer starts per request in streaming, and the
  `awaited-send-recv`, `pinned-entry-stop-item`, `io-ref-latch`, `machine-cell-join` buckets).
- Ask for reusable per-connection wait registration and a timer-free short-IO path for
  short-lived awaited sends/recvs and response pulls.
- Ask for an owner-lane direct compiled send/recv path or borrowed buffer view that avoids
  per-request machine/stop allocations while preserving the existing LeanIn owner-lane, stop,
  close, and abort semantics (#217, #224, #233, #254).
- Fix the known #211 HTTP/2 duplex receive-cancellation race before any duplex performance
  work; the focused client harness already records the #211 finding, and the investigation
  driver keeps n4/n8 duplex excluded and refuses to mask the race. The observed stable-arm
  `unexpectedFrame(data 121)` row is recorded as a limitation, not a performance result.

### Limits, residual uncertainty, and cadence

- Rows are workstation development-loop measurements on a shared host (`guanyin`), with load
  `8.6-12.1` for timing/profiles and `6.9-16.2` for compare, one round per row (no paired
  median), and short `0.8-1.0` s timing windows. No reference-instance rows are recorded here;
  the focused client harness's canonical pre-optimization reference baseline remains pending and
  outside this investigation. Values are recorded, never asserted.
- `client_cpu_s` in the compare rows includes process startup and driver elaboration (Node and
  hyper have small startup; interpreted LeanIn shows `~2.0-2.3` s pre-window CPU and
  `client_cpu_s` `2.8-6.1` s over about `1.2` s wall) and must not be treated as per-request
  CPU. The scope reports `nproc=4` and `CPUQuota=400%` caps total CPU at 4 cores, which limits
  `n8` and multi-worker scaling; campaign 1 pinned all `n4`/`n8` client rows to one CPU and
  did not scale, while campaign 2 corrected client CPUs to `25-28`.
- Callgrind `Ir` is instruction attribution, not wall-clock timing; valgrind perturbs
  execution. Interpreted profiles used only `3` requests (interpreter dominance was stable
  across those requests), native profiles used `25-100` requests, and the gated window excludes
  process startup/shutdown and warmup. The callgrind buckets use a fixed first-match symbol
  classifier: `runtime-other` includes Lean runtime and LeanIn helpers not matched by earlier
  buckets, `other` is unclassified, every symbol is classified exactly once, and the
  interpreted `http-protocol` bucket is `0.0` because interpreter symbols land in
  `runtime-other`.
- The investigation drivers construct the client with `Controls.withoutStop`; production stop,
  deadline, and cancel paths may add per-request cost not measured here. `TransportStd` exposes
  no streaming, duplex, subscription, or per-worker route, so those rows are absent by surface
  definition. H1 body-read cost inside `run` is not publicly separable; h2 `openStream` and
  `pullNext` stages are measured through the public handle. Metered executor rows add per-item
  clock/lock overhead and are diagnostic only, never headline throughput.
- H2 `upload` at concurrency 8 produced no driver row in the timed attempt (empty stdout and
  stderr) and remains an unverified limitation, not a pass. The stable-arm h2 `duplex` timing
  row hit the known #211 `unexpectedFrame(data 121)` race in one campaign row despite an earlier
  probe passing, so no duplex performance claim is made and no retry-as-pass is used. H2
  `backpressure` is refused by the investigation drivers and remains covered by the focused
  client harness's validated-prefix rows. The issue #211 production race is untouched.
- Campaign 3's 14 native profiles and 10 timing rows fill the `upload`, `streaming`, and
  `handshake` coverage for `lean-standalone`, `lean-client-n1`, and `std-standalone`; the
  `std-standalone` h1 `upload` timing gap (`20` requests, p50 `41,871.9` us) is recorded as an
  observed limitation, not explained by instruction count. The campaign 3 native profiles use
  `25-60` requests per gated window (the `handshake` cold rows `25` requests over `10` warmup;
  the other campaign 3 profiles `50` or `60` requests over `10` warmup). All campaign 3 rows
  are native (`execution=native`) and were
  collected with the working-tree script fixes for per-run driver directories and native
  dependency pin validation at `git_head=5864fc1dd36f7a18afa47f950bb28c89820bdda5`.
  Campaign 4's six native profiles (`lean-client-n2`/`n4`/`n8`, h1/h2 `bodyless`, 80 requests,
  20 warmup, concurrency 8, CPUs `25-28`) record `git_head=f6944ec05f3a287ebb046385cee2782111661bc3`
  and `native_provenance=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6`;
  their instruction counts are measured alongside their own timing rows, not a paired
  single-CPU baseline.
- No production client, server, runtime, protocol, or package source changed; no client
  optimization is delivered here. Raw outputs remain under untracked
  `bench/results/client-investigation/{campaign,campaign2,compare,timing}` with the combined
  inner logs; `campaign3/` holds the additional native timing and profile logs and their
  per-run directories; `campaign4/` holds the 6 additional native `lean-client-n2`/`n4`/`n8`
  h1/h2 `bodyless` profiles and their per-run directories, logs, rows and metadata. Re-measure
  this section when the client facade, the LeanIn runtime or pin, the
  Http wire codec, the peer, the investigation scripts, or the benchmark construction changes;
  a later reference-instance run replaces the workstation rows only after the focused baseline
  and native investigation baseline are separately recorded.

## Client fast-path implementation and paired measurements (LeanIn v0.26.1)

This section records the implemented client fast paths and the paired base-versus-optimized
measurement campaign at LeanIn `v0.26.1`. The change implements in-scope fast paths in the
`TransportLeanin.Client` modules for HTTP/2 buffered requests and lane dispatch, HTTP/1.1 pool
lease/release and request dispatch, lazy per-request policy state, and HTTP/2 stream pulls,
while preserving the existing fallback paths, public API, configuration defaults, typed
outcomes, and wire behavior. It also corrects pre-existing HTTP/1.1 pool opening-reservation
capacity accounting and close ordering at the existing public pool boundary, recorded below.
`TransportStd.Client` is evaluated and kept unchanged as the control arm. All paired rows come
from same-session alternating base-archive versus optimized-worktree wrapper runs on one host,
with base revision `6d93a02c90156a0100655c9163800c4175270f0a` and optimized worktree
`f7943cbf72b126f2ec15923365ac8f14750c9eb4` (containing the client code at revision
`7809961363bd9a6b8b6888d6e7a09efbe4239c6e`). The earlier separate-invocation captures are
superseded for every paired table and retained only as unpaired raw reference; three native
rows and the h2 handshake cold ENOMEM attempt remain unpaired, as recorded below. No
reference-instance rows are recorded here; every row is a workstation development-loop loopback
measurement on a shared host, recorded as printed and never asserted in contracts.

### Host, toolchain, raw outputs, and command construction

- Host `guanyin`, kernel `6.18.68`, architecture `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor` with `2` threads per core, `16` cores per socket, `1` socket, `1` NUMA node, CPU
  online `0-31`, governor `performance`; the bounded invocation reports `nproc=4` and
  `nproc_all=32` (each wrapper run ran inside `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% --`, and `cfab-meta` records `pinning=server=24;client=25-28`, `server_cpus=24`, `client_cpus=25-28`).
- Toolchain: Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, LeanIn
  `v0.26.1` at revision `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`, sc_tls `v0.8.0` at
  revision `766d720d0cc55416b634772b192f807265c2e6c2`, Node `v24.21.0`, cargo `1.98.0`,
  rustc `1.98.1`, hyper `1.13.1`, tokio `1.54.2`, and valgrind `3.27.1`.
- Measured revisions and provenance: base revision
  `6d93a02c90156a0100655c9163800c4175270f0a`; optimized worktree
  `f7943cbf72b126f2ec15923365ac8f14750c9eb4` (containing the client code at revision
  `7809961363bd9a6b8b6888d6e7a09efbe4239c6e`). Every paired file records
  `git_head_base=6d93a02c90156a0100655c9163800c4175270f0a` and
  `git_head_optimized=f7943cbf72b126f2ec15923365ac8f14750c9eb4`. Canonical `cfab-meta` records
  `execution=interpreted`, `native_provenance_base=none`, `native_provenance_optimized=none`,
  and identical `binary_sha256_base`/`binary_sha256_optimized`
  `cb77ab561fc5352e78408bc69d2eebd098f15a73f9f04bdaf119d6fac87c4d09` (the `anchor-hyper`
  peer binary). Native timing `cfab-meta` records `execution=native` and
  `native_provenance_base=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6`
  -> `native_provenance_optimized=c187e8ac758f6a1c2365d8d8f81f1e92aff825a03ffc1aff5df439dc821ef32c`
  with `binary_sha256_base=66b8278237db8cb618f50f4fa10f018c45a46e9241e90998028f91313bd12b4b`
  -> `binary_sha256_optimized=776c120e9e6d56d0aff57d7424f776791c51c8f5e67db9fef841f720f1177e1d`
  for LeanIn rows; the `std-standalone` row records `native_provenance_base`/`optimized`
  `3b8dc6d93831e412d9b87f0709439a80daafe216d4e11258b417872202ed8984` and
  `binary_sha256_base`/`optimized`
  `780a9c8da0ce560ee3c3a348c11cbd9354c911113ecfd52470aa86e0ebc737f5` on both trees.
- Raw outputs stay untracked under `bench/results/client-fastpath-ab/`: the alternating paired
  campaign lives under `bench/results/client-fastpath-ab/paired/`. Its canonical output is
  `paired/canonical.out` (34 `cfab-meta` keys, base-then-optimized `cfab-event` sequence,
  405 `cfab-pair` rows = 81 variants x 5 metrics `req_s`/`p50_ns`/`p99_ns`/`client_cpu_s`/
  `server_cpu_s`), with build logs, `metadata.txt`, and raw subprocess `.row`/`.out` files under
  `paired/canonical/` and `paired/canonical/raw/canonical/r1/{base,optimized}/`. The seven
  native timing outputs are `paired/timing-<arm>-<protocol>-<workload>.out` (34 `cfab-meta`
  keys, 39 `cfab-pair` rows = 13 metrics x 3 alternating rounds each; per-run logs, metadata,
  and raw subprocess outputs under the matching `paired/timing-.../` directory), with
  `paired/campaign.log`, `paired/canonical.err`, and per-invocation `.err` logs. The earlier
  separate-invocation captures under `baseline/` and `final/` are superseded for every paired
  table and retained only as unpaired raw reference; `final/timing-*.out` is used only for the
  three unpaired final-only rows and `final/timing-h2-handshake-cold-standalone.err` for the
  recorded ENOMEM limitation. No raw artifacts are committed.
- Pairing construction: each wrapper invocation extracts the base revision with `git archive`,
  unsets `GIT_*`, validates and materializes the pinned LeanIn/sc_tls dependencies, builds the
  base archive and optimized worktree sequentially, and runs the existing
  `run-client-perf.sh`/`run-client-investigation.sh` scripts as subprocesses in alternating
  base/optimized order per round. Canonical mode ran one paired round with base then optimized
  (`--rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8`, interpreted `lake env lean --run`).
  Timing mode ran three paired rounds alternating base -> optimized in round 1,
  optimized -> base in round 2, and base -> optimized in round 3
  (`--rounds 3 --warmup-seconds 1 --measure-seconds 2`, native compiled drivers). Canonical
  `cfab-meta` records load `8.92 -> 14.16`; the raw canonical `cperf` rows span load `5.20` to
  `14.54` on base and `6.47` to `41.32` on optimized (`paired/canonical.out`; raw per-job logs
  under `paired/canonical/logs/canonical-r1-{base,optimized}.out`). The timing `cfab-meta` load
  values are shown per row in the table below and in `paired/timing-*.out` (overall range `4.24`
  to `12.16`). Native `profile` mode was
  optional and was not run for this campaign: no paired `profile` rows or profile claims are made
  here; the **Client facade per-request performance investigation (LeanIn v0.26.1)** section
  remains the profile reference, and the wrapper's `profile` mode is covered only by its shape
  contract.
- The canonical wrapper command run for all 81 variants was:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh canonical \
  --arms lean-standalone,lean-client-n1,lean-client-n4,lean-originpool,std-standalone \
  --workloads bodyless,small,upload,streaming,subscription,handshake \
  --rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8 \
  --server-cpus 24 --client-cpus 25-28 \
  --out bench/results/client-fastpath-ab/paired/canonical
```

- The representative timing wrapper command run for the h2 streaming row was:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing \
  --arm lean-standalone --protocol h2 --workload streaming \
  --rounds 3 --warmup-seconds 1 --measure-seconds 2 \
  --concurrency 1 --max-connections default --m 8 \
  --server-cpus 24 --client-cpus 25-28 \
  --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-streaming
```

- The full timing wrapper selection list (each invocation adds `--rounds 3 --warmup-seconds 1 --measure-seconds 2 --concurrency 1 --server-cpus 24 --client-cpus 25-28` and its listed `--out` directory) was:
  - `lean-standalone` h1 bodyless: `--max-connections default --m 1 --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-bodyless`.
  - `lean-standalone` h2 bodyless: `--max-connections default --m 8 --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-bodyless`.
  - `lean-standalone` h2 streaming: `--max-connections default --m 8 --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-streaming`.
  - `lean-standalone` h1 upload: `--max-connections default --m 1 --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-upload`.
  - `lean-client-n1` h1 bodyless: `--max-connections default --m 1 --out bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h1-bodyless`.
  - `lean-client-n1` h2 bodyless: `--max-connections default --m 8 --out bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h2-bodyless`.
  - `std-standalone` h1 bodyless: `--max-connections 1 --m 1 --out bench/results/client-fastpath-ab/paired/timing-std-standalone-h1-bodyless`.
- The paired wrapper's `--help`, validation/selection refusals, dependency and provenance
  refusals, synthetic parser controls, and `#211` `lean-client-n4`/`n8` H2 duplex refusal are
  pinned by its shape contract below, which reports ten phase `PASS` lines plus the summary
  `PASS` line (11 `PASS` lines total) and never asserts measured values. The shape contract
  command is:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh
```

### Implemented fast paths and preserved fallbacks

- **HTTP/2 buffered requests and lane dispatch.** `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean`
  adds the internal combined `runBufferedRequest` path (one completion latch, `OpenReq.latch?`
  and `autoConsume := true`) so buffered no-source requests submit and await through one lane
  operation and consume response DATA directly in the lane action list instead of buffering and
  replaying `rawData`; requests with `bodySource` or stream/handle kinds keep the existing
  `openStream`/`awaitResponse` fallback and typed outcomes. `notifyWorkState`/`fireWake` merge
  command enqueue and state/wake updates under one lock while preserving the `waitRead` /
  `readStop?` / `notifyWork` cancellation ordering exactly; `performActionsListFrom` coalesces
  consecutive byte-identical frame writes and flushes at `.publish` and error boundaries;
  active-stream scans avoid per-iteration array copies. `Client/Policy.lean` adds
  `observeRequestBody?`, allocating the body-started `IO.Ref` and wrapper only when
  `request.bodySource.isSome` and preserving started-body/replay/redirect rules.
- **HTTP/1.1 pool and request dispatch.** `packages/transport-leanin/TransportLeanin/Client/H1Pool.lean`
  adds an inline `H1Pool.acquire` fast path that applies when the pool is open with no pending
  commands, no `actorBusy`, and no queued waiters, and either claims an idle slot directly or
  reserves an opening (`slots.size + opening < maxConnections`) through the owner-lane open
  path. `H1Pool.release`'s inline fast path applies when `keep=true` and the pool is open with
  no pending commands or `actorBusy`, directly handing the slot to the oldest live queued
  waiter when one exists (creating a stop only for that handoff/lease) or marking the slot idle
  when none. Queueing, `pendingLimit` overflow typed `busy`, cancelled waiters, `closing` /
  `closed`, drain, non-reusable close, `keep=false`, `openNew` failures, and pending-command
  ordering keep the actor fallback. `opening` reservation accounting, `actorBusy`, and
  `closePreparing` make close wait for in-flight opens and late connections before resolving;
  release no longer allocates a stop task when no waiter is assigned. `Client/Backend.lean`
  combines the H1 buffered start/drain/close-on-error/reusable check into one `binding.runAsync`
  action (`H1ExchangeOutcome`), and `Client/Stream.lean` combines the H1 await
  drain/close/reusable check into one action (`H1AwaitOutcome`).
- **HTTP/2 stream pulls.** `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean`
  replaces per-pull array copying with offset-based buffered-frame bookkeeping
  (`ActiveStream.rawDataOffset`, `LaneState.bufferOffset`, `activeRawPush`, `activeRawTake?`,
  `popPullWaiter?`, `appendLaneBuffer`), keeping one command/latch per consumer pull,
  one-frame-per-`next?` delivery, consumer-gated `WINDOW_UPDATE`, and `openStream`
  `autoConsume := false` until `await`; `Client/Stream.lean` reduces per-pull state allocations
  while preserving event order, body bounds, and signal handling. No response frame is consumed
  ahead of a consumer pull.
- **Preserved surface and controls.** No public API, type, signature, configuration field, or
  observable default changed: `maxConnections := 1`, `pendingLimit := 64`, and
  `drainDeadlineMs := 5000` remain unchanged. `TransportLeanin.Pool`,
  `TransportLeanin/Exchange.lean`, `Http/*`, package/root manifests, and LeanIn/sc_tls pins are
  unchanged. `TransportStd.Client` remains unchanged as the control arm: the only candidate
  hoisted an immutable record while the dominant work stays in the shared `Http.Session` and
  carrier outside the client module, so no std fast path was added. The issue `#211`
  `waitRead` / `readStop?` / `notifyWork` cancellation semantics are untouched and unmasked;
  duplex remains on the existing handle path and is excluded from the headline rows, and the
  wrapper refuses `lean-client-n4`/`n8` H2 duplex.

### Preserved contracts and behavior correction

- **Client facade contract.** `packages/transport-leanin/check/ClientFacadeContract.lean`
  reports 32 `PASS` rows and 0 `FAIL` on the optimized tree: `CF1`-`CF17-preserve` (including
  the `CF11-client`, `CF13`/`CF13-h2`, `CF14`/`CF14-client`/`CF14-h2`, and
  `CF15-profile`/`CF15-signer`/`CF15-retry`/`CF15-retry-buffered` subrows) plus the additive
  rows `CF18-fastpath-h2-buffered`, `CF19-fastpath-h2-fallback`,
  `CF20-fastpath-h2-failures`, `CF21-fastpath-h1-pool`,
  `CF22-fastpath-h1-stream-fallback`, `CF23-fastpath-h1-close-ordering`,
  `CF24-fastpath-h2-stream-pull`, and `CF25-fastpath-h2-stream-failures`.
  `CF18`-`CF20` and `CF24`-`CF25` are behavior-preserving fast-path/fallback controls green
  on both the pre-change base overlay and the optimized tree; the three-row buffered/fallback
  contract reported 27 `PASS` / 0 `FAIL` and the stream-pull contract reported 32 `PASS` /
  0 `FAIL` on both trees; no executor `fired`-item counter assertion is retained because the
  base/final probe overlapped nondeterministically (base 57 across 20 samples; optimized 47-60
  across 20 samples). `CF21` and `CF23` exposed and pin a
  pre-existing HTTP/1.1 pool behavior correction: the pre-H1 base ignored in-flight opening
  reservations in capacity accounting, so pending overflow could open an extra connection and
  reach the peer instead of returning typed `busy`, and close-during-connect allowed a late
  open/request instead of settling typed `closing`/`closed` with no request bytes. At the
  pre-H1 base archive the revised contract reported 28 `PASS` / 2 `FAIL` (`CF21` and `CF23`
  assertion failures, 60.99 s, no timeout) while `CF22` passed as the preserved control; the
  optimized tree reports 30 `PASS` / 0 `FAIL` for those rows and 32 `PASS` / 0 `FAIL` overall.
- **Verification and stream-policy contracts.** `ClientVerificationContract` reports
  `CV1`-`CV12` `PASS` with the documented `GAP CV11` limitation row; `ClientStreamPolicyContract`
  reports 17/17 `PASS`. The `TransportStd.Client` contracts `ClientStandaloneContract`
  (`CL1`-`CL11`) and `ClientStandaloneVerification` (`SV1`-`SV5`) are unchanged and preserved as
  the unchanged control. Existing C1/C2 shape contracts `client-perf-shape.sh`,
  `client-investigation-shape.sh`, and `client-facade-bench.sh` are preserved, and the
  documentation and inventory contracts `performance-doc-shape.sh` and `agents-inventory.sh`
  cover this section and the `AGENTS.md` inventory facts.
- **Fallback coverage.** Buffered no-source requests use the combined paths; body-source
  uploads (`upload`), await-only/subscription/duplex handles (`streaming`, `subscription`),
  and HTTP/1.1 queue/backpressure/busy/cancelled-waiter/closing/drain paths stay on the
  existing fallback paths and are covered by the contract rows and canonical/native workload
  rows. Typed outcomes for GOAWAY/drain/over-limit/transport loss/close/cancel/deadline,
  wire frame/byte order, consumer-gated `WINDOW_UPDATE`, and `#211` duplex behavior are
  unchanged.
- **Measured values are never contract assertions.** The contract rows assert behavior,
  peer-observed frames/accepts/closes, typed failures, and row-local construction only; all
  throughput, latency, and instruction counts in this document are recorded documentation
  facts, never asserted invariants.

### Native paired timing rows

Each of the seven rows below is computed from its `paired/timing-*.out` `cfab-pair` file
(39 rows = 13 metrics x 3 alternating rounds). Per-round `base` and `optimized` values are
combined as a three-round median with min-max. Every ratio column is a dimensionless
multiplier (`ratio unit = multiplier (x)`; `1.000 = parity`): construction is optimized/base,
computed as median optimized / median base. Load is the paired `cfab-meta` `load_before -> load_after`. No native paired timing rows exist for h2 subscription or h1 handshake.

| Row (arm, protocol, workload, concurrency, maxConnections, m) | req/s base median (min-max) | req/s optimized median (min-max) | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 us base median (min-max) | p50 us optimized median (min-max) | p50 us ratio (optimized/base; ratio unit = multiplier (x)) | p99 us base median (min-max) | p99 us optimized median (min-max) | p99 us ratio (optimized/base; ratio unit = multiplier (x)) | HTTP/2 stage p50 ns base -> optimized (ratio; ratio unit = multiplier (x)) | load before -> after (paired run) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h1 bodyless c1 mcdefault m1 | 6,958.000 (6,921.000-7,152.000) | 8,547.500 (8,444.500-8,861.500) | 1.2284 | 130.469 (129.597-131.120) | 106.684 (105.441-107.535) | 0.8177 | 285.604 (201.975-315.130) | 237.712 (167.489-254.194) | 0.8323 | n/a | 11.98 -> 8.77 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `lean-standalone` h2 bodyless c1 mcdefault m8 | 2,928.500 (2,323.500-3,002.000) | 3,210.000 (2,998.500-3,292.000) | 1.0961 | 328.916 (320.160-411.343) | 305.312 (284.442-322.244) | 0.9282 | 551.701 (424.869-819.140) | 430.981 (401.775-431.311) | 0.7812 | n/a | 12.16 -> 10.98 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `lean-standalone` h2 streaming c1 mcdefault m8 | 1,618.000 (1,606.500-1,650.000) | 2,100.500 (2,087.500-2,141.000) | 1.2982 | 598.681 (590.474-601.175) | 458.383 (456.149-463.152) | 0.7657 | 793.982 (787.200-1,011.848) | 557.381 (521.263-610.463) | 0.7020 | `h2_open` 89882 -> 102075 ns (1.1357); `h2_pull` 499930 -> 352272 ns (0.7046) | 8.60 -> 6.87 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `lean-standalone` h1 upload c1 mcdefault m1 | 4,005.500 (3,988.000-4,099.000) | 4,531.500 (4,325.000-4,638.500) | 1.1313 | 238.154 (237.773-239.206) | 213.256 (208.597-214.028) | 0.8955 | 358.392 (264.354-369.785) | 249.947 (240.989-593.070) | 0.6974 | n/a | 5.07 -> 4.24 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `lean-client-n1` h1 bodyless c1 mcdefault m1 | 6,998.500 (6,969.500-7,077.000) | 8,527.500 (8,314.500-8,528.500) | 1.2185 | 130.519 (129.597-132.553) | 107.956 (107.925-109.048) | 0.8271 | 225.931 (213.056-294.260) | 176.246 (166.627-225.129) | 0.7801 | n/a | 4.77 -> 6.06 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `lean-client-n1` h2 bodyless c1 mcdefault m8 | 2,816.500 (2,714.500-2,850.500) | 3,147.000 (3,098.000-3,391.500) | 1.1173 | 331.411 (323.827-339.887) | 288.950 (287.157-294.321) | 0.8719 | 836.353 (750.450-1,473.637) | 1,440.324 (449.907-1,492.994) | 1.7221 | n/a | 8.15 -> 7.78 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |
| `std-standalone` h1 bodyless c1 mc1 m1 | 4,583.500 (4,498.500-5,140.000) | 4,450.500 (3,904.000-5,278.000) | 0.9710 | 175.945 (175.284-178.490) | 199.450 (173.581-212.445) | 1.1336 | 1,028.289 (331.822-1,320.555) | 372.129 (301.133-2,047.600) | 0.3619 | n/a | 9.14 -> 7.60 | paired 3-round median (min-max) over alternating rounds 1-3; req/s = printed `cfab-pair` `req_s`; p50/p99 = ns/1000; ratio = optimized/base (median optimized / median base); ratio unit = multiplier (x) (1.000 = parity); stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x); load = paired `cfab-meta` load_before -> load_after |

Every native summary citation below names its source table row in `docs/PERFORMANCE.md` and its raw
file under `bench/results/client-fastpath-ab/paired/`; ratios are dimensionless multipliers
(`ratio unit = multiplier (x)`; optimized/base; median optimized / median base; `1.000 = parity`).

- `lean-standalone` h1 bodyless (`docs/PERFORMANCE.md:6414`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-bodyless.out`):
  `6958.000 -> 8547.500` req/s, ratio `1.2284`; p50 `130.469 -> 106.684` us, ratio `0.8177`.
- `lean-standalone` h2 bodyless (`docs/PERFORMANCE.md:6415`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-bodyless.out`):
  `2928.500 -> 3210.000` req/s, ratio `1.0961`; p50 `328.916 -> 305.312` us, ratio `0.9282`.
- `lean-standalone` h2 streaming (`docs/PERFORMANCE.md:6416`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-streaming.out`):
  `1618.000 -> 2100.500` req/s, ratio `1.2982`; p50 `598.681 -> 458.383` us, ratio `0.7657`;
  stage `h2_open` `89882 -> 102075` ns ratio `1.1357`, `h2_pull` `499930 -> 352272` ns ratio
  `0.7046`.
- `lean-standalone` h1 upload (`docs/PERFORMANCE.md:6417`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-upload.out`):
  `4005.500 -> 4531.500` req/s, ratio `1.1313`; p50 `238.154 -> 213.256` us, ratio `0.8955`.
- `lean-client-n1` h1 bodyless (`docs/PERFORMANCE.md:6418`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h1-bodyless.out`):
  `6998.500 -> 8527.500` req/s, ratio `1.2185`; p50 `130.519 -> 107.956` us, ratio `0.8271`.
- `lean-client-n1` h2 bodyless (`docs/PERFORMANCE.md:6419`; raw
  `bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h2-bodyless.out`):
  `2816.500 -> 3147.000` req/s, ratio `1.1173`; p50 `331.411 -> 288.950` us, ratio `0.8719`;
  p99 ratio `1.7221` reflects shared-host spread (`449.907-1,492.994` us optimized).
- `std-standalone` h1 bodyless control (`docs/PERFORMANCE.md:6420`; raw
  `bench/results/client-fastpath-ab/paired/timing-std-standalone-h1-bodyless.out`):
  `4583.500 -> 4450.500` req/s, ratio `0.9710`; p50 `175.945 -> 199.450` us, ratio `1.1336`.

The min-max ranges in the table show shared-host spread; no improvement is inferred where
ranges overlap, and these are workstation development-loop rows, not reference-instance figures.

### Final-only native timing rows and limitations

These three rows come from the earlier optimized-only `final/timing-*.out` capture and are
explicitly unpaired final-only rows: they were not part of the alternating wrapper campaign,
have no baseline native comparison, and are recorded only as limitations (baseline native row
not captured). Values are three-round medians with min-max; load is the first `/proc/loadavg`
field.

| Row (arm, protocol, workload, handshake, concurrency, maxConnections, m) | req/s median (min-max) | p50 us median (min-max) | p99 us median (min-max) | HTTP/2 stage p50 us (median) | load before -> after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- |
| `lean-standalone` h2 subscription hs=none c1 mcdefault m8 | 2025.000 (1988.000-2068.000) | 486.467 (478.842-495.274) | 618.940 (580.266-651.962) | `h2_open` 102.335 us; `h2_pull` 379.506 us (median) | 13.38 -> 12.73 | unpaired final-only 3-round median (min-max) from `final/timing-*.out`; req/s = `cinv-timing` `req_s`; p50/p99 = ns/1000; stage = h2 stage ns/1000; baseline native row not captured; no paired comparison; load = `/proc/loadavg` first field |
| `lean-standalone` h1 handshake hs=cold c1 mcdefault m1 | 3158.500 (3034.500-3329.000) | 295.884 (291.465-304.861) | 424.458 (416.063-465.086) | n/a | 9.76 -> 9.95 | unpaired final-only 3-round median (min-max) from `final/timing-*.out`; req/s = `cinv-timing` `req_s`; p50/p99 = ns/1000; stage = h2 stage ns/1000; baseline native row not captured; no paired comparison; load = `/proc/loadavg` first field |
| `lean-standalone` h1 handshake hs=reuse c1 mcdefault m1 | 8717.500 (8396.500-8728.500) | 108.197 (106.403-110.822) | 171.406 (156.829-178.109) | n/a | 9.73 -> 9.31 | unpaired final-only 3-round median (min-max) from `final/timing-*.out`; req/s = `cinv-timing` `req_s`; p50/p99 = ns/1000; stage = h2 stage ns/1000; baseline native row not captured; no paired comparison; load = `/proc/loadavg` first field |

An attempted `lean-standalone` h2 `handshake` `cold` native timing row in that earlier unpaired
capture produced no data: all rounds failed transiently under high load with
`Http.Session.Failure.transport (TransportLeanin.Client.Error.connectionLost "the HTTP/2 connect failed: ENOMEM (-12)")`
and the driver exited status 1 in round 1; the h2 `handshake` `reuse` timing row was not
completed. The alternating paired canonical selection does contain h2 `handshake` cold/reuse
rows; the paired timing campaign does not include these three rows, so both the ENOMEM attempt
and the final-only rows remain unpaired limitations, not comparisons.

### Canonical paired interpreted rows

Every row below is from `bench/results/client-fastpath-ab/paired/canonical.out` `cfab-pair`
rows (one alternating paired round, base then optimized, interpreted `lake env lean --run`,
warmup 0.2 s, measure 0.8 s, server CPU 24, client CPUs 25-28; 81 variants x 5 metrics = 405
pair rows). `req/s` and `ratio_opt_over_base` are the printed `base`, `optimized`, and
`ratio_opt_over_base` pair fields; `p50`/`p99` are `cfab-pair` `p50_ns`/`p99_ns` values divided
by 1000 with their ratios from the pair rows. Every ratio column is a dimensionless multiplier
(`ratio unit = multiplier (x)`; optimized/base; `ratio_opt_over_base`; `1.000 = parity`). There
is no paired median because canonical mode ran one alternating round. All 81 variants are shown,
including shared-host noise and negative rows.

| Arm | protocol | workload | maxConnections | m | concurrency | handshake | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 us base | p50 us optimized | p50 us ratio (optimized/base; ratio unit = multiplier (x)) | p99 us base | p99 us optimized | p99 us ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `lean-client-n1` | h1 | bodyless | default | 1 | 8 | none | 496.250 | 948.750 | 1.9118 | 16,586.366 | 8,023.174 | 0.4837 | 29,954.591 | 11,407.821 | 0.3808 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | bodyless | 1 | 1 | 8 | none | 755.000 | 953.750 | 1.2632 | 9,765.132 | 8,087.837 | 0.8282 | 19,343.778 | 11,656.765 | 0.6026 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | bodyless | 2 | 1 | 8 | none | 815.000 | 971.250 | 1.1917 | 9,441.014 | 8,218.275 | 0.8705 | 14,601.715 | 9,259.168 | 0.6341 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | bodyless | 4 | 1 | 8 | none | 902.500 | 1,007.500 | 1.1163 | 8,764.456 | 7,912.613 | 0.9028 | 12,232.753 | 10,693.690 | 0.8742 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | small | default | 1 | 8 | none | 787.500 | 841.250 | 1.0683 | 9,570.631 | 8,604.111 | 0.8990 | 16,827.486 | 16,862.201 | 1.0021 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | upload | default | 1 | 8 | none | 365.000 | 447.500 | 1.2260 | 20,891.928 | 17,942.098 | 0.8588 | 30,560.185 | 18,420.108 | 0.6027 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | streaming | default | 1 | 8 | none | 352.500 | 397.500 | 1.1277 | 22,248.121 | 19,405.105 | 0.8722 | 33,141.392 | 29,112.186 | 0.8784 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | handshake | default | 1 | 1 | cold | 490.000 | 630.000 | 1.2857 | 1,826.850 | 1,568.809 | 0.8588 | 4,587.599 | 1,762.347 | 0.3842 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h1 | handshake | default | 1 | 1 | reuse | 897.500 | 1,116.250 | 1.2437 | 1,105.937 | 888.883 | 0.8037 | 1,144.801 | 934.601 | 0.8164 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | bodyless | default | 8 | 1 | none | 483.750 | 407.500 | 0.8424 | 1,938.884 | 2,252.110 | 1.1615 | 3,943.923 | 6,012.974 | 1.5246 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | bodyless | default | 8 | 8 | none | 560.000 | 613.750 | 1.0960 | 13,675.711 | 12,724.158 | 0.9304 | 25,589.095 | 16,176.574 | 0.6322 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | bodyless | default | 8 | 32 | none | 471.250 | 521.250 | 1.1061 | 62,546.426 | 61,856.992 | 0.9890 | 105,873.662 | 65,405.361 | 0.6178 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | bodyless | default | 8 | 64 | none | 415.000 | 412.500 | 0.9940 | 148,546.541 | 153,382.427 | 1.0326 | 178,983.070 | 165,554.184 | 0.9250 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | small | default | 8 | 8 | none | 478.750 | 546.250 | 1.1410 | 16,260.906 | 14,212.604 | 0.8740 | 20,947.975 | 18,486.204 | 0.8825 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | upload | default | 8 | 8 | none | 320.000 | 335.000 | 1.0469 | 24,488.139 | 23,583.113 | 0.9630 | 28,810.472 | 26,935.659 | 0.9349 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | streaming | default | 8 | 1 | none | 197.500 | 223.750 | 1.1329 | 5,035.382 | 4,402.867 | 0.8744 | 5,741.618 | 5,611.779 | 0.9774 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | subscription | default | 8 | 2 | none | 186.250 | 216.250 | 1.1611 | 10,626.693 | 9,215.084 | 0.8672 | 14,189.670 | 12,200.701 | 0.8598 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | handshake | default | 8 | 1 | cold | 157.500 | 198.750 | 1.2619 | 5,894.569 | 4,691.818 | 0.7960 | 27,097.439 | 18,418.124 | 0.6797 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n1` | h2 | handshake | default | 8 | 1 | reuse | 365.000 | 568.750 | 1.5582 | 3,180.959 | 1,716.199 | 0.5395 | 3,559.471 | 2,495.374 | 0.7011 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | bodyless | default | 1 | 8 | none | 1,846.250 | 3,233.750 | 1.7515 | 4,013.857 | 2,416.504 | 0.6020 | 6,153.763 | 4,061.557 | 0.6600 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | bodyless | 1 | 1 | 8 | none | 2,428.750 | 3,161.250 | 1.3016 | 3,681.594 | 2,428.065 | 0.6595 | 8,361.919 | 5,175.469 | 0.6189 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | bodyless | 2 | 1 | 8 | none | 2,705.000 | 3,787.500 | 1.4002 | 2,723.027 | 2,067.889 | 0.7594 | 4,952.213 | 3,271.061 | 0.6605 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | bodyless | 4 | 1 | 8 | none | 2,665.000 | 3,798.750 | 1.4254 | 3,255.461 | 2,054.424 | 0.6311 | 6,127.252 | 4,323.446 | 0.7056 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | small | default | 1 | 8 | none | 2,428.750 | 3,193.750 | 1.3150 | 3,024.111 | 2,452.833 | 0.8111 | 7,179.416 | 3,553.970 | 0.4950 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | upload | default | 1 | 8 | none | 1,197.500 | 1,697.500 | 1.4175 | 5,026.535 | 4,628.186 | 0.9208 | 13,378.795 | 7,106.016 | 0.5311 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | streaming | default | 1 | 8 | none | 1,108.750 | 1,575.000 | 1.4205 | 5,407.721 | 4,979.996 | 0.9209 | 14,385.233 | 8,344.164 | 0.5801 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | handshake | default | 1 | 4 | cold | 1,290.000 | 1,927.500 | 1.4942 | 2,478.251 | 1,993.207 | 0.8043 | 6,866.060 | 4,348.293 | 0.6333 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h1 | handshake | default | 1 | 4 | reuse | 2,288.750 | 3,707.500 | 1.6199 | 1,292.622 | 1,050.351 | 0.8126 | 5,698.004 | 1,368.717 | 0.2402 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | bodyless | default | 8 | 1 | none | 503.750 | 550.000 | 1.0918 | 1,961.517 | 1,798.325 | 0.9168 | 2,111.873 | 1,982.536 | 0.9388 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | bodyless | default | 8 | 8 | none | 1,430.000 | 1,577.500 | 1.1031 | 5,491.430 | 4,964.377 | 0.9040 | 7,912.753 | 8,260.886 | 1.0440 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | bodyless | default | 8 | 32 | none | 1,611.250 | 1,748.750 | 1.0853 | 22,593.118 | 17,749.671 | 0.7856 | 31,028.717 | 23,072.240 | 0.7436 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | bodyless | default | 8 | 64 | none | 1,528.750 | 1,638.750 | 1.0720 | 25,785.299 | 38,596.442 | 1.4968 | 93,360.294 | 43,750.289 | 0.4686 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | small | default | 8 | 8 | none | 1,065.000 | 1,442.500 | 1.3545 | 7,187.191 | 5,439.471 | 0.7568 | 17,148.226 | 8,823.497 | 0.5145 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | upload | default | 8 | 8 | none | 836.250 | 1,113.750 | 1.3318 | 7,924.566 | 7,049.960 | 0.8896 | 24,065.473 | 10,479.883 | 0.4355 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | streaming | default | 8 | 1 | none | 176.250 | 215.000 | 1.2199 | 5,600.278 | 4,543.324 | 0.8113 | 8,924.210 | 7,067.643 | 0.7920 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | subscription | default | 8 | 2 | none | 321.250 | 372.500 | 1.1595 | 5,952.379 | 5,121.896 | 0.8605 | 9,602.112 | 8,016.681 | 0.8349 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | handshake | default | 8 | 4 | cold | 570.000 | 662.500 | 1.1623 | 5,841.627 | 5,475.320 | 0.9373 | 26,924.439 | 22,375.223 | 0.8310 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-client-n4` | h2 | handshake | default | 8 | 4 | reuse | 1,375.000 | 1,566.250 | 1.1391 | 2,583.782 | 2,489.512 | 0.9635 | 5,054.047 | 4,417.635 | 0.8741 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | bodyless | default | 1 | 8 | none | 896.250 | 1,018.750 | 1.1367 | 8,836.984 | 7,774.018 | 0.8797 | 11,402.150 | 8,766.349 | 0.7688 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | bodyless | 1 | 1 | 8 | none | 692.500 | 1,016.250 | 1.4675 | 10,703.108 | 7,785.099 | 0.7274 | 19,919.285 | 10,187.707 | 0.5114 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | bodyless | 2 | 1 | 8 | none | 620.000 | 988.750 | 1.5948 | 12,927.125 | 8,093.918 | 0.6261 | 14,222.543 | 8,274.372 | 0.5818 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | bodyless | 4 | 1 | 8 | none | 1,015.000 | 1,036.250 | 1.0209 | 8,005.059 | 7,618.071 | 0.9517 | 9,774.199 | 9,005.524 | 0.9214 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | small | default | 1 | 8 | none | 855.000 | 1,001.250 | 1.1711 | 9,200.126 | 7,984.830 | 0.8679 | 12,274.793 | 8,259.593 | 0.6729 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | upload | default | 1 | 8 | none | 427.500 | 446.250 | 1.0439 | 18,598.579 | 17,682.232 | 0.9507 | 21,137.034 | 21,934.613 | 1.0377 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | streaming | default | 1 | 8 | none | 385.000 | 423.750 | 1.1006 | 20,145.475 | 18,770.516 | 0.9317 | 30,166.624 | 20,929.368 | 0.6938 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | handshake | default | 1 | 1 | cold | 547.500 | 640.000 | 1.1689 | 1,769.541 | 1,552.227 | 0.8772 | 2,828.267 | 1,669.500 | 0.5903 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h1 | handshake | default | 1 | 1 | reuse | 912.500 | 1,140.000 | 1.2493 | 1,075.669 | 867.522 | 0.8065 | 1,303.924 | 961.912 | 0.7377 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | bodyless | default | 8 | 1 | none | 543.750 | 577.500 | 1.0621 | 1,827.521 | 1,714.335 | 0.9381 | 2,129.126 | 1,880.402 | 0.8832 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | bodyless | default | 8 | 8 | none | 585.000 | 637.500 | 1.0897 | 13,133.098 | 12,324.797 | 0.9385 | 17,461.843 | 14,643.154 | 0.8386 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | bodyless | default | 8 | 32 | none | 556.250 | 531.250 | 0.9551 | 57,873.194 | 59,855.769 | 1.0343 | 60,311.498 | 63,873.581 | 1.0591 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | bodyless | default | 8 | 64 | none | 457.500 | 426.250 | 0.9317 | 139,068.644 | 148,311.736 | 1.0665 | 146,326.189 | 156,679.706 | 1.0708 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | small | default | 8 | 8 | none | 521.250 | 562.500 | 1.0791 | 15,134.580 | 14,038.552 | 0.9276 | 16,887.940 | 16,486.344 | 0.9762 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | upload | default | 8 | 8 | none | 321.250 | 332.500 | 1.0350 | 24,817.145 | 23,805.256 | 0.9592 | 27,480.137 | 26,830.088 | 0.9763 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | streaming | default | 8 | 1 | none | 196.250 | 226.250 | 1.1529 | 4,943.366 | 4,396.756 | 0.8894 | 8,057.980 | 4,581.788 | 0.5686 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | subscription | default | 8 | 2 | none | 195.000 | 216.250 | 1.1090 | 10,161.166 | 9,187.972 | 0.9042 | 13,341.665 | 12,932.164 | 0.9693 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | handshake | default | 8 | 1 | cold | 185.000 | 201.250 | 1.0878 | 4,957.774 | 4,693.260 | 0.9466 | 21,423.039 | 21,698.953 | 1.0129 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-standalone` | h2 | handshake | default | 8 | 1 | reuse | 547.500 | 573.750 | 1.0479 | 1,810.840 | 1,695.490 | 0.9363 | 1,884.229 | 2,858.435 | 1.5170 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | bodyless | default | 1 | 8 | none | 808.750 | 946.250 | 1.1700 | 9,106.707 | 8,203.186 | 0.9008 | 16,470.835 | 12,740.910 | 0.7735 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | bodyless | 1 | 1 | 8 | none | 856.250 | 961.250 | 1.1226 | 9,055.349 | 8,137.031 | 0.8986 | 15,969.330 | 11,251.433 | 0.7046 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | bodyless | 2 | 1 | 8 | none | 932.500 | 958.750 | 1.0282 | 8,619.639 | 8,288.458 | 0.9616 | 10,326.431 | 9,672.965 | 0.9367 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | bodyless | 4 | 1 | 8 | none | 927.500 | 1,007.500 | 1.0863 | 8,486.787 | 7,931.728 | 0.9346 | 13,134.580 | 8,708.279 | 0.6630 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | small | default | 1 | 8 | none | 835.000 | 951.250 | 1.1392 | 9,537.347 | 8,348.734 | 0.8754 | 10,838.937 | 9,261.993 | 0.8545 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | upload | default | 1 | 8 | none | 416.250 | 438.750 | 1.0541 | 19,127.316 | 18,052.147 | 0.9438 | 20,790.514 | 20,025.556 | 0.9632 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | streaming | default | 1 | 8 | none | 391.250 | 401.250 | 1.0256 | 20,202.674 | 19,836.686 | 0.9819 | 25,635.964 | 20,563.822 | 0.8021 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | handshake | default | 1 | 1 | cold | 555.000 | 601.250 | 1.0833 | 1,767.186 | 1,608.925 | 0.9104 | 2,861.752 | 3,687.815 | 1.2887 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h1 | handshake | default | 1 | 1 | reuse | 886.250 | 1,076.250 | 1.2144 | 1,115.995 | 913.319 | 0.8184 | 1,312.650 | 1,097.270 | 0.8359 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | bodyless | default | 8 | 1 | none | 528.750 | 545.000 | 1.0307 | 1,873.689 | 1,796.231 | 0.9587 | 2,002.685 | 2,311.924 | 1.1544 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | bodyless | default | 8 | 8 | none | 567.500 | 592.500 | 1.0441 | 13,663.547 | 13,246.703 | 0.9695 | 19,690.438 | 15,632.148 | 0.7939 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | bodyless | default | 8 | 32 | none | 411.250 | 508.750 | 1.2371 | 76,133.758 | 63,212.072 | 0.8303 | 100,835.202 | 65,729.957 | 0.6519 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | bodyless | default | 8 | 64 | none | 447.500 | 401.250 | 0.8966 | 142,214.135 | 158,152.401 | 1.1121 | 149,111.664 | 167,457.917 | 1.1230 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | small | default | 8 | 8 | none | 493.750 | 555.000 | 1.1241 | 15,686.862 | 14,046.246 | 0.8954 | 22,184.910 | 20,265.413 | 0.9135 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | upload | default | 8 | 8 | none | 307.500 | 323.750 | 1.0528 | 25,678.896 | 24,342.710 | 0.9480 | 28,732.783 | 29,141.842 | 1.0142 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | streaming | default | 8 | 1 | none | 196.250 | 210.000 | 1.0701 | 5,041.894 | 4,624.099 | 0.9171 | 5,812.673 | 7,378.435 | 1.2694 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | subscription | default | 8 | 2 | none | 123.750 | 211.250 | 1.7071 | 16,890.255 | 9,369.427 | 0.5547 | 24,524.637 | 12,882.810 | 0.5253 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | handshake | default | 8 | 1 | cold | 176.250 | 195.000 | 1.1064 | 5,319.143 | 4,781.999 | 0.8990 | 29,015.291 | 18,172.586 | 0.6263 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `lean-originpool` | h2 | handshake | default | 8 | 1 | reuse | 515.000 | 510.000 | 0.9903 | 1,877.206 | 1,800.239 | 0.9590 | 3,114.693 | 4,172.859 | 1.3397 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `std-standalone` | h1 | bodyless | 1 | 1 | 8 | none | 1,085.000 | 1,131.250 | 1.0426 | 7,131.024 | 6,265.114 | 0.8786 | 16,164.883 | 17,438.519 | 1.0788 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `std-standalone` | h1 | small | 1 | 1 | 8 | none | 1,030.000 | 1,266.250 | 1.2294 | 7,209.874 | 5,837.300 | 0.8096 | 16,734.959 | 17,436.805 | 1.0419 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `std-standalone` | h1 | upload | 1 | 1 | 8 | none | 1,237.500 | 1,088.750 | 0.8798 | 6,414.980 | 6,266.818 | 0.9769 | 8,250.507 | 22,087.273 | 2.6771 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `std-standalone` | h1 | handshake | 1 | 1 | 1 | cold | 921.250 | 842.500 | 0.9145 | 994.174 | 968.555 | 0.9742 | 2,167.238 | 5,774.961 | 2.6647 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |
| `std-standalone` | h1 | handshake | 1 | 1 | 1 | reuse | 1,081.250 | 1,147.500 | 1.0613 | 883.593 | 739.699 | 0.8371 | 3,338.078 | 3,936.939 | 1.1794 | single interpreted round (`cperf-client`), alternating base/optimized pair; req/s = printed `req_s`; ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity); ratio unit = multiplier (x); p50/p99 us = ns/1000; warmup 0.2 s, measure 0.8 s |

All 81 variants are recorded rather than filtered: 73 improved and 8 regressed in this single
alternating round (aggregate over table rows `docs/PERFORMANCE.md:6490-6570`;
raw `bench/results/client-fastpath-ab/paired/canonical.out`). Every cited row below names its
table line in `docs/PERFORMANCE.md` and the same raw file; ratios are dimensionless multipliers
(`ratio unit = multiplier (x)`; optimized/base; `ratio_opt_over_base`; `1.000 = parity`).

- `lean-client-n1` h1 bodyless default (`docs/PERFORMANCE.md:6490`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `496.250 -> 948.750` req/s, ratio
  `1.9118`.
- `lean-client-n4` h1 bodyless default (`docs/PERFORMANCE.md:6509`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `1846.250 -> 3233.750` req/s, ratio
  `1.7515`.
- `lean-standalone` h1 bodyless default (`docs/PERFORMANCE.md:6528`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `896.250 -> 1018.750` req/s, ratio
  `1.1367`.
- `lean-standalone` h1 upload (`docs/PERFORMANCE.md:6533`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `427.500 -> 446.250` req/s, ratio
  `1.0439`.
- `lean-standalone` h2 streaming (`docs/PERFORMANCE.md:6543`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `196.250 -> 226.250` req/s, ratio
  `1.1529`.
- `lean-standalone` h2 subscription (`docs/PERFORMANCE.md:6544`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `195.000 -> 216.250` req/s, ratio
  `1.1090`.
- `lean-client-n1` h1 small (`docs/PERFORMANCE.md:6494`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `787.500 -> 841.250` req/s, ratio
  `1.0683`.
- Negative `lean-client-n1` h2 bodyless c1 (`docs/PERFORMANCE.md:6499`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `483.750 -> 407.500` req/s, ratio
  `0.8424`.
- Negative `lean-client-n1` h2 bodyless c64 (`docs/PERFORMANCE.md:6502`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `415.000 -> 412.500` req/s, ratio
  `0.9940`.
- Negative `lean-standalone` h2 bodyless c32 (`docs/PERFORMANCE.md:6539`;
  raw `bench/results/client-fastpath-ab/paired/canonical.out`): `556.250 -> 531.250` req/s,
  ratio `0.9551`.
- Negative `lean-standalone` h2 bodyless c64 (`docs/PERFORMANCE.md:6540`;
  raw `bench/results/client-fastpath-ab/paired/canonical.out`): `457.500 -> 426.250` req/s,
  ratio `0.9317`.
- Negative `lean-originpool` h2 bodyless c64 (`docs/PERFORMANCE.md:6559`;
  raw `bench/results/client-fastpath-ab/paired/canonical.out`): `447.500 -> 401.250` req/s,
  ratio `0.8966`.
- Negative `lean-originpool` h2 handshake reuse (`docs/PERFORMANCE.md:6565`;
  raw `bench/results/client-fastpath-ab/paired/canonical.out`): `515.000 -> 510.000` req/s,
  ratio `0.9903`.
- Negative `std-standalone` h1 upload (`docs/PERFORMANCE.md:6568`; raw
  `bench/results/client-fastpath-ab/paired/canonical.out`): `1237.500 -> 1088.750` req/s,
  ratio `0.8798`.
- Negative `std-standalone` h1 handshake cold (`docs/PERFORMANCE.md:6569`;
  raw `bench/results/client-fastpath-ab/paired/canonical.out`): `921.250 -> 842.500` req/s,
  ratio `0.9145`.

The single alternating round is noisy on the shared host: canonical `cfab-meta` and raw per-job
load values are recorded under Host, toolchain, raw outputs, and command construction
(`bench/results/client-fastpath-ab/paired/canonical.out`; raw per-job logs under
`paired/canonical/logs/canonical-r1-{base,optimized}.out`) and show measured load variation on
the shared host, while interpreted `client_cpu_s` includes process startup and driver
elaboration so it is not per-request CPU. No causal claim is made for individual canonical
deltas beyond the full recorded table.

### Out-of-scope surfaces and upstream asks

- `Http/*` wire/codec paths (including `isCrlfAt`/`repeat` allocation costs) are unchanged.
- HTTP/1.1 head/body write coalescing in `TransportLeanin/Exchange.lean` is unchanged and
  remains an out-of-scope ask outside the client modules.
- LeanIn upstream asks remain with the pin unchanged: `#261` B, pinned-entry/stop-item,
  `IO.Ref`/latch, machine-cell, timer, mutex, and awaited send/recv fast paths; no pin change
  or fork is included. The `#211` HTTP/2 duplex receive-cancellation race is not fixed.
- `TransportLeanin.Pool` and `TransportStd.Client` are unchanged; default
  `maxConnections`/`pendingLimit`/`drainDeadlineMs` tuning is not changed; no reference-instance
  run or full 13-arm x 8-workload matrix is claimed.

### Limits, residual uncertainty, and cadence

- All rows are workstation development-loop loopback measurements on shared host `guanyin`;
  no reference-instance baseline is recorded here and no reference-instance claim is made.
  Values are recorded documentation facts and are never asserted in contracts.
- All paired rows come from same-session alternating wrapper runs under
  `bench/results/client-fastpath-ab/paired/`: canonical mode ran one paired interpreted round
  (base then optimized, no paired median), and native timing ran three paired rounds with
  alternating base/optimized order per round. The earlier separate-invocation captures are
  superseded for every paired table and retained only as unpaired raw reference; the three
  final-only native rows (`h2` subscription, `h1` handshake cold/reuse) and the h2 handshake
  cold ENOMEM attempt remain unpaired with no baseline comparison.
- Canonical and timing load values and raw per-job load ranges are recorded under Host,
  toolchain, raw outputs, and command construction from paired `cfab-meta` and raw rows. Rows
  are workstation development-loop measurements on a shared host with background noise; single
  canonical alternating rounds are noisy and include the negative/regression rows shown above,
  so no causal claim is made for individual canonical deltas. A load asymmetry on one canonical
  side is recorded rather than hidden.
- Interpreted canonical `cperf` rows use `lake env lean --run` and their `client_cpu_s`
  includes process startup and driver elaboration, so it is not per-request CPU; native
  compiled rows are the per-request timing evidence. `h2` `handshake` `cold` native timing
  failed with `ENOMEM (-12)` under load and `handshake` `reuse` was not completed; `h2`
  `subscription` and `h1` `handshake` native rows are final-only unpaired with no baseline
  native row. Duplex rows are excluded from the headline, `#211` remains untouched, and
  `lean-client-n4`/`n8` H2 duplex is refused by the wrapper.
- Native `profile` mode was optional and was not run for this campaign; no paired profile rows
  or profile claims are made, the **Client facade per-request performance investigation (LeanIn
  v0.26.1)** section remains the profile reference, and the wrapper `profile` mode is
  shape-covered only.
- **Provenance after measurement.** The paired campaign's optimized worktree
  `f7943cbf72b126f2ec15923365ac8f14750c9eb4` contained the client code at revision
  `7809961363bd9a6b8b6888d6e7a09efbe4239c6e`. After that measured tree, final HEAD client code
  also includes commit `5d4703231bf5c7fe1eb2bdc53c5dc0e029bc5e76` (late-open close-error
  preservation in `H1Pool.lean`, no measured fast-path change), together with subsequent
  documentation and contract commits; measurements in this section were not re-run for
  `5d47032`.
- **D4 limitation - late-open close errors.** In `H1Pool.openLeaseAsync` late-open `.closing`
  branch (`packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:407-413`, commit
  `5d47032`), `closeConnectionAsync`'s `Option Error` is bound and `recordCloseError` is called
  before `releaseOpening`/`finishCloseIfReady`, so pending close waiters observe failed late
  closes. Because the public `TransportLeanin.Client` surface cannot inject a failing
  `Connection`/`Link` close deterministically, this failure path has no dedicated injectable
  public contract row and is covered by focused source review and typecheck plus the normal-path
  `CF22`/`CF23` clean-close/no-leak/typed assertions; no test seam was added.
- Re-measure this section when the client facade, `TransportLeanin.Pool`, `Exchange`, `Http/*`,
  the LeanIn runtime or pin, the peer, or the client benchmark/investigation scripts change.
  The paired wrapper and its shape contract are the preferred re-measurement and regression
  route; a later reference-instance run will be recorded separately and does not replace these
  workstation rows without its own recorded construction.

## Client scaling and cluster anchors (LeanIn v0.26.1)

This section records a bounded workstation development-loop client scaling campaign at LeanIn
`v0.26.1`, covering `TransportLeanin.Client` per-worker scaling (`n` in `{1,2,4,8}`), per-worker
HTTP/1.1 `maxConnections` sizing, HTTP/2 per-worker concurrency, `Standalone` and `OriginPool`
comparisons, `TransportStd.Client` standalone, Node multi-process cluster anchors, hyper
single-thread versus multi-thread Tokio parity, handshake cold/reuse, streaming/upload/duplex
workloads, and bounded backpressure. All rows are same-host loopback workstation
development-loop measurements under the mandated `6G`/`400%` scope; no reference-instance rows
are recorded here and no row is a canonical reference figure. Every recorded value is quoted as
printed and never asserted by a contract. Raw campaign outputs stay untracked under
`bench/results/client-scaling/`; the rows below are copied from the raw `cscale` lines under
`bench/results/client-scaling/campaign-s2b/`.

### Host, toolchain, topology, and construction

- Host `guanyin`, kernel `6.18.68`, `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`,
  governor `performance`; `lscpu` reports `32` CPUs, `32` online (`0-31`), `2` threads per core,
  `16` cores per socket, `1` socket, `1` NUMA node; RAM `127907` MB total
  (`MemTotal` 130977068 kB in the raw metadata) and `100753` MB available at the start of the
  core run; `Cpus_allowed_list` `0-31`.
- The campaign ran inside the mandated systemd scope `CPUQuota=400%` (`cpu.max`
  `400000/100000`), so `nproc=4`, `nproc --all=32`, `nproc_usable=4`, and
  `usable_cpus=4`; `usable_cpu_disclosure` records
  `nproc=4;nproc_all=32;affinity_count=32;cpu_quota=400000/100000;usable_cpus=4`. Thread
  environment variables `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`, `RAYON_NUM_THREADS`, and
  `TOKIO_WORKER_THREADS` were unset.
- CPU pinning used `--server-cpus 24 --client-cpus 25-28` (`pinning=server=24;client=25-28`),
  applied with `taskset -c` to the peer (`24`) and client (`25-28`) processes; `lscpu -e` maps
  CPUs `24-28` to physical cores `8-12`, five distinct physical cores with no SMT sibling
  sharing. The server peer is pinned to CPU `24`, and client rows are pinned to CPUs `25-28`;
  an `n=4` client uses four distinct physical cores and `n=8` oversubscribes the usable
  `4`-core quota.
- Toolchain observed in metadata: Node `v24.21.0`, cargo `1.98.0`, rustc `1.98.1`, hyper
  `1.13.1`, tokio `1.54.2`, Lean `4.35.0` commit `eb6cafb7`, LeanIn `v0.26.1` at
  `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`, and sc_tls `v0.8.0` at
  `766d720d0cc55416b634772b192f807265c2e6c2`. Measured code state:
  `git_head=24703a380717ec249cf6730837ca33b8a3f91317`.
- Windows: warmup `0.3` s and measure `1.0` s for the core, handshake, workload, duplex, and
  anchor selections; delegated LeanIn/Std backpressure used `0.3` s warmup and `0.5` s measure;
  the fast anchor backpressure selection used `0.2` s warmup and `0.5` s measure. Connection
  sampling interval was `50` ms. Host load from concurrent work was elevated and variable over
  the campaign (`load_before`/`load_after` per row; representative values around `14-26`, with
  the separate Node selection reaching `48.98` and the delegated backpressure h1 selection
  reaching `33.84`). The same-host loopback caveat applies: client and peer share one host,
  kernel, loopback path, and quota, so rows measure the combined pair rather than a remote
  network path.

### Harness, backends, row families, and options

`bench/scripts/run-client-scaling.sh` is the campaign orchestrator. It validates declared arms,
protocols, workloads, sweeps, and options before any build or process start, starts one fresh
`anchor-hyper` loopback peer per row, observes client/server CPU and connection counts, and
emits fixed-order row families. Its default declaration has `35` arms: LeanIn
`lean-client-n1`, `lean-client-n2`, `lean-client-n4`, `lean-client-n8`, `lean-standalone`,
`lean-originpool`; `std-standalone`; Node `node-h1`, `node-h2`, `node-h1-cluster-c1/c2/c4/c8`,
`node-h2-cluster-c1/c2/c4/c8`; hyper `hyper-h1-single`, `hyper-h1-single-c2/c4/c8`,
`hyper-h1-multi-t1/t2/t4/t8`, `hyper-h2-single`, `hyper-h2-single-c2/c4/c8`,
`hyper-h2-multi-t1/t2/t4/t8`; loadgen `loadgen-anchor-h1`, `loadgen-anchor-h2`. The
`--matrix default|matched` option selects the matrix profile (default `default`); `matched`
restricts to the 24 matched reference/ceiling arms (`lean-client-n1/n2/n4/n8`, `node-h1`,
`node-h2`, `node-h1-cluster-c2/c4/c8`, `node-h2-cluster-c2/c4/c8`, `hyper-h1-single`,
`hyper-h1-multi-t1/t2/t4/t8`, `hyper-h2-single`, `hyper-h2-multi-t1/t2/t4/t8`,
`loadgen-anchor-h1`, `loadgen-anchor-h2`) and defaults to `bodyless` and concurrency `8`.
Workloads are `bodyless`, `small`, `upload`, `streaming`,
`duplex`, `subscription`, `handshake`, and `backpressure`. Options are `--matrix default|matched`, `--arm`/`--arms`,
`--protocol`/`--protocols`, `--workload`/`--workloads`, `--handshake cold|reuse`,
`--workers`, `--processes`, `--tokio-workers`, `--connections`, `--max-connections`,
`--m`, `--clients`, `--concurrency`, `--pending-limit`, `--warmup-seconds`,
`--measure-seconds`, `--rounds`, `--server-cpus`, `--client-cpus`, `--out`, `--no-build`,
`--native`/`--execution native|interpreted`, `--observe-interval-ms`, and `-h`/`--help`.

Row families and their exact key counts:

- `cscale-meta` has `56` keys in fixed order: `timestamp host kernel arch nproc nproc_all nproc_usable cpu_model cpu_governor lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota usable_cpu_disclosure ram_total_mb ram_available_mb node_version cargo_version rustc_version hyper_version tokio_version lean_version lean_commit git_head leanin_pin sc_tls_pin pinning server_cpus client_cpus load_before load_after warmup_seconds measure_seconds rounds arms workloads protocols execution observation_interval_ms out_dir connection_observation duplex_211 backpressure_construction cpu_quota_source matrix_profile matched_construction caveat`. `cpu_quota_source` is `none` when `cpu_quota=unavailable`; `matrix_profile` is `default|matched`; `matched_construction` is `none` for `default` and `concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling` for `matched`.
- `cscale` has `57` keys in fixed order: `round arm client execution protocol workload runtime workers declared_workers processes clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction load_before load_after peer_port pinning declared_construction observed_connections_samples observed_connections_min observed_connections_median observed_connections_max observation_source observation_window duplex_211 backpressure_construction source_harness source_row total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s client_process_model client_role server_construction server_cpu_construction match_class matched_against diagnostic_reason`; LeanIn HTTP/2 delegated
  backpressure rows append `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after
  `diagnostic_reason`.
- `cscale-child` has `24` keys in fixed order: `round arm slot pid status connections max_connections m concurrency handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns observed_connections_samples observed_connections_min observed_connections_median observed_connections_max start_offset_ms`.
- Node cluster wrapper rows keep the `46`-key `cscale` prefix (the 11 standardized tail keys omitted) and have their own parser; the harness rejects a wrapper row in its 57-key grammar and the wrapper rejects a harness row in its 46-key grammar.

Backends and construction:

- **Direct LeanIn timing rows** (`lean-client-n1/n2/n4/n8`, `lean-standalone`,
  `lean-originpool`; `source_harness=client-scaling-leanin-driver`) run the repository's
  `bench/scripts/client-scaling-leanin-driver.lean` directly against the per-row
  `anchor-hyper` peer. The driver uses the public `TransportLeanin.Client.Client`,
  `Standalone`, `OriginPool`, and `Http.*` entry points. `lean-client-n*` constructs one public
  `Client` on a benchmark-owned executor with `n` worker lanes and distributes the offered
  concurrency across pinned lanes with `workerCountFor concurrency workers w`
  (floor/remainder), so each pinned worker lane starts that many concurrent timed loops and
  the total in-flight offered concurrency equals `--concurrency`; H1 uses per-worker
  `maxConnections` pools (`connections = workers * effective maxConnections`) and H2 uses one
  connection per worker (`connections = workers`). `lean-standalone` constructs one public
  `Standalone` on worker lane `0` and drives all offered concurrency from that owner lane;
  `lean-originpool` constructs one `OriginPool` and two `Client` handles sharing it on worker
  lane `0`, both resolving to the shared `(worker, PoolKey)` entry. Handshake `cold` constructs
  a fresh `Standalone` per operation; `reuse` retains the arm's configured client/pool across
  requests. Workloads are `bodyless`, `small`, `upload`, `streaming`, `duplex` (H2),
  `subscription` (H2), and `handshake` (cold/reuse); responses are validated for status `200`,
  exact body bytes/chunks, and `Content-Length` when present; `upload` and `duplex` wrap a
  `BodySource` so `openReader`/`next` call counts and durations are recorded. Duplex on `lean-client-n4`/`n8` is refused under the known HTTP/2 duplex receive-cancellation race
  (issue #211); stable arms are `lean-standalone`, `lean-client-n1`, `lean-client-n2`, and
  `lean-originpool`. The driver reports standardized timing fields: `window_cpu_s` is
  measured-window process CPU self ticks, `pre_window_cpu_s` is process CPU from process start
  through warmup, `total_cpu_s` is CPU at measure end, and `total_wall_s` is driver-entry-to-row
  wall, with `cpu_construction=client-window-self`. It uses a fixed 514-bucket bounded log
  histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`; bucket 0 zero, 16
  linear sub-buckets per octave over `[1, 2^32)`, fixed overflow bucket) and exposes normalized
  `cinv-timing` fields `total_wall_s`, `max_ns`, `sampler_kind`, `sampler_buckets`,
  `task_count`, and `lane_loops` appended after `source_next_ns` and before `server_cpu_s`,
  with lane loop counts summing to `task_count`. Pinned `profile` mode distributes the request
  quota across `plan.concurrency` loops per worker lane the same way timing mode does (profile
  concurrency parity) and records the same `task_count`/`lane_loops` fields. Optional
  `--metered` prints a diagnostic `cinv-meter` row. Direct raw files are
  `.row/.client.out/.client.err/.peer.out/.peer.err/.connections.samples` (`.row` is the
  normalized `cinv-timing` line and `.client.out` carries one `cinv-client` row), with no
  `.source.*`, `.children.row`, `.pidfile`, or `source/` directory.
- **Native LeanIn scratch cache:** direct native rows use untracked
  `bench/results/client-scaling/native-build/leanin/`. `Main.lean` is a byte copy of
  `bench/scripts/client-scaling-leanin-driver.lean`; the harness generates a scratch
  `lakefile.lean` (`fixedToolchain := true`, path dependency `../../../../../packages/transport-leanin`,
  `lean_exe cscale_leanin_driver`, `moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]`) and
  `lake-manifest.json` (transport-leanin, http, sc_tls/leanin pins read from
  `packages/transport-leanin/lake-manifest.json`, plus LeanIn's inherited `«leanin-core»`
  entry when the pinned adapter manifest declares it: type `path`, inherited `true`, copy
  `false`, `manifestFile` `lake-manifest.json`, empty scope, and `configFile`/`dir` derived
  from the pinned adapter entry), copies `lean-toolchain`, and materializes
  `.lake/packages/leanin` and `.lake/packages/sc_tls` from the package `.lake/packages`
  directories verified against the manifest revisions (including the manifest-derived
  `leanin-core` package file in the copied `leanin` checkout when declared). It writes a 64-hex provenance
  fingerprint at `.lake/cscale-provenance` and builds `.lake/build/bin/cscale_leanin_driver`.
  A matching provenance and executable binary reuse the cache without `lake build`. With
  `--no-build`, direct native rows require matching provenance, an executable binary, and
  valid materialized dependencies, and otherwise refuse before `--out` creation or peer start
  with diagnostics including `native driver provenance does not match ... rerun without --no-build`, `native driver binary missing at`, and `missing materialized dependency` /
  `does not match manifest rev`. Interpreted rows run the template through `lake env lean --run` and need no native cache.
- **Delegated `std-standalone` timing rows** call `bench/scripts/run-client-investigation.sh timing [--native]` through its public CLI (`source_harness=run-client-investigation`) and
  keep `.row/.source.out/.source.err/.peer.out/.peer.err/.connections.samples` plus
  `source/<row-base>/` (optional `.cinv.row`).
- **Delegated LeanIn/Std backpressure rows** call `bench/scripts/run-client-perf.sh --workloads backpressure` with its fixed bounded construction: H1 `max_connections=1`
  `concurrency=8`; H2 `max_connections=default` `m=8` `concurrency=1`; `pending_limit=64`
  (`source_harness=run-client-perf`). LeanIn H2 rows carry `handshake=cold` and the suffix
  `backpressure_prefix_bytes=98304 backpressure_cancel=true`: they validate a `98304`-byte
  (`96` KiB) response prefix and cancel below the production `1024`-frame response cap and
  are not a full `256` KiB LeanIn H2 pass; Node and hyper anchors validate the full `256` KiB
  response.
- **Node and Node cluster rows:** `node-h1`/`node-h2` run the single-process
  `bench/anchor-node/client.mjs` (`source_harness=anchor-node-client`).
  `node-{h1,h2}-cluster-cN` run `bench/scripts/node-cluster-client.mjs`
  (`source_harness=node-cluster-client`), which forks `N` child processes of the existing
  `bench/anchor-node/client.mjs`, distributes offered concurrency floor/remainder over the
  processes, and emits one aggregate `cscale` row followed by `N` `cscale-child` rows in slot
  order `1..N`. Aggregate definitions: `processes=workers=declared_workers=N`,
  `connections=sum(child connections)`, `concurrency=sum(child concurrency)`,
  `completed/failed/busy=sum(child)`, `req_s=sum(child req_s)`, `p50_ns`/`p99_ns` are
  completed-weighted means of child percentiles (`p50_agg=p99_agg=completed_weighted_mean`),
  and `wall_s=max(child wall_s)`. Children start independently without a barrier;
  `start_offset_ms` records each child's spawn offset. Raw files are
  `.row/.children.row/.source.out/.source.err/.peer.out/.peer.err/.pidfile`, with no
  `.connections.samples`.
- **Hyper rows** invoke `bench/anchor-hyper --role client` directly
  (`source_harness=anchor-hyper-client`). Single-runtime arms run `runtime=single`
  (`workers=1`) including explicit connection pools (`hyper-{h1,h2}-single-c2/c4/c8`);
  multi-runtime arms run `runtime=multi --tokio-workers N` for `N` in `{1,2,4,8}` with
  connections matched to thread count by default and `--connections` overriding the
  declaration. Anchor rows observe established loopback TCP connections to the peer port from
  `/proc/net/tcp` and `/proc/net/tcp6` state `01` sampled every `50` ms during the client run
  with upper median.
- **Loadgen ceiling rows:** `loadgen-anchor-h1` and `loadgen-anchor-h2` start the same
  `anchor-hyper` server peer and run `h2load` against it (`--h1 -c 1 -m 1` for H1, `-p h2c -m 8 -c 1` for H2); they are load-generator/anchor-server ceiling references
  (`client_role=loadgen-anchor-server-ceiling`, `match_class=ceiling-reference`,
  `diagnostic_reason=loadgen-ceiling`,
  `matched_against=server=anchor-hyper;workload=bodyless;protocol=<p>;connections=1;m=<m>`)
  and are distinct from the server-side h2load rows of `run-serving-matrix.sh`. Their rows
  carry `client=h2load`, `runtime=h2load`,
  `declared_construction=h2load-anchor-server-ceiling-h1|h2`, `source_harness=h2load`,
  `cpu_construction=loadgen-window-proc-tree`, `client_process_model=h2load-process`, one
  connection, `pending_limit=concurrency`, fixed concurrency/m `1/1` H1 and `8/8` H2, and a
  21-key raw `cperf-client` `.row`.
- **Construction, roles, and match classification:** every row carries `client_process_model`
  (`single-process-carrier-threads`, `single-process-client-facade`,
  `single-process-event-loop`, `multi-process-event-loops`,
  `single-process-current-thread-runtime`, `single-process-multi-thread-tokio-runtime`, or
  `h2load-process`), `client_role` (`client-vs-anchor` or `loadgen-anchor-server-ceiling`),
  `server_construction` built from the peer's `serve-server` line
  (`anchor-hyper;runtime=<single|multi>;workers=<N>;declared_workers=<N|auto>;workload=<mode>;max_streams=<n>`),
  and `server_cpu_construction=peer-proc-tree-invocation`. `match_class=matched-reference`
  identifies rows on the 22 matched-reference arms at `connections=workers`, `concurrency=8`,
  `m=1` for
  H1 or `m=8` for H2, `max_connections=default`, `workload=bodyless`, with server
  `anchor-hyper`; `match_class=ceiling-reference` identifies the loadgen ceiling rows;
  `match_class=diagnostic-only` rows carry `matched_against=none` and a reason
  (`connections-not-workers`, `concurrency-not-matched`, `m-not-matched`,
  `max-connections-not-default`, `arm-not-matched`, `non-distributed-client`,
  `cluster-c1-duplicate-single`, `single-runtime-connections-sweep`, `workload-not-bodyless`,
  or `handshake-cold`/`handshake-reuse`) and are never matched-reference evidence.
- **Declared versus observed connections:** every row carries the declared construction (`workers`, `declared_workers`, `processes`, `clients`, `connections`, `max_connections`, `m`, `concurrency`, `declared_construction`) and externally observed established loopback
  connections to `peer_port` sampled over the `peer-active`, `client-run`, or `child-run`
  window as `observed_connections_samples`, `observed_connections_min`,
  `observed_connections_median`, and `observed_connections_max`. Node cluster rows sample
  per-child `/proc/<pid>/fd` socket inodes in `node-cluster-client.mjs`. LeanIn worker threads
  share one process, so per-worker connection distribution is declared by per-worker
  construction and externally observed only at process/server total. No data-path relay is
  used. Cold-handshake rows create ephemeral per-operation connections, so observed max and
  median can exceed the persistent declared connection count; min/median samples are diluted
  by the wider peer-active window, while max matches declared connections on steady rows.
  `client_cpu_s` equals `window_cpu_s` on every row and is the measured-window process CPU;
  `pre_window_cpu_s` is process CPU from process start through warmup, `total_cpu_s` is at
  measure end, and `total_wall_s` is driver entry to row. `cpu_construction` is
  `client-window-self` (direct LeanIn, delegated std timing and perf non-backpressure, and
  single-process anchor/backpressure client window CPU), `client-window-child-sum` (Node
  cluster child window sum, with aggregate `total_wall_s` the maximum child total wall),
  `loadgen-window-proc-tree` (h2load measured-invocation proc-tree CPU), or
  `std-invocation-proc-tree` (delegated std backpressure external proc-tree CPU).
  `server_cpu_s` is the peer process-tree from before client start through the row
  (`server_cpu_construction=peer-proc-tree-invocation`); Node and hyper anchors emit
  `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and `measure_wall_s`
  through the opt-in `ANCHOR_METRICS_DIR` sidecar while their default 21-key `cperf-client`
  stdout row is unchanged. `cpu_quota=unavailable` is accepted as an explicit token with
  `cpu_quota_source=none` when no readable cgroup quota source exists, and
  `usable_cpu_disclosure` carries the same token. `completed=0` is rejected (strict
  `completed>0` retained); the earlier `completed=0` observation under issue #225 was caused
  by warmup in-flight work consuming the measured window and is fixed by separate warmup and
  measure phases.

### Commands

All commands ran from the repository root inside one dev-shell invocation under the mandated
scope, one heavy run at a time, with `--no-build` used where the script/cache state already
existed. Every group was launched as:

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh <group arguments>
```

The exact group arguments for the successful campaign groups (output directories under
`bench/results/client-scaling/campaign-s2b/`):

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h1 --workloads bodyless --concurrency 32 --max-connections default,1,2,4 --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-h1-maxconn
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h2 --workloads bodyless --concurrency 1,8,32,64 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-h2-conc
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 2 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-bodyless-r2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-standalone,lean-originpool --protocols h1 --workloads bodyless --concurrency 1,8 --max-connections default,4 --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/standalone-originpool-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-standalone,lean-originpool --protocols h2 --workloads bodyless --concurrency 1,8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/standalone-originpool-h2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms std-standalone --protocols h1 --workloads bodyless --concurrency 1,8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/std-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-standalone,node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h1-multi-t4,hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 2 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/controls
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h1,node-h2,node-h1-cluster-c1,node-h1-cluster-c2,node-h1-cluster-c4,node-h1-cluster-c8,node-h2-cluster-c1,node-h2-cluster-c2,node-h2-cluster-c4,node-h2-cluster-c8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/node-all
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms hyper-h1-single,hyper-h1-single-c2,hyper-h1-single-c4,hyper-h1-single-c8,hyper-h1-multi-t1,hyper-h1-multi-t2,hyper-h1-multi-t4,hyper-h1-multi-t8,hyper-h2-single,hyper-h2-single-c2,hyper-h2-single-c4,hyper-h2-single-c8,hyper-h2-multi-t1,hyper-h2-multi-t2,hyper-h2-multi-t4,hyper-h2-multi-t8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/hyper-all
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,std-standalone,node-h1-cluster-c4,hyper-h1-multi-t4 --protocols h1 --workloads handshake --handshake cold --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h1-cold
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,std-standalone,node-h1-cluster-c4,hyper-h1-multi-t4 --protocols h1 --workloads handshake --handshake reuse --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h1-reuse
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,node-h2-cluster-c4,hyper-h2-multi-t4 --protocols h2 --workloads handshake --handshake cold --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h2-cold
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,node-h2-cluster-c4,hyper-h2-multi-t4 --protocols h2 --workloads handshake --handshake reuse --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h2-reuse
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-standalone,node-h1-cluster-c4 --protocols h1 --workloads small,upload,streaming --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads small --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-small
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone --protocols h2 --workloads upload --concurrency 1 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-upload-c1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads upload --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-upload-anchors
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads streaming --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-streaming
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads subscription --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-subscription
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads duplex --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/duplex-anchors
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --execution interpreted --arms lean-standalone,lean-client-n1,lean-originpool --protocols h2 --workloads duplex --concurrency 2 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/duplex-interpreted-leanin
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,std-standalone,lean-originpool --protocols h1 --workloads backpressure --warmup-seconds 0.3 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-leanin-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1 --protocols h2 --workloads backpressure --warmup-seconds 0.3 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-leanin-h2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h2-single --protocols h1,h2 --workloads backpressure --concurrency 4 --max-connections default --warmup-seconds 0.2 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-anchors-fast
```

Two further commands were recorded as failed/limited selections and contributed no rows to the
tables: the native LeanIn duplex command (`--no-build --execution native --arms lean-standalone,lean-client-n1,lean-originpool --protocols h2 --workloads duplex --concurrency 2 ... --out bench/results/client-scaling/campaign-s2b/duplex-native-leanin`)
exited `1` with the issue #211 error; the full anchor backpressure command (`--no-build --arms node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h1-multi-t4, hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads backpressure --concurrency 4 ...`) exited `1` on `hyper-h1-multi-t4`; a retry produced no rows and was terminated by a
`120` s outer timeout (its `.err` records `shutting down`) and is not used. The successful
fast anchor backpressure selection above replaced it.

### Recorded rows (campaign-s2b)

All `193` successful aggregate `cscale` rows from the 24 campaign groups are reproduced below,
per group, with every row carrying its unit and construction cell. Columns are as printed in the
raw `cscale` rows; `p50_us` and `p99_us` are `p50_ns / 1000` and `p99_ns / 1000` rounded to
three decimals; `req_s` is requests per second printed to three decimals; `client_cpu_s` and
`server_cpu_s` are CPU seconds; `wall_s` is the measured wall window seconds; load is the first
field of `/proc/loadavg` before and after; `observed min/median/max (samples)` is the observed
established loopback connection count with sample count. Values are recorded as printed and
never asserted.

### core-h1-maxconn (16 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/bodyless | mc=default m=1 c=32 hs=none | 1/1 | 1 | 0/1/1 (24) | 7902 | 7902.000 | 3829.426 | 7682.436 | 0.930 | 0.070 | 1.004 | 22.14->22.14 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/bodyless | mc=1 m=1 c=32 hs=none | 1/1 | 1 | 0/1/1 (24) | 7742 | 7742.000 | 3826.450 | 7788.648 | 0.920 | 0.090 | 1.004 | 22.14->21.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/bodyless | mc=2 m=1 c=32 hs=none | 1/1 | 2 | 0/2/2 (24) | 7589 | 7589.000 | 3839.234 | 7859.513 | 0.890 | 0.110 | 1.009 | 21.33->21.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/bodyless | mc=4 m=1 c=32 hs=none | 1/1 | 4 | 0/4/4 (23) | 8370 | 8370.000 | 3296.480 | 9524.265 | 0.860 | 0.090 | 1.004 | 21.33->21.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=default m=1 c=32 hs=none | 2/1 | 2 | 0/2/2 (23) | 8717 | 8717.000 | 3170.300 | 11046.344 | 1.470 | 0.100 | 1.003 | 21.33->21.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=1 m=1 c=32 hs=none | 2/1 | 2 | 0/2/2 (22) | 6562 | 6562.000 | 3664.151 | 13590.551 | 1.180 | 0.100 | 1.008 | 21.33->21.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (22 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=2 m=1 c=32 hs=none | 2/1 | 4 | 0/4/4 (22) | 5182 | 5182.000 | 5952.289 | 13654.854 | 0.940 | 0.080 | 1.008 | 21.06->21.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (22 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=4 m=1 c=32 hs=none | 2/1 | 8 | 0/8/8 (23) | 9466 | 9466.000 | 2663.714 | 10497.439 | 1.270 | 0.100 | 1.006 | 21.06->21.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=default m=1 c=32 hs=none | 4/1 | 4 | 0/4/4 (25) | 10732 | 10732.000 | 2458.313 | 9441.247 | 1.930 | 0.110 | 1.005 | 21.06->20.50 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=1 m=1 c=32 hs=none | 4/1 | 4 | 0/4/4 (23) | 9918 | 9918.000 | 2611.325 | 14114.690 | 2.080 | 0.140 | 1.009 | 20.50->20.50 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=2 m=1 c=32 hs=none | 4/1 | 8 | 0/8/8 (23) | 15810 | 15810.000 | 1908.807 | 5208.773 | 2.040 | 0.150 | 1.002 | 20.50->20.50 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=4 m=1 c=32 hs=none | 4/1 | 16 | 0/16/16 (23) | 20487 | 20487.000 | 1414.184 | 4415.983 | 3.070 | 0.160 | 1.002 | 20.50->20.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 16 vs observed min/median/max 0/16/16 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=default m=1 c=32 hs=none | 8/1 | 8 | 0/8/8 (24) | 11717 | 11717.000 | 2239.356 | 8922.247 | 2.840 | 0.150 | 1.004 | 20.06->20.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=1 m=1 c=32 hs=none | 8/1 | 8 | 0/8/8 (23) | 14004 | 14004.000 | 1877.106 | 7831.941 | 3.120 | 0.130 | 1.004 | 20.06->20.06 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=2 m=1 c=32 hs=none | 8/1 | 16 | 0/16/16 (23) | 16852 | 16852.000 | 1662.668 | 6915.876 | 3.160 | 0.140 | 1.004 | 20.06->20.13 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 16 vs observed min/median/max 0/16/16 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=4 m=1 c=32 hs=none | 8/1 | 32 | 0/32/32 (23) | 18355 | 18355.000 | 1453.730 | 6472.541 | 3.480 | 0.150 | 1.003 | 20.13->20.13 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 32 vs observed min/median/max 0/32/32 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |

### core-h2-conc (16 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=1 hs=none | 1/1 | 1 | 0/1/1 (23) | 3765 | 3765.000 | 235.669 | 953.657 | 0.900 | 0.080 | 1.000 | 20.13->20.12 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (23) | 4654 | 4654.000 | 1652.448 | 3596.452 | 0.970 | 0.100 | 1.001 | 20.12->20.12 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=32 hs=none | 1/1 | 1 | 0/1/1 (23) | 4554 | 4554.000 | 7138.670 | 10829.932 | 0.930 | 0.090 | 1.003 | 20.12->20.12 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=64 hs=none | 1/1 | 1 | 0/1/1 (24) | 4719 | 4719.000 | 13944.475 | 18550.140 | 0.980 | 0.100 | 1.012 | 20.12->20.03 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=1 hs=none | 2/1 | 2 | 0/1/1 (23) | 2772 | 2772.000 | 253.944 | 1797.224 | 0.970 | 0.080 | 1.000 | 20.03->20.03 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=8 hs=none | 2/1 | 2 | 0/2/2 (23) | 8878 | 8878.000 | 766.229 | 3953.412 | 1.750 | 0.140 | 1.001 | 20.03->20.03 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=32 hs=none | 2/1 | 2 | 0/2/2 (24) | 8170 | 8170.000 | 3603.465 | 9769.492 | 1.720 | 0.150 | 1.002 | 20.03->19.15 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=64 hs=none | 2/1 | 2 | 0/2/2 (24) | 8812 | 8812.000 | 7348.570 | 10602.569 | 1.870 | 0.160 | 1.007 | 19.15->19.15 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=1 hs=none | 4/1 | 4 | 0/1/1 (24) | 2978 | 2978.000 | 321.643 | 854.839 | 1.640 | 0.040 | 1.000 | 19.15->19.15 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 0/4/4 (23) | 14078 | 14078.000 | 538.516 | 1379.589 | 3.240 | 0.170 | 1.001 | 19.15->18.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=32 hs=none | 4/1 | 4 | 0/4/4 (23) | 17549 | 17549.000 | 1657.017 | 4694.052 | 3.460 | 0.230 | 1.002 | 18.26->18.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=64 hs=none | 4/1 | 4 | 0/4/4 (25) | 17734 | 17734.000 | 3423.001 | 7036.896 | 3.570 | 0.220 | 1.003 | 18.26->18.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=1 hs=none | 8/1 | 8 | 0/1/1 (24) | 2109 | 2109.000 | 413.839 | 2254.505 | 1.980 | 0.040 | 1.000 | 18.26->18.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=8 hs=none | 8/1 | 8 | 0/8/8 (24) | 11093 | 11093.000 | 612.377 | 3378.085 | 2.800 | 0.160 | 1.002 | 18.26->17.11 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=32 hs=none | 8/1 | 8 | 0/8/8 (25) | 15265 | 15265.000 | 1837.161 | 5930.408 | 3.580 | 0.200 | 1.003 | 17.11->17.11 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=64 hs=none | 8/1 | 8 | 0/8/8 (25) | 19448 | 19448.000 | 2888.243 | 9232.489 | 3.550 | 0.230 | 1.007 | 17.11->17.11 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |

### core-bodyless-r2 (16 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 8247 | 8247.000 | 934.510 | 1521.298 | 0.930 | 0.080 | 1.001 | 14.71->14.71 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4884 | 4884.000 | 1581.332 | 3358.508 | 0.970 | 0.080 | 1.001 | 14.71->14.71 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=default m=1 c=8 hs=none | 2/1 | 2 | 0/2/2 (24) | 10739 | 10739.000 | 796.227 | 3944.153 | 1.650 | 0.140 | 1.001 | 14.71->14.65 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=8 hs=none | 2/1 | 2 | 0/2/2 (24) | 8152 | 8152.000 | 1030.032 | 3291.221 | 1.790 | 0.160 | 1.002 | 14.65->14.65 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 18361 | 18361.000 | 367.911 | 1485.881 | 3.140 | 0.190 | 1.001 | 14.65->14.65 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 12089 | 12089.000 | 552.233 | 2677.059 | 2.840 | 0.180 | 1.001 | 14.65->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=default m=1 c=8 hs=none | 8/1 | 8 | 0/8/8 (24) | 16154 | 16154.000 | 429.118 | 2025.228 | 3.260 | 0.160 | 1.002 | 15.00->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=8 hs=none | 8/1 | 8 | 0/8/8 (25) | 11504 | 11504.000 | 628.728 | 2368.012 | 2.800 | 0.140 | 1.001 | 15.00->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/bodyless | mc=default m=8 c=8 hs=none | 8/1 | 8 | 0/8/8 (25) | 9553 | 9553.000 | 698.120 | 3931.670 | 2.210 | 0.140 | 1.002 | 15.00->15.40 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (25 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/bodyless | mc=default m=1 c=8 hs=none | 8/1 | 8 | 0/8/8 (23) | 13622 | 13622.000 | 485.996 | 2824.782 | 2.980 | 0.140 | 1.001 | 15.40->15.40 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 0/4/4 (23) | 9317 | 9317.000 | 673.162 | 4165.155 | 1.950 | 0.130 | 1.001 | 15.40->15.40 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 11505 | 11505.000 | 482.940 | 3725.377 | 1.780 | 0.100 | 1.001 | 15.40->16.09 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n2 | h2/bodyless | mc=default m=8 c=8 hs=none | 2/1 | 2 | 0/2/2 (23) | 8951 | 8951.000 | 799.443 | 3633.421 | 1.790 | 0.120 | 1.002 | 16.09->16.09 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n2 | h1/bodyless | mc=default m=1 c=8 hs=none | 2/1 | 2 | 0/2/2 (23) | 8477 | 8477.000 | 675.476 | 4812.979 | 1.210 | 0.090 | 1.001 | 16.09->16.09 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4794 | 4794.000 | 1574.359 | 3543.100 | 0.960 | 0.090 | 1.002 | 16.09->15.84 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (23) | 4659 | 4659.000 | 1480.591 | 6371.798 | 0.720 | 0.070 | 1.002 | 15.84->15.84 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |

### standalone-originpool-h1 (8 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-standalone | h1/bodyless | mc=default m=1 c=1 hs=none | 1/1 | 1 | 0/1/1 (24) | 5583 | 5583.000 | 123.906 | 1440.735 | 0.700 | 0.060 | 1.000 | 15.84->15.84 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (23) | 6714 | 6714.000 | 979.095 | 4586.457 | 0.790 | 0.060 | 1.001 | 15.84->15.77 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h1/bodyless | mc=4 m=1 c=1 hs=none | 1/1 | 4 | 0/1/1 (24) | 5563 | 5563.000 | 130.819 | 1011.667 | 0.750 | 0.060 | 1.000 | 15.77->15.77 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h1/bodyless | mc=4 m=1 c=8 hs=none | 1/1 | 4 | 0/4/4 (24) | 9378 | 9378.000 | 772.532 | 2159.284 | 0.910 | 0.090 | 1.001 | 15.77->15.77 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-originpool | h1/bodyless | mc=default m=1 c=1 hs=none | 1/1 | 1 | 0/1/1 (24) | 6620 | 6620.000 | 127.533 | 644.898 | 0.850 | 0.060 | 1.000 | 15.77->15.63 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h1-two-clients-shared-pool; p50_agg=single/p99_agg=single |
| lean-originpool | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 7486 | 7486.000 | 949.479 | 2648.555 | 0.890 | 0.080 | 1.001 | 15.63->15.63 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h1-two-clients-shared-pool; p50_agg=single/p99_agg=single |
| lean-originpool | h1/bodyless | mc=4 m=1 c=1 hs=none | 1/1 | 4 | 0/1/1 (23) | 4785 | 4785.000 | 134.506 | 1805.990 | 0.680 | 0.060 | 1.001 | 15.63->15.63 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h1-two-clients-shared-pool; p50_agg=single/p99_agg=single |
| lean-originpool | h1/bodyless | mc=4 m=1 c=8 hs=none | 1/1 | 4 | 0/4/4 (24) | 8583 | 8583.000 | 787.129 | 3048.227 | 0.840 | 0.070 | 1.001 | 15.63->15.42 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h1-two-clients-shared-pool; p50_agg=single/p99_agg=single |

### standalone-originpool-h2 (4 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-standalone | h2/bodyless | mc=default m=8 c=1 hs=none | 1/1 | 1 | 0/1/1 (24) | 3753 | 3753.000 | 221.683 | 1154.990 | 0.820 | 0.080 | 1.000 | 15.26->15.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| lean-standalone | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4778 | 4778.000 | 1650.855 | 3436.577 | 0.960 | 0.100 | 1.001 | 15.26->15.26 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| lean-originpool | h2/bodyless | mc=default m=8 c=1 hs=none | 1/1 | 1 | 0/1/1 (24) | 4146 | 4146.000 | 219.529 | 585.075 | 0.920 | 0.070 | 1.000 | 15.26->15.56 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h2-two-clients-shared-single; p50_agg=single/p99_agg=single |
| lean-originpool | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4702 | 4702.000 | 1600.910 | 3779.410 | 0.950 | 0.080 | 1.002 | 15.56->15.56 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-originpool-h2-two-clients-shared-single; p50_agg=single/p99_agg=single |

### std-h1 (2 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| std-standalone | h1/bodyless | mc=1 m=1 c=1 hs=none | 1/1 | 1 | 0/1/1 (29) | 3481 | 3481.000 | 220.650 | 1984.280 | 1.030 | 0.040 | 1.001 | 15.56->15.56 | run-client-investigation | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (29 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; std/native; std-standalone-single-h1; p50_agg=single/p99_agg=single |
| std-standalone | h1/bodyless | mc=1 m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (29) | 4395 | 4395.000 | 1472.966 | 10734.419 | 1.120 | 0.050 | 1.002 | 15.56->15.44 | run-client-investigation | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (29 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; std/native; std-standalone-single-h1; p50_agg=single/p99_agg=single |

### controls (28 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 7547 | 7547.000 | 939.110 | 2943.347 | 0.880 | 0.070 | 1.001 | 15.44->15.44 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4838 | 4838.000 | 1542.799 | 3397.292 | 0.970 | 0.100 | 1.002 | 15.44->15.44 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 15660 | 15660.000 | 360.577 | 2591.266 | 2.400 | 0.130 | 1.001 | 15.00->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 12581 | 12581.000 | 548.395 | 1827.482 | 2.760 | 0.150 | 1.001 | 15.00->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 8147 | 8147.000 | 921.154 | 1730.547 | 0.910 | 0.070 | 1.001 | 15.00->15.00 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (23) | 4978 | 4978.000 | 1575.151 | 2888.753 | 0.970 | 0.090 | 1.001 | 15.00->17.40 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 21678 | 21678.000 | 311.904 | 1776.575 | 1.110 | 0.200 | 1.302 | 17.40->17.40 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h1-effective-max-connections; p50_agg=single/p99_agg=single |
| node-h2 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 64206 | 64206.000 | 97.956 | 439.487 | 1.690 | 0.420 | 1.300 | 17.40->17.40 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h1-cluster-c4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (29) | 66513 | 66513.000 | 83.369 | 679.636 | 3.760 | 0.430 | 1.300 | 17.40->20.25 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (29 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 91631 | 91631.000 | 48.180 | 774.751 | 4.060 | 0.680 | 1.300 | 20.25->20.25 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h1-single | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 64442 | 64442.000 | 121.772 | 140.598 | 0.550 | 0.490 | 1.300 | 20.25->20.25 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 167177 | 167177.000 | 41.660 | 133.194 | 1.500 | 0.900 | 1.301 | 20.25->23.52 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 150392 | 150392.000 | 56.257 | 77.147 | 1.090 | 1.020 | 1.301 | 23.52->25.08 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 131665 | 131665.000 | 52.801 | 118.305 | 2.530 | 0.960 | 1.301 | 25.08->25.08 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 132065 | 132065.000 | 51.919 | 117.244 | 2.560 | 0.960 | 1.300 | 25.08->25.08 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 151890 | 151890.000 | 55.626 | 74.802 | 1.090 | 1.030 | 1.301 | 25.08->26.51 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 168642 | 168642.000 | 39.115 | 128.064 | 1.670 | 0.910 | 1.301 | 26.51->26.51 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-single | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 57904 | 57904.000 | 127.112 | 296.655 | 0.550 | 0.480 | 1.300 | 26.51->26.51 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 91611 | 91611.000 | 50.356 | 458.060 | 4.320 | 0.700 | 1.300 | 26.51->25.91 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 55523 | 55523.000 | 91.461 | 1014.713 | 3.380 | 0.380 | 1.302 | 23.70->22.68 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 59784 | 59784.000 | 97.676 | 400.333 | 1.620 | 0.390 | 1.300 | 22.68->22.68 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (25) | 21613 | 21613.000 | 316.703 | 1076.941 | 1.140 | 0.180 | 1.303 | 22.68->22.68 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (25 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 2; node/anchor; node-single-h1-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-standalone | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4985 | 4985.000 | 1582.365 | 2860.961 | 0.970 | 0.080 | 1.002 | 22.68->21.75 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| lean-standalone | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 7444 | 7444.000 | 932.898 | 3742.640 | 0.890 | 0.090 | 1.001 | 21.75->21.75 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 14461 | 14461.000 | 522.766 | 1331.577 | 3.550 | 0.210 | 1.001 | 21.75->21.75 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 0/4/4 (24) | 19343 | 19343.000 | 355.547 | 1780.492 | 3.200 | 0.170 | 1.001 | 21.75->21.75 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (23) | 4961 | 4961.000 | 1581.463 | 2860.219 | 0.980 | 0.100 | 1.001 | 21.75->20.41 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 7374 | 7374.000 | 933.088 | 3361.755 | 0.860 | 0.090 | 1.001 | 20.41->20.41 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 2; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |

### node-all (10 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| node-h1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 22831 | 22831.000 | 314.559 | 708.320 | 1.180 | 0.190 | 1.300 | 48.98->45.85 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h1-effective-max-connections; p50_agg=single/p99_agg=single |
| node-h2 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 62051 | 62051.000 | 97.366 | 297.256 | 1.670 | 0.410 | 1.300 | 45.85->45.85 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h1-cluster-c1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (28) | 18868 | 18868.000 | 324.528 | 3902.594 | 1.180 | 0.170 | 1.305 | 45.85->45.85 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c2 | h1/bodyless | mc=default m=1 c=8 hs=none | 2/2 | 2 | 0/2/2 (28) | 33277 | 33277.000 | 161.883 | 2816.736 | 1.930 | 0.270 | 1.300 | 45.85->43.22 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 38391 | 38391.000 | 156.801 | 2199.967 | 2.820 | 0.270 | 1.301 | 43.22->43.22 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c8 | h1/bodyless | mc=default m=1 c=8 hs=none | 8/8 | 8 | 0/8/8 (29) | 47226 | 47226.000 | 95.204 | 1400.249 | 3.770 | 0.330 | 1.301 | 43.22->43.22 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (29 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (28) | 53504 | 53504.000 | 100.832 | 752.755 | 1.550 | 0.350 | 1.300 | 43.22->40.08 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c2 | h2/bodyless | mc=default m=8 c=8 hs=none | 2/2 | 2 | 0/2/2 (28) | 72487 | 72487.000 | 63.212 | 1001.098 | 2.450 | 0.500 | 1.301 | 40.08->40.08 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 0/2/2 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 58495 | 58495.000 | 50.419 | 3035.308 | 3.230 | 0.520 | 1.301 | 40.08->40.08 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c8 | h2/bodyless | mc=default m=8 c=8 hs=none | 8/8 | 8 | 0/8/8 (29) | 50207 | 50207.000 | 89.938 | 2472.964 | 4.180 | 0.450 | 1.302 | 40.08->37.83 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (29 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |

### hyper-all (16 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| hyper-h1-single | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 43848 | 43848.000 | 140.658 | 1738.332 | 0.430 | 0.400 | 1.300 | 18.58->18.58 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-single-c2 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 2 | 2/2/2 (23) | 130222 | 130222.000 | 73.790 | 130.870 | 0.910 | 0.880 | 1.301 | 18.58->18.05 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 2/2/2 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-single-c4 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 4 | 4/4/4 (23) | 148014 | 148014.000 | 38.454 | 153.823 | 0.930 | 0.880 | 1.301 | 18.05->18.05 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-single-c8 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 8 | 8/8/8 (23) | 142064 | 142064.000 | 47.651 | 188.710 | 0.890 | 0.830 | 1.301 | 18.05->18.05 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 8/8/8 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t1 | h1/bodyless | mc=default m=1 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 45891 | 45891.000 | 140.077 | 622.517 | 0.470 | 0.400 | 1.300 | 18.05->17.40 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t2 | h1/bodyless | mc=default m=1 c=8 hs=none | 2/1 | 2 | 2/2/2 (23) | 127613 | 127613.000 | 61.968 | 137.522 | 0.930 | 0.850 | 1.301 | 17.40->17.40 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 2/2/2 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t4 | h1/bodyless | mc=default m=1 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 131234 | 131234.000 | 38.564 | 190.754 | 0.900 | 0.800 | 1.301 | 17.40->17.40 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h1-multi-t8 | h1/bodyless | mc=default m=1 c=8 hs=none | 8/1 | 8 | 8/8/8 (23) | 143624 | 143624.000 | 41.650 | 246.429 | 0.950 | 0.820 | 1.301 | 17.40->17.69 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 8/8/8 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 146179 | 146179.000 | 56.808 | 81.204 | 1.080 | 1.020 | 1.301 | 17.69->17.69 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single-c2 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 2 | 2/2/2 (23) | 140107 | 140107.000 | 58.211 | 103.237 | 1.070 | 1.000 | 1.301 | 17.69->17.69 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 2/2/2 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single-c4 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 4 | 4/4/4 (23) | 131117 | 131117.000 | 67.299 | 100.010 | 1.030 | 0.990 | 1.300 | 17.69->17.32 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single-c8 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 8 | 8/8/8 (23) | 122004 | 122004.000 | 78.840 | 88.659 | 1.030 | 0.990 | 1.301 | 17.32->17.32 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 8/8/8 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t1 | h2/bodyless | mc=default m=8 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 149205 | 149205.000 | 54.955 | 82.367 | 1.080 | 1.030 | 1.301 | 17.32->17.32 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t2 | h2/bodyless | mc=default m=8 c=8 hs=none | 2/1 | 2 | 2/2/2 (476) | 140240 | 140240.000 | 63.932 | 94.209 | 1.840 | 0.970 | 1.301 | 17.32->18.04 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 2 vs observed min/median/max 2/2/2 (476 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/bodyless | mc=default m=8 c=8 hs=none | 4/1 | 4 | 4/4/4 (22) | 91413 | 91413.000 | 66.246 | 608.569 | 0.960 | 0.780 | 1.301 | 18.04->18.04 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (22 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t8 | h2/bodyless | mc=default m=8 c=8 hs=none | 8/1 | 8 | 8/8/8 (23) | 50980 | 50980.000 | 70.955 | 3132.008 | 0.630 | 0.450 | 1.301 | 18.04->18.04 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 8/8/8 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### handshake-h1-cold (7 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/handshake | mc=default m=1 c=8 hs=cold | 1/1 | 1 | 0/5/8 (19) | 4284 | 4284.000 | 1808.465 | 4710.444 | 0.910 | 0.160 | 1.001 | 22.63->21.54 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/5/8 (19 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/handshake | mc=default m=1 c=8 hs=cold | 4/1 | 4 | 0/5/152 (14) | 6820 | 6820.000 | 1047.145 | 3963.461 | 2.680 | 0.300 | 1.001 | 21.54->21.54 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/5/152 (14 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/handshake | mc=default m=1 c=8 hs=cold | 8/1 | 8 | 0/5/7 (14) | 5355 | 5355.000 | 1273.335 | 5263.447 | 2.790 | 0.240 | 1.001 | 21.54->21.54 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/5/7 (14 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-standalone | h1/handshake | mc=default m=1 c=8 hs=cold | 1/1 | 1 | 0/3/7 (10) | 4415 | 4415.000 | 1797.384 | 2829.530 | 0.940 | 0.170 | 1.001 | 21.54->20.45 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/3/7 (10 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| std-standalone | h1/handshake | mc=1 m=1 c=8 hs=cold | 1/1 | 1 | 0/6/7 (15) | 3622 | 3622.000 | 2082.948 | 5535.705 | 2.380 | 0.190 | 1.001 | 20.45->20.45 | run-client-investigation | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/6/7 (15 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; std/native; std-standalone-single-h1; p50_agg=single/p99_agg=single |
| node-h1-cluster-c4 | h1/handshake | mc=default m=1 c=8 hs=cold | 4/4 | 4 | 0/3/7 (7) | 20270 | 20270.000 | 225.199 | 4406.780 | 4.640 | 0.600 | 1.300 | 20.45->20.45 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/3/7 (7 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h1-multi-t4 | h1/handshake | mc=default m=1 c=8 hs=cold | 4/1 | 4 | 0/8/10 (6) | 13875 | 13875.000 | 225.920 | 5767.307 | 2.560 | 0.510 | 1.300 | 20.45->19.54 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/8/10 (6 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |

### handshake-h1-reuse (7 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/handshake | mc=default m=1 c=8 hs=reuse | 1/1 | 1 | 0/1/1 (11) | 7371 | 7371.000 | 940.121 | 3156.763 | 0.870 | 0.070 | 1.001 | 19.54->19.54 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (11 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/handshake | mc=default m=1 c=8 hs=reuse | 4/1 | 4 | 0/4/4 (11) | 16347 | 16347.000 | 472.510 | 3036.896 | 2.620 | 0.130 | 1.001 | 19.54->18.69 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (11 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n8 | h1/handshake | mc=default m=1 c=8 hs=reuse | 8/1 | 8 | 0/8/8 (11) | 14891 | 14891.000 | 452.853 | 2119.598 | 2.640 | 0.110 | 1.002 | 18.69->18.69 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (11 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-standalone | h1/handshake | mc=default m=1 c=8 hs=reuse | 1/1 | 1 | 0/1/1 (11) | 7923 | 7923.000 | 916.536 | 1862.879 | 0.890 | 0.060 | 1.001 | 18.69->18.69 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (11 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| std-standalone | h1/handshake | mc=1 m=1 c=8 hs=reuse | 1/1 | 1 | 0/1/1 (14) | 5679 | 5679.000 | 178.480 | 11220.415 | 1.380 | 0.040 | 1.003 | 18.69->17.92 | run-client-investigation | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (14 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; std/native; std-standalone-single-h1; p50_agg=single/p99_agg=single |
| node-h1-cluster-c4 | h1/handshake | mc=default m=1 c=8 hs=reuse | 4/4 | 4 | 0/4/4 (14) | 53363 | 53363.000 | 106.015 | 1045.713 | 4.670 | 0.370 | 1.302 | 17.92->17.92 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (14 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h1-multi-t4 | h1/handshake | mc=default m=1 c=8 hs=reuse | 4/1 | 4 | 4/4/4 (11) | 154268 | 154268.000 | 40.327 | 157.741 | 1.220 | 0.880 | 1.301 | 17.92->17.92 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (11 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |

### handshake-h2-cold (6 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/handshake | mc=default m=8 c=8 hs=cold | 1/1 | 1 | 0/5/7 (8) | 3262 | 3262.000 | 2343.876 | 3585.510 | 0.890 | 0.190 | 1.003 | 16.88->16.88 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/5/7 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/handshake | mc=default m=8 c=8 hs=cold | 4/1 | 4 | 0/5/8 (6) | 2951 | 2951.000 | 2474.444 | 8334.568 | 1.980 | 0.240 | 1.003 | 16.88->16.88 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/5/8 (6 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/handshake | mc=default m=8 c=8 hs=cold | 8/1 | 8 | 0/8/8 (6) | 2639 | 2639.000 | 2667.462 | 7587.886 | 2.220 | 0.250 | 1.004 | 16.88->20.58 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 0/8/8 (6 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/handshake | mc=default m=8 c=8 hs=cold | 1/1 | 1 | 0/7/8 (6) | 3034 | 3034.000 | 2310.361 | 5612.983 | 0.860 | 0.200 | 1.003 | 20.58->20.58 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/7/8 (6 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/handshake | mc=default m=8 c=8 hs=cold | 4/4 | 4 | 0/9/9 (2) | 11194 | 11194.000 | 370.292 | 6287.209 | 4.840 | 0.660 | 1.310 | 20.58->20.58 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/9/9 (2 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-multi-t4 | h2/handshake | mc=default m=8 c=8 hs=cold | 4/1 | 4 | 0/8/9 (3) | 16274 | 16274.000 | 411.534 | 3678.909 | 0.970 | 0.860 | 1.300 | 20.58->19.81 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/8/9 (3 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### handshake-h2-reuse (6 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/handshake | mc=default m=8 c=8 hs=reuse | 1/1 | 1 | 0/1/1 (8) | 4729 | 4729.000 | 1600.720 | 4286.345 | 0.940 | 0.090 | 1.001 | 19.81->19.81 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n4 | h2/handshake | mc=default m=8 c=8 hs=reuse | 4/1 | 4 | 0/4/4 (8) | 11900 | 11900.000 | 531.192 | 2793.261 | 2.600 | 0.170 | 1.001 | 19.81->19.81 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-client-n8 | h2/handshake | mc=default m=8 c=8 hs=reuse | 8/1 | 8 | 2/8/8 (8) | 11668 | 11668.000 | 626.484 | 1864.793 | 2.830 | 0.180 | 1.001 | 19.81->20.14 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 8 vs observed min/median/max 2/8/8 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/handshake | mc=default m=8 c=8 hs=reuse | 1/1 | 1 | 1/1/1 (8) | 4948 | 4948.000 | 1530.897 | 3832.711 | 0.950 | 0.090 | 1.001 | 20.14->20.14 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/handshake | mc=default m=8 c=8 hs=reuse | 4/4 | 4 | 0/4/4 (8) | 59236 | 59236.000 | 56.627 | 2536.812 | 4.770 | 0.530 | 1.304 | 20.14->20.14 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (8 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-multi-t4 | h2/handshake | mc=default m=8 c=8 hs=reuse | 4/1 | 4 | 4/4/4 (8) | 90629 | 90629.000 | 70.625 | 461.158 | 1.200 | 0.830 | 1.301 | 20.14->20.05 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (8 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### workloads-h1 (12 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/small | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (8) | 5390 | 5390.000 | 1009.443 | 6097.266 | 0.700 | 0.060 | 1.002 | 20.05->20.05 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/upload | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (8) | 2648 | 2648.000 | 2217.975 | 9094.526 | 0.680 | 0.150 | 1.002 | 20.05->19.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n1 | h1/streaming | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (8) | 3681 | 3681.000 | 1602.092 | 6826.155 | 0.750 | 0.050 | 1.002 | 19.33->19.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/small | mc=default m=1 c=8 hs=none | 4/1 | 4 | 4/4/4 (8) | 15220 | 15220.000 | 387.869 | 3401.259 | 2.620 | 0.130 | 1.001 | 19.33->19.33 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/upload | mc=default m=1 c=8 hs=none | 4/1 | 4 | 4/4/4 (8) | 6982 | 6982.000 | 1022.247 | 3988.127 | 2.200 | 0.330 | 1.001 | 19.33->18.82 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-client-n4 | h1/streaming | mc=default m=1 c=8 hs=none | 4/1 | 4 | 0/4/4 (8) | 7332 | 7332.000 | 664.015 | 5874.040 | 1.840 | 0.100 | 1.002 | 18.82->18.82 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-standalone | h1/small | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (8) | 5668 | 5668.000 | 1088.955 | 5443.249 | 0.710 | 0.070 | 1.001 | 18.82->18.82 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h1/upload | mc=default m=1 c=8 hs=none | 1/1 | 1 | 0/1/1 (8) | 3187 | 3187.000 | 1990.542 | 7120.876 | 0.800 | 0.170 | 1.002 | 18.82->21.08 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| lean-standalone | h1/streaming | mc=default m=1 c=8 hs=none | 1/1 | 1 | 1/1/1 (8) | 4744 | 4744.000 | 1561.494 | 3991.804 | 0.930 | 0.060 | 1.002 | 21.08->21.08 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (8 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h1-pool; p50_agg=single/p99_agg=single |
| node-h1-cluster-c4 | h1/small | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (10) | 39936 | 39936.000 | 130.149 | 1975.566 | 4.540 | 0.270 | 1.301 | 21.08->21.08 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (10 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c4 | h1/upload | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (12) | 35093 | 35093.000 | 201.173 | 1900.981 | 4.520 | 0.290 | 1.301 | 21.08->22.91 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (12 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h1-cluster-c4 | h1/streaming | mc=default m=1 c=8 hs=none | 4/4 | 4 | 0/4/4 (12) | 35981 | 35981.000 | 161.564 | 1936.298 | 4.440 | 0.300 | 1.302 | 22.91->22.91 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (12 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |

### workloads-h2-small (6 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/small | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4494 | 4494.000 | 1747.379 | 2891.939 | 0.950 | 0.110 | 1.002 | 25.75->25.75 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/small | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 4486 | 4486.000 | 1749.313 | 2995.206 | 0.950 | 0.110 | 1.001 | 25.75->24.73 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h2 | h2/small | mc=default m=8 c=8 hs=none | 1/1 | 1 | 0/1/1 (24) | 59518 | 59518.000 | 109.298 | 447.543 | 1.660 | 0.420 | 1.300 | 24.73->24.73 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/small | mc=default m=8 c=8 hs=none | 4/4 | 4 | 0/4/4 (28) | 84753 | 84753.000 | 54.745 | 693.189 | 4.440 | 0.690 | 1.313 | 24.73->24.73 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-single | h2/small | mc=default m=8 c=8 hs=none | 1/1 | 1 | 1/1/1 (23) | 140606 | 140606.000 | 60.305 | 85.663 | 1.100 | 1.030 | 1.301 | 24.73->23.47 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/small | mc=default m=8 c=8 hs=none | 4/1 | 4 | 4/4/4 (23) | 116281 | 116281.000 | 64.824 | 143.193 | 1.310 | 0.970 | 1.301 | 23.47->23.47 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### workloads-h2-upload-c1 (2 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/upload | mc=default m=8 c=1 hs=none | 1/1 | 1 | 0/1/1 (23) | 1492 | 1492.000 | 592.138 | 2500.383 | 0.880 | 0.120 | 1.001 | 23.47->23.47 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/upload | mc=default m=8 c=1 hs=none | 1/1 | 1 | 0/1/1 (24) | 1602 | 1602.000 | 526.603 | 2662.813 | 0.900 | 0.130 | 1.001 | 23.47->22.55 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |

### workloads-h2-upload-anchors (4 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| node-h2 | h2/upload | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (24) | 31300 | 31300.000 | 87.397 | 568.453 | 1.470 | 0.370 | 1.300 | 22.55->22.55 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/upload | mc=default m=8 c=4 hs=none | 4/4 | 4 | 0/4/4 (28) | 38292 | 38292.000 | 66.885 | 975.567 | 3.540 | 0.480 | 1.302 | 22.55->22.55 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-single | h2/upload | mc=default m=8 c=4 hs=none | 1/1 | 1 | 1/1/1 (23) | 68134 | 68134.000 | 57.290 | 82.186 | 0.960 | 0.980 | 1.300 | 22.55->21.31 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/upload | mc=default m=8 c=4 hs=none | 4/1 | 4 | 4/4/4 (23) | 49041 | 49041.000 | 65.836 | 225.921 | 1.030 | 0.800 | 1.300 | 21.31->21.31 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### workloads-h2-streaming (5 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/streaming | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (24) | 1922 | 1922.000 | 2032.892 | 4137.081 | 0.910 | 0.240 | 1.001 | 21.31->21.31 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/streaming | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (24) | 1921 | 1921.000 | 2044.074 | 4486.266 | 0.910 | 0.270 | 1.002 | 21.31->20.48 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (24 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/streaming | mc=default m=8 c=4 hs=none | 4/4 | 4 | 0/4/4 (30) | 18079 | 18079.000 | 153.334 | 2494.017 | 2.660 | 0.670 | 1.304 | 20.48->20.48 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (30 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-single | h2/streaming | mc=default m=8 c=4 hs=none | 1/1 | 1 | 1/1/1 (23) | 24110 | 24110.000 | 201.544 | 264.624 | 0.900 | 0.910 | 1.300 | 20.48->20.48 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/streaming | mc=default m=8 c=4 hs=none | 4/1 | 4 | 4/4/4 (23) | 22215 | 22215.000 | 215.310 | 366.017 | 1.100 | 0.830 | 1.300 | 20.48->19.56 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### workloads-h2-subscription (5 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/subscription | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (23) | 1920 | 1920.000 | 1973.840 | 4721.315 | 0.900 | 0.220 | 1.001 | 19.56->19.56 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/subscription | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (23) | 1908 | 1908.000 | 2030.969 | 5008.271 | 0.900 | 0.250 | 1.001 | 19.56->19.56 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/native; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/subscription | mc=default m=8 c=4 hs=none | 4/4 | 4 | 0/4/4 (28) | 16973 | 16973.000 | 186.864 | 2240.622 | 2.250 | 0.600 | 1.302 | 19.56->19.20 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-single | h2/subscription | mc=default m=8 c=4 hs=none | 1/1 | 1 | 1/1/1 (23) | 23675 | 23675.000 | 203.137 | 276.477 | 0.890 | 0.900 | 1.300 | 19.20->19.20 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/subscription | mc=default m=8 c=4 hs=none | 4/1 | 4 | 4/4/4 (23) | 19859 | 19859.000 | 232.002 | 401.445 | 1.010 | 0.750 | 1.300 | 19.20->19.20 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### duplex-anchors (4 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| node-h2 | h2/duplex | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (23) | 13826 | 13826.000 | 185.383 | 3247.175 | 1.000 | 0.480 | 1.300 | 18.22->18.22 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h2-cluster-c4 | h2/duplex | mc=default m=8 c=4 hs=none | 4/4 | 4 | 0/4/4 (28) | 16152 | 16152.000 | 179.367 | 2152.516 | 2.360 | 0.600 | 1.300 | 18.22->18.22 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (28 samples, node-cluster-client-proc/child-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h2-single | h2/duplex | mc=default m=8 c=4 hs=none | 1/1 | 1 | 1/1/1 (23) | 19698 | 19698.000 | 193.699 | 319.008 | 0.970 | 0.950 | 1.300 | 18.22->18.22 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-multi-t4 | h2/duplex | mc=default m=8 c=4 hs=none | 4/1 | 4 | 4/4/4 (23) | 17837 | 17837.000 | 205.481 | 497.358 | 1.140 | 0.860 | 1.300 | 18.22->17.24 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 4/4/4 (23 samples, proc-net-tcp/client-run); w0.300/m1.000s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### duplex-interpreted-leanin (3 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/duplex | mc=default m=8 c=2 hs=none | 1/1 | 1 | 0/0/1 (51) | 146 | 146.000 | 13659.252 | 16193.529 | 1.020 | 0.030 | 1.005 | 17.24->16.82 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (51 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |
| lean-standalone | h2/duplex | mc=default m=8 c=2 hs=none | 1/1 | 1 | 0/0/1 (52) | 140 | 140.000 | 14006.262 | 21641.718 | 1.040 | 0.040 | 1.005 | 16.82->16.82 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (52 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-standalone-h2-single; p50_agg=single/p99_agg=single |
| lean-originpool | h2/duplex | mc=default m=8 c=2 hs=none | 1/1 | 1 | 0/0/1 (54) | 139 | 139.000 | 14259.485 | 17801.182 | 1.030 | 0.030 | 1.010 | 16.82->16.11 | client-scaling-leanin-driver | req/s; p50/p99 us=ns/1000; client_cpu_s driver-window; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (54 samples, proc-net-tcp/peer-active); w0.300/m1.000s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-originpool-h2-two-clients-shared-single; p50_agg=single/p99_agg=single |

### backpressure-leanin-h1 (3 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1/backpressure | mc=1 m=1 c=8 hs=none | 1/1 | 1 | 0/0/1 (699) | 6 | 12.000 | 641694.426 | 644441.820 | 3.110 | 0.000 | 1.369 | 11.45->11.45 | run-client-perf | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (699 samples, proc-net-tcp/peer-active); w0.300/m0.500s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-h1-workers-x-effective-max-connections; p50_agg=single/p99_agg=single |
| lean-originpool | h1/backpressure | mc=1 m=1 c=8 hs=none | 1/1 | 1 | 0/0/1 (539) | 6 | 12.000 | 645823.148 | 648992.246 | 3.000 | 0.000 | 1.390 | 28.00->29.04 | run-client-perf | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (539 samples, proc-net-tcp/peer-active); w0.300/m0.500s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-originpool-h1-two-clients-shared-pool; p50_agg=single/p99_agg=single |
| std-standalone | h1/backpressure | mc=1 m=1 c=8 hs=none | 1/1 | 1 | 0/0/1 (944) | 61 | 122.000 | 64443.286 | 68725.744 | 2.180 | 0.010 | 0.857 | 33.84->33.84 | run-client-perf | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (944 samples, proc-net-tcp/peer-active); w0.300/m0.500s; pinning server=24;client=25-28; round 1; std/interpreted; std-standalone-single-h1; p50_agg=single/p99_agg=single |

### backpressure-leanin-h2 (1 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h2/backpressure | mc=default m=8 c=1 hs=cold | 1/1 | 1 | 0/0/1 (100) | 1 | 2.000 | 286852.929 | 286852.929 | 4.050 | 0.010 | 0.850 | 24.94->26.30 | run-client-perf | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/0/1 (100 samples, proc-net-tcp/peer-active); w0.300/m0.500s; pinning server=24;client=25-28; round 1; leanin/interpreted; leanin-h2-one-connection-per-worker; p50_agg=single/p99_agg=single |

### backpressure-anchors-fast (6 rows)

| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| node-h1 | h1/backpressure | mc=default m=1 c=4 hs=none | 1/1 | 1 | 0/1/1 (14) | 462 | 924.000 | 3527.420 | 15316.688 | 0.530 | 0.110 | 0.703 | 27.15->27.15 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (14 samples, proc-net-tcp/client-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h1-effective-max-connections; p50_agg=single/p99_agg=single |
| node-h2 | h2/backpressure | mc=default m=8 c=4 hs=none | 1/1 | 1 | 0/1/1 (14) | 191 | 382.000 | 10312.836 | 14659.967 | 0.650 | 0.410 | 0.706 | 27.15->27.15 | anchor-node-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 0/1/1 (14 samples, proc-net-tcp/client-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; node/anchor; node-single-h2-connections; p50_agg=single/p99_agg=single |
| node-h1-cluster-c4 | h1/backpressure | mc=default m=1 c=4 hs=none | 4/4 | 4 | 0/4/4 (16) | 1308 | 2616.000 | 1130.025 | 7104.931 | 1.720 | 0.290 | 0.701 | 27.15->27.15 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (16 samples, node-cluster-client-proc/child-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h1-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| node-h2-cluster-c4 | h2/backpressure | mc=default m=8 c=4 hs=none | 4/4 | 4 | 0/4/4 (17) | 223 | 446.000 | 8697.187 | 14035.400 | 1.040 | 0.490 | 0.713 | 27.15->27.15 | node-cluster-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 4 vs observed min/median/max 0/4/4 (17 samples, node-cluster-client-proc/child-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; node/anchor; node-cluster-h2-sum-of-child-connections; p50_agg=completed_weighted_mean/p99_agg=completed_weighted_mean |
| hyper-h1-single | h1/backpressure | mc=default m=1 c=4 hs=none | 1/1 | 1 | 1/1/1 (13) | 1991 | 3982.000 | 973.655 | 1503.674 | 0.530 | 0.470 | 0.701 | 27.15->26.33 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (13 samples, proc-net-tcp/client-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h1-explicit-connection-pool; p50_agg=single/p99_agg=single |
| hyper-h2-single | h2/backpressure | mc=default m=8 c=4 hs=none | 1/1 | 1 | 1/1/1 (13) | 195 | 390.000 | 10410.972 | 14925.002 | 0.450 | 0.450 | 0.708 | 26.33->26.33 | anchor-hyper-client | req/s; p50/p99 us=ns/1000; client_cpu_s proc-tree; server_cpu_s peer process-tree; conn declared 1 vs observed min/median/max 1/1/1 (13 samples, proc-net-tcp/client-run); w0.200/m0.500s; pinning server=24;client=25-28; round 1; hyper/anchor; hyper-h2-explicit-connection-pool; p50_agg=single/p99_agg=single |

### Analysis and decision

- **H1 `maxConnections` scales per-worker connection pool capacity and throughput.** At
  concurrency `32` in `core-h1-maxconn`, observed connections equal declared connections for
  every `n`/`maxConnections`: `n1` `1/2/4`, `n2` `2/4/8`, `n4` `4/8/16`,
  `n8` `8/16/32` for `maxConnections` `1/2/4` (the default row equals `workers`). Throughput
  rises with pool size: `n4` `req_s` is `9918`/`15810`/`20487` for `maxConnections` `1/2/4`,
  so numerator/denominator `req_s(mc2)/req_s(mc1) = 15810/9918 = 1.594x` and
  `req_s(mc4)/req_s(mc1) = 20487/9918 = 2.066x` on the same protocol/workload/window/pinning
  construction; `n8` rises `14004`/`16852`/`18355` (`16852/14004 = 1.203x`,
  `18355/14004 = 1.311x`) under the same quota.
- **H2 multiplexed per-worker concurrency raises throughput.** In `core-h2-conc`, observed
  median/max equal workers at concurrency `8/32/64` (`n1` `1`, `n2` `2`, `n4` `4`, `n8` `8`;
  min `0`), while every concurrency `1` row shows observed min/median/max `0/1/1`
  (`n1`/`n2`/`n4`/`n8`) because idle lanes have no open connection yet; `n4` `req_s` rises
  `2978 -> 14078 -> 17549 -> 17734` at concurrency `1/8/32/64` (`14078/2978 = 4.727x`,
  `17549/2978 = 5.893x`, `17734/2978 = 5.955x` for numerator/denominator concurrency `32/8/64`
  rows over the concurrency `1` row). `n8` rises `2109 -> 11093 -> 15265 -> 19448`
  (`19448/2109 = 9.221x` at concurrency `64` over concurrency `1`) while exceeding the usable
  `4`-core quota.
- **Per-worker client scaling and controls.** `core-bodyless-r2` at concurrency `8` shows
  `n1` to `n4` scaling of about `1.9-2.9x` across rounds and protocols: round 1 `h1`
  `18361/8247 = 2.226x` and `h2` `12089/4884 = 2.475x` (numerator `n4` `req_s`, denominator
  `n1` `req_s`, same round/protocol/window/pinning); round 2 `h1` `11505/4659 = 2.469x` and
  `h2` `9317/4794 = 1.943x`; same-run `controls` round 1 `h1` `15660/7547 = 2.075x` and `h2`
  `12581/4838 = 2.600x`, round 2 `h1` `19343/7374 = 2.623x` and `h2` `14461/4961 = 2.915x`.
  In `core-bodyless-r2` round 1 `n8` rows are below `n4` (`h1` `16154` vs `18361`, `h2`
  `11504` vs `12089`); in round 2 under load `15-16` `n8` rows are above `n4` (`13622` vs
  `11505` `h1`, `9553` vs `9317` `h2`), consistent with `n8` exceeding the `4`-core usable
  quota; no `n8` result is treated as a scaling gain.
- **Node cluster and hyper runtime-thread anchors scale on H1.** On the same host/quota in
  `controls`, `node-h1` `21678` to `node-h1-cluster-c4` `66513` is
  `66513/21678 = 3.068x` and hyper `hyper-h1-single` `64442`/`57904` to `hyper-h1-multi-t4`
  `167177`/`168642` is `167177/64442 = 2.594x` (round 1) and `168642/57904 = 2.912x` (round
  2), `~2.6-3.1x` on the same construction (numerator multi/cluster `req_s`, denominator
  single `req_s`, matched protocol/workload/window). On H2, `node-h2` `64206` to
  `node-h2-cluster-c4` `91631` is `1.427x`, while `hyper-h2-multi-t4` is below
  `hyper-h2-single` (`131665` vs `150392` round 1, `132065` vs `151890` round 2), so runtime
  threads are not a uniform H2 multiplier at this construction. Node cluster `node-all` shows
  `h1` rising `22831 -> 47226` from single to cluster `c8` (`47226/22831 = 2.069x`) and `h2`
  `62051 -> 50207` (`0.809x`) under that selection's higher load.
- **Client CPU and wall.** For LeanIn driver-window rows (`cpu_construction=driver-window`;
  direct `source_harness=client-scaling-leanin-driver` rows), `n4` `client_cpu_s / wall_s` is
  about `1.6-3.6` cores (`1.640-3.559` observed) under the `4`-core quota (ratio construction:
  `client_cpu_s` driver-window self CPU seconds divided by `wall_s`; e.g. `controls` `h1`
  `2.400/1.001 = 2.398`, `h2` `2.760/1.001 = 2.757`; `core-bodyless-r2` round 1 `h1`
  `3.140/1.001 = 3.137`, `h2` `2.840/1.001 = 2.837`; `core-h2-conc` `n4` concurrency `64`
  `3.570/1.003 = 3.559`; lower `n4` rows include `core-h2-conc` concurrency `1`
  `1.640/1.000 = 1.640`, `core-bodyless-r2` round 2 `h1` `1.780/1.001 = 1.778` and `h2`
  `1.950/1.001 = 1.948`, and `workloads-h1` streaming `1.840/1.002 = 1.836`). `n4` client CPU
  tracks the offered work and per-request cost near the usable quota; `n1` driver-window rows
  use about `0.7-1.0` cores (`0.679-1.035` observed, with `workloads-h1` upload
  `0.680/1.002 = 0.679` low and `duplex-interpreted-leanin` `1.040/1.005 = 1.035` high).
  Delegated C1 backpressure rows use `cpu_construction=proc-tree` instead, where `n1`
  process-tree `client_cpu_s / wall_s` is about `2.2-4.8` cores (`2.158-4.765` observed:
  `backpressure-leanin-h1` `lean-client-n1` `3.110/1.369 = 2.272`, `lean-originpool`
  `3.000/1.390 = 2.158`, `std-standalone` `2.180/0.857 = 2.544`, and
  `backpressure-leanin-h2` `lean-client-n1` `4.050/0.850 = 4.765`).
- **No exposed client serialization/contention bottleneck; no production client change.**
  The campaign evidence shows no LeanIn-specific serialization or contention bottleneck beyond
  usable CPU quota, shared-host load, and per-request cost; the shared `ClientState` mutex is
  not identified as a bottleneck. No production client, server, runtime, protocol, or package
  source changed, no C3 fast-path work and no unrelated serving optimization are included, and
  existing client contracts are preserved.
- **Superseded rows.** The initial phase-1 delegated LeanIn rows under
  `bench/results/client-scaling/campaign/` used the investigation harness's one sequential
  timed loop per worker lane (its LeanIn timing driver ignored offered concurrency for
  `lean-client-n*`, so observed connections stayed at `workers` regardless of declared
  `max_connections`). Those phase-1 LeanIn sweep/bodyless rows are superseded by the direct
  driver rows recorded here and are not used as scaling evidence; the investigation driver,
  its scripts, and its contracts remain byte-unchanged, and delegation remains only for
  `std-standalone` timing and `run-client-perf.sh` backpressure.
- **Limits recorded with the campaign.**
  - Shared-host load from concurrent work was `~14-26` with spikes up to `48.98`; windows were
    short (`0.3` s warmup, `1.0` s measure; `0.5` s measure for delegated backpressure; `0.2` s
    warmup and `0.5` s measure for fast anchor backpressure) and `1-2` rounds, so small
    differences are within run noise and no cross-run causal attribution is claimed.
  - `n8` rows exceed the `4`-core usable quota; `hyper-h1-multi-t4` H1 streaming at
    concurrency `8` and H1 backpressure at concurrency `4` failed with
    `h1 request: operation was canceled` (recorded limitation; the fast anchor backpressure
    selection used `hyper-h1-single`/`hyper-h2-single` plus Node anchors/clusters).
  - Native LeanIn H2 duplex failed under issue #211 with
    `Http.H2.ProtocolError.unexpectedFrame (FrameType.data)` on the stable arms
    (`lean-standalone`, `lean-client-n1`, `lean-originpool`); no retry or masking was applied,
    stable-arm interpreted duplex rows at concurrency `2` are recorded separately, and
    `lean-client-n4`/`n8` duplex remains refused. The investigation harness's H2 upload at
    concurrency `8` no-row limitation was not re-run; H2 upload is recorded at concurrency `1`
    for LeanIn and concurrency `4` for anchors.
  - LeanIn H2 backpressure is a validated `98304`-byte prefix plus cancel below the production
    `1024`-frame response cap, not a full `256` KiB response; Node and hyper anchors validate
    the full `256` KiB response.
  - Cold handshake rows create ephemeral connections, so observed maximum connections can
    exceed declared persistent connections (e.g. `handshake-h1-cold` `n4` declared `4` with
    observed min/median/max `0/5/152` and `n8` declared `8` with `0/5/7`;
    `handshake-h2-cold` `n1` declared `1` with `0/5/7`); min/median connection samples are
    diluted by the peer-active window while max matches declared connections on steady rows.
  - Campaign outputs stay untracked under `bench/results/client-scaling/`; no raw artifact or
    native cache is committed. Values are recorded, never asserted.

### Reference-instance rows (pending)

No reference-instance rows are recorded here; canonical reference rows remain pending and are
prepared for a later reference-instance run outside this documentation change. Local rows in
this section are workstation development-loop measurements under the `4`-core scope quota on a
shared host, not canonical reference figures. The prepared bounded selection is split into a
LeanIn+Node+hyper bodyless run and a separate `std-standalone` HTTP/1.1 run (the first omits
`std-standalone` to keep its fixed HTTP/1.1 single-connection construction explicit; under a
mixed `--protocols h1,h2` filter `std-standalone` is accepted on h1 only and is refused only
when h1 is absent from the filter; both commands use the default declared `maxConnections` and
`pending_limit`, three rounds, `2` s warmup, and `5` s measure, and write untracked output):

```bash
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,node-h1,node-h2,node-h1-cluster-c1,node-h1-cluster-c2,node-h1-cluster-c4,node-h1-cluster-c8,node-h2-cluster-c1,node-h2-cluster-c2,node-h2-cluster-c4,node-h2-cluster-c8,hyper-h1-single,hyper-h1-single-c2,hyper-h1-single-c4,hyper-h1-single-c8,hyper-h1-multi-t1,hyper-h1-multi-t2,hyper-h1-multi-t4,hyper-h1-multi-t8,hyper-h2-single,hyper-h2-single-c2,hyper-h2-single-c4,hyper-h2-single-c8,hyper-h2-multi-t1,hyper-h2-multi-t2,hyper-h2-multi-t4,hyper-h2-multi-t8 --protocols h1,h2 --workloads bodyless --concurrency 8 --warmup-seconds 2 --measure-seconds 5 --rounds 3 --out bench/results/client-scaling-reference
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms std-standalone --protocols h1 --workloads bodyless --concurrency 8 --warmup-seconds 2 --measure-seconds 5 --rounds 3 --out bench/results/client-scaling-reference-std
```

Reference-instance needs: a `c4-highcpu-8` shape or documented equivalent (`8` vCPU, `16` GB
RAM, e.g. `nproc=8`), no desktop or background load, the Lean `4.35.0` toolchain closure,
materialized `leanin` at `v0.26.1` (`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`) and `sc_tls` at
`v0.8.0` (`766d720d0cc55416b634772b192f807265c2e6c2`), the Node `24`/cargo/rustc dev shell,
a writable untracked output directory, and a bounded time budget for three rounds across the
selected arms plus native scratch builds. Record the instance metadata, topology/quota/thread
environment, load, client/server CPU, declared versus observed connections, and the exact
commands with the resulting canonical rows; local rows remain development-loop history.

### Cadence

Re-measure this section whenever the client facade, the LeanIn pin or runtime, the scaling
driver or script, the anchors or Node cluster wrapper, the peer, `TransportStd.Client`, the
host, topology, or the scope CPU quota changes; a later reference-instance run replaces these
workstation development-loop rows only after its canonical rows are recorded.

## Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)

This section records the final workstation development-loop verification at measured code state `0537c9689093dd8d3f2acc62d62b2854545cb142` with LeanIn `v0.26.1` and sc_tls `v0.8.0`. All figures are recorded as printed and never asserted in bench drivers.

### Measured code state, host, topology, and cgroup construction

Measured code state is `0537c9689093dd8d3f2acc62d62b2854545cb142` (production and bench code final), with LeanIn `v0.26.1` at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87` and sc_tls `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`; documentation edits follow measurement and do not change the bench binaries or production sources, and raw outputs stay untracked under `bench/results/v2-final/`.
Host `guanyin`, Linux `6.18.68` x86_64, with host `nproc=32`/`nproc_all=32` and scope `nproc=4`; CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, CPU governor `performance`, 32 online CPUs `0-31`, 1 socket/16 cores/2 threads per core/1 NUMA node, `cpus_allowed_list=0-31`; `OMP_NUM_THREADS`/`LEAN_NUM_THREADS` are unset.
Construction used the exact scope `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% --`, with observed `memory.max=6442450944` and `cpu.max=400000 100000`; memory total 127907 MB, available 99863 MB at capture, swap 958/975 MB used, a shared host and swap limitation.
Printed tool versions: Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, Python `3.14.7`, h2load `nghttp2/1.70.0`, valgrind `3.27.1`, taskset util-linux `2.42.4`, cargo `1.98.0`, rustc `1.98.1`.

### Exact commands and raw outputs

All commands ran under the systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- scope.
The full standard gate exited 0. All 34 focused package, route, client, and HTTP/2 contract steps, run from the `AGENTS.md` check commands, also exited 0.
Raw outputs stay untracked under `bench/results/v2-final/`: `bench/results/v2-final/shared-scaling`, `bench/results/v2-final/shared-scaling-rerun`, `bench/results/v2-final/h1-old-shape`, `bench/results/v2-final/h1-callgrind`, `bench/results/v2-final/h1-callgrind-before`, `bench/results/v2-final/h2-callgrind`, `bench/results/v2-final/stage`, `bench/results/v2-final/client-fastpath-canonical`, `bench/results/v2-final/client-fastpath-timing-h2-streaming`, and `bench/results/v2-final/client-scaling`.
The focused package, route, client, and HTTP/2 contract commands are listed in `AGENTS.md` under Checks.
One earlier before-tree callgrind attempt that ran from the wrong working directory was discarded and is not used.

Commands run from the repository root (`$PWD`) and from the before-tree directory (`$TREE_BEFORE`):

```bash
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 --out bench/results/v2-final/shared-scaling
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 --out bench/results/v2-final/shared-scaling-rerun
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh --out bench/results/v2-final/h1-old-shape
TREE_BEFORE="$(mktemp -d)"
REPO="$PWD"
git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat')
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared --out "$REPO/bench/results/v2-final/h1-callgrind-before")
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out "$REPO/bench/results/v2-final/h1-callgrind-before")
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/v2-final/h2-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/v2-final/h2-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh canonical --arms lean-standalone,lean-client-n1,lean-client-n4,lean-originpool,std-standalone --workloads bodyless,small,upload,streaming,subscription,handshake --rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8 --server-cpus 24 --client-cpus 25-28 --out bench/results/v2-final/client-fastpath-canonical
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing --arm lean-standalone --protocol h2 --workload streaming --rounds 3 --warmup-seconds 1 --measure-seconds 2 --concurrency 1 --max-connections default --m 8 --server-cpus 24 --client-cpus 25-28 --out bench/results/v2-final/client-fastpath-timing-h2-streaming
nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone,node-h1,node-h2,hyper-h1-single,hyper-h1-multi-t4,hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads bodyless --concurrency 8 --warmup-seconds 0.2 --measure-seconds 0.8 --rounds 1 --out bench/results/v2-final/client-scaling
```

### Final shared scaling rows — incomplete under issue #217

The final shared-scaling run is incomplete under production finding #217 (`scidonia/sc-http-lean#217`). No source edits were made. The documentation states no stability claim is made, no clean-pass claim is made, and no complete 17-arm median table is presented; no median comparison against n=1 is presented.
The first run's raw output is under `bench/results/v2-final/shared-scaling`. The first run failed with `h1-single-queued-buffered-2 exited 139 after stdin EOF` (port 37743). The raw directory listing records that the first-run raw directory has 10 files: the 9 completed rows plus the failed arm's h1-single-queued-buffered-2-r1.txt h2load output.
The stress reproduction timed out in round 3: the server did not exit within 30s after stdin EOF.
The rerun's raw output is under `bench/results/v2-final/shared-scaling-rerun`. The rerun failed h1-single-queued-buffered-2 with h2load completed zero requests. The bounded rerun was the only rerun and no further shared-scaling reruns were made. There are no rounds 2/3 completed.
The remaining arms `h1-single-queued-buffered-2/4/8`, `h1-single-pinned-streaming-1`, and `h2-carrier-group-pinned-streaming-inline-1/2/4/8` have no final-tree rows. The h1-single-queued-buffered-1 spread (70921.80 vs 9935.00 req/s) is recorded as a host/instability caveat, not a stability claim.

The first run emitted these 9 round-1 rows:

| Arm | req/s | p50 | p99 | completed | server_cpu_s | client_cpu_s | load before -> after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1-carrier-group-queued-buffered-1 | 98860.20 | 38us | 71us | 494301 | 5.680 | 4.685 | 8.17->7.91 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-2 | 131960.00 | 27us | 52us | 659800 | 11.890 | 5.325 | 7.91->7.83 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-4 | 143902.00 | 26us | 41us | 719510 | 15.160 | 5.310 | 7.83->7.69 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-8 | 129320.80 | 29us | 47us | 646604 | 18.550 | 5.231 | 7.69->7.31 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-1 | 27064.80 | 146us | 162us | 135324 | 6.500 | 1.238 | 7.31->6.95 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-2 | 28121.00 | 139us | 187us | 140605 | 12.250 | 1.557 | 6.95->6.80 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-4 | 32215.20 | 113us | 269us | 161076 | 21.740 | 1.926 | 6.80->6.97 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-8 | 8220.80 | 332us | 793us | 41104 | 27.430 | 0.609 | 7.14->7.05 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-single-queued-buffered-1 | 70921.80 | 39us | 87us | 354609 | 8.040 | 3.233 | 7.05->6.80 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |

The rerun emitted these 9 round-1 rows:

| Arm | req/s | p50 | p99 | completed | server_cpu_s | client_cpu_s | load before -> after | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1-carrier-group-queued-buffered-1 | 104611.40 | 37us | 51us | 523057 | 5.700 | 4.670 | 4.07->3.98 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-2 | 148982.60 | 26us | 32us | 744913 | 12.110 | 5.404 | 3.98->4.31 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-4 | 132769.80 | 29us | 42us | 663849 | 10.690 | 5.229 | 4.31->4.48 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-queued-buffered-8 | 143224.40 | 27us | 40us | 716122 | 15.150 | 5.341 | 4.48->4.60 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-1 | 26792.20 | 148us | 161us | 133961 | 6.500 | 1.200 | 4.60->4.44 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-2 | 28036.60 | 141us | 179us | 140183 | 12.140 | 1.616 | 4.44->4.40 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-4 | 27565.80 | 116us | 316us | 137829 | 21.700 | 1.611 | 4.40->4.89 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-carrier-group-pinned-buffered-8 | 10008.20 | 329us | 592us | 50041 | 26.410 | 0.760 | 4.89->5.30 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |
| h1-single-queued-buffered-1 | 9935.00 | 79us | 239us | 49675 | 3.220 | 1.162 | 5.30->6.23 | req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after |

### Final H1 old-shape and callgrind rows

The before tree is historical commit `b6baef65a4f5a303dd19420b19807642d16de4d3` with LeanIn `v0.23.0` at commit `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` and sc_tls `v0.7.0` at commit `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`.
The H1 old-shape run printed this 15-line metadata block:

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

The old-shape table records all 27 rows. All 27 rows record `errors=0` in the raw log. The table prints `elapsed_ms` to one decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.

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

Callgrind metadata records `requests=200`, `path=/bench`, `server_cpu=2`, `client_cpu=3`, `pinning=taskset -c 2 server; taskset -c 3 client (disjoint)`, and `valgrind_version=valgrind-3.27.1`; callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off); these are workstation development-loop baselines; values are recorded, never asserted.
Before-tree profiles are `bench/results/v2-final/h1-callgrind-before/callgrind.h1-shared.out` and `bench/results/v2-final/h1-callgrind-before/callgrind.h1-compat.out`; final profiles are `bench/results/v2-final/h1-callgrind/callgrind.h1-single-pinned-buffered.out` and `bench/results/v2-final/h1-callgrind/callgrind.h1-compat.out`. Raw metadata timestamps are `2026-12-20T08:03:07Z`, `2026-12-20T08:03:14Z`, `2026-12-20T07:58:48Z`, and `2026-12-20T07:58:53Z`.
The before arm label h1-shared is the legacy accepted alias of h1-single-pinned-buffered.

| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1-shared | before (v0.23.0) | 20685351 | 103426.8 | 153752 | 2508858 | 12544.3 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| h1-single-pinned-buffered | after (v0.26.1) | 13594956 | 67974.8 | 113002 | 1859252 | 9296.3 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| h1-compat | before (v0.23.0) | 32455075 | 162275.4 | 303638 | 4720004 | 23600.0 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| h1-compat | after (v0.26.1) | 20142454 | 100712.3 | 204781 | 3157934 | 15789.7 | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

Deltas are computed as (after - before) / before * 100%.

- h1-single-pinned-buffered versus before h1-shared: -7,090,395 Ir (-34.3%), -35,452.0 Ir/req (-34.3%), -40,750 alloc calls (-26.5%), and -649,606 alloc Ir (-25.9%, -3,248.0 Ir/req).
- h1-compat: -12,312,621 Ir (-37.9%), -61,563.1 Ir/req (-37.9%), -98,857 alloc calls (-32.6%), and -1,562,070 alloc Ir (-33.1%, -7,810.3 Ir/req).

Limits and cadence: single loopback connection, 200 sequential requests, one before/after pair, shared host, values are recorded, never asserted. Re-measure when the H1 serving path, LeanIn pin, or bench-serving changes; no canonical claim is made.

### Final H2 callgrind and stage attribution

H2 callgrind profiles are `bench/results/v2-final/h2-callgrind/callgrind.h2-carrier-group-pinned-streaming-inline.out` (timestamp `2026-12-20T08:00:55Z`) and `bench/results/v2-final/h2-callgrind/callgrind.h2-carrier-group-pinned-streaming-dispatch-inline.out` (timestamp `2026-12-20T08:01:04Z`), with the same 200-request, `/bench`, `server_cpu=2`, `client_cpu=3`, disjoint-pinning construction and caveat as the H1 callgrind rows; no same-session before tree is recorded for H2, and the historical H2R and H2C paired sections are preserved; these are workstation development-loop rows with reference-instance pending.

| Arm | timestamp | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | http (share) | runtime (share) | alloc (share) | system (share) | other (share) | Ir/req unit and construction | alloc Ir/req unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2-carrier-group-pinned-streaming-inline | 2026-12-20T08:00:55Z | 65532519 | 327662.6 | 710935 | 11841433 | 59207.2 | 14053386 (21.4%) | 32480294 (49.6%) | 11841433 (18.1%) | 3243335 (4.9%) | 3914071 (6.0%) | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |
| h2-carrier-group-pinned-streaming-dispatch-inline | 2026-12-20T08:01:04Z | 65765458 | 328827.3 | 713523 | 11881384 | 59406.9 | 14049657 (21.4%) | 32595671 (49.6%) | 11881384 (18.1%) | 3284986 (5.0%) | 3953760 (6.0%) | Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |

Stage decomposition raw output is `bench/results/v2-final/stage/h2-carrier-group-pinned-streaming-dispatch-inline-pass1.dump`; all three rows use 400 requests, 1 pass, sample-rate 1; values are recorded, never asserted.

| Mode | spawns / channel / outcome-awaits (mean) | route-span p50 (us) | response-encode-write-complete p50 (us) | read-decode p50 (us) | decode-stream-open p50 (ns) | stream-open-handler-start p50 (us) | handler-start-handler-done p50 (us) | handler-done-response-encode p50 (ns) | connection-setup p50 (us) | client p50 (us) | client p99 (us) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2-carrier-group-pinned-streaming-dispatch-inline | 0.00 / 0.00 / 1.00 | 64.002 | 49.605 | 7.654 | 811 | 1.763 | 2.264 | 982 | 102.736 | 77.000 | 158.000 | 400 requests, 1 pass, sample-rate 1; latency p50 as printed (us/ns); crossing mean values per request; client p50/p99 = bench-side observation; values recorded, never asserted |
| h2-carrier-group-pinned-streaming-inline | 0.00 / 0.00 / 1.00 | 59.924 | 46.018 | 7.485 | 792 | 1.774 | 2.274 | 982 | 81.114 | 73.000 | 143.000 | 400 requests, 1 pass, sample-rate 1; latency p50 as printed (us/ns); crossing mean values per request; client p50/p99 = bench-side observation; values recorded, never asserted |
| h2-carrier-group-pinned-streaming | 4.00 / 6.00 / 1.00 | 72.929 | 51.659 | 8.656 | 2.706 | 6.402 | 501 | 1.583 | 128.374 | 134.000 | 304.000 | 400 requests, 1 pass, sample-rate 1; latency p50 as printed (us/ns); crossing mean values per request; client p50/p99 = bench-side observation; values recorded, never asserted |

### Final client fast-path paired and scaling rows

Canonical paired measurements: base revision 6d93a02c90156a0100655c9163800c4175270f0a, optimized revision 0537c9689093dd8d3f2acc62d62b2854545cb142, execution=interpreted, 34 cfab-meta keys, 405 cfab-pair rows = 81 variants x 5 metrics (req_s, p50_ns, p99_ns, client_cpu_s, server_cpu_s), pinning=server=24;client=25-28, load 5.25 -> 3.59, binary sha256 2f5cf92869b085a339fa27f8d4136284e4642e2bb289e906cf06389b17128eca on both trees, req_s ratio_opt_over_base range 0.8740-1.6239; raw outputs stay untracked under `bench/results/v2-final/client-fastpath-canonical/`.
Representative canonical rows (`ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity)`):

| Arm | protocol | workload | maxConnections | m | concurrency | handshake | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1 | bodyless | default | 1 | 8 | none | 881.250 | 1022.500 | 1.1603 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-client-n1 | h1 | bodyless | 1 | 1 | 8 | none | 878.750 | 1001.250 | 1.1394 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-client-n1 | h2 | bodyless | default | 8 | 8 | none | 605.000 | 630.000 | 1.0413 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-client-n1 | h2 | bodyless | default | 8 | 64 | none | 461.250 | 427.500 | 0.9268 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-client-n4 | h1 | bodyless | default | 1 | 8 | none | 2280.000 | 3236.250 | 1.4194 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-client-n4 | h2 | bodyless | default | 8 | 8 | none | 1286.250 | 1573.750 | 1.2235 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |
| lean-standalone | h1 | bodyless | default | 1 | 8 | none | 918.750 | 1005.000 | 1.0939 | req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree |

Native paired timing: execution=native, 39 cfab-pair rows = 13 metrics x 3 alternating rounds, base revision 6d93a02c90156a0100655c9163800c4175270f0a, optimized revision 0537c9689093dd8d3f2acc62d62b2854545cb142, native_provenance_base=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6, native_provenance_optimized=a7f4b86be6e4b4eb5bce683179fc001f41c7cda0f9f674e083fcf203be9526de, binary_sha256_base=66b8278237db8cb618f50f4fa10f018c45a46e9241e90998028f91313bd12b4b, binary_sha256_optimized=d20ace9aae6499b6196c374ed8fe49b0d153d676fabf0a8c5d71ac622b701106, load 3.72 -> 5.12; raw outputs stay untracked under `bench/results/v2-final/client-fastpath-timing-h2-streaming/`. Round 1 records h2_open_p50_ns 90562 -> 106664 (ratio 1.1778, ratio unit = multiplier (x)) and h2_pull_p50_ns 504899 -> 361479 (ratio 0.7159, ratio unit = multiplier (x)).

| Round | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 ns base | p50 ns optimized | p50 ns ratio (optimized/base; ratio unit = multiplier (x)) | p99 ns base | p99 ns optimized | p99 ns ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1644.000 | 2081.500 | 1.2661 | 600994 | 472710 | 0.7865 | 662582 | 559245 | 0.8440 | req/s = requests per second; p50/p99 = printed ns; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); native alternating paired round |
| 2 | 1580.500 | 2051.000 | 1.2977 | 608689 | 473351 | 0.7777 | 905224 | 673984 | 0.7445 | req/s = requests per second; p50/p99 = printed ns; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); native alternating paired round |
| 3 | 1564.000 | 2087.000 | 1.3344 | 604231 | 469915 | 0.7777 | 1749632 | 541602 | 0.3096 | req/s = requests per second; p50/p99 = printed ns; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); native alternating paired round |

Client scaling: 19 cscale rows from 13 declared arms, timestamp=2026-12-20T08:12:13Z, host=guanyin, kernel=6.18.68, nproc=4 and nproc_all=32, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, cpu_governor=performance, cpu_quota=400000/100000, pinning=none, node_version=v24.21.0, hyper 1.13.1 and tokio 1.54.2, git_head=0537c9689093dd8d3f2acc62d62b2854545cb142, leanin_pin=v0.26.1, sc_tls_pin=v0.8.0, load 4.65 -> 3.97, duplex_211=stable-lean-arms:lean-standalone,lean-client-n1,lean-client-n2,lean-originpool;refused:lean-client-n4,lean-client-n8;node-hyper-anchors-unaffected. The declared hyper arms are hyper-h1-multi-t4 and hyper-h2-multi-t4. All 19 rows have failed=0, busy=0, and pinning=none.

| Arm | Protocol | req_s | p50_us | p99_us | completed | failed | busy | client_cpu_s | server_cpu_s | wall_s | pinning | Unit and construction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lean-client-n1 | h1 | 9726.250 | 818.238 | 969.817 | 7781 | 0 | 0 | 0.750 | 0.050 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n1 | h2 | 6518.750 | 1205.395 | 2134.875 | 5215 | 0 | 0 | 0.780 | 0.070 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n2 | h1 | 16421.250 | 482.078 | 578.181 | 13137 | 0 | 0 | 1.500 | 0.110 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n2 | h2 | 12750.000 | 615.893 | 999.654 | 10200 | 0 | 0 | 1.560 | 0.120 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n4 | h1 | 27167.500 | 289.942 | 534.327 | 21734 | 0 | 0 | 2.880 | 0.210 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n4 | h2 | 19313.750 | 409.159 | 752.242 | 15451 | 0 | 0 | 2.880 | 0.180 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n8 | h1 | 19922.500 | 228.115 | 403.318 | 15938 | 0 | 0 | 2.910 | 0.220 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-client-n8 | h2 | 12780.000 | 381.336 | 823.158 | 10224 | 0 | 0 | 2.940 | 0.160 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-standalone | h1 | 9940.000 | 800.013 | 921.104 | 7952 | 0 | 0 | 0.760 | 0.050 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-standalone | h2 | 6600.000 | 1205.987 | 2053.941 | 5280 | 0 | 0 | 0.790 | 0.060 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-originpool | h1 | 9710.000 | 815.643 | 985.748 | 7768 | 0 | 0 | 0.760 | 0.050 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| lean-originpool | h2 | 6606.250 | 1200.296 | 2068.079 | 5285 | 0 | 0 | 0.790 | 0.060 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| std-standalone | h1 | 8111.250 | 121.442 | 32405.582 | 6489 | 0 | 0 | 1.370 | 0.050 | 0.801 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| node-h1 | h1 | 25522.500 | 292.858 | 530.510 | 20418 | 0 | 0 | 0.970 | 0.150 | 1.000 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| node-h2 | h2 | 68857.500 | 101.233 | 223.887 | 55086 | 0 | 0 | 1.510 | 0.430 | 1.000 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| hyper-h1-single | h1 | 62876.250 | 122.583 | 170.174 | 50301 | 0 | 0 | 0.440 | 0.390 | 1.000 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| hyper-h1-multi-t4 | h1 | 158717.500 | 43.342 | 136.600 | 126974 | 0 | 0 | 1.440 | 1.100 | 1.001 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| hyper-h2-single | h2 | 165463.750 | 47.390 | 82.998 | 132371 | 0 | 0 | 0.800 | 1.390 | 1.001 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |
| hyper-h2-multi-t4 | h2 | 168057.500 | 31.560 | 72.568 | 134446 | 0 | 0 | 2.160 | 1.780 | 1.029 | none | p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted |

### Limitations, reference-instance status, and cadence

The status is reference-instance-pending: no reference-instance rows are recorded or claimed, and no worker was leased, created, stopped, or deleted. No reference-instance rows are recorded for this verification and canonical rows remain pending outside this verification; all new rows are workstation development-loop rows under the shared host, swap, and load and the 6G/400% scope quota.
The incomplete shared-scaling rows under issue #217 are disclosed as incomplete above, with no stable result and no clean-pass claim.
The #211 production duplex receive-cancellation race is unchanged, with stable-arm exemptions, no masking, and no retry-as-pass. The #214 dynlib flag drift is left for #216 unless the final gate fails. For this change, no new feature, bench, or pin changes are included, and the full default client matrix was not run. All measured values are recorded, never asserted in bench drivers. Re-measure when the H1 or H2 serving paths, the client facade, Pool, Exchange, or Http, the LeanIn pin or runtime, the bench/anchor/harness/peer scripts or construction, or the host, topology, or quota changes; a later reference-instance run replaces workstation rows only when recorded canonical rows exist.

## Recorded LeanIn v0.28.1 pin adoption and runtime verification

This section records the LeanIn `v0.28.1` pin adoption, the single-library loader adoption, and
the runtime verification of the #286/#287 fixes on the verified code composition of base `e2d870c199b572aa557889b2492f2d1c3de44547` plus pin commit `6986787805eecc05e22e745daea75f9be8f21e99` and loader/contracts commit `b6a3b1f02e3fa671f450d31ffcb4e405349f9807` (production and bench code final), with documentation recorded at `23889a14d1b83684bdf8448ec42853c491eb9b94`; later documentation-only corrections do not change the measured code or binaries.
All figures are recorded as printed and never asserted in bench drivers.

### Measured code state, pins, and host construction

Measured production and bench code state is `b6a3b1f02e3fa671f450d31ffcb4e405349f9807` (production and bench code final), composed of base `e2d870c199b572aa557889b2492f2d1c3de44547` plus pin commit `6986787805eecc05e22e745daea75f9be8f21e99` and loader/contracts commit `b6a3b1f02e3fa671f450d31ffcb4e405349f9807`; documentation was recorded at `23889a14d1b83684bdf8448ec42853c491eb9b94`, and later documentation-only corrections do not change the measured code or binaries, with LeanIn `v0.28.1` at commit `4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3` and sc_tls `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`.
The six manifests (bench, packages/transport-leanin, packages/http-server-leanin, packages/http-server-leanin/check/contracts, packages/websocket-leanin, tests/suite) record LeanIn at revision 4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3 for the v0.28.1 tag, with sc_tls entries unchanged at 766d720d0cc55416b634772b192f807265c2e6c2 for v0.8.0; every materialized LeanIn checkout reads back HEAD 4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3 and exact tag v0.28.1.
The materialized upstream sources carry the #286 lean_mark_mt registration anchors in c/netuv.c and the #287 carrier-loop raw/direct drain anchors in LeanIn/Runtime/Io.lean.
The built `libleanin_LeanIn.so` is self-contained: readelf NEEDED lists only libc, libpthread, libdl and libm, and nm reports zero undefined `np_*` symbols; the single-loader smoke prints `single-loader-ok` and exits 0.
Across the active documented and scripted runner commands, the one-library loader uses one `--load-dynlib=.../libleanin_LeanIn.so` entry; historical recorded commands and rows at earlier pins remain preserved byte-for-byte.

Upstream audit of `v0.26.1` through `v0.28.1`: `v0.27.0` carries #247, #276, #264, #265, #273, #188 and #275; `v0.27.1` carries #279 (one self-contained `libleanin_LeanIn.so` loaded through one `--load-dynlib` entry) and #280 (private inject-cell split); `v0.28.0` carries #283 (additive owner-lane `Submitted`, deadline and `selectOwner` arms), #284 (additive defaulted `ConnectedStream`/`PinnedStream` `finish?`, `FinishError` and carrier `finish`, with `close` remaining full release) and the pure-Lean model work #266, #268, #270, #271 and #272; `v0.28.1` carries #286 (raw callbacks marked MT before publication) and #287 (carrier-loop raw/direct drain on abort/stop), the fixes for #217.
No LeanIn.Http modules exist at this pin, no public API is removed, no downstream production Lean source change is needed, and no new HTTP feature (`finish` or `selectOwner`) is adopted.

Host `guanyin`, Linux `6.18.68` x86_64, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, host `nproc=32`, a shared host.
Earlier workstation development-loop sections used the exact bound `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400%`; this verification ran serial warm commands inside one dev shell directly on the shared host without a separate scope under the relaxed workstation policy.
Host load observed during these runs was around 7.
Printed tool versions: Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, h2load `nghttp2/1.70.0`.

### Exact commands and observed results

The `bench-serving` and `bench-h1-compat` binaries were built at the v0.28.1 pin, then the preserved #217 stress and idle-peer EOF probes ran against the built binary.
The probe scripts were the preserved #217 probes adapted only with the v0.28.1 binary path, kept in an external working directory, and run inside the dev shell; the idle client closed its inherited stdin-writer descriptor (`3>&-`).

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
```

- Stress (#217): 2 workers, 10 iterations, warmup 1s and measure 1s; all 10/10 iterations recorded server_rc=0 and h2load_rc=0 with 0 failed, 0 errored and 0 timeout requests, 525175 total succeeded requests, no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe: 4 iterations, workers=2, one idle loopback TCP client held open, the stdin writer closed, and each iteration recorded `EXITED rc=0` in every iteration after 0.1-0.2s, with no hang or core.

The standard full gate exited 0 with 1429 PASS, 0 FAIL and 0 GAP, and root Http import closure exited 0 with 6 PASS.
The affected contracts exited 0 across http-server-leanin (route checks, pinned receive, route-matrix API, import closure, H1, H2, servePinned, group, seam and outbound seam), transport-leanin (check, client facade, client verification and stream policy contracts, pinned receive, mailbox, lane handoff, connect placement, wake key, owner affinity, settle guard, opaque connection, connect budget, seams, connect redirect, and H2 route and outbound contracts; the opaque-connection contract holds), transport-std (base, runtime, H2 carrier, protocol negotiation, client standalone and client standalone verification), websocket-leanin (check and ten standalone contracts), websocket-std runtime check, and tests/suite (session, pool, H2, trace and pool-stream checks plus interleaved upload and initial-window-overflow contracts).
Bounded client script smokes (investigation timing, perf, scaling and client facade bench shape) also exited 0.

### Limits, reference-instance status, and cadence

These are workstation development-loop rows on a shared host; values are recorded, never asserted.
All measured values are recorded, never asserted in bench drivers.
These rows make no release or canonical claim; canonical reference-instance rows remain pending, and no release, tag or pull-request action was taken.
Earlier historical v0.26.0 and v0.26.1 rows and commands remain preserved as history and are not rewritten or re-measured by this pin move.
Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving changes.

## Recorded workstation development-loop matched-worker serving matrix (2026-12-21)

This section records the 26-arm matched-worker serving matrix measured on the workstation
development-loop host on 2026-12-21 at git head
`3f9fdaad9e585a105494a65bb25d6e81051cf32b` (driver metadata timestamp
`2026-12-21T01:08:26Z`; the run started `2026-12-21T01:06:02Z` and completed in 162.48 s). These
are workstation development-loop rows, not the canonical reference-instance record; the canonical
reference-instance figures above remain separate. All figures are recorded as printed and never
asserted in bench drivers or contracts.

Host and toolchain: `Linux 6.18.68` (x86_64), host `nproc` 32, host load average
(`/proc/loadavg`, 1/5/15-minute fields) 4.18 4.52 3.96 at start and 3.62 4.15 3.91 after the run.
Lean `4.35.0` (commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`), LeanIn `v0.28.1` pin
`4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3`, `sc_tls` `v0.8.0` pin
`766d720d0cc55416b634772b192f807265c2e6c2`, Node `v24.21.0`, `h2load nghttp2/1.70.0`, cargo
`1.98.0 (797e8a9bc 2026-08-05)`, rustc `1.98.1 (48a229cea 2026-09-01)`, hyper `1.13.1`, and Tokio
`1.54.2`.

### Construction and matched-worker definition

The selected rows were produced by the matched profile of the serving-matrix driver from the
repository root through the dev shell, with raw h2load outputs directed to an external measurements
directory outside the tracked repository (one raw file per arm and round; no raw files or run state
are tracked):

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh --profile matched --rounds 3 --nrequests 2000 --out <external measurements directory>
```

- **One fixed client construction.** Every arm runs one fresh server process per (arm, round) on an
  ephemeral loopback `127.0.0.1` port, with `h2load` as the sole request generator: H1 arms use
  `h2load --h1 -n 2000 -c 4`, and H2 arms use `h2load -p h2c -m 8 -n 2000 -c 4`. One discard
  1000-request warmup runs on `h1-carrier-group-pinned-streaming` before round 1. No CPU pinning,
  CPU affinity, or CPUQuota is used. Rounds are recorded raw per round in the raw outputs and
  summarized here by the median of the three rounds with min–max; the `p50`, `p99`, and `max`
  columns are each independent per-column medians of the three round values, and the raw per-round
  outputs contain the exact per-round values. Warmup emits no measured row.
- **Matched-worker definition.** The varying axis is the server's request-processing worker/thread
  count with the same h2load client construction: Node cluster worker processes `N`
  (`node bench/anchor-node/server.mjs --proto h1|h2 --execution cluster --workers N`); hyper
  current-thread runtime at `workers=1` (`--runtime single`) or multi-thread Tokio with explicit
  worker count `N` (`--runtime multi --tokio-workers N`); and Lean carrier-group workers `N`
  (`bench-serving --mode h1-carrier-group-queued-buffered --workers N` for H1 and
  `--mode h2-carrier-group-pinned-streaming-inline --workers N` for H2), where `N` workers = `N`
  carriers = `N` acceptors. Only the server worker count varies between matched siblings.
  Worker-count matching is not CPU-budget matching: no CPU pinning or CPU budget is portioned
  across arms.
- **Serve-server attestation and driver validation.** Every server prints one
  `serve-server runtime=<token> workers=<N> declared_workers=<N>` metadata row after `PORT <n>`
  (Lean rows also carry `mode=<canonical mode>` before `runtime=`); the driver validates it
  against the arm's expected mode, runtime, and worker count and fails the run on
  a missing, duplicate, or mismatched row. Immediately before each `matrix` row the driver emits a
  `matrix-server round=<r> arm=<arm> runtime=<token> workers=<N> declared_workers=<N>` row; the
  `matrix` row carries `url_port`, `workers`, `runtime`, `req_s`, `p50`, `p99`, and `max`, where
  `max` is the h2load maximum request latency. For matched Lean arms the driver forwards the sorted
  accepted-loop connection rows as `matrix-connection` rows and one `matrix-connection-total` row
  (`connections=4`) after the arm's `matrix-carrier` rows; anchors emit none. All 78 measured runs
  (26 arms × 3 rounds; warmup excluded) recorded 2000 succeeded, 0 failed, 0 errored, and 0 timeout
  requests.

### Recorded matched-worker rows

Table columns: `workers/runtime` is the attested server worker count and runtime token; `req/s median (min–max)` is the median of the three round req/s values with the observed minimum and
maximum; `p50`, `p99`, and `max` are independent per-column medians of the three round values (the
raw per-round outputs contain the exact values); the last column lists each round's Lean
accepted-loop connection counts per loop in descending order (`[4]` means one loop accepted all
four client connections; `n/a` means the anchor emits no accepted-loop connection rows).

| Arm | workers/runtime | req/s median (min–max) | p50 | p99 | max | Lean connection distribution per round (loops descending) |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `node-h1-cluster-1` | 1/cluster | 32667.46 (31934.60–34245.99) | 71us | 589us | 5.53ms | n/a |
| `node-h1-cluster-2` | 2/cluster | 44118.94 (44057.72–46301.66) | 65us | 485us | 4.22ms | n/a |
| `node-h1-cluster-4` | 4/cluster | 58158.13 (49610.56–59257.50) | 50us | 278us | 3.08ms | n/a |
| `node-h1-cluster-8` | 8/cluster | 58946.62 (48030.74–64829.82) | 48us | 296us | 3ms | n/a |
| `hyper-h1-single` | 1/single | 133120.34 (131250.82–133725.60) | 28us | 47us | 146us | n/a |
| `hyper-h1-multi-1` | 1/multi | 132899.20 (129777.43–134961.87) | 27us | 61us | 137us | n/a |
| `hyper-h1-multi-2` | 2/multi | 134889.05 (131778.35–136156.31) | 27us | 53us | 105us | n/a |
| `hyper-h1-multi-4` | 4/multi | 134707.35 (133707.71–138456.21) | 27us | 53us | 157us | n/a |
| `hyper-h1-multi-8` | 8/multi | 137145.99 (126670.47–139948.22) | 27us | 48us | 130us | n/a |
| `h1-carrier-group-queued-buffered-w1` | 1/leanin | 96084.55 (95233.56–97746.93) | 39us | 62us | 338us | [4] / [4] / [4] |
| `h1-carrier-group-queued-buffered-w2` | 2/leanin | 114135.71 (93523.50–114383.76) | 32us | 55us | 256us | [3,1] / [3,1] / [4] |
| `h1-carrier-group-queued-buffered-w4` | 4/leanin | 124370.37 (121676.70–135025.65) | 28us | 56us | 168us | [2,2] / [1,1,1,1] / [2,1,1] |
| `h1-carrier-group-queued-buffered-w8` | 8/leanin | 105429.63 (102490.52–129299.20) | 37us | 51us | 128us | [1,1,1,1] / [2,1,1] / [1,1,1,1] |
| `node-h2-cluster-1` | 1/cluster | 38585.46 (36987.72–39774.87) | 606us | 6ms | 9.85ms | n/a |
| `node-h2-cluster-2` | 2/cluster | 58878.94 (58558.29–60792.12) | 362us | 4ms | 5.88ms | n/a |
| `node-h2-cluster-4` | 4/cluster | 88082.45 (81960.50–88802.06) | 222us | 3.78ms | 4.12ms | n/a |
| `node-h2-cluster-8` | 8/cluster | 88323.62 (82984.11–92532.62) | 222us | 3.90ms | 4ms | n/a |
| `hyper-h2-single` | 1/single | 308499.15 (288641.94–317409.93) | 83us | 243us | 247us | n/a |
| `hyper-h2-multi-1` | 1/multi | 141995.03 (141854.03–144938.04) | 233us | 403us | 572us | n/a |
| `hyper-h2-multi-2` | 2/multi | 259268.86 (226474.92–262915.74) | 93us | 319us | 447us | n/a |
| `hyper-h2-multi-4` | 4/multi | 357270.45 (342641.77–376506.02) | 60us | 198us | 267us | n/a |
| `hyper-h2-multi-8` | 8/multi | 354609.93 (338409.48–364497.90) | 60us | 227us | 272us | n/a |
| `h2-carrier-group-pinned-streaming-inline-w1` | 1/leanin | 26876.30 (26078.34–26936.75) | 1.13ms | 1.71ms | 2.24ms | [4] / [4] / [4] |
| `h2-carrier-group-pinned-streaming-inline-w2` | 2/leanin | 25280.93 (23293.73–28459.62) | 1.09ms | 1.90ms | 2.47ms | [4] / [3,1] / [3,1] |
| `h2-carrier-group-pinned-streaming-inline-w4` | 4/leanin | 26483.05 (24498.40–52880.67) | 1.12ms | 1.79ms | 2ms | [2,2] / [2,2] / [1,1,1,1] |
| `h2-carrier-group-pinned-streaming-inline-w8` | 8/leanin | 18507.89 (16220.47–23127.27) | 1.44ms | 2.68ms | 3ms | [1,1,1,1] / [2,1,1] / [2,2] |

### Limits, unmatched-thread rule, and cadence

- **Unmatched-thread rule.** A comparison between servers with different request-processing
  worker/thread counts is diagnostic only and is never headline or acceptance evidence. Only the
  matched-worker rows in this section pair equal server worker counts (Node cluster `N`, hyper
  runtime `N`, Lean workers `N`) and are equal-thread comparisons. Historical rows and annotations
  earlier in this document that compare different worker/thread counts (for example the historical
  single-process Node anchor, the unsized default hyper runtime, or Lean 1- and 4-worker routes)
  remain preserved as recorded with this qualification; the matched-worker section supersedes them
  for equal-thread comparisons.
- **Runtime-mechanism difference.** Matching worker counts does not make the runtimes structurally
  identical: Node cluster workers are separate OS processes with one event loop each, hyper workers
  are Tokio runtime threads, and Lean workers are LeanIn executor carrier threads that also run
  acceptors on a carrier-group route.
- **Limits and cadence.** These are workstation development-loop rows on a shared 32-CPU host with
  desktop and host background load, not canonical reference-instance figures, and no release or
  canonical claim is made from them. No contract asserts these measured values; the matrix and
  matched-worker contracts assert output shape and worker/runtime bindings only. Re-measure this
  section when the serving routes, anchor servers, LeanIn pin, serving-matrix driver construction,
  or host changes; a later leased-reference-instance run replaces it as the canonical record only
  when canonical rows are recorded.

## Recorded workstation development-loop matched-client reference matrix (2026-12-22)

This section records the 28-row matched-client reference matrix measured on the workstation
development-loop host on 2026-12-22 at the working-tree production state landed as commit
`9a8967575164034bc15c97887319cff37f3a58e0` (run metadata `git_head` recorded the preceding
commit `2e237c19616f0ec0ce7f6679edb3f77584a47df7`; driver metadata timestamp
`2026-12-22T11:01:30Z`).
These are workstation development-loop rows, not canonical reference-instance figures; all
figures are recorded as printed and never asserted in bench drivers or contracts.

Host and toolchain: host `guanyin`, Linux `6.18.68` (x86_64), `32` CPUs (`0-31`) with CPU
`AMD Ryzen 9 7950X3D 16-Core Processor` and governor `performance`, RAM `127907` MB total and
`99752` MB available, thread environment variables `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`,
`RAYON_NUM_THREADS`, and `TOKIO_WORKER_THREADS` unset, `cpu_quota=unavailable` with
`cpu_quota_source=none`, and `usable_cpu_disclosure` recording
`nproc=32;nproc_all=32;affinity_count=32;cpu_quota=unavailable;usable_cpus=32`. Host load
average (`/proc/loadavg`, first field) was `6.27` before and `9.12` after the run. Toolchain:
Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, LeanIn `v0.29.2`, `sc_tls`
`v0.8.0`, Node `v24.21.0`, cargo `1.98.0 (797e8a9bc 2026-08-05)`, rustc
`1.98.1 (48a229cea 2026-09-01)`, hyper `1.13.1`, and Tokio `1.54.2`.

### Construction and matched-client definition

The rows were produced by the matched matrix profile of the scaling driver from the repository
root through the dev shell, with raw outputs directed to an external measurements directory
outside the tracked repository:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --matrix matched --workloads bodyless --rounds 1 --warmup-seconds 0.3 --measure-seconds 1.0 --out <external measurements directory>
```

- **Matched-client definition.** The `--matrix matched` arm set has 24 arms: 22 matched-reference
  arms plus the two loadgen ceiling arms `loadgen-anchor-h1`, `loadgen-anchor-h2`. The 22
  matched-reference arms are LeanIn `lean-client-n1`, `lean-client-n2`, `lean-client-n4`,
  `lean-client-n8`; Node single-process `node-h1`, `node-h2` and Node cluster
  `node-h1-cluster-c2`, `node-h1-cluster-c4`, `node-h1-cluster-c8`, `node-h2-cluster-c2`,
  `node-h2-cluster-c4`, `node-h2-cluster-c8`; hyper single-runtime `hyper-h1-single`,
  `hyper-h2-single` and hyper multi-runtime `hyper-h1-multi-t1`, `hyper-h1-multi-t2`,
  `hyper-h1-multi-t4`, `hyper-h1-multi-t8`, `hyper-h2-multi-t1`, `hyper-h2-multi-t2`,
  `hyper-h2-multi-t4`, `hyper-h2-multi-t8`. LeanIn arms run both HTTP/1.1 and HTTP/2, while
  Node and hyper arms run their inherent protocol, giving 26 matched-reference rows across both
  protocols plus the two loadgen ceiling rows (28 rows total). Every matched row
  has `connections=workers`, `concurrency=8`, `m=1` for HTTP/1.1 and `m=8` for HTTP/2,
  `max_connections=default`, workload `bodyless`, warmup `0.3` s, measure `1.0` s, rounds `1`,
  and no CPU pinning (`pinning=none`, `server_cpus=none`, `client_cpus=none`). Every row
  uses the same `anchor-hyper` server construction, recorded in `server_construction` as
  `anchor-hyper;runtime=multi;workers=32;declared_workers=auto;workload=bodyless;max_streams=0`
  on HTTP/1.1 rows and
  `anchor-hyper;runtime=multi;workers=32;declared_workers=auto;workload=bodyless;max_streams=8`
  on HTTP/2 rows. All 28 rows completed with `failed=0` and `busy=0`.
- **Loadgen ceiling rows are not serving-matrix server rows.** `loadgen-anchor-h1` and
  `loadgen-anchor-h2` run `h2load` against the same `anchor-hyper` server construction and are
  load-generator/anchor-server ceiling references, not the server-side h2load rows of
  `bench/scripts/run-serving-matrix.sh`.
- **Role separation.** The server-to-server `h2load` rows in **Recorded workstation
  development-loop matched-worker serving matrix (2026-12-21)** send requests into Lean, Node,
  and hyper servers; the `client-vs-anchor` rows here measure each client arm against the shared
  `anchor-hyper` server; and the `loadgen-anchor-server-ceiling` rows are the loadgen ceiling
  references. Unmatched worker, thread, connection, concurrency, `m`, `max_connections`,
  workload, handshake, or non-distributed-client rows are classified `diagnostic-only` with
  `matched_against=none` and a reason, and are never matched-reference evidence.
- **Metric definitions.** `wall_s` is the measured-window wall seconds; `client_cpu_s` equals
  `window_cpu_s` and is the measured-window process CPU seconds; `pre_window_cpu_s` is process
  CPU from process start through warmup; `total_cpu_s` is process CPU at measure end; and
  `total_wall_s` is driver-entry-to-row wall seconds. `cpu_construction` is
  `client-window-self` (direct LeanIn and single-process anchor client window CPU),
  `client-window-child-sum` (Node cluster child window sum), `loadgen-window-proc-tree`
  (h2load measured-invocation proc-tree CPU), or `std-invocation-proc-tree` (delegated
  `std-standalone` backpressure external proc-tree CPU). `server_cpu_s` is the peer process-tree
  from before client start through the row, with
  `server_cpu_construction=peer-proc-tree-invocation`. Node and hyper anchors expose
  `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and `measure_wall_s`
  through the opt-in `ANCHOR_METRICS_DIR` sidecar while their default 21-key `cperf-client`
  stdout row is unchanged. The LeanIn perf and scaling drivers use a bounded 514-bucket log
  histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`) and expose `max_ns`,
  `task_count`, and `lane_loops`; pinned profile mode distributes the request quota across the
  offered concurrency loops per worker lane the same way timing mode does (profile concurrency
  parity), with lane loop counts summing to `task_count`. `cpu_quota=unavailable` is accepted
  as an explicit token with `cpu_quota_source=none`, and strict `completed>0` is retained: the
  earlier `completed=0` observation under issue #225 came from warmup in-flight work consuming
  the measured window and is fixed by separating the warmup and measure phases.

### Recorded matched-client rows

Table columns: `Arm` and `Protocol` are the printed arm and protocol; `Workers`, `Connections`,
`Concurrency`, and `m` are the printed construction fields; `req_s` is printed to three
decimals; `p50_ns` and `p99_ns` are printed integer nanoseconds from the bounded 514-bucket log
histogram and are quoted as printed without conversion; `client_cpu_s` is the measured-window
CPU seconds printed to three decimals; `wall_s` is the measured-window wall seconds;
`total_wall_s` is driver-entry-to-row wall seconds; and `role/match` is `client_role`/`match_class`.

| Arm | Protocol | Workers | Connections | Concurrency | m | req_s | p50_ns | p99_ns | client_cpu_s | wall_s | total_wall_s | role/match |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `lean-client-n1` | h1 | 1 | 1 | 8 | 1 | 10376.000 | 753664 | 1114112 | 0.930 | 1.001 | 1.304 | client-vs-anchor/matched-reference |
| `lean-client-n1` | h2 | 1 | 1 | 8 | 8 | 5487.000 | 1441792 | 3014656 | 0.940 | 1.001 | 1.352 | client-vs-anchor/matched-reference |
| `lean-client-n2` | h1 | 2 | 2 | 8 | 1 | 17531.000 | 425984 | 753664 | 1.880 | 1.001 | 1.307 | client-vs-anchor/matched-reference |
| `lean-client-n2` | h2 | 2 | 2 | 8 | 8 | 11002.000 | 688128 | 1376256 | 1.930 | 1.001 | 1.331 | client-vs-anchor/matched-reference |
| `lean-client-n4` | h1 | 4 | 4 | 8 | 1 | 23740.000 | 327680 | 655360 | 3.600 | 1.001 | 1.309 | client-vs-anchor/matched-reference |
| `lean-client-n4` | h2 | 4 | 4 | 8 | 8 | 19493.000 | 376832 | 1015808 | 3.720 | 1.002 | 1.335 | client-vs-anchor/matched-reference |
| `lean-client-n8` | h1 | 8 | 8 | 8 | 1 | 45129.000 | 172032 | 327680 | 6.560 | 1.000 | 1.316 | client-vs-anchor/matched-reference |
| `lean-client-n8` | h2 | 8 | 8 | 8 | 8 | 29079.000 | 245760 | 622592 | 6.620 | 1.001 | 1.344 | client-vs-anchor/matched-reference |
| `node-h1` | h1 | 1 | 1 | 8 | 1 | 21421.000 | 350929 | 841924 | 0.868 | 1.000 | 1.301 | client-vs-anchor/matched-reference |
| `node-h2` | h2 | 1 | 1 | 8 | 8 | 58954.000 | 107495 | 389862 | 1.422 | 1.000 | 1.303 | client-vs-anchor/matched-reference |
| `node-h1-cluster-c2` | h1 | 2 | 2 | 8 | 1 | 40576.000 | 174963 | 437710 | 1.725 | 1.000 | 1.301 | client-vs-anchor/matched-reference |
| `node-h1-cluster-c4` | h1 | 4 | 4 | 8 | 1 | 75530.000 | 93877 | 248531 | 3.464 | 1.000 | 1.301 | client-vs-anchor/matched-reference |
| `node-h1-cluster-c8` | h1 | 8 | 8 | 8 | 1 | 94342.000 | 75756 | 228232 | 6.488 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `node-h2-cluster-c2` | h2 | 2 | 2 | 8 | 8 | 78937.000 | 83361 | 243369 | 2.563 | 1.000 | 1.303 | client-vs-anchor/matched-reference |
| `node-h2-cluster-c4` | h2 | 4 | 4 | 8 | 8 | 99684.000 | 67939 | 221263 | 4.517 | 1.001 | 1.303 | client-vs-anchor/matched-reference |
| `node-h2-cluster-c8` | h2 | 8 | 8 | 8 | 8 | 97883.000 | 72595 | 198634 | 6.810 | 1.001 | 1.303 | client-vs-anchor/matched-reference |
| `hyper-h1-single` | h1 | 1 | 1 | 8 | 1 | 55065.000 | 134386 | 257090 | 0.420 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h1-multi-t1` | h1 | 1 | 1 | 8 | 1 | 55610.000 | 133975 | 227073 | 0.440 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h1-multi-t2` | h1 | 2 | 2 | 8 | 1 | 125160.000 | 63521 | 140888 | 0.700 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h1-multi-t4` | h1 | 4 | 4 | 8 | 1 | 145596.000 | 44525 | 166778 | 1.400 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h1-multi-t8` | h1 | 8 | 8 | 8 | 1 | 242142.000 | 29446 | 80303 | 2.340 | 1.001 | 1.302 | client-vs-anchor/matched-reference |
| `hyper-h2-single` | h2 | 1 | 1 | 8 | 8 | 141353.000 | 54094 | 107405 | 0.790 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h2-multi-t1` | h2 | 1 | 1 | 8 | 8 | 131174.000 | 57780 | 132292 | 0.770 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h2-multi-t2` | h2 | 2 | 2 | 8 | 8 | 165175.000 | 44405 | 111572 | 1.560 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h2-multi-t4` | h2 | 4 | 4 | 8 | 8 | 184995.000 | 37121 | 114207 | 2.710 | 1.001 | 1.301 | client-vs-anchor/matched-reference |
| `hyper-h2-multi-t8` | h2 | 8 | 8 | 8 | 8 | 200496.000 | 35237 | 101192 | 3.470 | 1.001 | 1.302 | client-vs-anchor/matched-reference |
| `loadgen-anchor-h1` | h1 | 1 | 1 | 1 | 1 | 52851.000 | 17000 | 33000 | 0.450 | 1.040 | 1.350 | loadgen-anchor-server-ceiling/ceiling-reference |
| `loadgen-anchor-h2` | h2 | 1 | 1 | 8 | 8 | 156770.000 | 43000 | 105000 | 0.600 | 1.040 | 1.350 | loadgen-anchor-server-ceiling/ceiling-reference |

### Limits and cadence

These are workstation development-loop rows on a shared 32-CPU host with desktop and host
background load, not canonical reference-instance figures, and no release or canonical claim is
made from them. No contract asserts these measured values; the scaling and doc shape contracts
assert output shape, metadata, and classification facts only. Re-measure this section when the
host, topology, CPU quota, toolchain, LeanIn pin, or scaling driver/script/workload construction
changes; a later leased-reference-instance run replaces this matrix as the canonical record
only when canonical rows are recorded, and the prepared reference-instance selection remains
pending.

## Recorded LeanIn v0.29.0 pin adoption and runtime verification

This section records the LeanIn `v0.29.0` pin adoption and runtime verification on the verified code
composition of base `7f6cefb02c9b9ea7777abb971341494657969195` plus commits
`3a7e97e0b344d387a2604f463301e3cbfccc038d` (pin declarations and manifests),
`0e2a5a314a52ac32032ddb4f6d537a20c3f1e1a1` (current-pin source comments) and
`d1aa05eeeca52703b79792daaf3b930afcec08ab` (direct LeanIn declarations in `bench` and
`tests/suite`). Measured production and bench code state is
`d1aa05eeeca52703b79792daaf3b930afcec08ab` (production and bench code final); documentation is
recorded on top of that code state, and later documentation-only changes do not change the measured
code or binaries. All figures are recorded as printed and never asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.29.0` at commit `494592a7937e45527a676d200f78b5e298e671c5`; `sc_tls` `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2` unchanged. Six lakefiles declare
LeanIn directly at `v0.29.0`: `packages/transport-leanin/lakefile.lean`,
`packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`,
`packages/websocket-leanin/lakefile.lean`, `bench/lakefile.lean` and
`tests/suite/lakefile.lean`. The six LeanIn-bearing manifests
(`packages/transport-leanin`, `packages/http-server-leanin`,
`packages/http-server-leanin/check/contracts`, `packages/websocket-leanin`, `bench` and
`tests/suite`) each read back LeanIn rev `494592a7937e45527a676d200f78b5e298e671c5` and inputRev
`v0.29.0` with `inherited: false`; each records the inherited `«leanin-core»` entry at the
package-relative path `.lake/packages/leanin/leanin-core` (`inherited: true`) and no
`«leanin-core-proofs»` entry. The materialized LeanIn checkout reads back HEAD
`494592a7937e45527a676d200f78b5e298e671c5` and exact tag `v0.29.0`. The upstream `lakefile.lean`
declares `«leanin-core»` via the local `leanin-core` path and declares no `sc_tls` requirement.
The single `libleanin_LeanIn.so` one-entry `--load-dynlib` loader remains preserved in the active
documented and scripted LeanIn runner commands; historical recorded commands at earlier pins remain
preserved.

Upstream `v0.29.0` audit: #285 splits the source tree into `leanin-core/` and
`leanin-core-proofs/`, keeps ordinary `LeanIn` builds free of proof dependencies, preserves the
one-entry `libleanin_LeanIn.so` loader, and relocates `LeanIn.Model.RuntimeContract` to
`LeanInCore.Model.RuntimeContract` (unused downstream); #291 covers netuv event-ready return,
parked wake handshake, owner-loop wheel wake elision, wake-registry unlock and no write-request
allocation on full/partial `uv_try_write`; #290 covers owner-origin commit fast paths, TLS lane
provenance and fast owner predicates, targeted per-lane wakes and owner raw delivery wake skip;
#292 covers `PinnedConn.liftIO`, `recvWithPinned`, direct owner-lane send routes, the no-controls
receive fast path and `OwnerLaneCell`; #293 covers chosen-worker placement, `Runtime.serveRehomed`
and direct raw-slot lanes; #294 covers await slots, inline first-step start, blocking
direct continuation, native-ring `StreamMailbox`, drain-ticket hash map and executor allocation
trims; carried #286/#287 mark raw callbacks MT before publication and drain raw/direct
carrier-loop registrations on abort/stop; #278 is deferred. No public API is removed, no downstream
production Lean source adaptation is needed, and no new HTTP feature is adopted. Existing
`Task.Sync`, Pinned and `ConnectedStream` surfaces are unchanged, `Runtime.Blocking.PoolState.queue`
is `Deque` and unused downstream, and `Io.driveOnce`/`CarrierLoop.driveOnce` add only a defaulted
trailing parameter.

Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, host load average `3.58 4.09 3.90`,
a shared host. The verification ran directly on the shared host without a separate scope.
Printed tool versions: Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`,
Node `v24.21.0`, h2load `nghttp2/1.70.0`.

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept outside the tracked repository, adapted only with the built binary path.

- Bench build: built `bench-serving` and `bench-h1-compat` (411 jobs), exit 0.
- Preserved #217 stress (`bash stress.sh <binary> 2 10 1 1`, two workers, ten iterations, warmup 1 s, measure 1 s): all 10/10 iterations recorded `h2load_rc=0` and `server_rc=0` with 0 failed, 0 errored and 0 timeout requests and request counts 105104, 98963, 99585, 98393, 99256, 103863, 97400, 101801, 98020 and 94307 (996692 succeeded requests total); no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe (`bash test_idle_eof2.sh`, 4 iterations, workers=2, adapted only with the built binary path in an external working directory, stdin writer closed): `EXITED rc=0` in every iteration after 0.1-0.2 s, with no hang or core.
- Standard full gate (root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines; `tests/suite` build 443 jobs; 199 suite PASS rows): exit 0 with total PASS=2123 FAIL=0 GAP=0.
- Root Http import closure: exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2113 `Http.H2`-family declarations reference no forbidden effects.
- Focused contracts all exited 0 (21 executables): `http-server-leanin` h1-fastpath-adoption (137 PASS), h2-pinned-raw-op (150 PASS) and h1-route-fastpath (1119 PASS); nested mailbox-lanehandoff (4 PASS), server-pinned-recv (6 PASS) and h2-pinned-recv (2 PASS); `transport-leanin` OutboundPinnedRecv, OutboundMailbox, H2OutboundLaneHandoff, H2OutboundLaneRelease, OwnerAffinity, ConnectWakeKey, ConnectPlacement and H2OutboundSession (78 PASS total); `tests/suite` spawnshelltrace, pumptrace, servershelltrace, h1trace and h2trace (25 PASS total); `websocket-leanin` SocketParkedClose (7 PASS) and SocketStreamRecv (29 PASS).

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never asserted.
They make no release or canonical claim, and no reference-instance rows are recorded or claimed.
Historical v0.28.1 and earlier sections and rows remain preserved as history and are not re-measured
by this pin move. Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
changes.

## Recorded LeanIn v0.29.1 pin adoption and runtime verification

This section records the LeanIn `v0.29.1` pin adoption and runtime verification on the verified code
composition of base `956c3f966fabea490f395e66dadb46ac9d89cae1` plus commits
`8990e09bf0cd55e0633835c80a3fa8b2caa3e917` (pin declarations and manifests) and
`d959c089eb7eeed36c07e10958facf0579a3b2c6` (comment-only current-pin source updates). Measured
production and bench code state is `d959c089eb7eeed36c07e10958facf0579a3b2c6` (production and bench
code final); documentation is recorded on top of that code state, and later documentation-only
changes do not change the measured code or binaries. All figures are recorded as printed and never
asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.29.1` at commit `1141cf43eb44188f6f35176e4cd71dced090b129` (tag `v0.29.1`, merge PR #296
`1141cf43eb44188f6f35176e4cd71dced090b129`, release commit
`8487eea6a250cfb33ba32fc61457a80546fdc71d`); `sc_tls` `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2` unchanged. Six lakefiles declare LeanIn directly at
`v0.29.1`: `packages/transport-leanin/lakefile.lean`, `packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`, `packages/websocket-leanin/lakefile.lean`,
`bench/lakefile.lean` and `tests/suite/lakefile.lean`. The six LeanIn-bearing manifests
(`packages/transport-leanin`, `packages/http-server-leanin`,
`packages/http-server-leanin/check/contracts`, `packages/websocket-leanin`, `bench` and `tests/suite`)
each read back LeanIn rev `1141cf43eb44188f6f35176e4cd71dced090b129` and inputRev `v0.29.1` with
`inherited: false`; each records the inherited `«leanin-core»` entry at the package-relative path
`.lake/packages/leanin/leanin-core` (`inherited: true`) and no `«leanin-core-proofs»` entry. The
materialized LeanIn checkout in all six packages reads back HEAD
`1141cf43eb44188f6f35176e4cd71dced090b129` and exact tag `v0.29.1`.

Upstream `v0.29.1` audit (#295): in `LeanIn/Runtime/Net.lean` the eager gate and helpers
`eagerSendGateOpen`, `chunksAfterPrefix` and `ownerLaneRefusalError` feed `sendOnDeliverRoute`,
`sendAllOnDeliverRoute`, `send` and `sendAll`; in `LeanIn/Runtime/Io.lean` the non-effect-head
bridge is `OwnerWriteOutcome`, `OwnerWritePlan`, `ownerWriteOutcomeOf`, `ownerWritePlan` and the
native `np_ctx_owner_try_write`/`np_ctx_owner_try_writev` externs; in `c/netuv.c` the fixed
per-connection native atomic write-order guard is `write_guard` with `conn_write_order_kind`,
`conn_write_claim`, `np_ctx_owner_try_write` and `np_ctx_owner_try_writev`, and the queued write,
writev, shutdown, close and rehome paths share the same pending guard. Release and behavior
references are `docs/releases/0.29.1.md`, `docs/pinned-conn.md` (direct pinned sends and limits)
and `docs/interface.md` (direct pinned sends); contract and evidence references are
`tests/pinned-owner-lane-contract.md` (OWN9/OWN10), `tests/pinned-owner-lane-contract.sh`,
`tests/pinned-owner-lane/OWN9-caller.lean`, `OWN9-measure.lean`, `OWN10-caller.lean` and
`docs/PERFORMANCE.md` P295.1-P295.6.

Verified lock-free result: on full eager owner-lane success, one synchronous owner-thread borrowed
`uv_try_write`/`uv_try_writev` settles inline with the existing typed outcome and no per-send
`Std.Mutex`/`Std.Condvar`, `Task.Join`, stop/raw/direct registry, `Leaf.watchCancel`,
`sub_lock`/wake/`uv_async_send`/wake-all, or payload copy or malloc. A fixed per-connection native
atomic write-order guard covers write, writev, shutdown, close and rehome ordering. Decline,
`EAGAIN`, partial-prefix exact remainder (never resent), close, stop and cancel preserve the
existing fallback engine unchanged. Empty input is a no-op after the owner-lane refusal; a foreign
lane is refused before socket work; explicit close reports `.io`, owner stop `.closed`, and context
cancel `.cancelled`.

Deterministic upstream evidence: the P295 callgrind campaign records zero forbidden increments per
send in the fast modes except the bounded `-1 <= pthread_mutex_lock/unlock setup-floor increment <= 1`
band, fast export and `uv_try_write` +1000, and zero fast-export to forbidden arcs; the
fallback-control affirmative control shows the detector symbols non-zero on the non-fast path. The
wall-time campaign is inconclusive: no throughput ratio or threshold claim is made. Upstream OWN9
and OWN10 selectors ran green at `v0.29.1` in a clean LeanIn checkout (exit 0, one validated record
line each).

Downstream adoption audit: no executable direct `sendOnDeliverRoute`/`sendAllOnDeliverRoute` call
sites exist downstream; existing `PinnedConn.send`/`sendAll` call sites in
`packages/http-server-leanin/HttpServerLeanin/Server.lean` (lines 1174, 1558, 1577-1581, 1594,
1687-1695 and others), `packages/http-server-leanin/HttpServerLeanin/Upgrade.lean:70`,
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:284` and
`packages/transport-leanin/TransportLeanin/H2/Outbound.lean:518` and their contracts benefit when
owner-lane and eager-eligible without source change; `sendAsync`/`sendAllAsync` callers remain on
the existing queued/machine-await path. No production source behavior changes, no HTTP route is
adopted, and the H1P/H2A branches are untouched.

Residual gaps for H1P/H2A: the eager path covers only open/no-pending/owner-lane/live-route/context-cancel-unset/native-guard-admitted sends; `sendAsync`/`sendAllAsync` are not on the eager
path; the fallback machinery is retained for decline, `EAGAIN`, partial-prefix remainder, close,
stop and cancel; accepted native bytes or prefix are non-recallable, with no lossless-cancelable
write; a partial remainder is exact and never resent; there is no general zero-copy, async-borrow or
weak-memory proof; OWN10 assumes the 16 MiB parked-payload bound; the absent-lane and non-admitted
ready-close start states are unreachable at the public pinned boundary; wall time is inconclusive;
and upstream release notes record pre-existing CW7/RR8 documentation fixture failures unchanged at
base and final (outside this patch).

Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, host load average at verification close
`4.63 3.81 2.94`, a shared host. The verification ran directly on the shared host without a
separate scope. Printed tool versions: Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.22.3`, h2load `nghttp2/1.70.0` (the same
pinned dev shell as the earlier recorded runs).

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept outside
the tracked repository, adapted only with the built binary path. The `lake build controls` and
`tests/pinned-owner-lane-contract.sh` commands ran in a clean LeanIn `v0.29.1` checkout.

- Bench build: built `bench-serving` and `bench-h1-compat` (411 jobs), exit 0.
- Preserved #217 stress (`bash stress.sh <binary> 2 10 1 1`, two workers, ten iterations, warmup 1 s, measure 1 s): all 10/10 iterations recorded `h2load_rc=0` and `server_rc=0` with 0 failed, 0 errored and 0 timeout requests and request counts 103774, 103895, 104829, 101712, 99810, 105834, 105365, 105545, 106832 and 104236 (1041832 succeeded requests total); no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe (`bash test_idle_eof2.sh`, 4 iterations, workers=2, adapted only with the built binary path in an external working directory, stdin writer closed): `EXITED rc=0` in every iteration after 0.1 s, with no hang or core.
- Standard full gate (root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines; `tests/suite` build 443 jobs; 199 suite PASS rows): exit 0 with total PASS=2123 FAIL=0 GAP=0.
- Root Http import closure: exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2113 `Http.H2`-family declarations reference no forbidden effects.
- Focused downstream contracts all exited 0: `http-server-leanin` h1-fastpath-adoption (137 PASS), h1-route-fastpath (1119 PASS) and h2-pinned-raw-op (152 PASS); nested mailbox-lanehandoff (4 PASS), server-pinned-recv (5 PASS) and h2-pinned-recv (2 PASS); `transport-leanin` OutboundPinnedRecv, OutboundMailbox, H2OutboundLaneHandoff, H2OutboundLaneRelease, OwnerAffinity, ConnectWakeKey, ConnectPlacement and H2OutboundSession (78 PASS total); `tests/suite` spawnshelltrace, pumptrace, servershelltrace, h1trace and h2trace (25 PASS total); `websocket-leanin` SocketParkedClose and SocketStreamRecv (36 PASS total).
- Upstream LeanIn `v0.29.1`: `lake build controls` built 163 jobs; `bash tests/pinned-owner-lane-contract.sh OWN9` exited 0 and `bash tests/pinned-owner-lane-contract.sh OWN10` exited 0, each printing one validated record line.
- Shape contracts on the final bytes exited 0 with 572 PASS lines total: performance-doc-shape (336 PASS), route-matrix-shape (33 PASS), agents-inventory (156 PASS) and h1-verification-shape (47 PASS).

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never asserted.
They make no release or canonical claim, and no reference-instance rows are recorded or claimed.
Historical v0.29.0 and earlier sections and rows remain preserved as history and are not re-measured
by this pin move. Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
changes.

## Recorded LeanIn v0.29.2 pin adoption and runtime verification

This section records the LeanIn `v0.29.2` pin adoption and runtime verification on the verified code
composition of base `c8fb6cc61bb991c6da0b6696e02eafcfaf09376b` plus commits
`9e4f2163788b46566fe3507f79475899a0f536e2` (pin declarations and manifests) and
`2d5d7afa3186e1102e07d3473e5f3d7d1c4648c7` (comment-only current-pin source updates). Measured
production and bench code state is `2d5d7afa3186e1102e07d3473e5f3d7d1c4648c7` (production and bench
code final); documentation is recorded on top of that code state, and later documentation-only
changes do not change the measured code or binaries. All figures are recorded as printed and never
asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.29.2` at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55` (tag `v0.29.2`, merge PR #299
`f9f2456d9c563628c08cf2b2bd275c703e232d55`, release ref `origin/release/0.29.2` at commit
`af4672c06f66fd9799eefcd61fd5486d87a5c8e7`); `sc_tls` `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2` unchanged. Six lakefiles declare LeanIn directly at
`v0.29.2`: `packages/transport-leanin/lakefile.lean`, `packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`, `packages/websocket-leanin/lakefile.lean`,
`bench/lakefile.lean` and `tests/suite/lakefile.lean`. The six LeanIn-bearing manifests
(`packages/transport-leanin`, `packages/http-server-leanin`,
`packages/http-server-leanin/check/contracts`, `packages/websocket-leanin`, `bench` and `tests/suite`)
each read back LeanIn rev `f9f2456d9c563628c08cf2b2bd275c703e232d55` and inputRev `v0.29.2` with
`inherited: false`; each records the inherited `«leanin-core»` entry at the package-relative path
`.lake/packages/leanin/leanin-core` (`inherited: true`) and no `«leanin-core-proofs»` entry. The
materialized LeanIn checkout in all six packages reads back HEAD
`f9f2456d9c563628c08cf2b2bd275c703e232d55` and exact tag `v0.29.2`.

Upstream `v0.29.2` audit (#297, owner-lane eager pinned receive fast path): in
`LeanIn/Runtime/Net.lean` the five receive surfaces are `recvOnDeliverRoute` (lines 3208-3211),
`recv?` (lines 1978-2010), `recvWithPinned` (lines 2518-2523), `recvWith?` (lines 2480-2485) and
`recvAsync` (from line 2582). `controlledRecv` (lines 2435-2448) dispatches a no-controls owner-lane
receive (`deadline = none` and `stop = none`) to `fastControlledRecv` (lines 2084-2161), otherwise
to `generalControlledRecv` (line 2207), whose `deadline = none` arm still calls
`Io.recvWithdrawable`; `recvOnDeliverRoute` and `recv?` call `Io.recvRaw`, while default
`recvWith?`, `recvWithPinned` and `recvAsync` call `Io.recvWithdrawable`. In
`LeanIn/Runtime/Io.lean` the owner-read externs `npCtxOwnerRead`/`npCtxOwnerReadTake`
(`np_ctx_owner_read`/`np_ctx_owner_read_take`) are at lines 738-742, the ticket contract and
source `npTicketNext`/`np_ticket_next` and `freshTicket` at lines 4096-4118, `ownerReadDone` and
event 29 dispatch at lines 4612-4635 and 5497, `ownerReadRouteOpen` at lines 9314-9318,
`Io.recvRaw` owner-read admission at lines 9387-9397 and `Io.recvWithdrawable` owner-read
admission with exact-ticket withdrawal at lines 9401-9430. In `c/netuv.c` the owner-read event is
`EV_OWNER_READ` (lines 182-184), the atomic read-order guard is `read_guard` (lines 312-316), the
owner-read slot entry is `owner_read_entry_t` with its tiny atomic spin lock (lines 555-571), the
process-wide lock-free ticket source `np_ticket_next` is at lines 1043-1055, the owner-read array
and live mirror are at lines 1118-1119, `sub_lock` is at line 1161 with its park/wake/application
uses at lines 1191-1195 and 1248-1257, `np_ctx_owner_read` is at lines 7012-7081 and
`np_ctx_owner_read_take` at lines 7087-7112. Release and behavior references are
`docs/releases/0.29.2.md`, `docs/pinned-conn.md` lines 216-222 (owner-lane direct raw receive fast
path, remaining costs and limits), and `docs/PERFORMANCE.md` P297.1-P297.5 lines 6666-6778;
contract and evidence references are `tests/pinned-owner-lane-contract.md` (OWN12 lines 1696-1869,
OWN8 lines 1871-1950, OWN11 lines 1952-2056, retained OWN9/OWN10 lines 1449-1694),
`tests/pinned-owner-lane-contract.sh`, `tests/pinned-owner-lane/OWN12-caller.lean` and
`tests/pinned-owner-lane/OWN9-measure.lean`.

Verified lock-free result: the five existing `PinnedConn` receive surfaces gain an internal eager
owner-lane receive path through the new owner-read slot and lock-free atomic `np_ticket_next`. On
the eager path, per-read `carrierLoops` lookup, raw/direct registry registration and withdrawal (zero
`np_ctx_raw_register_t`/`np_ctx_raw_take_t` increments on head fast runs), the per-read Lean ticket
lock (zero `lean_io_basemutex_lock`/`unlock` increments on the fast mode) and per-loop table/poll
mutex work are removed. OWN12 probes assert `np_ctx_owner_read=1`, `np_ctx_owner_read_take=1` and
`np_uv_ctx_take_t=1`; P297 records on `recv-fast` N=0 to 1000 increments of +1000 for
`np_ctx_owner_read`, `np_ctx_owner_read_take` and `np_uv_ctx_take_t`, and on `recv-with-fast` N=0 to
200 +200 for `np_ctx_owner_read`/`np_ctx_owner_read_take`. The native `sub_lock`
park/wake/application handshake remains: +2 `uv_mutex_lock`/read (P297 `uv_mutex_lock` 6000 to 2000
on `recv-fast` N=0 to 1000 and 1200 to 400 on `recv-with-fast` N=0 to 200; `pthread_mutex_lock`
10000 to 2000 and 3000 to 1400 respectively). The general/fallback path is unchanged for a decline
(foreign, closed, busy or stopped), direct-view, timed/stalled and awaited Join receives; P297
`recv-fallback` N=0 to 1 records one declined `np_ctx_owner_read`, zero owner take and positive
general-path raw-registry increments. There is no public API, signature, typed-outcome,
awaitability-row or semantic change (`LeanIn/Runtime/Net.lean` is byte-identical between `v0.29.1`
and `v0.29.2`), and no lossless-cancelable receive promise: withdrawal clears the exact owner-read
callback and makes completion inert, but an accepted native read cannot be recalled and delivered
bytes remain in the shim buffer for the next read. Callgrind is deterministic symbol-count evidence
only, with a bounded `-1 <= lean_io_condvar_wait/notify_all setup-floor increment <= 1` band and
exact zero for the Lean mutex family, raw registry and direct families; no wall time was measured
and no threshold, ratio, throughput or cross-invocation claim is made.

Retained residuals routed from H1P/H2A measurements to upstream #298, recorded here without local
change: stop registration `onStopItem`/`commitStopItemCore`, `Leaf.watchCancel`/context-cancel
observer, `Task.Cancel.new`, `ProcessWaits.register`, pinned scheduling `pinnedTaken`, mailbox
basemutex 41.07/request and pthread 60.18/request costs, and the metered executor
`Sched.Executor.newMetered`/`Executor.fireMetered` per-fired-item basemutex lock (the receive
callgrind fixture uses unmetered `Sched.Executor.new`; `recv-fallback` retains the metered harness).
Remaining owner-read fast-path costs are owner-thread TLS admission and `direct_gate` atomics, the
per-entry atomic spin bit (`owner_read_entry_t.lock`, `owner_read_lock`/`unlock`) for exact-ticket
cross-thread withdrawal against owner completion, the lock-free `np_ticket_next` atomic exchange
loop, the native `sub_lock` park/wake/application handshake (+2 `uv_mutex_lock`/read), foreign
withdrawal's existing context-registry lock (`ctx_acquire`), and the retained direct-gate, timed,
stalled, direct-view and general controlled-receive paths; `recvAsync`'s mutex/condvar arbiter is
unchanged and the P297 `recv-with-fast` claim covers `recvWithPinned`. No general weak-memory proof
is claimed, and accepted native bytes cannot be recalled.

Downstream adoption audit (read-only; no production behavior change): production
`PinnedConn.recvWith?` call sites in `packages/http-server-leanin/HttpServerLeanin/H2.lean`
(`readDirectMachine` line 798, `readerLoopMachine` line 838), `HttpServerLeanin/Server.lean`
(`recvWithMachine` line 179, `readHeadBufferedPinned` line 2920, `bufferBodyPinned` line 2979),
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` (line 324) and
`packages/transport-leanin/TransportLeanin/H2/Outbound.lean` (line 557) benefit without source
change when route controls are the default empty controls (`deadline = none`, `stop = none`), taking
`controlledRecv -> fastControlledRecv -> Io.recvWithdrawable`; deadline- or stop-controlled calls use
the general controlled path, whose `deadline = none` stop-only arm may still take the owner-read
admission. Contract sites in `packages/http-server-leanin/check/H2PinnedRawOpContract.lean`
(`recvAsync` line 648, default `recvWith?` line 682, `recv?` line 817, direct `recvWith?` line
1044, `recvAsync` direct steps lines 1092 and 1129) exercise these public paths. WebSocket and
transport carrier reads (`packages/websocket-leanin/WebSocketLeanin/Socket.lean`,
`TransportLeanin/Exchange.lean` and `TransportLeanin/H2/Carrier.lean`) go through
`LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?` (`ReadSlot.recv?` with `Runtime.Leaf.race`), which
is outside the five `PinnedConn` surfaces and byte-identical between `v0.29.1` and `v0.29.2`, so
they gain no eager-path benefit without a separate source change; none is adopted. No production
source behavior changes, no HTTP route is adopted, and the H1P/H2A branches are untouched.

Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, host load average at verification close
`1.53 2.79 2.26`, a shared host. The verification ran directly on the shared host without a
separate scope. Printed tool versions: Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, h2load `nghttp2/1.70.0` (the same
pinned dev shell as the earlier recorded runs).

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN8
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
bash tests/pinned-owner-lane-contract.sh OWN11
bash tests/pinned-owner-lane-contract.sh OWN12
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept outside
the tracked repository, adapted only with the built binary path. The `lake build controls` and
`tests/pinned-owner-lane-contract.sh` commands ran in a clean LeanIn `v0.29.2` checkout.

- Bench build: built `bench-serving` and `bench-h1-compat` (411 jobs), exit 0.
- Preserved #217 stress (`bash stress.sh <binary> 2 10 1 1`, two workers, ten iterations, warmup 1 s, measure 1 s): all 10/10 iterations recorded `h2load_rc=0` and `server_rc=0` with 0 failed, 0 errored and 0 timeout requests and request counts 108610, 109853, 110007, 106568, 104544, 109810, 108781, 104119, 107451 and 109133 (1078876 succeeded requests total); no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe (`bash test_idle_eof2.sh`, 4 iterations, workers=2, adapted only with the built binary path in an external working directory, stdin writer closed): `EXITED rc=0` in every iteration after 0.1 s, with no hang or core.
- Standard full gate (root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines; `tests/suite` build 443 jobs; 199 suite PASS rows): exit 0 with total PASS=2123 FAIL=0 GAP=0.
- Root Http import closure: exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2113 `Http.H2`-family declarations reference no forbidden effects.
- Focused downstream contracts all exited 0: `http-server-leanin` contracts (1408 PASS total on the recorded run: h1-fastpath-adoption, h1-route-fastpath and h2-pinned-raw-op; the `recv?`/`recvAsync` owner-lane rows print one PASS per received piece, so a rerun printed 1406 with every assertion passed); nested mailbox-lanehandoff, server-pinned-recv and h2-pinned-recv contracts (12 PASS total); `transport-leanin` OutboundPinnedRecv, OutboundMailbox, H2OutboundLaneHandoff, H2OutboundLaneRelease, OwnerAffinity, ConnectWakeKey, ConnectPlacement and H2OutboundSession contracts (78 PASS total); ten `tests/suite` trace contracts (tracepair, racetrace, sendtrace, pooltrace, wstrace, h1trace, h2trace, spawnshelltrace, pumptrace and servershelltrace; 39 PASS total); `websocket-leanin` socket, receive, connect and close contracts (130 PASS total).
- Upstream LeanIn `v0.29.2`: `lake build controls` built 163 jobs; `bash tests/pinned-owner-lane-contract.sh OWN8`, `OWN9`, `OWN10`, `OWN11` and `OWN12` each exited 0 and printed one validated record line, including the OWN12 eager-receive callgrind relations (`np_ctx_owner_read`/`np_ctx_owner_read_take`/`np_uv_ctx_take_t` +1 per read, zero raw/direct/Lean-mutex symbols on the fast mode, positive fallback control).

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never asserted.
They make no release or canonical claim, and no reference-instance rows are recorded or claimed.
Historical v0.29.1 and earlier sections and rows remain preserved as history and are not re-measured
by this pin move. Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
changes.

## Recorded LeanIn v0.29.3 pin adoption and runtime verification

This section records the LeanIn `v0.29.3` pin adoption and runtime verification on the verified code
composition of base `79256447d94ae227fa2025b7c96dd6f364e1845e` plus commits
`b66dadcfb7a9ec0c7980485fb1fec1d352c5c983` (pin declarations and manifests) and
`c85d481c0db75199f5d39e400bd28704c2a4b532` (comment-only current-pin source updates). Measured
production and bench code state is `c85d481c0db75199f5d39e400bd28704c2a4b532` (production and bench
code final); documentation is recorded on top of that code state, and later documentation-only
changes do not change the measured code or binaries. All figures are recorded as printed and never
asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.29.3` at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae` (tag `v0.29.3`, merge PR #301
`e83aa820b12af55dc103430cdbb37ba3b8d097ae`, release commit `8af4528`); `sc_tls` `v0.8.0` at commit
`766d720d0cc55416b634772b192f807265c2e6c2` unchanged. Six lakefiles declare LeanIn directly at
`v0.29.3`: `packages/transport-leanin/lakefile.lean`, `packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`, `packages/websocket-leanin/lakefile.lean`,
`bench/lakefile.lean` and `tests/suite/lakefile.lean`. The six LeanIn-bearing manifests
(`packages/transport-leanin`, `packages/http-server-leanin`,
`packages/http-server-leanin/check/contracts`, `packages/websocket-leanin`, `bench` and `tests/suite`)
each read back LeanIn rev `e83aa820b12af55dc103430cdbb37ba3b8d097ae` and inputRev `v0.29.3` with
`inherited: false`; each records the inherited `«leanin-core»` entry at the package-relative path
`.lake/packages/leanin/leanin-core` (`inherited: true`) and no `«leanin-core-proofs»` entry. Every
`sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`. The
materialized LeanIn checkout in all six packages reads back HEAD
`e83aa820b12af55dc103430cdbb37ba3b8d097ae` and exact tag `v0.29.3`, clean.

Upstream `v0.29.3` audit (#300, owner-lane no-controls eager receive/settlement fast path): in
`LeanIn/Runtime/Net.lean` the five receive surfaces are `recvOnDeliverRoute` (lines 3289-3299),
`recv?` (lines 2020-2028), `recvWithPinned` (lines 2583-2588), `recvWith?` (lines 2541-2546) and
`recvAsync` (lines 2654-2670). `eagerRecvGateOpen` (lines 1971-1978) checks route live, explicit
close unset and, when observed, the calling context's cancellation token; `recv?`, `recvWithPinned`
and `recvWith?` through `controlledRecv` (lines 2483-2503) and `recvAsync` and `recvOnDeliverRoute`
attempt `Io.ownerBufferedRead` first and settle buffered data or observed end of stream inline; a
decline or closed gate runs `fastControlledRecv` (line 2132) or the existing read path, while
controls-present runs `generalControlledRecv` (line 2255). The narrow internal compiler lowering for
a carried no-controls `PinnedConn.recvWith?`/`recvAsync` wait in a compiled pinned body is
`LeanIn/Async.lean` `classifyPinnedRecvOp` (lines 1183-1216) and the emitted internal
`PinnedConnEagerAwaitPlan` helpers (`LeanIn/Runtime/Net.lean` lines 3599-3606 `PinnedConnEagerAwaitPlan`,
lines 3745-3758 `eagerAwaitGateOpen` gate, lines 3769-3789 `awaitEagerRecvWith?`
and lines 3800-3815 `awaitEagerRecvAsync`), which settle inline only on equal connection identity,
default controls and an open gate and otherwise run the existing `(PinnedConn.route c).awaitOp`
fallback; aliased, stored, ascribed or different-`PinnedConn` operands keep the generic lowering.

In `LeanIn/Runtime/Io.lean` the new `OwnerBufferedRead` (lines 9316-9322), `np_ctx_owner_read_buffered`
extern (lines 9330-9331), `OwnerBufferedReadPlan` (lines 9339-9341) and `ownerBufferedRead`
(lines 9346-9349, declining direct views before the native call) perform one synchronous
owner-lane buffered take or repeatable end-of-stream report with no submission, callback, ticket or
wake. The existing `npCtxOwnerRead`/`npCtxOwnerReadTake` externs (lines 738-742), `npTicketNext`
(line 4107) and the `Io.recvRaw`/`Io.recvWithdrawable` owner-read admissions (lines 9410-9464) are
retained for the direct raw and withdrawable paths. In `c/netuv.c` the existing `EV_OWNER_READ`
(line 188), `read_guard` (lines 315-324), `owner_read_entry_t` and its spin lock (lines 560-576),
`np_ticket_next` (lines 1048-1055), the owner-read array/mirror (lines 1123-1124), `sub_lock`
(line 1166), `conn_read_claim`/`conn_read_unclaim` (lines 2239-2249), `EV_OWNER_READ` dispatch
(lines 3128-3129) and `np_ctx_owner_read`/`np_ctx_owner_read_take` (lines 7017-7092) remain, beside
the new `np_ctx_owner_read_buffered` (lines 7119-7182): it copies `min(c->len, clamp(size, 0 -> MAX_READ))` buffered bytes in order, shifts the remainder down, reports repeatable end of stream
without clearing `eof`, returns constructor 0 declined / 1 eof / 2 data, and declines without
consuming on any guard failure (foreign thread, zero or non-owner context, stale identity, rehoming,
shutting, closing handle or `CONN_IO_CLOSE`, stopped loop, `conn_read_claim` failure, `pending`,
nonzero `want`, live `read_ticket`, unconsumed delivered record, failed read, or neither buffered
bytes nor end of stream).

Release and behavior references are `docs/releases/0.29.3.md` lines 1-16,
`docs/pinned-conn.md` lines 218, 220 and 222 (owner-lane eager buffered receive, remaining costs and
limits) and `docs/PERFORMANCE.md` P300 lines 6780-6880 (slope table lines 6842-6853 with
`np_ctx_owner_read_buffered` `1/1000` and `np_ctx_owner_read`/`np_ctx_owner_read_take`/`np_uv_ctx_take_t`
`0/0` on every eager mode, the `OwnerStop`/`Leaf.watchCancel`/`Task.Cancel.new`/`pinnedTaken`/
`PinnedConn.route`/`ProcessWaits.register` families `0/0` on every head eager mode, constant `N=0`
wrapper floors lines 6857-6864, fallback positive control line 6868, limits/supersession lines
6872-6878 and decision line 6880); contract and evidence references are
`tests/pinned-owner-lane-contract.md` (OWN13 lines 1883-2104, OWN14 lines 2105-2195, OWN8 line 2196
and OWN11 line 2277), `tests/pinned-owner-lane-contract.sh`,
`tests/pinned-owner-lane/OWN13-caller.lean`, `tests/pinned-owner-lane/OWN13-compiled-probe.lean`,
`bench/results/callgrind-p300-df0a20b.txt` and `bench/results/campaign-p300-df0a20b.md`.

Verified result: on the no-controls owner-lane eager path of the five direct `PinnedConn` receive
surfaces and the compiled carried pinned-body `recvWith?`/`recvAsync` await shape, already-buffered
bytes or observed end of stream settle inline on the owner lane through
`np_ctx_owner_read_buffered` with no per-request `OwnerStop` registration/commit,
`Leaf.watchCancel`, `Task.Cancel.new`, `Task.Join`/pinned-lane item, `ProcessWaits.register`,
pinned scheduling `pinnedTaken` or native read registration. A decline, controls-present (deadline
or stop), parked or empty buffer, first end of stream before end-of-stream observation,
closed/cancelled/error gate, direct-view/general path, or aliased/stored/ascribed/different-`PinnedConn`
operand keeps the existing typed fallback and first-wins, buffer-lifetime, no-loss, stop and
fresh-token semantics. There is no public API, signature, awaitability-row, typed-outcome, stop or
fallback-semantics change, no lossless-cancelable receive promise, and no general weak-memory
proof. OWN13 and OWN14 contracts and the P300 callgrind campaign are upstream; callgrind gives
deterministic symbol-count evidence only, with no wall-time, throughput, ratio or threshold claim.

Retained #298 residuals remain without local change: mailbox/`Task.Join`/`Drain` costs and the
metered executor `Sched.Executor.newMetered`/`Executor.fireMetered` per-fired-item lock, native
`sub_lock` park/wake/application handshake (+2 `uv_mutex_lock`/read), owner-thread TLS admission
and direct-gate atomics, the per-entry atomic spin bit (`owner_read_entry_t.lock`,
`owner_read_lock`/`unlock`), the lock-free `np_ticket_next`, foreign withdrawal's existing
context-registry lock (`ctx_acquire`), generic `Pinned.placeOn`/`route.run` wrapper floors
(constant `N=0`, routed to #298 option 2+1), and the fallback and non-carried receive shapes. The
first end of stream before the native end-of-stream flag is observed falls back to the existing
typed path while repeated end of stream after observation is eager.

Downstream adoption audit (read-only; no production behavior change): direct
`PinnedConn.recvWithPinned` has zero callers in tracked `packages/`, `Http/`, `tests/suite/` and
`bench/` (documentation mentions only), and upstream OWN13 covers that surface. Compiled carried
pinned-body `route.awaitOp` receive sites are `packages/http-server-leanin/HttpServerLeanin/H2.lean`
(`readDirectMachine` line 798, `readerLoopMachine` line 838),
`packages/http-server-leanin/HttpServerLeanin/Server.lean` (`recvWithMachine` line 179,
`readHeadBufferedPinned` line 2920, `bufferBodyPinned` line 2979),
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` (line 375) and
`packages/transport-leanin/TransportLeanin/H2/Outbound.lean` (line 557); default empty route
controls on a carried same-identity `PinnedConn` take the eager path without source change, while
armed stop or deadline controls use the typed fallback. Contract sites in
`packages/http-server-leanin/check/H2PinnedRawOpContract.lean` (`recvAsync` line 648, default
`recvWith?` line 682, direct route steps lines 1044, 1092 and 1129) exercise the compiled lowering
and direct public paths. Non-receive `LeanIn.Async.awaitOp` sites (channel operations, `ofIO`,
mailbox/drain/handler awaits) are outside the narrow receive lowering and unchanged. WebSocket and
transport carrier reads (`packages/websocket-leanin/WebSocketLeanin/Socket.lean`,
`packages/transport-leanin/TransportLeanin/Exchange.lean` and `TransportLeanin/H2/Carrier.lean`) go
through `LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?` (`ReadSlot.recv?` with `Runtime.Leaf.race`),
outside the five `PinnedConn` surfaces and unchanged between `v0.29.2` and `v0.29.3`, so they gain
no eager-path benefit without a separate source change; none is adopted. No production source
behavior changes and no HTTP route is adopted.

Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, a shared host. The verification ran directly on
the shared host without a separate scope. Printed tool versions: Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, h2load `nghttp2/1.70.0`. The upstream
clean LeanIn `v0.29.3` checkout's in-tree `leanin-core` path dependency left the untracked
`.lake/packages` directory absent after `lake build controls`; creating that empty build directory
satisfied the selector's built-checkout prerequisite without any tracked upstream change.

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN8
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
bash tests/pinned-owner-lane-contract.sh OWN11
bash tests/pinned-owner-lane-contract.sh OWN12
bash tests/pinned-owner-lane-contract.sh OWN13
bash tests/pinned-owner-lane-contract.sh OWN14
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept outside
the tracked repository, adapted only with the built binary path. The `lake build controls` and
`tests/pinned-owner-lane-contract.sh` commands ran in a clean LeanIn `v0.29.3` checkout.

- Pin materialization: `lake update leanin` ran in all six Lake workspaces; each materialized
  `.lake/packages/leanin` reads back `HEAD=e83aa820b12af55dc103430cdbb37ba3b8d097ae` and
  `TAG=v0.29.3` clean, and the manifest assertion reports `PIN_OK six lakefiles, six manifests, sc_tls unchanged`.
- Bench build: built `bench-serving` and `bench-h1-compat` (411 jobs), exit 0.
- Preserved #217 stress (`bash stress.sh <binary> 2 10 1 1`, two workers, ten iterations, warmup 1 s, measure 1 s): all 10/10 iterations recorded `h2load_rc=0` and `server_rc=0` with 0 failed, 0 errored and 0 timeout requests and request counts 94005, 95134, 92041, 99100, 82267, 89868, 89393, 87661, 95477 and 100223 (925169 succeeded requests total), followed by `DONE`; no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe (`bash test_idle_eof2.sh`, 4 iterations, workers=2, adapted only with the built binary path in an external working directory, stdin writer closed): `EXITED rc=0` in every iteration (0.1 s, 0.2 s, 0.1 s and 0.1 s), with no hang or core.
- Standard full gate (root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 2039 PASS lines; `tests/suite` build 443 jobs; 199 suite PASS rows): exit 0 with total PASS=2238 FAIL=0 GAP=0.
- Root Http import closure: exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2113 `Http.H2`-family declarations reference no forbidden effects.
- Focused downstream contracts all exited 0: `http-server-leanin` contracts (1407 PASS total on the recorded run: h1-fastpath-adoption, h1-route-fastpath and h2-pinned-raw-op; the `recv?`/`recvAsync` owner-lane rows print one PASS per received piece, so a rerun's total varies accordingly with every assertion passed); nested mailbox-lanehandoff, server-pinned-recv and h2-pinned-recv contracts (12 PASS total); transport `OutboundPinnedRecvContract`, `OutboundMailboxContract`, `H2OutboundLaneHandoffContract`, `transport-leanin-h2-outbound-lane-release-contract`, `OwnerAffinityContract`, `ConnectWakeKeyContract`, `ConnectPlacementContract` and `transport-leanin-h2-outbound-session-contract` (78 PASS total); ten `tests/suite` trace contracts (tracepair, racetrace, sendtrace, pooltrace, wstrace, h1trace, h2trace, spawnshelltrace, pumptrace and servershelltrace; 39 PASS total); `websocket-leanin-check` and the ten WebSocket standalone contracts (SocketCloseCode, SocketConnect, SocketDeferredPong, SocketEmptyMessage, SocketEofNoClose, SocketMixedUse, SocketParkedClose, SocketStreamRecv, SocketWriteAfterPeerClose and StreamErrorMapping; 445 PASS total).
- Upstream LeanIn `v0.29.3`: `lake build controls` built 163 jobs; `bash tests/pinned-owner-lane-contract.sh OWN8`, `OWN9`, `OWN10`, `OWN11`, `OWN12`, `OWN13` and `OWN14` each exited 0 and printed one validated record line, including OWN13 eager buffered receive zero-take deltas and fallback controls, OWN14's seven eager modes and zero eager-path stop/registration/wake/pinned-take families, and the OWN14 record line `record:pinnedOwnerLane|case=OWN14|eagerModes=7|probeRecords=8|slopePairs=8|fallbackControls=1|helperPositive=1|ownerReadZero=1|forbiddenZero=1|wrapperFloorRecorded=1|done=1`.
- Shape and formatting: the four shape scripts (`performance-doc-shape.sh`, `route-matrix-shape.sh`, `agents-inventory.sh`, `h1-verification-shape.sh`) exited 0 with 609 PASS and 0 FAIL, including the recorded v0.29.3 section checks, stale `v0.29.2` current-pin controls and preserved historical rows; `treefmt --ci` on the ten other changed paths exited 0 with 0 changed files, and `bench/contracts/route-matrix-shape.sh` carries the same four pre-existing base `shfmt` findings as base with no new formatting finding from its one-line `v0.29.3` change. Whole-tree `treefmt --ci` observes pre-existing base formatting findings in 26 unrelated tracked files, left untouched.

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never asserted.
They make no release or canonical claim, and no reference-instance rows are recorded or claimed.
Historical v0.29.2 and earlier sections and rows remain preserved as history and are not re-measured
by this pin move. Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
changes.

## Recorded LeanIn v0.30.0 pin adoption and runtime verification

This section records the LeanIn `v0.30.0` pin adoption and runtime verification on the verified code
composition of base `b6582d78412046f3323ec1e9902525bad01c3983` plus commits
`0483407952ff14d257ad8eb2698b45bc551bfb2e` (pin declarations and manifests) and
`7feae52927c7df803b70eff1dff4f780010fdddd` (comment-only current-pin source updates). Measured
production and bench code state is `7feae52927c7df803b70eff1dff4f780010fdddd` (production and bench
code final); documentation is recorded on top of that code state, and later documentation-only
changes do not change the measured code or binaries. All figures are recorded as printed and never
asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c` (tag `v0.30.0`, merge PR #306
`6d07ef3f43296b257f7798846d05a051069c976c`, release commit `6b58e8c`, release-record commit
`7f0d949`); `sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged. Six
lakefiles declare LeanIn directly at `v0.30.0`:
`packages/transport-leanin/lakefile.lean`, `packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`, `packages/websocket-leanin/lakefile.lean`,
`bench/lakefile.lean` and `tests/suite/lakefile.lean`. The six LeanIn-bearing manifests
(`packages/transport-leanin`, `packages/http-server-leanin`,
`packages/http-server-leanin/check/contracts`, `packages/websocket-leanin`, `bench` and `tests/suite`)
each read back LeanIn rev `6d07ef3f43296b257f7798846d05a051069c976c` and inputRev `v0.30.0` with
`inherited: false`; each records the inherited `«leanin-core»` entry at the package-relative path
`.lake/packages/leanin/leanin-core` (`inherited: true`) and no `«leanin-core-proofs»` entry. Every
`sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`. The
materialized LeanIn checkout in all six packages reads back HEAD
`6d07ef3f43296b257f7798846d05a051069c976c` and exact tag `v0.30.0`, clean.

Upstream `v0.29.3..v0.30.0` is 38 commits, `68 files changed, 16174 insertions(+), 469 deletions(-)`;
the changed sources are `LeanIn/Runtime/Net.lean`, `LeanIn/Net/Tcp.lean`,
`LeanIn/Runtime/StreamJob.lean`, `c/stream_job.c`, `LeanIn.lean` and `lakefile.lean`, and
`LeanIn/Async.lean`, `LeanIn/Runtime/VM.lean` and `LeanIn/Net/Transport.lean` are unchanged.
`lakefile.lean` adds `stream_job` to `productionNativeLibs` (line 22) and the `extern_lib stream_job`
archive (lines 109-117), and `v0.30.0` declares no `sc_tls` requirement in any lakefile. Release and
behavior references are `docs/releases/0.30.0.md` lines 1-25 and `docs/releases/0.29.3.md` lines
1-16 (carried #300 patch limits).

Verified upstream name corrections: the public #304 bridge name is `Pinned.awaitTask`
(`LeanIn/Runtime/Net.lean` line 1878); no `Pending.awaitTask` exists. There is no
`PinnedConn.writeShutdown` operation: the public surface is the `PinnedConnState.writeShutdown`
field (`LeanIn/Runtime/Net.lean` lines 1271-1284), set by a successful `PinnedConn.shutdown`
(`LeanIn/Runtime/Net.lean` lines 3670-3675, flag write at line 3674), and failed or refused shutdown
leaves it unchanged.

Upstream `v0.30.0` audit #303 (owner-lane non-blocking readiness and select):
`PinnedConnEvent` (`LeanIn/Runtime/Net.lean` lines 1251-1264) carries `.readable (bytes : ByteArray)`, `.peerClose` and `.peerReset` (`BEq`/`Inhabited`); `PinnedConnState` (lines
1271-1284) carries `closed`, `writeShutdown`, `peerClosed` and `peerReset` (`BEq`/`Repr`/
`Inhabited`); `writeShutdownFlag` is at line 1222; constructor flag initialization is lines
1369-1410; `PinnedConn.readEvent` (lines 3034-3068) is a machine-op
(`Task.EAsync LeanIn.Net.Error PinnedConnEvent`) checking owner-lane identity first with a refusal
naming `PinnedConn.readEvent`, short-circuiting sticky `peerReset` then `peerClosed` without
submitting a new read, and otherwise delegating one read to `recvAsync`: `.ok (some bytes)` maps
losslessly to `.readable bytes`, clean `.ok none` marks `peerClosed` and returns `.peerClose`, and
`.error (.io msg)` matching libuv `ECONNRESET`/connection-reset wording marks `peerReset` and
returns `.peerReset`, with other `.io`/`.closed`/`.cancelled` errors preserved. `PinnedConn.state`
(lines 3072-3085) is a pinned operation (no Awaitable) returning point-in-time monotonic per-flag
values, owner-checked, reporting only what was observed. `PinnedConn.shutdown` (lines 3670-3675)
records `writeShutdown` on success, and `PinnedConn.close` is at line 3679. References:
`docs/pinned-conn.md` lines 152-170, `docs/decisions.md` lines 902-910 (D41), and
`tests/proxy-owner-readiness-contract.md`/`tests/proxy-owner-readiness-contract.sh` (POR1-POR9,
base observation `new surface` at `edc92e5d20eb927b45a1247c6b07ac4ce715be4e`). Limits: `LeanIn.Net.Error`
has no typed errno constructor so reset classification is message-text matching; sticky peer flags
are set only by `readEvent`; `state` is a point-in-time per-flag read, not an atomic bundle; at most
one read per call with no hidden retry or accumulation; no lossless-cancelable receive promise and
an accepted native read cannot be recalled; no new compiler form, classifier, Awaitable,
awaitability class or native readiness seam. Composition with `selectOwner`, `Submitted`,
`Mpsc.awaitOwner` and `Task.Join` and stop/cancel/close settlement are preserved.

Upstream `v0.30.0` audit #304 (public Pinned owner-lane client streaming exchange):
`Pinned.liftIO` is at `LeanIn/Runtime/Net.lean` lines 1847-1857, `Pinned.awaitTask` at lines
1878-1950, and the distinct connection-bound companion `PinnedConn.liftIO` at lines 2078-2110. In
`LeanIn/Net/Tcp.lean`, `PinnedBodySource` is lines 3380-3386, `ClientSession` lines 3408-3436
(public token at 3436), `StreamHandle` lines 3445-3461, `ClientSession.openStream` line 3483,
`ClientSession.close` line 3511, `StreamHandle.requestBody` line 3636, `StreamHandle.cancel` line
3663, `StreamHandle.responseBody` line 3787, `StreamHandle.pumpRequest` line 3816,
`StreamHandle.finishRequest` line 3879, `StreamHandle.close` line 3933 and
`PinnedClient.openSession` line 3993 (lines 3987-4005); owner refusals stay on the existing `.io`
channel through `pinnedClientOwnerRefusalMessage` (line 2659). `Pinned.liftIO` runs one synchronous
owner-lane action after owner-identity, route-live and connection-closed checks, forwarding
`IO.Error` onto the pinned channel; `Pinned.awaitTask` runs an arbitrary runtime task on the
caller's owner lane with derived context, closed settlement and an outer cancellation watch.
`PinnedClient.openSession`/`ClientSession.openStream`/`StreamHandle` operations are `Pinned`
computations returning `Pinned (Except LeanIn.Net.Error _)`; a session admits one active stream at
a time; every operation owner-checks the `PinnedClient` owner lane first and returns typed
`.closed`/`.busy`/`.cancelled` states or refusals; request `PinnedBodySource.next`/`close` and
response wrappers share owner checks and busy guards; `pumpRequest` pulls and sends one chunk per
call with no background task or prefetch. References: `docs/pinned-conn.md` lines 240-250,
`docs/decisions.md` lines 890-900 (D40), and
`tests/pinned-client-streaming-contract.md`/`.sh` (PCS1-PCS8, base observation `new surface` at
`edc92e5d20eb927b45a1247c6b07ac4ce715be4e`). Limits: same-host loopback scripted fixtures, one active
stream per session, no real H2/H3 framing, no external network or live-clock assertion; the
`Pinned.liftIO` action cannot be cancelled or preempted while it runs and a blocking action stalls
its owner carrier; state transitions use per-object mutexes; `Pinned.liftIO`/`Pinned.awaitTask` are
pinned, not machine-awaitable; no load or lossless-cancelable claim.

Upstream `v0.30.0` audit #305 (per-carrier client actor/session ownership and chosen-worker stream
jobs): public diagnostic messages `workerBindingStoppedMessage`,
`workerBindingForeignLaneMessage`, `ownerSessionClosedMessage` and `streamJobOwnerClosedMessage` are
`LeanIn/Runtime/Net.lean` lines 8936-8952. `WorkerBinding` (lines 9009-9115) binds an exact
in-range worker with `forWorker` (line 9024; no modulo normalization or worker-0 fallback, refusing
`.invalidWorker`/`.stoppedLane` before allocation), captures the calling step's registered owner lane
with `current` (line 9038; including a carrier-group/`PinnedConn` handler accepting carrier,
refusing absent/foreign/out-of-range/unregistered `.foreignWorker`), exposes pure `worker` (line
9062), checks exact executor token/worker/registered owner lane in `ownsCurrent`/`requireCurrent`
(lines 9068/9078), and roots work on the exact worker home lane in `run` (line 9096). `OwnerSession`
(lines 9149-9360) binds state and actor to one `WorkerBinding`: `new` line 9248, FIFO `step` line
9269, owner-only `stepOnOwner` line 9303 (refusing wrong lane `.foreignWorker` without running or
mutating state), `worker` line 9343, `close` line 9349 and `isClosed?` line 9355. `StreamJobOwner`
(lines 9393-9612) composes one existing `StreamMailbox` with an owner drain loop bound to the exact
worker: `start` line 9532, `submit` line 9572, `trySubmit` line 9579, `awaitDone` line 9586,
`close` line 9594, `cancel` line 9602 and `worker` line 9606; `start` attaches a strict owner wake
to the worker home admission and stores no shared fallback. References: `docs/decisions.md` lines
912-922 (D42), `docs/async-guide.md` lines 299-313, `docs/design/04-pinning.md` line 7,
`docs/design/06-io-and-timers.md` lines 148-156,
`docs/design/13-runtime-contract.md` line 817,
`tests/stream-job-ownership-contract.md`/`.sh` (SJ1-SJ6) and
`tests/chosen-worker-placement-contract.md`/`.sh` (CW1-CW7). Limits: the existing
`WorkerPlacementRefusal` constructors `.invalidWorker`, `.foreignWorker` and `.stoppedLane` are
reused with no new constructor or refusal row; diagnostic messages never print executor token,
session state or private field; no proxy route, HTTP/SSE layer, new classifier, Awaitable, timer or
loop primitive, or new timer/wake fallback is added; drain is sequential on the chosen worker with
no parallelism, fairness, progress, throughput or timing guarantee; SJ6 is a pure-text
documentation/awaitability/pin consistency check with no runtime guarantee.

Upstream `v0.30.0` audit #298 (bounded native `LeanIn.Runtime.StreamJob` queue):
`LeanIn/Runtime/StreamJob.lean` lines 1-782 define `PushOutcome` (line 54), `OwnerReady` (line 63),
opaque `Native` (line 72), extern FFI blocks (lines 74-140), private waiter/owner/producer state
(lines 145-166), opaque public `StreamJob` (line 168) and the public API: `new` line 655,
`attachOwner` line 669, `tryPush` line 692, `push` line 707, `awaitOwner` line 721, `takeBatch`
line 730, `settle` line 740, `close` line 753, `cancel` line 766 and `destroy` line 777.
`c/stream_job.c` lines 1-14 give the native coordinator design, lines 41-61 the `stream_job_t`
fields, lines 119-434 the `np_stream_job_*` exports and lines 199-283 the reserved FIFO batch take;
`lakefile.lean` lines 22 and 109-117 carry the `stream_job` archive. Facts: `StreamJob` is a
fixed-topology bounded single-producer/single-owner queue over the native coordinator and HCORE
`SlotTable`; capacity is a fixed positive count of accepted-but-unsettled items (an item taken
in-flight still occupies a permit until `settle`); `tryPush` returns `.pushed`/`.full`/`.closed`,
marks a borrowed payload MT and retains it once on acceptance and leaves it untouched on refusal;
`push` owns its payload, parks a single producer when full, refuses a second parked producer
`.busy`, wakes after `settle`, or returns `.closed` after `close`/`cancel`; `takeBatch max` moves
FIFO into `LaneHandoff.BatchOutcome` without releasing permits; `settle` clamps to in-flight,
releases those permits and wakes the single parked producer once when permits are released;
`attachOwner` stores only strict `ownerPush`, refusing missing or duplicate attachment and never
falling back; `awaitOwner` returns `.work`/`.sealed`/`.closed` inline or parks at most one waiter
(`.busy` for a second), with the armed bit consumed to push exactly one wake through the strict
route and a refused owner push counted, not rerouted; `close` gracefully seals admission, wakes
parked producer/owner once, drains queued items and is idempotent; `cancel`/`destroy` claim once
idempotently, drop residual queued payloads exactly once outside the coordinator lock, preserve
in-flight owner items, wake parked waiters once with `.closed`, and no-op on repeated calls.
References: `docs/async-guide.md` lines 264-295, `docs/design/06-io-and-timers.md` lines 148-156,
`docs/design/13-runtime-contract.md` line 657 and `tests/stream-job-queue-contract.md`/`.sh`
(SJ1-SJ6, `BASE`, `PARSER`, `MEASURE`; base observation `new surface` at `edc92e5`). Limits:
fixed topology and strict route; no per-job ticket, multi-producer/multi-consumer, ownerless or
thread-pool shape; `StreamMailbox`, `Task.Sync.Channel`, `Runtime.BlockingPool` and
`LaneHandoff.Mpsc` remain unchanged explicit fallbacks; no formal refinement, C, weak-memory,
linearizability, progress, fairness or throughput proof, and the C coordinator is unverified; the
MEASURE records are paired observations, not thresholds, ratios or timing claims.

Limits, non-claims and residuals for this pin: no wall-time, throughput, ratio, latency or timing
threshold claim; no C/weak-memory/linearizability/zero-copy/async-borrowed-write proof claim, and
accepted concurrent native operations remain non-recallable; callgrind, lock and registration
counts where cited are deterministic symbol-count evidence only under recorded host limits, never
thresholds. The mailbox targeted-wake/`StreamMailbox` residual remains deferred on #298: the
bounded native `StreamJob` queue adds its own single-producer/single-owner strict-route targeted
single-waiter queue, while the existing `StreamMailbox` per-job ticket/waiter-list path is
unchanged as the explicit fallback and its targeted-wake improvement is not adopted in v0.30.0.
General client runtime overhead #302 remains next-minor work after remeasurement; generic pollable
fd/IoSource #308 and FUSE-specific primitives remain separate future/0.31.0 work (FUSE
adapter-side); #311 BlockingPool cooperative cancellation remains a later general candidate;
#309/#310/#312/#313 are closed with no separate LeanIn work requested. Carried from v0.29.3 #300:
the eager no-controls receive/settlement fast path and its documented fallback and retained costs
remain as recorded in the v0.29.3 section and upstream `docs/releases/0.29.3.md`; v0.30.0 adds no
new claim superseding those limits.

Downstream adoption audit (read-only; no production behavior change and no HTTP route adoption):
the new public v0.30.0 APIs have zero production call sites in tracked `packages/`, `Http/`,
`tests/suite/` and `bench/`: `PinnedConn.readEvent` (0), `PinnedConn.state` (0),
`PinnedConn.writeShutdown` (0, not an API), `Pinned.liftIO` (0), `Pinned.awaitTask` (0),
`PinnedClient.openSession`/`ClientSession`/`PinnedBodySource` (0), and
`StreamJob`/`StreamJobOwner`/`WorkerBinding`/`OwnerSession` (0). Existing `PinnedClient` uses stay
at `packages/transport-leanin/TransportLeanin/Exchange.lean` lines 353-388 and 681 and
`packages/transport-leanin/TransportLeanin/H2/Carrier.lean` lines 287-314, 388 and 472, unchanged;
downstream `StreamHandle` matches in `packages/transport-leanin/TransportLeanin/Client/` and
`check/` are downstream-owned `TransportLeanin` types, not upstream `LeanIn.Net.Tcp.StreamHandle`.
Existing `PinnedConn.shutdown` call sites are
`packages/http-server-leanin/check/H1FastPathAdoptionContract.lean` line 839 and
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` line 344; at v0.30.0 a
successful shutdown additionally records the sticky `writeShutdown` flag on `PinnedConnState`, the
return type and owner-lane teardown behavior are unchanged, and no call site reads the new flag or
needs source change. Existing `PinnedConn.recvWith?`/`recvAsync` carried sites unchanged by v0.30.0
are `packages/http-server-leanin/HttpServerLeanin/H2.lean` line 912 (`readerLoopMachine`),
`packages/http-server-leanin/HttpServerLeanin/Server.lean` lines 179 (`recvWithMachine`), 2920
(`readHeadBufferedPinned`) and 2979 (`bufferBodyPinned`),
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` line 375,
`packages/transport-leanin/TransportLeanin/H2/Outbound.lean` line 557, and contract sites in
`packages/http-server-leanin/check/H2PinnedRawOpContract.lean` lines 648, 682, 1044, 1092 and 1129.
Carrier and WebSocket reads through `LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?`
(`Exchange.lean` lines 361-388, `H2/Carrier.lean` lines 287-314 and
`packages/websocket-leanin/WebSocketLeanin/Socket.lean` line 26) remain outside the five
`PinnedConn` receive surfaces and unchanged; `PinnedConn.recvWithPinned` has zero downstream call
sites. No `HttpServerLeanin`, `TransportLeanin` or `WebSocketLeanin` production behavior or source
is adopted, and no HTTP route feature is adopted.

Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, a shared host. The verification ran directly on
the shared host without a separate scope. Printed tool versions: Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0`, h2load `nghttp2/1.70.0`. The upstream
clean LeanIn `v0.30.0` checkout's in-tree `leanin-core` path dependency required an empty untracked
`.lake/packages` directory for its selector prerequisite; no tracked upstream file was modified.

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept outside
the tracked repository, adapted only with the built binary path. Upstream LeanIn `v0.30.0` selector
commands ran in a clean external checkout: `lake build controls`, then
`bash tests/proxy-owner-readiness-contract.sh` for POR1-POR9,
`bash tests/pinned-client-streaming-contract.sh` for PCS1-PCS8,
`bash tests/stream-job-queue-contract.sh` for SJ1-SJ6,
`bash tests/stream-job-ownership-contract.sh` for SJ1-SJ6, and
`bash tests/chosen-worker-placement-contract.sh` for CW1-CW7. Downstream focused contracts ran from
`packages/http-server-leanin`, `packages/http-server-leanin/check/contracts`,
`packages/transport-leanin`, `packages/websocket-leanin` and `tests/suite` using the commands in
`AGENTS.md`; the suite trace loop ran `http-tracepair-contract`, `http-racetrace-contract`,
`http-sendtrace-contract`, `http-pooltrace-contract`, `http-wstrace-contract`,
`http-h1trace-contract`, `http-h2trace-contract`, `http-spawnshelltrace-contract`,
`http-pumptrace-contract` and `http-servershell-trace-contract` in order and stopped at the
`http-pumptrace-contract` failure. The same two `http-pumptrace-contract` rows were reproduced on
a clean base `b6582d78412046f3323ec1e9902525bad01c3983` tree materialized with LeanIn `v0.29.3`
(commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`),
`HEAD=e83aa820b12af55dc103430cdbb37ba3b8d097ae` and `TAG=v0.29.3`.

- Pin materialization: `lake update leanin` ran in all six Lake workspaces; each materialized
  `.lake/packages/leanin` reads back `HEAD=6d07ef3f43296b257f7798846d05a051069c976c` and
  `TAG=v0.30.0` clean, with `sc_tls` unchanged at `v0.8.0` /
  `766d720d0cc55416b634772b192f807265c2e6c2`.
- Bench build: built `bench-serving` and `bench-h1-compat` (417 jobs), exit 0.
- Preserved #217 stress (`bash stress.sh <binary> 2 10 1 1`, two workers, ten iterations, warmup 1 s,
  measure 1 s): all 10/10 iterations recorded `h2load_rc=0` and `server_rc=0` with 0 failed, 0
  errored and 0 timeout requests and request counts 94021, 88306, 55500, 46891, 60066, 61562,
  54123, 47603, 51651 and 43821 (603544 succeeded requests total), followed by `DONE`; no SIGSEGV,
  no exit 139, no server hang, and server exit 0 on stdin EOF.
- Idle-peer EOF probe (`bash test_idle_eof2.sh`, 4 iterations, workers=2, adapted only with the
  built binary path in an external working directory, stdin writer closed): `EXITED rc=0` in every
  iteration, with no hang or core.
- Standard full gate: root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed
  with 2039 PASS lines; `tests/suite` build 449 jobs; 199 suite PASS rows; exit 0 with total
  PASS=2238 FAIL=0 GAP=0.
- Root Http import closure: exit 0 with 6 PASS; 49 discovered modules resolved; 746-module
  transitive closure contains no LeanIn or Std.Async module; 2128 `Http.H2`-family declarations
  reference no forbidden effects.
- Downstream focused contracts: `http-server-leanin` contracts (1403 PASS total: h1-fastpath-adoption,
  h1-route-fastpath and h2-pinned-raw-op) exited 0; nested mailbox-lanehandoff, server-pinned-recv
  and h2-pinned-recv contracts (12 PASS total) exited 0; transport `OutboundPinnedRecvContract`,
  `OutboundMailboxContract`, `H2OutboundLaneHandoffContract`,
  `transport-leanin-h2-outbound-lane-release-contract`, `OwnerAffinityContract`,
  `ConnectWakeKeyContract`, `ConnectPlacementContract` and
  `transport-leanin-h2-outbound-session-contract` (78 PASS total) exited 0; `websocket-leanin`
  check printed `all cases passed` (315 PASS total).
- Suite trace contracts: `http-tracepair-contract`, `http-racetrace-contract`,
  `http-sendtrace-contract`, `http-pooltrace-contract`, `http-wstrace-contract`,
  `http-h1trace-contract`, `http-h2trace-contract` and `http-spawnshelltrace-contract` passed (32
  PASS rows total across the loop); `http-pumptrace-contract` failed two rows,
  `h2-pump-lookahead-gated-pull-pairs` (`the second DATA frame was "efgh" last=false`) and
  `h2-pump-reset-during-pull-pairs` (`the reset stream observed 1 stream-1 DATA frames`), and the
  loop stopped before `http-servershell-trace-contract`. Both rows fail identically on the clean
  base `b6582d7` tree with LeanIn `v0.29.3`, so this is a pre-existing base failure and not caused
  by the pin move; it remains an unverified residual on this branch.
- Upstream LeanIn `v0.30.0`: `lake build controls` built 167 jobs; `POR1` through `POR9` each
  exited 0 with every selector section reached; `PCS1` through `PCS8` each exited 0 and printed an
  `ok` record line including `PCS8|ok|closeStream=ok|postCloseRequest=error:closed|postCloseResponse=error:closed|openStream2=ok|dirtyClose=ok|openAfterDirty=error:closed|peerEof=1`;
  queue `SJ1` through `SJ6` each exited 0 with `fields and controls hold` records including SJ5
  fallback controls (`mailboxSubmit=submitted|mailboxFull=full|mailboxTakeOrder=a|mailboxPostCancel=closed|channelSend=sent|channelRecv=a|channelClosedSend=closed|channelClosedRecv=closed|poolRan=yes|mpscOfferA=accepted|mpscOfferB=full|mpscTakeOrder=a`)
  and SJ6 borrowed/refused ownership stress; ownership `SJ1` through `SJ5` each exited 0 with
  `fields and controls hold` records, and ownership `SJ6` exited 0 with a `sjo6` static consistency
  record whose fields include `status=ok`, `newRows=16`, `awaitabilityRows=670`, `refusalRows=82`,
  `classHeadings=10`, `machineDirectRows=21`, `pinsAgree=yes`, `selectorRefusal=yes` and
  `error=none` (alongside the awaitability and refusal SHA fields); chosen-worker CW1 through CW6
  each recorded `ok` with worker/lane/targeted-wake
  and refusal facts. CW7 failed on the pristine `v0.30.0` tag: `README.md` line 367 carries the new
  `0.30.0` release bullet containing `chosen-worker`, which the CW7 forbidden-token regex matches,
  while the exact-line exclusion at `tests/chosen-worker-placement-contract.sh` lines 350-378
  excludes only the historical `0.29.0` release bullet line; no upstream tracked file was modified,
  and the failure is an upstream documentation/check mismatch on the pristine tag. Queue `MEASURE`
  was not run; no timing, ratio or threshold claim is made.
- Shape and formatting: the four shape scripts (`performance-doc-shape.sh`, `route-matrix-shape.sh`,
  `agents-inventory.sh`, `h1-verification-shape.sh`) exited 0 with 628 PASS and 0 FAIL
  (`performance-doc-shape.sh` 391 PASS, `route-matrix-shape.sh` 33 PASS, `agents-inventory.sh` 157
  PASS, `h1-verification-shape.sh` 47 PASS), including the recorded v0.30.0 section checks, stale
  `v0.29.3` current-pin controls and preserved historical rows. `treefmt --ci` on the changed paths
  traversed 26 files, emitted 11 files for processing, formatted 11 files (0 changed) and exited 0
  with no new formatting finding; whole-tree
  pre-existing findings remain unrelated and untouched.

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never
asserted. They make no release or canonical claim, and no reference-instance rows are recorded or
claimed. Historical v0.29.3 and earlier sections and rows remain preserved as history and are not
re-measured by this pin move. Re-measure this section whenever the LeanIn pin, loader commands, or
bench-serving changes.

### Current client runtime overhead note (LeanIn v0.30.0)

The historical pin-time audit above is preserved as recorded. The current downstream client
runtime adopts `Pinned.liftIO` through the internal `pinnedLift` helper in
`packages/transport-leanin/TransportLeanin/Client/Runtime.lean` for short owner-lane state
operations and `PinnedConn.recvWithPinned` in
`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` for HTTP/2 connection reads,
with per-call owner-check and pool-resolution caching and reusable H1/H2 stop tasks. Paired
same-host loopback development-loop rows on base `2992c0af62245f98508cd56d87dab438233283e0`
against optimized code revision `7f0778d8617959e1b785a6ca8ff82c556007eebf` record H2
`lean-client-n1` bodyless c1 req100/warm100 Ir/req `558255.4` -> `502700.1` and timing req_s
`13270.6` -> `13808.0`, and H1 `lean-standalone` bodyless c1 req100/warm100 Ir/req `357096.3`
-> `351407.2` and timing req_s `15940.8` -> `16206.0`; no final reference-instance rows or
threshold assertions are claimed. Remaining LeanIn #302 asks (general zero-allocation
`Pinned.liftIO`, direct owner-lane client I/O without per-operation Join/Cancel/ticket/route/stop
machinery, and cheaper OwnerToken/`mark_mt` cost) and the full evidence are recorded in
`packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`.

## Recorded H1P owner-lane adoption (LeanIn v0.30.0)

This section records the H1P adoption of the LeanIn `v0.30.0` owner-lane primitives on the H1
pinned streaming, upgrade ordinary-response, pinned buffered group and dispatch inline routes,
with the dispatch mailbox selection preserved at its base implementation and deferred on `#298`,
`#302` and `#316`. All figures are recorded as printed and never asserted in bench drivers;
earlier sections and rows remain preserved as history.

### Measured code state, pins, and construction

Measured code state: base `c8f963d75af0aa9411fbfcefcef28805bddc6aa6` (LeanIn `v0.30.0` at commit
`6d07ef3f43296b257f7798846d05a051069c976c` with the P2 streaming-response-sink routes) against
commit `506fdb8e0b3a0558490bb4d545466cb192f9966f`, with identical `Server.lean` and
`H1FastPathAdoptionContract.lean` blobs rebased as commits `28e625a` (pinned streaming),
`695fdf5` (gated handoff), `829eff9` (pinned buffered group) and `82a2d19` (dispatch inline);
the base revision `0558378ee35544ff2d3e3f7db27b8969e5d26137` carries the same LeanIn `v0.30.0`
pin. The final callgrind, strace and throughput rows below were measured on the post-cleanup
final bytes on base `0558378ee35544ff2d3e3f7db27b8969e5d26137`, code-equivalent to `c8f963d` for
`Server.lean` and the contract. The contract bytes are sha256
`dcc1ed129ec3ca80b8b33cfd18408a6a0817c372706ce268bf35d52ece782039` (4645 lines). Host
`guanyin`, Linux `6.18.68` x86_64, `nproc=32`, a shared host; printed Lean 4.35.0 commit
`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0` and h2load `nghttp2/1.70.0`. No
wall-time, throughput, ratio, latency or timing threshold claim is made; callgrind, lock, stop,
wake and syscall counts are deterministic symbol-count observations under the recorded workloads
only.

Adopted path: pinned streaming and upgrade ordinary responses read through
`PinnedConn.recvWithPinned` (direct receive) and send through
`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, with `PinnedConn.liftIO`
bookkeeping and `OwnerLaneCell` state; the pinned buffered group runs a direct owner-lane `Pinned`
loop (not a compiled `recvWith?`/`sendAsync` machine) with the owner context bound once per
connection; dispatch inline uses fused owner-lane bookkeeping and `OwnerLaneCell` state. The
dispatch mailbox selection remains the merged base implementation with restored base mailbox job
code and shared cursor/read/send adoption only; it is deferred on `#298`/`#302`/`#316` and is not
claimed lock-free or faster. The pinned P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes
and their behavior remain unchanged.

Approved acceptance criterion (revision 11): the owner-lane eager/ready fast path is lock-free
with no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all -
attested eager/fixed response sources, already-buffered or parse-pending bodyless requests, and
ready owner-lane send/receive carry none of those per request, with bounded targeted handoff only
for gated or off-owner sources. Sequential empty-buffer keep-alive fallback remains documented
residual `#319` (see the residual table below).

### Exact commands and observed results

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-fastpath-adoption-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-h1-fastpath-adoption-contract'
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
```

- Paired contract: same contract bytes in an isolated base `c8f963d` and the final measured
  state. Final state `412 PASS / 0 FAIL`; base `408 PASS / 4 FAIL` on the scenarios' own
  `pinnedTaken` assertions (pinned streaming single and group `40 > 16`, pinned buffered
  `96 > 16`, dispatch inline `80 > 16`), controls green, `pinnedBroadcasts` delta `0`. Final
  steady deltas: pinned streaming single and group `16/16` bound `16`, pinned buffered `16/16`,
  dispatch inline `16/16`. The eager-receive pipelined observation records `pinnedTaken 0` bound
  `0` on both sides because the route's parse-pending path serves later pipelined heads without
  `recvWithPinned`; the sequential fallback control records `14` bound `64` final versus `35`
  bound `64` base. The pipelined and EOF rows are preservation controls, not a direct
  owner-buffered-read field assertion.
- Paired callgrind (`200` requests, windowed instrumentation, per request; base -> final):
  sequential empty-buffer keep-alive: group pinned streaming `125599.6 -> 91836.2` Ir/req
  (`-26.9%`), alloc calls `1417.4 -> 1063.7`; single pinned streaming
  `129037.1 -> 93568.4` (`-27.5%`), alloc `1429.8 -> 1071.2`; dispatch inline
  `244797.8 -> 124553.4` (`-49.1%`), alloc `2959.8 -> 1713.1`; dispatch mailbox (deferred
  baseline) `309981.0 -> 232841.5` (`-24.9%`) via shared cursor/read/send adoption only.
  Pipelined (`N=200` bodyless requests in one write; parse-pending path): group pinned streaming
  `55908.5 -> 59435.2` Ir/req (`+6.3%`, alloc `603.7 -> 673.0`, `+11.5%`), single pinned
  streaming `55921.6 -> 59525.0` (`+6.4%`, alloc `603.6 -> 673.9`, `+11.6%`), dispatch inline
  `175000.7 -> 93556.2` (`-46.5%`, alloc `2141.4 -> 1329.5`).
- Symbol families, sequential final (base in parentheses): eager send
  `np_ctx_owner_try_write(v)` family `1.000/req` (`1.000`), with
  `sendAsyncCore`/withdrawable/join/condvar/wake absent on eager success, and strace `write`
  `0.01/req` and eager response `writev` `1.00/req`; receive `np_ctx_owner_read_buffered`
  `1.000` (`2.000`), `np_ctx_owner_read`
  `3.000` (`4.000`), `np_ctx_owner_read_take` `1.000`, `np_uv_ctx_take_t` `1.000`,
  `np_ticket_next` `1.000`; `onStopItem` family `3.000` (`9.000`), `commitStopItemCore`
  `3.000` (`9.000`), `Leaf.watchCancel` observer lock (symbol `Leaf_watchCancel`) `8.000`
  (`0.000`); `carrierLoopForCtx`/`tryRegisterRawCtx`/`ProcessWaits.register`/
  `wakeOwnerLoops`/`uv_async_send` absent (`0`); `std::mutex`/`lean_io_basemutex` lock
  `5.000` group streaming, `8.015` single streaming, `5.000` dispatch inline (base
  `6.000`/`12.015`/`31.000`); pthread mutex lock `8.045`/`11.060`/`8.045` (base
  `9.045`/`15.060`/`34.045`); `Std_Mutex_new` `0`/`0`/`2` (base `4`/`4`/`11`);
  `lean_io_basemutex_new` `0`/`0`/`2` (base `4`/`4`/`12`). Pipelined final per `200`
  requests: streaming `np_ctx_owner_read_buffered` `0.005`, `np_ctx_owner_read` `0.015`,
  `onStopItem`/`commitStopItem` `0.015` (one connection-initial read), `Leaf_watchCancel`
  `0.040` (8 calls/200), group pinned streaming basemutex lock `0.025` (5/200) and pthread
  mutex `0.085` (single pinned streaming basemutex lock `0.055`, pthread mutex `0.115`),
  `Std_Mutex_new` and `Task_Cancel_new` `0`; dispatch inline pipelined keeps `Task_Cancel_new`
  `1.000/req` and `Std_Mutex_new`/`basemutex_new` `2.000/req` (two internal `Std.Mutex` cells
  from `Task.Cancel.new`, not locked) with `std::mutex` lock `0.025/req` and `awaitLeaf` `0`.
- Strace (per request, all rows `requests=400` both sequential and pipelined): sequential total
  `10.07-10.24` syscalls/req (base `10.10-10.32`), `read` ~`1.03-1.04`, `epoll_pwait` ~`1.02`,
  `gettid` ~`1.06`, `write` `0.01`, eager response `writev` `1.00`; final group/single/inline
  sequential show no futex while base sequential single shows `48` futex (`0.12/req`). Pipelined
  total `4.09-4.36` syscalls/req (base `4.14-4.28`), `read` ~`0.04`, `epoll` `0.02-0.03`, `gettid`
  ~`0.06`, `write` `0.01`, eager response `writev` `1.00`; final pipelined group/inline and base
  pipelined group/single/inline show no futex, while the recorded final pipelined single series
  log shows `45` futex calls (`0.11/req`) and a repeat pipelined single run measured `4.12`
  syscalls/req total with no futex.
- Paired sequential throughput (h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1, current
  host load; base -> final mean req/s): group pinned streaming `62223 -> 64857` (`1.042x`),
  single pinned streaming `57943 -> 60435` (`1.043x`), dispatch inline `36728 -> 50182`
  (`1.366x`), dispatch mailbox (deferred baseline) `24108 -> 29651` (`1.230x`), pinned buffered
  `29658 -> 58187` (`1.962x`).
- Pipelined external Node client (`N=10000` one-write batches, 3 rounds, client wall including
  Node startup/connect; base -> final mean req/s): group pinned streaming
  `75028 -> 81719` (`+8.9%`), single pinned streaming `75424 -> 83466` (`+10.6%`), dispatch
  inline `55785 -> 43009` (`-22.9%`, adverse row disclosed); pinned buffered pipelined not
  measured.

### Residuals, adverse rows, limits, and cadence

Residual `#319` (sequential empty-buffer fallback, not the eager/ready path):

| Residual | Measured final observation | Base | Bound or scope |
| --- | --- | --- | --- |
| `std::mutex`/`lean_io_basemutex` lock | `5.000/req` group streaming, `8.015/req` single streaming, `5.000/req` dispatch inline | `6.000`/`12.015`/`31.000` | `#319` fallback observation |
| `Leaf.watchCancel` observer lock (symbol `Leaf_watchCancel`) | `8.000/req` wrapper-inclusive | `0.000/req` | `#319` fallback observation |
| `pinnedTaken` | `2/req` (`16` over `N=8`) | `40` single/group, `96` buffered, `80` inline | contract bound `16` |
| `Task.Cancel.new` (dispatch inline downstream) | `2.000/req` `Std_Mutex_new`/`lean_io_basemutex_new` cells, not locked on the fast path | `11`/`12` cells | `#319` downstream observation |
| stop-table registration/commit | `onStopItem`/`commitStopItemCore` `3.000/req` | `9.000/req` | `#319` fallback observation |

Adverse rows disclosed: pipelined group streaming Ir `+6.3%` and alloc `+11.5%`; pipelined
single streaming Ir `+6.4%` and alloc `+11.6%`; dispatch inline pipelined throughput `-22.9%`. The dispatch mailbox
selection is deferred baseline (`#298`/`#302`/`#316`), not claimed lock-free or faster. Limits:
workstation development-loop observations on a shared host; values are recorded, never asserted;
no release or canonical claim and no reference-instance rows. The historical v0.30.0 pin section
and earlier sections and rows remain preserved as history and are not re-measured. Re-measure
this section whenever the H1 pinned routes, `H1FastPathAdoptionContract`, the LeanIn pin or
`bench-serving` changes.

## Recorded LeanIn v0.34.0 pin adoption and runtime verification

This section records the LeanIn `v0.34.0` pin adoption, upstream `v0.31.0` through `v0.34.0`
audit, and streaming-teardown adoption on base `16680198a223e37e741fc02ef518fb64fc5ffe85` plus
pin commit `6ef42e4ddc1564137b3ed6e5d909462d26e2788b` and teardown commit
`b5e874fa48b998db325b91c6769f1136b2192d3d`. All figures are recorded as printed and never
asserted in bench drivers.

### Measured code state, pins, and host construction

LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` (tag `v0.34.0`, merge
PR #324, release commit `cdde2d77`, commit date `2026-12-23T17:22:21+01:00`); `sc_tls` `v0.8.0`
at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged.

Seven LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.34.0`:
`bench/lakefile.lean`, `packages/transport-leanin/lakefile.lean`,
`packages/http-server-leanin/lakefile.lean`,
`packages/http-server-leanin/check/contracts/lakefile.lean`,
`packages/websocket-leanin/lakefile.lean`, `tests/suite/lakefile.lean` and
`tests/proxy/lakefile.lean`. All seven LeanIn-bearing manifests record LeanIn rev
`49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and inputRev `v0.34.0` with `inherited: false`; each
records the inherited `«leanin-core»` entry at the package-relative path
`.lake/packages/leanin/leanin-core` (`inherited: true`) and no `«leanin-core-proofs»` entry. Every
`sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`. The
materialized LeanIn checkout in all seven workspaces reads back HEAD
`49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and exact tag `v0.34.0`, clean, and the materialized
`sc_tls` checkout reads back `766d720d0cc55416b634772b192f807265c2e6c2`. The manifest assertion
reports 7 PASS/0 FAIL. The `@leanin/LeanIn:shared` build ran 214 jobs and exited 0;
`libleanin_LeanIn.so` is 24,437,456 bytes with `file_core` folded in (`strings` count for
`file_core` is 1, and the only `NEEDED` entries are system `libc`, `libpthread`, `libdl` and
`libm`). Upstream `v0.34.0` declares no `sc_tls` requirement in any lakefile.

Upstream audit summary for `v0.31.0` through `v0.34.0`: `v0.31.0` carries #308 generic pollable
fd/`IoSource` and #315 `Pinned.finally` cleanup under owner-executor stop; `v0.32.0` carries #316
teardown-safe delivery and opt-in `Submitted.cancel`/`drain`/`cancelAndDrain`, #317
`PinnedConnReadiness`/`observeReadiness`/`readinessAsync` with connection-private lookahead
drained in order by every receive surface, #298 bounded owner-wake fast path for
`StreamJob`/`Mpsc`, and #302 bounded client and internal fast paths with removal of
`PinnedClient.requireOwner`; `v0.32.1` carries #319 `FastRecvState` allocation trim; `v0.33.0`
carries #311 cooperative `BlockingToken` cancellation and #319/#322 design notes; `v0.34.0`
carries #322 the caller-owned `BlockingPool` filesystem File bridge and #323 path-based
`LeanIn.FS.Namespace`, plus `libfile_core.a` added to five upstream whole-archive loader
fixtures. Limits and residuals: `StreamMailbox` list bookkeeping remains deferred under #298;
broader client runtime #302 asks and the `Pinned` representation cleanup remain deferred; #319
makes no strict lock-free sequential-receive claim; #311 is cooperative only with no forced
syscall preemption; #322/#323 cover POSIX regular files and directories only, with no `io_uring`,
no FIFO/buffered sequential wrapper, no `openat` or fd-relative handles, and cancellation cannot
recall an admitted syscall; no timing, ratio, throughput or weak-memory claim is made.
`PinnedClient.requireOwner` is removed with zero downstream call sites; the only `requireOwner`
mention in the repository is the unrelated `PinnedConnRoute.requireOwner` route capability in
`docs/PERFORMANCE.md`. Existing `PinnedClient` uses in `Exchange.lean` and `H2/Carrier.lean`,
`PinnedConn` receive/send/teardown sites, `StreamJob`/`Mpsc` sites, `BlockingPool` finite-source
sites and `Pinned.finally` sites are audited with no compile or behavior change required; no
downstream module imports `LeanIn.FS`.

Streaming teardown adoption: `packages/http-server-leanin/HttpServerLeanin/Server.lean` streaming
driver teardown now registers `LeanIn.Runtime.Pinned.finally driver (teardownStreamingDriver pc rt)`; the former try/catch `runStreamingDriverWithTeardown` wrapper and inline teardown outside
`Pinned.finally` are deleted. The synchronous teardown bookkeeping keeps the private
`pinnedCallback` (`PinnedConn.awaitLeaf`) because `Pinned.liftIO`/`PinnedConn.liftIO` refuse when
`env.routeLive` is false; `pinnedCallback` stays for unrelated route callbacks and all unrelated
mailbox and `PinnedConn.awaitLeaf` uses are preserved. No `HttpServerLeanin`, `TransportLeanin` or
`WebSocketLeanin` route feature is adopted.

Upstream stop-drain contract: on pristine `v0.34.0`, `tests/pinned-conn-contract.sh SC7` exited 0
and recorded
`handlerRan=1|finalizerCount=1|finalizerTid=ownerTid|finalizeResult=userError|closedCausePreserved=1`.
On an isolated base `eb4b065` production tree with the fix-commit test files overlaid, SC7 exited
1 with
`handlerRan=1|finalizerCount=0|finalizerTid=0|finalizeMessage=pinnedFinallyRefusedMessage|closedCausePreserved=0`.
Off-owner or absent-lane refusal keeps `pinnedFinallyRefusedMessage`, and SC7 covers only the
one-carrier accepted-route stop drain. The pristine upstream `lake build controls` completed 169
jobs and exited 0.

Focused downstream contracts on the adopted bytes under the shared heavy-build lock:
`http-server-leanin-proxy-streaming-sink-contract` 1316 PASS, 0 FAIL;
`http-server-leanin-h1-single-pinned-streaming-contract` 346 PASS, 0 FAIL;
`http-server-leanin-h1-route-fastpath-contract` 1135 PASS, 0 FAIL;
`http-server-leanin-h1-fastpath-adoption-contract` 412 PASS; combined total 3209 PASS, 0 FAIL,
including the PS3/R8 stop-drain rows that observe the exact `pinnedClosedMessage` once on
`onBodyFailure` and the closed-cause stop drain.

### Exact commands

```bash
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
nix develop -c lake build controls
nix develop -c bash tests/pinned-conn-contract.sh SC7
```

The `stress.sh` and `test_idle_eof2.sh` commands are the preserved #217 probe scripts kept
outside the tracked repository, adapted only with the built binary path. Upstream LeanIn
`v0.34.0` selector commands ran in a clean external checkout.

### Final-bytes verification

Final-bytes verification ran on the final code bytes at pin commit `6ef42e4` and teardown commit
`b5e874f`; the final tracked bytes also include this documentation subsection, with no production
code or manifest change after the verified code state. The standard full gate on those code bytes
built root `lake build` (54 jobs, exit 0), ran all eight `tests/*/Check.lean` drivers (`engine`, `h2`,
`policy`, `server`, `session`, `sse`, `time`, `wire`) with every assertion passing, built `tests/suite`
(469 jobs) and ran `http-suite` with all rows passing: 2244 PASS, 0 FAIL, 0 GAP in total, including the
6 root `Http` import-closure assertions (52 discovered modules; the 749-module transitive closure is
free of `LeanIn`/`Std.Async`; 2147 `Http.H2`-family declarations are pure).

Focused server contracts on the same bytes under the shared build lock ran ten executables, all
exiting 0: `http-server-leanin-proxy-streaming-sink-contract` 1316 PASS/0 FAIL;
`http-server-leanin-h1-single-pinned-streaming-contract` 346 PASS/0 FAIL;
`http-server-leanin-h1-route-fastpath-contract` 1135 PASS/0 FAIL;
`http-server-leanin-h1-fastpath-adoption-contract` 412 PASS; and the c6 streaming, c12 SSE,
h2-credit, h2-reset-drain, h2-pinned-raw-op and h2-inline-fastpath contracts with all assertions
passing. Combined focused run total: 6973 PASS, 0 FAIL. The package import closure reported 5 PASS
with all assertions passing, and the nested route-matrix API contract reported 275 passed, 0 failed;
all package check targets, including the c3-c11 and H2/H1 targets, built for the import closure.

The preserved #217 probes on final bytes built `bench-serving` and `bench-h1-compat` (437 jobs,
exit 0). The stress probe completed 10/10 iterations with `h2load_rc=0` and `server_rc=0`; every
request succeeded (0 failed, 0 errored, 0 timed out) with request counts 148569, 141788, 146425,
150397, 147839, 146506, 148578, 149560, 143213 and 142273 (total 1465148), followed by `DONE`. The
idle-peer EOF probe exited 4/4 with rc=0 and no hang or core.

Shape and format checks on the final document: `performance-doc-shape.sh` 444 PASS/0 FAIL
(including the v0.34.0 block, its self-controls and the preserved v0.30.0/H1P checks);
`route-matrix-shape.sh` 34 PASS/0 FAIL; `agents-inventory.sh` 183 PASS/0 FAIL; full
`h1-verification-shape.sh` 49 PASS/0 FAIL including the oldshape, compat and callgrind recipe phases
(710 PASS/0 FAIL in total); `treefmt --ci` on all 31 changed paths traversed 31 and formatted 12
with 0 changed, exit 0. The final materialized read-back found all seven workspaces at HEAD
`49e73fd50da0d53ab2f9dbf07b659b24ef84397d`, exact tag `v0.34.0`, clean, and `sc_tls` at commit
`766d720d0cc55416b634772b192f807265c2e6c2`.

### Limits, reference-instance status, and cadence

These are workstation development-loop results on a shared host; values are recorded, never
asserted. They make no release or canonical claim, and no reference-instance rows are recorded or
claimed. The recorded `v0.30.0` section and earlier sections and rows remain preserved as history
and are not re-measured by this pin move. Re-measure this section whenever the LeanIn pin, loader
commands, or bench-serving changes.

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

- Client facade performance investigation (native compiled `--native` client drivers measured
  separately from the default interpreted `lake env lean --run` rows, with gated client-process
  callgrind attribution, fixed-window timing, and Node/hyper/TransportStd comparison rows; the
  raw investigation outputs live under untracked `bench/results/client-investigation/` and the
  recorded section is in `docs/PERFORMANCE.md` under **Client facade per-request performance
  investigation (LeanIn v0.26.1)**; measured values are recorded, never asserted):

  ```bash
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh timing \
    --native --arm lean-standalone --protocol h1 --workload bodyless \
    --warmup-seconds 0.2 --measure-seconds 0.8 --concurrency 1 \
    --server-cpus 24 --client-cpus 25 --out bench/results/client-investigation/timing
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh profile \
    --native --arm lean-standalone --protocol h1 --workload bodyless \
    --requests 100 --warmup-requests 20 --server-cpus 24 --client-cpus 25 \
    --out bench/results/client-investigation/profile
  systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- \
    nix develop "path:$PWD" -c bash bench/scripts/run-client-investigation.sh compare \
    --rounds 1 --warmup-seconds 0.2 --measure-seconds 1.0 \
    --server-cpus 24 --client-cpus 25-28 --workloads bodyless \
    --out bench/results/client-investigation/compare
  nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh
  ```

- Client scaling and cluster anchors (per-worker `TransportLeanin.Client` scaling, `Standalone`
  and `OriginPool` comparison, `TransportStd.Client`, Node cluster and hyper runtime-thread
  anchors, handshake, workloads, duplex, and bounded backpressure rows, with the pending
  reference-instance selection; exact campaign commands, construction, and recorded workstation
  rows are in `docs/PERFORMANCE.md` under **Client scaling and cluster anchors (LeanIn
  v0.26.1)**; measured values are recorded, never asserted and no reference-instance rows are
  recorded yet):

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh
  ```

- Serving matrix (defaults: 3 rounds, 10000 requests, all twenty arms, warmup on `h1-carrier-group-pinned-streaming`;
  `--profile default|matched` selects the historical twenty-arm default or the 26-arm matched-worker
  profile recorded under **Recorded workstation development-loop matched-worker serving matrix
  (2026-12-21)**; `--rounds N` and `--nrequests N` select other sizes and `--skip-arm NAME` omits one declared arm,
  recorded as `skipped_arms` in the matrix metadata; the seam-migration runs used `--rounds 2 --nrequests 4000`, with `--skip-arm h2-carrier-group-pinned-streaming-4` for the head that recorded that arm separately):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh
  ```

  The driver prints `matrix-meta ...` lines and one `matrix <round> <arm> ...` line per (arm,
  round), and writes raw per-(arm, round) h2load output to `bench/results/`. The matched-worker
  profile's shape contract is `bench/contracts/matched-worker-matrix-shape.sh`.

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
  nix develop "path:$PWD" -c bash bench/contracts/matched-worker-matrix-shape.sh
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

- Client fast-path implementation and paired measurements (the paired wrapper
  `bench/scripts/run-client-fastpath-ab.sh` provides `canonical`, `timing`, and `profile` modes,
  extracts the nominated base revision with `git archive`, validates and materializes the pinned
  LeanIn/sc_tls dependencies, builds the base and optimized trees sequentially, runs
  `bench/scripts/run-client-perf.sh` and `bench/scripts/run-client-investigation.sh` as
  subprocesses in alternating base/optimized order per round, and prints fixed-order 34-key
  `cfab-meta`, ordered `cfab-event`, and `cfab-pair` rows with row-local `unit`/`construction`
  and `ratio_opt_over_base`; raw paired outputs stay untracked under
  `bench/results/client-fastpath-ab/` with the recorded alternating campaign under
  `bench/results/client-fastpath-ab/paired/`, the recorded rows and construction are in
  `docs/PERFORMANCE.md` under **Client fast-path implementation and paired measurements (LeanIn
  v0.26.1)**, and measured values are recorded, never asserted; the shape contract command is
  below):

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing \
    --arm lean-standalone --protocol h2 --workload streaming \
    --rounds 3 --warmup-seconds 1 --measure-seconds 2 \
    --concurrency 1 --max-connections default --m 8 \
    --server-cpus 24 --client-cpus 25-28 \
    --out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-streaming
  nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh canonical \
    --arms lean-standalone,lean-client-n1,lean-client-n4,lean-originpool,std-standalone \
    --workloads bodyless,small,upload,streaming,subscription,handshake \
    --rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8 \
    --server-cpus 24 --client-cpus 25-28 \
    --out bench/results/client-fastpath-ab/paired/canonical
  nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh profile \
    --arm lean-standalone --protocol h1 --workload bodyless --requests 20 --warmup-requests 10 \
    --out bench/results/client-fastpath-ab/profile
  nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh
  ```

- Streaming proxy fixture benchmark (four cells `h1_to_h1`, `h1_to_h2`, `h2_to_h1`, `h2_to_h2`,
  each one downstream HTTP/1.1 or h2c streaming-sink route and one upstream HTTP/1.1 or h2c
  streaming client over loopback): `bench/scripts/run-proxy-streaming.sh` builds the `bench/proxy`
  fixture and native `bench-proxy-streaming` driver, starts the Node loopback SSE upstream
  `bench/scripts/proxy-upstream.mjs` over the shared `fixtures/proxy/sse-tokens.json` workload
  (8 streams per cell, concurrency 4, 4 tokens per stream), and prints four keyed
  `proxy-streaming-bench` rows in fixed cell order plus one summary row with measured token
  p50/p99, TTFB, streams/sec, concurrent streams, RSS, source pulls, and driver/upstream CPU
  values, asserting fixture/bench output shape only and never measured values; no reference rows
  are recorded here. The shape contract `bench/contracts/proxy-streaming-shape.sh` runs positive
  and negative parser self-controls, a bounded runner, exact row/key/fixed-count and
  stdout/`--out` identity checks, and covers fixture/bench output only. The test-only consumer
  fixture under `tests/proxy` covers delayed-token head/no-lookahead ordering,
  headers/status/trailers, more than four concurrent streams, bounded backpressure and credit,
  cancel/abort, upstream reset/timeout/GOAWAY mapping, H1 request streaming/limits, the H2 bodyful
  deterministic finite 502 refusal with a bodyless control, and connection reuse/drain; H2
  request-body streaming/duplex is unsupported over the public primitives, and no library proxy
  route, policy, or configuration is shipped:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-proxy-streaming.sh --out bench/results/proxy-streaming
  ```

  Its shape contract command is:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh
  ```
