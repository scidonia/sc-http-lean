# Client runtime overhead reduction and remaining LeanIn API asks

## Scope and environment

- Current LeanIn pin: `v0.36.0` in `packages/transport-leanin/lakefile.lean`. These measurements were taken against the LeanIn `v0.30.0` baseline at the revisions below; the current pin carries the bounded `#302` fast paths and the #325/#332 fixes, while the larger representation/compiler changes below remain open.
- Measurements are same-host loopback development-loop figures, not canonical reference-instance figures.
- Base revision: `2992c0af62245f98508cd56d87dab438233283e0`.
- Optimized revision: `7f0778d8617959e1b785a6ca8ff82c556007eebf`.
- Driver: `bench/scripts/run-client-fastpath-ab.sh`, comparing a base archive against the current checkout, building both and alternating pair order.
- Profile source: `bench/scripts/run-client-investigation.sh profile --native` (callgrind over the request window).
- Timing source: `bench/scripts/run-client-investigation.sh timing --native`.
- Raw profile, timing, and callgrind outputs are kept outside the repository checkout. No threshold assertions are made here.

## Paired commands

Profile, H2:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh profile \
  --base-rev 2992c0af62245f98508cd56d87dab438233283e0 \
  --arm lean-client-n1 --protocol h2 --workload bodyless \
  --requests 100 --warmup-requests 100 --rounds 1 --out <output-dir>
```

Profile, H1, same command with `--arm lean-standalone --protocol h1`.

Timing, H2:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing \
  --base-rev 2992c0af62245f98508cd56d87dab438233283e0 \
  --arm lean-client-n1 --protocol h2 --workload bodyless \
  --warmup-seconds 2 --measure-seconds 5 --rounds 1 --out <output-dir>
```

Timing, H1, same command with `--arm lean-standalone --protocol h1`.

## Paired profile

Values are base -> optimized, ratio optimized/base. Per 100 requests.

### H2 `lean-client-n1/h2/bodyless/c1/req100/warm100`

| Metric | Base | Optimized | Ratio |
| --- | ---: | ---: | ---: |
| Ir_total | 55,825,543 | 50,270,010 | 0.9005 |
| ir_per_req | 558,255.4 | 502,700.1 | 0.9005 |
| alloc_calls | 675,033 | 733,179 | 1.0861 |
| alloc_ir/req | 97,928.3 | 100,654.3 | 1.0278 |
| bucket refcount-mark ir | 15,397,548 | 10,917,587 | 0.7090 |
| machine-cell-join ir | 1,083,499 | 542,489 | 0.5007 |
| pinned-entry-stop-item ir | 846,527 | 563,905 | 0.6661 |
| io-ref-latch ir | 446,874 | 409,975 | 0.9174 |
| category runtime ir | 43,730,294 | 37,982,238 | 0.8686 |
| blocking_pool_calls | 1,800 | 1,702 | 0.9456 |

### H1 `lean-standalone/h1/bodyless/c1/req100/warm100`

| Metric | Base | Optimized | Ratio |
| --- | ---: | ---: | ---: |
| Ir_total | 35,709,635 | 35,140,723 | 0.9841 |
| ir_per_req | 357,096.3 | 351,407.2 | 0.9841 |
| alloc_calls | 453,877 | 444,955 | 0.9803 |
| alloc_ir/req | 69,019.7 | 67,454.1 | 0.9773 |
| bucket refcount-mark ir | 9,356,918 | 9,114,818 | 0.9741 |
| pinned-entry-stop-item ir | 1,441,222 | 1,431,122 | 0.9930 |
| h1-pool-queue ir | 142,000 | 150,800 | 1.0620 |
| category runtime ir | 26,201,978 | 25,863,622 | 0.9871 |

The H2 allocation count increases by 8.6% while total Ir decreases by 10.0%, consistent with the measured LeanIn v0.30.0 `Pinned.liftIO` still allocating closures/checks per call (see remaining asks). H1 `h1-pool-queue` increases slightly (6.2%) from reuse checks on the single-connection fast path.

## Per-request runtime call counts

Exact non-boxed symbol counts across 100 measured requests from the paired raw callgrind profiles.

| Symbol/count | H2 base -> optimized | H1 base -> optimized |
| --- | --- | --- |
| `Task.Cancel.new` | 400 -> 102 | 400 -> 300 |
| `Task.Join.new` | 203 -> 104 | 901 -> 801 |
| `runPinnedMachine` | 100 -> 0 | — |
| `Pinned.placeOn` (machine route) | -> 0 | — |
| `pinnedIO` | 3,200 -> 1,100 | — |
| `Pinned.liftIO` | 0 -> 3,102 | — |
| `PinnedConn.recvWithPinned` | 0 -> 101 | — |
| `PinnedConn.recvWith?` machine route | -> 0 | — |
| `checkUsable` | 300 -> 200 | — |
| `Latch.new` | 100 -> 100 | — |
| `generalControlledRecv` | 100 -> 101 | — |
| `newStopTask` | 0 -> 1 | 100 -> 0 |
| `Exchange withoutStop` | — | 100 remaining |
| `ReadSlot.waitReady` | — | 100 remaining |
| `runPinnedOn` | — | 100 remaining |
| `Origin.ofUrl?` | — | 200 -> 100 |

Notes on the remaining counts:

- H2 `Task.Cancel.new` 102: 101 from the LeanIn `generalControlledRecv` stop-arm token (one per receive, including the settings read) plus 1 new stop task (`newStopTask`).
- H1 `Task.Cancel.new` 300: `Exchange` without-stop 100, `ReadSlot.waitReady` 100, `runPinnedOn` 100.
- H1 per-operation `checkOwner` observations remain required and their count is unchanged: the owner check is preserved per call, while token reconstruction on success was removed.
- Stop task reuse: H2 read stop mints 1 task across 101 reads (previously 100 fresh). H1 slot stop is minted at connection open and reused across idle/assign cycles; `newStopTask` calls are 100 -> 0 during the measured window, including the request-path fast acquire. A fresh slot or connection still mints one task.

## Paired timing

Values are base -> optimized, ratio optimized/base.

### H2 `lean-client-n1/h2/bodyless/c1`

| Metric | Base | Optimized | Ratio |
| --- | ---: | ---: | ---: |
| req_s | 13,270.6 | 13,808.0 | 1.0405 |
| p50_ns | 73,728 | 73,728 | 1.0000 |
| p99_ns | 94,208 | 86,016 | 0.9130 |
| window_cpu_s | 4.700 | 4.690 | 0.9979 |
| total_cpu_s | 6.600 | 6.600 | 1.0000 |
| server_cpu_s | 0.700 | 0.760 | 1.0857 |
| run_p50_ns | 73,728 | 69,632 | 0.9444 |

### H1 `lean-standalone/h1/bodyless/c1`

| Metric | Base | Optimized | Ratio |
| --- | ---: | ---: | ---: |
| req_s | 15,940.8 | 16,206.0 | 1.0166 |
| p50_ns | 61,440 | 61,440 | 1.0000 |
| p99_ns | 73,728 | 77,824 | 1.0556 |
| window_cpu_s | 4.660 | 4.640 | 0.9957 |
| total_cpu_s | 6.540 | 6.530 | 0.9985 |
| server_cpu_s | 0.630 | 0.680 | 1.0794 |
| run_p50_ns | 61,440 | 59,392 | 0.9667 |

`server_cpu_s` moved up slightly in both paired rows. The loopback peer server is on the same host and is not the target of this change.

## Remaining overhead classification and LeanIn API asks

All remaining overheads below are anchored to the measured LeanIn v0.30.0 baseline or to client facade code outside the optimized LeanIn APIs; the current pin is `v0.36.0`, which carries the bounded `#302` fast paths while the representation/compiler changes remain open.

### 1. General zero-allocation `Pinned.liftIO` and `Pinned` representation (LeanIn #302)

`Pinned.liftIO` (`LeanIn/Runtime/Net.lean`) runs inline and removes the `Shared`/`EAsync`/`Async` chain and await, but still builds closures and performs owner-lane, `routeLive`, and `connClosed` checks per call. H2 `alloc_calls` rose 8.6% while total Ir fell 10.0%.

Ask: an allocation-free `Pinned.liftIO`/`Pinned` representation with inlined owner and route checks.

### 2. Direct owner-lane client I/O without per-operation Join/Cancel/ticket/route/stop machinery (LeanIn #302)

`PinnedConn.recvWithPinned` still calls `generalControlledRecv`, which mints a fresh `Task.Cancel` arm token per receive whenever a caller stop is supplied (101 calls over 100 measured requests, including the settings read), registers stop cell/token observers, and uses a close registration/claim. H2 `waitRead` requires the caller stop to wake a parked read on new stream work.

Ask: an owner-lane waitable receive with a caller-provided stop that avoids per-call arm token, observer, and `Join` machinery (and a reusable wakeable receive), plus direct owner-lane send/receive primitives for client facades.

### 3. Client facade per-request wrappers outside the optimized LeanIn APIs

H1 `Backend` exchange and stream reads still use `runPinnedOn` (fresh `Task.Join`, `Task.Cancel`, root `Item`, pinned push, `Join.onReady`) because fresh-token cancellation isolation is required by current contracts. H2 buffered requests allocate one `Latch` (`Task.Join` + `IO.Ref`) per request. `Exchange.lean` (unchanged by this change) additionally mints controls stop tokens (`Controls.withoutStop`) and `ReadSlot.waitReady` tokens per H1 exchange/read.

Ask: from LeanIn #302, an owner-lane operation/continuation route that preserves caller cancellation isolation without minting a fresh `Join` + `Cancel` + root `Item` per operation, and an owner-lane one-shot completion/latch primitive without `IO.Ref` + `Join` per request.

### 4. `OwnerToken`/`mark_mt` cost (LeanIn #302)

Refcount/`mark_mt` remains the largest non-allocation runtime bucket (H2 10.9M Ir, H1 9.1M Ir over 100 requests). Owner identity read/compare is per public operation and must stay per-call for wrong-worker/executor refusal.

Ask: cheaper owner identity/`OwnerToken` comparison and lower `mark_mt`/refcount cost on owner-lane handoffs (`OwnerLaneCell`/owner-local state where safe).

### Contract preservation

Public client operations preserve per-call owner observation and all typed refusals. Caching is per call only, with no cross-close cache. No public API, default, or error changes.

## Behaviour verification

On the optimized tree:

- `lake build TransportLeanin` in `packages/transport-leanin`: exit 0.
- `transport-leanin-client-facade-contract`: 36 PASS / 0 FAIL (CF1-CF29, including CF29 fixed-count segmented long-run buffered/openStream CPU/RSS).
- ClientVerificationContract: 11 PASS / 0 FAIL / 1 documented CV11 GAP (12 rows).
- ClientStreamingContract: 5 PASS / 0 FAIL (CS1-CS5).
- ClientStreamPolicyContract: 18 PASS / 0 FAIL.
- `tests/client/StreamContract.lean`: all assertions passed (exit 0).
- Repository full verification on the optimized tree — root `lake build`, `tests/*/Check.lean`, and `tests/suite` `http-suite` — exit 0.
