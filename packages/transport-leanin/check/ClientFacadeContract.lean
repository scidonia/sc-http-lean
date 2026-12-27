/-
  Behavior contract for the `TransportLeanin.Client` facade: standalone clients, multi-worker
  clients, the opt-in shared origin pool and the owner-bound stream handles.

  Actor: Lean caller computations running as worker tasks on a `LeanIn.Runtime.Executor`
  (one- or two-worker executors with carriers), calling the public `TransportLeanin.Client`
  `Standalone`, `Client`, `OriginPool`, `StreamHandle` and policy configuration entries and
  observing `Async.currentOwnerLane?` and `Async.worker?` through the public P252 reads; plus
  check-owned in-process loopback peers on `127.0.0.1` at ephemeral ports that serve the
  HTTP/1.1 script and, through the public pure `Http.H2.Codec`, multi-connection h2c peers
  (server SETTINGS/ACK, PING, GOAWAY lastStreamId, HEADERS/DATA, WINDOW_UPDATE and RST_STREAM),
  with two independent listeners where a second origin or peer script is needed.

  Boundary: public `Standalone.new`/`run`/`openStream`/`close`, `Client.new`/`run`/`openStream`/
  `close`, `OriginPool.new`/`close`, `ConnectionConfig`/`PoolKey`, `Config` policy fields
  (including profile, signer, retry, redirect limits and body bounds), the `StreamHandle`
  operations `streamId?`/`next?`/`await`/`complete`/`cancel`/`deadline`, and the typed outcomes;
  beside the peer's observable socket accepts, recorded HTTP/1.1 request heads, headers, paths
  and bodies, recorded h2c client/server frames (order, stream id, flags, payload and decoded
  request path), served response scripts, and observed connection closes, and — for the
  lifecycle and long-run rows CF26-CF29 — the process CPU ticks of `/proc/self/stat` fields
  14+15 and resident memory of `/proc/self/status` `VmRSS`. No private pool, actor or runtime
  state is named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line and the executable exits nonzero
  on any failure):

  * CF3 h1 default queue/busy/cancel — a single-worker standalone with `maxConnections := 1`
    and `pendingLimit := 2`: a held first response leaves the second and third concurrent
    requests queued with one accepted connection and no request bytes at the peer, a fourth
    returns `Failure.transport (Error.busy _)` before any write, releasing the first serves the
    queued requests in FIFO order on the same connection, cancelling a queued waiter removes it
    without peer bytes, and a later request proceeds.
  * CF4 h1 lazy growth — `maxConnections := 2`: construction opens no socket; the first request
    opens one connection, a second concurrent held request lazily opens a second, a third queues
    with no third accept, both complete on release, an idle client keeps its two accepts and
    reuses an existing connection for a later request, and `Standalone.close` closes both
    connections as the peer observes both ends.
  * CF5 h1 backpressure/body bound/stream laziness — a queued request writes no request byte
    while the first gated exchange holds the only connection; an over-limit response returns the
    typed body-bound failure and closes the connection so a following under-limit control opens a
    fresh connection and returns exact status/headers/body; `.duplex` and `.subscription` kinds
    are refused before any pool or accept work; an await-only `openStream` returns its handle
    with `streamId? = .ok none`, `next? = .ok none` and `complete = .ok ()` while the peer holds
    the body, and only the owner `await` drains the released body to the exact response.
  * CF13 h1 standalone worker binding/no registry — a two-worker executor: worker 0 constructs
    and runs a standalone, worker-1 calls return typed `wrongWorker` refusals with no peer effect,
    a different executor's worker gets `wrongExecutor`, unbound contexts get `unboundContext`
    wraps, two standalones on the same worker and origin open separate connections, owner close
    refuses queued work typed `closing`, drains the active exchange on release, closes
    connections and returns `none`, second close returns `none`, and post-close requests report
    typed `closed`.
  * CF14 h1 owner-bound stream handle — an await-only handle opened on worker 0: every handle
    operation from worker 1, from an unbound context and from a different executor's lane is
    refused with the typed stream refusal before touching the adapter; the owner's
    `streamId?`/`next?`/`complete`/`await` observe the handle's own response and a second
    `await` returns the cached response; `cancel` and `deadline` on a live handle close the
    connection and release the pool slot; an `options.maxBodyBytes` override is honored.
  * CF16 P252 owner observation and lifecycle — two-worker tasks observe
    `Async.currentOwnerLane?` with the executor's token at their worker index and `worker?` with
    that index; two workers' independent standalones send from their own owner lanes to separate
    peer connections with each response bound to its worker task; wrong-executor and absent-lane
    refusals are typed; owner close closes the connections and is idempotent; post-close
    operations report typed `closed`.
  * CF2 h2 single connection and stream-limit queue — one h2 connection serves concurrent
    await-only streams under `MAX_CONCURRENT_STREAMS=1` and `pendingLimit=2`: the held first
    stream keeps the second and third queued with no wire HEADERS written, a fourth returns typed
    `busy`, and completion admits them FIFO with handle `streamId?` matching peer HEADERS ids.
  * CF6 per-standalone negotiation — cleartext `.negotiate` and `.http2` select the h2c
    preface/SETTINGS/HEADERS path while `.http1` emits an HTTP/1.1 request head without the h2
    preamble on the same origin; explicit `.http2` on https constructs socketless and closes
    cleanly; `.http3` is refused at `Standalone.new` with no socket work; each standalone keeps
    its own selection.
  * CF7 h2 flow-control backpressure and consumer-gated WINDOW_UPDATE — with
    `INITIAL_WINDOW_SIZE=0`, an upload request sends only HEADERS, pulls at most one source
    piece, still acknowledges SETTINGS/PING, then sends credit-bounded DATA in exact source byte
    order/END_STREAM after WINDOW_UPDATE; response DATA is consumed only on owner pulls, with no
    stream or connection WINDOW_UPDATE for its octets before `next?` and matching updates after.
  * CF8 default-retry GOAWAY replay and no-replay controls — under the default retry policy,
    peer sends GOAWAY lastStreamId 1/error 11 while holding stream 1; the idempotent GET on
    stream 3 is retried once plus a `/deferred` GET is deferred with no conn0 HEADERS until
    stream 1 drains and conn0 closes; conn1 is accepted only after close 0 and serves both on
    distinct stream ids with no unbounded replay; controls show a non-idempotent POST as stream
    3 returns typed `goAwayUnprocessed 1` without replay, `maxAttempts := 1` idempotent GET is
    not retried, and a draining `pendingLimit := 1` overflow returns typed `busy` before any
    replacement is opened.
  * CF9 GOAWAY drain deadline — a held active stream on a GOAWAY connection expires at a
    `HarnessClock`-advanced `drainDeadlineMs` and reports typed `drainDeadline`; the old
    connection closes and a deferred request lazily opens a replacement connection and completes.
  * CF10 default-retry transport loss and failed-open controls — with
    `MAX_CONCURRENT_STREAMS=1`, conn0 accepts active `/lost` and queues `/queued`, then closes;
    both typed `connectionLost` failures are retried once on replacement conn1 and both callers
    receive their own 200 responses after close 0; a non-idempotent POST `/post-lost` fails
    typed `connectionLost` with no replay; explicit `maxAttempts := 1` two concurrent buffered
    opens against a close-before-SETTINGS peer return `connectionLost` with exactly one accept;
    default-retry buffered GET against an always-close-before-SETTINGS peer makes exactly three
    attempts/accepted-and-closed connections before typed `connectionLost`; stream open initial
    failure is not retried.
  * CF11 h2 close lifecycle — owner close with a held active stream and a queued stream refuses
    the queued stream typed `closing`, lets the active stream finish on release, returns
    `.ok none`, closes the connection observably at the peer and is idempotent with post-close
    typed `closed`; an active held stream past the drain deadline under concurrent close expires
    typed `drainDeadline` with close returning `.ok none`.
  * CF13-h2 h2 standalone worker binding/no registry — two-worker executor: worker-0 h2
    standalone construction/run/reuse uses one connection, worker-1 run/openStream/close return
    `wrongWorker` refusals without peer effect, foreign-executor and unbound refusals are typed,
    separate standalones open separate h2 connections, and owner close/idempotence/post-close
    outcomes match the Slice 1 lifecycle.
  * CF14-h2 h2 owner-bound stream handles — await-only, duplex and subscription handles opened
    on worker 0 refuse all six handle operations from worker 1, unbound and foreign-executor
    lanes without peer frames/close; owner `next?`/`await` deliver exact peer DATA payloads and
    assembled bodies, subscription `complete` sends END_STREAM, live cancel/deadline emit
    RST_STREAM code 8 for only those streams while a sibling completes, and `maxBodyBytes`
    override returns typed `bodyTooLarge`.
  * CF1 multi-worker Client partition/owner resolution — two-worker executor with carriers:
    `Client.new` opens no socket; worker 0 and worker 1 each get their own single h2 connection
    for the same origin, concurrent same-worker requests and query variants share that worker's
    connection, responses bind to their requests, a second origin creates a distinct backend,
    lane/worker observations match, and unbound/foreign-executor run/openStream outcomes map to
    typed `unboundContext`/`wrongExecutor`/refusal vocabulary.
  * CF12 OriginPool refcount/key/closing — two pooled Clients share one per-worker h2
    connection (accept 1); closing one leaves the connection for the other; closing the last
    closes it observably; a differing `ConnectionConfig` field creates a separate entry
    (accept 2); `OriginPool.close` refuses new/use calls typed `closed`, is idempotent, and
    closing existing Clients releases refs and closes entries; a pool from another executor is
    refused `wrongExecutor`; a standalone of the same origin is not pooled.
  * CF11-client multi-worker Client.close and worker stop — worker-0 and worker-1 each hold an
    active admitted request plus queued work; unpinned `Client.close` marks closing first so
    new run/openStream and queued work fail typed `closing` with no new HEADERS; releasing
    active gates lets both finish, close returns `none`, the peer observes both connections
    close, second close is idempotent, and post-close calls report `closed`; worker-lane close
    returns `some (.busy _)` without state change; an already-stopped executor closes typed
    `none` and maps new Client/Standalone calls to typed `closed`; a held active stream past
    the `HarnessClock`-advanced drain deadline fails typed `drainDeadline` under pending close.
  * CF14-client Client owner-bound handles — worker-0 h2 `Client.openStream` handles refuse all
    six operations from worker 1, unbound and foreign-executor lanes typed
    `wrongWorker`/`unboundContext` without peer frames/close; owner ops return the handle's own
    stream id, payload pieces and assembled bodies; worker-1 `Client.run` uses a distinct
    per-worker connection; unbound/foreign run/openStream map to typed refusals; owner
    refusals do not affect a sibling stream on the same connection.
  * CF15-profile defaults/redirect/body bound — deterministic merged profile headers (auth,
    overrides, case-insensitive request override, lowercased-name order) on Client and
    Standalone; same-origin redirects keep defaults/credentials; Client cross-origin redirect
    strips Authorization/Cookie/Proxy-Authorization including defaults and keeps non-credential
    defaults; Standalone cross-origin redirect returns typed `wrongDestination` without
    contacting the foreign peer; redirect hop cap returns the last response; unrepresentable
    `Location` returns `.unsupportedLocation`; buffered body limit returns typed bodyTooLarge
    with under-limit exact body/headers; stream `options.maxBodyBytes` returns
    `.refusal (.bodyTooLarge limit)` and exact body under limit.
  * CF15-signer per attempt/hop/destination/body/replay — no-signer bytes/headers unchanged;
    profile signer runs before RequestSigner with deterministic merge, injected `now` sampled
    once per signing call, per-hop/attempt headers and timestamps recorded, `.any` signs
    cross-origin after credential strip, wrong-destination bound signers return typed signer
    failures before send, precomputed and streaming digest views and source read errors behave
    typed without extra source opens, `.wholeBytes` and hook refusals are typed before source
    open/send, and `allowRetry`/profile-only/no-signer replay gates over GOAWAY produce the
    expected single/re-signed/unsigned attempts.
  * CF15-retry retry policy semantics — h2 peer scripted connect/loss/GOAWAY/status phases:
    default retry replays idempotent GET after connection loss and GOAWAY with 2 attempts on
    success and 3 attempts then typed failure when always failing; POST is never replayed;
    `maxAttempts := 1` does not replay; `maxAttempts := 0` returns typed `invalidRetryBudget`
    before accept/send; configured retryable status 503 replays to final 200; stream await
    retries a GET after active loss on a replacement connection while a started request body
    or delivered response data is not replayed; retries are immediate with no wall sleep.
  * CF17-preserve compile-time preservation control — imports the public Pool/Exchange and
    `H2.Carrier`/`H2.Pool`/`H2.Outbound` surfaces and elaborates exact-signature bindings for
    `pooledCarrier`/`pooledPool`/`sharedPooledPool`, the Connection/Stream/Takeover/Exchange
    types and the H2 Connection/connect/Session/pool exports before printing
    `PASS CF17-preserve`; no peer, socket, process or sleep is used.
  * CF15-retry-buffered buffered started-body retry/redirect control — five isolated h2c peer
    phases with default retry: a started PUT body source that loses its connection returns typed
    `connectionLost` without replay/reopen; a before-start loss retries once on replacement and
    opens the source only for the successful attempt; a started body receiving 307 returns the
    307 as-is without following; a started body receiving 303 follows a bodyless GET without
    reopening the source; and `Client.run` shares the same started-body no-replay control.
  * CF18-fastpath-h2-buffered buffered h2 request fast path control — one single-worker
    executor and two isolated check-owned in-process h2c peers (one for `Standalone.run`, one
    for `Client.run`) serving `/warmup`, `/buffered`, `/small-post`, `/over-limit` and
    `/under-limit` on reusable connections: each sequential request reuses its client's single
    accepted connection; `Standalone.run` bodyless GET, whole-byte POST, over-limit typed
    `bodyTooLarge 8` and under-limit control return exact status, headers and body;
    `Client.run` bodyless GET, whole-byte POST, over-limit and under-limit share the same
    outcomes; peer frames show the exact `POST` HEADERS method/path/Content-Length/END_STREAM
    and DATA bytes/order/END_STREAM and exact GET HEADERS; `Standalone.close` and `Client.close`
    are observed at each peer. No timing or counter value is asserted.
  * CF19-fastpath-h2-fallback fallback body-source and stream controls — one in-process h2c
    peer and one single-worker executor: `Standalone.run` with a known-length `countingBodySource`
    uploads over the open/await fallback with exact response, source opens once and three
    pulls, exact POST HEADERS Content-Length/END_STREAM and DATA byte order/END_STREAM;
    an await-only `Standalone.openStream` handle returns `next? = .ok none`, emits no stream
    or connection `WINDOW_UPDATE` for its response body before the consumer `await` (checked
    after a peer PING/ACK barrier) and emits both updates of the body size after `await`;
    `Client.run` with a body source shares the fallback response and single source open; and
    two concurrent buffered requests on the same client connection receive their own reverse-
    ordered responses through one connection. No duplex or `#211` path is exercised.
  * CF20-fastpath-h2-failures buffered completion-latch failure and queue controls — eight
    isolated check-owned in-process h2c peers drive: `MAX_CONCURRENT_STREAMS=1` with a held
    first buffered request, a queued second with no wire HEADERS until release, a pending-limit
    overflow typed `busy` with no wire, and FIFO exact responses after release; GOAWAY
    lastStreamId 1 above/below where an idempotent buffered GET above the boundary retries on
    the replacement after the old connection closes while a stream at/below drains to its
    exact response, a non-idempotent POST returns typed `goAwayUnprocessed 1` with no replay,
    and `maxAttempts := 1` idempotent GET is not replayed; transport loss retries an idempotent
    buffered GET on a replacement, does not replay a non-idempotent POST typed
    `connectionLost`; `Standalone.close` while a buffered request is held drains the request to
    its exact response and returns `.ok none` with post-close typed `closed` and a fresh
    standalone positive control; and a held buffered request under close and the harness-clock
    drain deadline fails typed `drainDeadline` while close returns `.ok none`.
  * CF21-fastpath-h1-pool h1 idle-slot reuse, non-reusable close, lazy growth, queueing,
    cancellation and opening-reservation controls — one in-process HTTP/1.1 peer set and a
    single-worker executor: sequential `Standalone.run` and `Client.run` requests reuse one
    accepted connection each with exact request/response bytes and peer close at client close;
    a `Connection: close` response and an over-limit drain error each close their slot and a
    following request opens a fresh connection (exact accepts/closes and peer request order);
    `maxConnections := 2` lazily opens a second connection for a concurrent held request, queues
    a third without a third accept, and hands the released slot to that waiter FIFO while an
    idle slot is reused afterwards; `maxConnections := 1` with `pendingLimit := 2` queues FIFO
    on one connection, returns typed `busy` for overflow before any wire bytes, cancels a
    queued waiter without wire bytes, admits the surviving queue, and reuses the idle slot; a
    gated resolver holds the first connect in flight so the second request queues and a third
    overflow is typed `busy`, then a connect failure releases capacity so the queued waiter
    opens the single connection and a control reuses it; and two-worker owner, unbound and
    foreign-executor refusal controls leave the peer unaffected.
  * CF22-fastpath-h1-stream-fallback h1 buffered/stream fallback and body-source controls — one
    in-process HTTP/1.1 peer set with fixed, chunked, `Connection: close`, close-delimited,
    over-limit and close-before-reply scripts plus a gated body peer: buffered `Standalone.run`
    success reuses a connection, chunked body decodes exactly, non-reusable and close-delimited
    responses close their slot, over-limit and close-before-reply failures close their
    connection and the next request opens fresh, and a harness-clock drain deadline maps to
    typed `drainDeadline` with `Standalone.close` returning `.ok none`; an await-only
    `Standalone.openStream` handle reports `streamId? = .ok none`, `next? = .ok none`, drains
    its exact response under the per-call bound and releases a reusable connection, over-limit
    `await` returns the typed body bound and closes the slot, and cancel/deadline on a live
    head produce the documented synthetic head response with the connection closed and a
    fresh connection afterward; `bodySource` requests through `Standalone.run` and
    `openStream .awaitOnly` open the source once, pull the expected pieces, send exact request
    head/body/Content-Length/END framing and exact responses, a 307 redirect returns the
    response without following or reopening the started source, a 303 drops the source and
    follows with a bodyless GET without reopening it, and a no-source POST control binds exact
    bytes; `Client.run` success reuse and over-limit replacement share the same outcomes.
  * CF23-fastpath-h1-close-ordering h1 close-during-connect, close-command priority and
    queued-waiter FIFO controls — gated resolver and peer-gate scripts with no wall clock:
    `Standalone.close` while an H1 connect is held in the resolver does not resolve across
    bounded event-loop rounds; after release the request settles typed `closing` (not hung),
    close returns `.ok none`, the late connection is accepted then closed with no open socket
    after close, and a fresh standalone control succeeds; a close started on an idle pool makes
    a concurrent request return typed `closing`/`closed` with no accept or request bytes and a
    fresh control succeeds; an active held request plus a queued waiter closed mid-exchange
    settles the active request exactly, rejects the queued waiter typed `closing` without
    handing it a slot, returns `.ok none`, and observes the connection close; and with two
    busy connections and queued waiters, overflow returns typed `busy` before wire, a cancelled
    waiter is removed, the oldest live waiter is admitted before a later request on the same
    slot without stealing, and post-cancel responses and close ordering match.
  * CF24-fastpath-h2-stream-pull h2 streaming, fragmentation, interleaving and fallback
    controls — one in-process h2c peer serves a subscription response with six DATA frames
    (first four buffered, later frames gated) and an empty END_STREAM, two frames each split
    across two peer writes (inside the 9-octet header and inside payload) with a gate between
    fragments and a following frame, interleaved duplex streams with alternating frames, and
    await-only, buffered and body-source controls on Standalone and Client: each `next?` returns
    one frame's payload in order (empty DATA/END_STREAM yields `next? = .ok none`), no event is
    produced while a frame is incomplete, compaction after partial consumption preserves order,
    interleaved handles receive only their own payloads and exact assembled bodies, no
    stream/connection WINDOW_UPDATE for response DATA precedes its consumer pull and matching
    increments total the consumed octets, await-only `next?` is `.ok none` with exact await
    response, buffered run and body-source upload report exact response/wire/source counts,
    sequence requests reuse one connection per client with odd stream ids in request order,
    and Standalone/Client close observe peer closes.
  * CF26-h2-handle-reuse bounded handle table reuse and stale-token isolation — one reused h2
    connection serves mixed buffered, await-only, duplex and subscription cycles with peer
    scripts bound to each path and wire stream id: every response matches its own request,
    repeated `await` returns the byte-identical cached response, `streamId?` equals the peer
    HEADERS id, terminal `next?` is `.ok none`, old-handle `complete`/`cancel`/`deadline`
    return `.ok ()` and emit no client frame against a reused stream id, a live cancel control
    emits one RST_STREAM code 8 for its own stream observed by the same detector, and the
    same-connection reclamation cycles hold a bounded CPU-tick/request ratio and `VmRSS`.
  * CF27-h2-cancel-goaway-close cancel/deadline, GOAWAY, connection-loss and close lifecycle
    controls — live cancel/deadline emit one RST_STREAM code 8 only for each target stream
    while a sibling completes its exact response, terminal `await` maps `.cancelled`/`.deadline`
    and repeated `await`/`next?` are terminal, GOAWAY above `lastStreamId` returns typed
    `goAwayUnprocessed` with no replay while at/below drains the exact response, connection
    loss returns typed `connectionLost` with no duplicate HEADERS and a replacement request
    succeeds, close rejects a queued request typed `closing`, drains the active stream, returns
    `.ok none`, is idempotent, post-close calls are typed `closed`, a held stream past the
    harness-clock drain deadline fails typed `drainDeadline`, and repeated cancel/deadline
    cycles on one connection hold a bounded CPU-tick/cycle ratio and `VmRSS`.
  * CF28-h2-handle-release open-failure, policy retry/redirect supersession and stream release
    controls — an open failure before SETTINGS returns typed `connectionLost` with no client
    RST/END leak and a following open succeeds on the clean slot; policy GOAWAY/loss retry
    and 302/307 redirects deliver the exact final response with one scripted HEADERS per
    superseded path; upload, duplex and subscription handles deliver their exact request and
    response bytes/pieces bound to their own stream ids, repeated `await` is cached, terminal
    `next?` is `.ok none`, terminal `complete`/`cancel`/`deadline` are `.ok ()`, a live-cancel
    control emits RST_STREAM code 8 on the same detector, and mixed-path reclamation cycles
    hold a bounded CPU-tick/cycle ratio and `VmRSS`.
  * CF29-h2-long-run fixed-count segmented steady-state over buffered `run` and await-only
    `openStream` on one in-process h2c peer: every response binds exactly to its request path
    and version, and four fixed-count measured segments per path observe `/proc/self/stat`
    CPU ticks per request and `VmRSS`, asserting the last segment's CPU/request stays within
    the ratio bound of the first measured segment and the last `VmRSS` stays within the delta
    bound, with the full series reported as evidence.
  * CF25-fastpath-h2-stream-failures h2 buffered-frame failure, loss, reset, GOAWAY and stream
    queueing controls — in-process h2c peer scripts hold response DATA behind a PING barrier,
    then send GOAWAY lastStreamId 0 (buffered frames; pending next?/awaiters), RST_STREAM code
    8 (buffered frames, same connection survives for a healthy stream), or close the
    connection (buffered frames, same standalone replacement), while a separate
    MAX_CONCURRENT_STREAMS=1 peer queues a second stream behind a gated first stream with a
    pending pull: terminal failure settles pending pull waiters and awaiters once with
    `next? = .ok none` and typed `goAwayUnprocessed 0`/receive-failed/`connectionLost`
    outcomes without delivering buffered frames, queueing sends only the admitted stream's
    HEADERS before release and resumes the queued request and pending pull in order, close/
    accept events observe the replaced connection without leaks, fresh await-only/buffered/
    body-source controls succeed on a fresh connection, and the unchanged #211 duplex path is
    left to the existing CF14-h2/CSP controls.

  Every caller uses `TransportLeanin.Controls.withoutStop` with a `LeanIn.Runtime.HarnessClock`
  clock composed with the executor's wake; ordering is through in-process gates and join cells,
  and drain deadlines are advanced through harness-clock event-loop rounds. CF26-CF29 read
  only the Linux process `/proc/self/stat` fields 14+15 and `/proc/self/status` `VmRSS` as
  fixed-count segment observations; no elapsed time or throughput is asserted. No external
  process, fixture file, public network, wall-clock sleep, elapsed-time assertion or model is
  used.

  Run from the package directory:
    lake build transport-leanin-client-facade-contract &&
    lake exe transport-leanin-client-facade-contract
-/
import TransportLeanin
import TransportLeanin.Pool
import TransportLeanin.Client
import TransportLeanin.H2.Carrier
import TransportLeanin.H2.Pool
import TransportLeanin.H2.Outbound
import Http.Client.Config
import Http.Engine
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace ClientFacadeContract

/-! ## Reporting and shared assertions -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describeResponse (response : Response) : String :=
  s!"status {response.status.code}, body {describeBytes response.body}"

def describeRunOutcome
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) : String :=
  match outcome with
  | .error failure => s!"error {reprStr failure}"
  | .ok response => s!"response ({describeResponse response})"

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def optText {α : Type} (render : α → String) : Option α → String
  | some value => render value
  | none => "none"

def responseFailures (label : String) (expectedStatus : Nat) (expectedBody : String)
    (expectedHeaders : List (String × String)) (response : Response) : List String :=
  (if response.status.code != expectedStatus then
    [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
   else [])
  ++ (if response.body != expectedBody.toUTF8 then
        [s!"{label}: expected body {reprStr expectedBody}, got {describeBytes response.body}"]
      else [])
  ++ expectedHeaders.flatMap (fun (name, value) =>
      if headerOf? response.headers name != some value then
        [s!"{label}: expected header {name}: {reprStr value}, got {optText reprStr (headerOf? response.headers name)}"]
      else [])

def expectOkOutcome (label : String) (expectedStatus : Nat) (expectedBody : String)
    (expectedHeaders : List (String × String) := [])
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedBody expectedHeaders response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} body {reprStr expectedBody}, got error {reprStr failure}"]

def expectRunFailure (label : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response ({describeResponse response})"]

def expectCloseFailure (label : String)
    (pred : TransportLeanin.Client.Error → Bool) (detail : String)
    (outcome : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :
    List String :=
  match outcome with
  | .error error =>
      if pred error then [] else [s!"{label}: expected error {detail}, got {reprStr error}"]
  | .ok note? =>
      [s!"{label}: expected error {detail}, got ok {optText reprStr note?}"]

def expectStreamFailure {α : Type} (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :
    List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkResponse (label : String) (expectedStatus : Nat) (expectedBody : String)
    (expectedHeaders : List (String × String))
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedBody expectedHeaders response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} body {reprStr expectedBody}, got error {reprStr failure}"]

def expectStreamOkUnit (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {reprStr failure}"]

def expectStreamIdNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some id) => [s!"{label}: expected .ok none, got .ok (some {id})"]
  | .error failure => [s!"{label}: expected .ok none, got error {reprStr failure}"]

def expectStreamNextNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some _) => [s!"{label}: expected .ok none, got .ok (some _)"]
  | .error failure => [s!"{label}: expected .ok none, got error {reprStr failure}"]

def expectStreamIdRefusal (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : List String :=
  expectStreamFailure label pred detail outcome

def expectStreamNextRefusal (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  expectStreamFailure label pred detail outcome

def isBusyFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.busy _) => true
  | _ => false

def isClosingFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closing => true
  | _ => false

def isClosedFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closed => true
  | _ => false

def isUnboundFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .unboundContext => true
  | _ => false

def isWrongWorkerFailure (expected actual : Http.Session.OwnerToken) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.wrongWorker e a) => e == expected && a == actual
  | _ => false

def isBodyTooLargeFailure (limit : Nat) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.protocolFailed (.wire (.bodyTooLarge l)))) => l == limit
  | _ => false

def isWrongWorkerError (expected actual : Http.Session.OwnerToken) :
    TransportLeanin.Client.Error → Bool
  | .wrongWorker e a => e == expected && a == actual
  | _ => false

def isStreamWrongWorker :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .wrongWorker => true
  | _ => false

def isStreamUnbound :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .unboundContext => true
  | _ => false

def isStreamUnsupported (kind : Http.Session.StreamKind) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal (.unsupportedKind k) => k == kind
  | _ => false

def isStreamClosed :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .closed) => true
  | _ => false

def isStreamBodyTooLarge (limit : Nat) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.transport (.protocolFailed (.wire (.bodyTooLarge l))))) => l == limit
  | _ => false

/-! ## Join cells, signals, gates and fail accumulators -/

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  LeanIn.Task.Join.resolveFirst signal.cell push ()

def Signal.await (signal : Signal) : LeanIn.Task.Async Unit :=
  awaitJoinCell signal.cell

structure Gate where
  cell : LeanIn.Task.Join Unit
  released : Std.Mutex Bool

def Gate.new : IO Gate := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let released ← Std.Mutex.new (false : Bool)
  pure { cell := cell, released := released }

def Gate.resolve (gate : Gate) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let first ← gate.released.atomically do
    let already ← get
    if already then
      pure false
    else do
      set true
      pure true
  if first then
    LeanIn.Task.Join.resolveFirst gate.cell push ()

def Gate.await (gate : Gate) : LeanIn.Task.Async Unit :=
  awaitJoinCell gate.cell

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

def checkCall {α : Type} (ref : Std.Mutex (List String)) (label : String)
    (call : Except String α) (check : α → List String) : LeanIn.Task.Async Unit := do
  match call with
  | .error detail => noteFailures ref [s!"{label}: {detail}"]
  | .ok value => noteFailures ref (check value)

def checkStep {α : Type} (ref : Std.Mutex (List String)) (label : String)
    (outcome : Option α) (check : α → List String) : LeanIn.Task.Async Unit := do
  match outcome with
  | none => noteFailures ref [s!"{label}: the step did not complete inline"]
  | some value => noteFailures ref (check value)

/-! ## Check-owned in-process HTTP/1.1 loopback peer -/

structure ReplySpec where
  head : ByteArray
  body : ByteArray
  gateBeforeHead : Option Gate := none
  gateBeforeBody : Option Gate := none
  closeAfter : Bool := false
  closeBeforeReply : Bool := false

def mkReply (statusLine : String) (headers : List (String × String)) (body : ByteArray)
    (gateBeforeHead : Option Gate := none) (gateBeforeBody : Option Gate := none)
    (closeAfter : Bool := false) : ReplySpec :=
  let headerText := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let head := s!"HTTP/1.1 {statusLine}\r\n{headerText}Content-Length: {body.size}\r\nConnection: keep-alive\r\n\r\n"
  { head := head.toUTF8
    body := body
    gateBeforeHead := gateBeforeHead
    gateBeforeBody := gateBeforeBody
    closeAfter := closeAfter }

structure PeerRequest where
  connId : Nat
  method : String
  path : String
  head : ByteArray
  body : ByteArray

structure CloseState where
  closed : Array Nat := #[]
  waiters : Array (Nat × LeanIn.Task.Join Unit) := #[]

structure Ready where
  state : Std.Mutex (Option (Except String Nat))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new (none : Option (Except String Nat)), cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (value : Except String Nat) : IO Unit := do
  ready.state.atomically do
    if (← get).isNone then
      set (some value)
    ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Nat) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => return value
      | none => return .error "the peer published no startup state")

structure PeerShared where
  handler : PeerRequest → IO ReplySpec
  clientPush : LeanIn.Task.Item → BaseIO Unit
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array PeerRequest)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

def PeerShared.recordFailure (shared : PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def PeerShared.recordRequest (shared : PeerShared) (req : PeerRequest) : IO Unit := do
  shared.requests.atomically do
    let current ← get
    set (current.push req)

def PeerShared.nextConnId (shared : PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def PeerShared.recordClose (shared : PeerShared) (connId : Nat) : IO Unit := do
  let ready ← shared.closeState.atomically do
    let state ← get
    let closed := state.closed.push connId
    let pairs := state.waiters.toList.partition (fun (target, _) => closed.size >= target)
    set { state with closed := closed, waiters := pairs.2.toArray }
    pure pairs.1
  for (_, cell) in ready do
    LeanIn.Task.Join.resolveFirst cell shared.clientPush ()

def PeerShared.push (shared : PeerShared) : IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

def findHeadEnd (buf : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + 4 > buf.size then none
        else if buf.get! i == 13 && buf.get! (i + 1) == 10 &&
            buf.get! (i + 2) == 13 && buf.get! (i + 3) == 10 then
          some (i + 4)
        else go (i + 1) fuel
  go 0 buf.size

structure RequestMeta where
  method : String
  path : String
  contentLength : Nat

def parseRequestHead (head : ByteArray) : Option RequestMeta :=
  match String.fromUTF8? head with
  | none => none
  | some text =>
      let lines := text.splitOn "\r\n"
      match lines with
      | [] => none
      | first :: rest =>
          let parts := first.splitOn " "
          match parts with
          | method :: path :: _ =>
              let contentLength := rest.foldl (fun acc line =>
                let lower := line.toLower
                if lower.startsWith "content-length:" then
                  let value := (line.drop 15).toString.trimAscii.toString
                  value.toNat?.getD acc
                else acc) (0 : Nat)
              some { method := method, path := path, contentLength := contentLength }
          | _ => none

partial def readRequestHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  match findHeadEnd buf with
  | some endPos => pure (some (buf.extract 0 endPos, buf.extract endPos buf.size))
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none => pure none
      | some none => pure none
      | some (some chunk) =>
          if chunk.isEmpty then
            readRequestHead conn hooks buf
          else
            readRequestHead conn hooks (buf ++ chunk)

partial def readRequestBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (needed : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  if buf.size >= needed then
    pure (buf.extract 0 needed, buf.extract needed buf.size)
  else
    let outcome : Option (Option ByteArray) ← try
        let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
        pure (some got?)
      catch _ => pure (none : Option (Option ByteArray))
    match outcome with
    | none => pure (buf, ByteArray.empty)
    | some none => pure (buf, ByteArray.empty)
    | some (some chunk) =>
        if chunk.isEmpty then
          readRequestBody conn hooks buf needed
        else
          readRequestBody conn hooks (buf ++ chunk) needed

def sendBytesSafe (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (bytes : ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
  if bytes.isEmpty then
    pure true
  else do
    try
      LeanIn.Runtime.Conn.send conn hooks bytes
      pure true
    catch _ => pure false

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

partial def serveConnection (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readRequestHead conn hooks buf with
  | none =>
      ioAsync (shared.recordClose connId)
  | some (head, rest) =>
      match parseRequestHead head with
      | none =>
          ioAsync (shared.recordFailure s!"connection {connId}: the peer could not parse a request head")
          ioAsync (try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose connId)
      | some parsed =>
          let (bodyBytes, extra) ← readRequestBody conn hooks rest parsed.contentLength
          let request : PeerRequest :=
            { connId := connId, method := parsed.method, path := parsed.path,
              head := head, body := bodyBytes }
          ioAsync (shared.recordRequest request)
          let reply ← ioAsync (shared.handler request)
          if reply.closeBeforeReply then
            let _ ← try LeanIn.Runtime.Conn.shutdown conn hooks catch _ => pure ()
            ioAsync (shared.recordClose connId)
          else
            match reply.gateBeforeHead with
            | some gate =>
                let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
                pure ()
            | none => pure ()
            let headSent ← sendBytesSafe conn hooks reply.head
            if !headSent then
              ioAsync (shared.recordClose connId)
            else
              match reply.gateBeforeBody with
              | some gate =>
                  let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
                  pure ()
              | none => pure ()
              let bodySent ← sendBytesSafe conn hooks reply.body
              if !bodySent then
                ioAsync (shared.recordClose connId)
              else if reply.closeAfter then
                let _ ← try LeanIn.Runtime.Conn.shutdown conn hooks catch _ => pure ()
                ioAsync (shared.recordClose connId)
              else
                serveConnection shared connId conn hooks extra

partial def acceptLoop (shared : PeerShared) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ← try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn =>
      let connId ← ioAsync (shared.nextConnId)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (serveConnection shared connId conn hooks ByteArray.empty)
      acceptLoop shared listener hooks

def peerProgram (shared : PeerShared) (stopCell : LeanIn.Task.Join Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn (acceptLoop shared listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
      LeanIn.Task.MonadAwait.await acceptHandle
    catch _ => pure ()
  pure ()

def peerThreadMain (ready : Ready) (shared : PeerShared) (stopCell : LeanIn.Task.Join Unit) :
    IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor (peerProgram shared stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error => shared.recordFailure s!"the peer program failed: {error}"
  catch error =>
    ready.publish (.error (toString error))
    shared.recordFailure s!"the peer thread threw: {error}"

structure Peer where
  port : Nat
  shared : PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def startPeer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (handler : PeerRequest → IO ReplySpec) : IO Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array PeerRequest)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : PeerShared :=
    { handler := handler
      clientPush := clientPush
      accepts := accepts
      requests := requests
      closeState := closeState
      failure := failure
      ready := ready
      pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (peerThreadMain ready shared stopCell) _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port =>
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell,
             thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned HTTP/1.1 peer failed to start: {detail}")

def Peer.release (peer : Peer) (gate : Gate) : IO Unit := do
  let push ← peer.shared.push
  Gate.resolve gate push

def Peer.acceptsCount (peer : Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def Peer.requestsSnapshot (peer : Peer) : IO (Array PeerRequest) :=
  peer.shared.requests.atomically do pure (← get)

def Peer.closesSnapshot (peer : Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get).closed

def Peer.failureText? (peer : Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def Peer.wantCloses (peer : Peer) (n : Nat) :
    IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= n then
      pure false
    else do
      set { state with waiters := state.waiters.push (n, cell) }
      pure true
  if needed then pure (some cell) else pure none

def Peer.awaitCloses (peer : Peer) (n : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses n) with
  | none => pure ()
  | some cell => awaitJoinCell cell

def Peer.stop (peer : Peer) : IO (Except IO.Error Unit) := do
  let first ← peer.stopped.atomically do
    let already ← get
    if already then
      pure false
    else do
      set true
      pure true
  if first then
    let push ← peer.shared.push
    LeanIn.Task.Join.resolveFirst peer.stopCell push ()
  IO.wait peer.thread

def withPeer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (handler : PeerRequest → IO ReplySpec) (label : String)
    (body : Peer → IO (List String)) : IO Bool := do
  let peer? ←
    try
      pure (some (← startPeer clientPush handler))
    catch error => do
      IO.println s!"FAIL {label}: starting the check-owned peer failed: {error}"
      pure (none : Option Peer)
  match peer? with
  | none => pure false
  | some peer => do
      let failures ←
        try body peer
        catch error => pure [s!"the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      let mut all := failures
      match stopOutcome with
      | .error error => all := all ++ [s!"the peer failed during teardown: {error}"]
      | .ok () => pure ()
      match peerFailure? with
      | some detail => all := all ++ [s!"the peer recorded a failure: {detail}"]
      | none => pure ()
      finishRow label all

def pathsOf (requests : Array PeerRequest) : List String :=
  requests.toList.map (fun request => request.path)

def connOfPath? (requests : Array PeerRequest) (path : String) : Option Nat :=
  match requests.find? (fun request => request.path == path) with
  | some request => some request.connId
  | none => none

/-! ## Executor, controls and standalone helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

def callOnWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (body : LeanIn.Runtime.Pinned α) : LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker body with
  | .error refusal =>
      pure (.error s!"Pinned.startOn {worker} refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error "the pinned entry settled laneStopped")

def pinnedPushTo {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable item).val
    pure ()

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def makeStandaloneConfig (port : Nat) (maxConnections : Nat := 1)
    (pendingLimit : Nat := 64) (maxBodyBytes : Nat := 4096) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination :=
          { origin := origin
            protocol := Http.Protocol.Preference.http1
            maxBodyBytes := maxBodyBytes }
        maxConnections := maxConnections
        pendingLimit := pendingLimit }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def runStepCapture {α : Type} (action : LeanIn.Task.Async α) (ctx : LeanIn.Task.Ctx) :
    IO (Option α) := do
  let cell ← Std.Mutex.new (none : Option α)
  action.step (fun value _ => cell.atomically do set (some value)) ctx
  cell.atomically do pure (← get)

def runOnForeignExecutor {cap : Nat} {α : Type}
    (target : LeanIn.Runtime.Executor cap) (driverPush : LeanIn.Task.Item → BaseIO Unit)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let worker : LeanIn.Task.Async Unit := do
    let value ← action
    LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst cell driverPush value)
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.Spawn.spawn target .normal worker)
  awaitJoinCell cell

def finishCarriers {cap : Nat} (carriers : LeanIn.Runtime.Carriers cap) : IO Unit := do
  try LeanIn.Runtime.Carriers.stop carriers catch _ => pure ()
  try LeanIn.Runtime.Carriers.join carriers catch _ => pure ()

def startUnboundCtx {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO LeanIn.Task.Ctx := do
  let cancel ← LeanIn.Task.Cancel.new
  pure (LeanIn.Task.Ctx.unbound cancel (LeanIn.Runtime.sharedPush e))

def laneMatches (token : LeanIn.Sched.Executor.OwnerToken)
    (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) (worker : Nat) : Bool :=
  match lane? with
  | some (observed, observedWorker) =>
      LeanIn.Sched.Executor.OwnerToken.same observed token && observedWorker == worker
  | none => false


def laneTokenAt (e : CheckExecutor) (worker : Nat) : Http.Session.OwnerToken :=
  Http.Session.OwnerToken.ofWorker (LeanIn.Sched.Executor.ownerInstanceId e) worker

/-! ## Row CF3 — h1 default queue, busy and cancelled waiter -/

def runCF3 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateOne ← Gate.new
  let gateHold2 ← Gate.new
  let seenOne ← Signal.new
  let seenHold2 ← Signal.new
  let startedTwo ← Signal.new
  let startedThree ← Signal.new
  let startedCancel ← Signal.new
  let startedOther ← Signal.new
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/one" => do
        Signal.resolve seenOne clientPush
        pure (mkReply "200 OK" [] "one".toUTF8 (gateBeforeHead := some gateOne))
    | "/hold2" => do
        Signal.resolve seenHold2 clientPush
        pure (mkReply "200 OK" [] "hold2".toUTF8 (gateBeforeHead := some gateHold2))
    | "/two" => pure (mkReply "200 OK" [] "two".toUTF8)
    | "/three" => pure (mkReply "200 OK" [] "three".toUTF8)
    | "/other" => pure (mkReply "200 OK" [] "other".toUTF8)
    | "/later" => pure (mkReply "200 OK" [] "later".toUTF8)
    | path =>
        pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer clientPush handler "CF3" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port (maxConnections := 1) (pendingLimit := 2)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let sOut ← TransportLeanin.Client.Standalone.new e config controls
      match sOut with
      | .error err =>
          let _ ← noteFailures failRef [s!"Standalone.new returned error {reprStr err}"]
          pure ()
      | .ok s => do
          let firstTask ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Standalone.run s (getRequest port "/one"))
          let _ ← Signal.await seenOne
          let acceptsOne ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsOne == 1 then [] else [s!"while first held expected accepts 1, got {acceptsOne}"])
          let secondTask ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedTwo clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/two"))
          let _ ← Signal.await startedTwo
          let thirdTask ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedThree clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/three"))
          let _ ← Signal.await startedThree
          let requestsHeld ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let acceptsHeld ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if pathsOf requestsHeld == ["/one"] then []
              else [s!"while first held and two queued expected only /one request, got {pathsOf requestsHeld}"])
             ++ (if acceptsHeld == 1 then []
                 else [s!"while first held and two queued expected accepts 1, got {acceptsHeld}"]))
          let fourthOutcome ← TransportLeanin.Client.Standalone.run s (getRequest port "/four")
          let _ ← noteFailures failRef
            (expectRunFailure "fourth concurrent request" isBusyFailure
              "Failure.transport (Error.busy _)" fourthOutcome)
          let _ ← LeanIn.Task.Async.ofIO (peer.release gateOne)
          let firstOutcome ← LeanIn.Task.Async.await firstTask
          let secondOutcome ← LeanIn.Task.Async.await secondTask
          let thirdOutcome ← LeanIn.Task.Async.await thirdTask
          let _ ← noteFailures failRef (expectOkOutcome "first request" 200 "one" [] firstOutcome)
          let _ ← noteFailures failRef (expectOkOutcome "second request" 200 "two" [] secondOutcome)
          let _ ← noteFailures failRef (expectOkOutcome "third request" 200 "three" [] thirdOutcome)
          let hold2Task ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Standalone.run s (getRequest port "/hold2"))
          let _ ← Signal.await seenHold2
          let cancelTask ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedCancel clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/cancel"))
          let _ ← Signal.await startedCancel
          let otherTask ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedOther clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/other"))
          let _ ← Signal.await startedOther
          let sentinel : Except (Http.Session.Failure TransportLeanin.Client.Error) Response :=
            .error (.transport (.busy "cancelled-by-check"))
          let _ ← LeanIn.Task.Async.ofIO
            (LeanIn.Task.Task.cancel cancelTask clientPush sentinel)
          let cancelOutcome ← LeanIn.Task.Async.await cancelTask
          let _ ← noteFailures failRef
            (match cancelOutcome with
             | .error (.transport (.busy _)) => []
             | _ => ["the cancelled queued task did not settle with the harness cancellation value"])
          let _ ← LeanIn.Task.Async.ofIO (peer.release gateHold2)
          let hold2Outcome ← LeanIn.Task.Async.await hold2Task
          let otherOutcome ← LeanIn.Task.Async.await otherTask
          let _ ← noteFailures failRef
            (expectOkOutcome "held second-phase request" 200 "hold2" [] hold2Outcome)
          let _ ← noteFailures failRef
            (expectOkOutcome "later queued request" 200 "other" [] otherOutcome)
          let laterOutcome ← TransportLeanin.Client.Standalone.run s (getRequest port "/later")
          let _ ← noteFailures failRef
            (expectOkOutcome "later request" 200 "later" [] laterOutcome)
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let requests ← peer.requestsSnapshot
    let accepts ← peer.acceptsCount
    let paths := pathsOf requests
    let expectedPaths := ["/one", "/two", "/three", "/hold2", "/other", "/later"]
    let allConn0 := requests.toList.all (fun request => request.connId == 0)
    let mut failures := driverFailures
    if accepts != 1 then
      failures := failures ++ [s!"expected exactly 1 accepted connection, got {accepts}"]
    if paths != expectedPaths then
      failures := failures ++ [s!"expected request paths {expectedPaths}, got {paths}"]
    if !allConn0 then
      failures := failures ++
        [s!"expected every request on the single connection 0, got {requests.toList.map (fun r => (r.path, r.connId))}"]
    pure failures

/-! ## Row CF4 — h1 lazy growth, reuse and close -/

def runCF4 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateA ← Gate.new
  let gateB ← Gate.new
  let seenA ← Signal.new
  let seenB ← Signal.new
  let startedC ← Signal.new
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/a" => do
        Signal.resolve seenA clientPush
        pure (mkReply "200 OK" [] "a".toUTF8 (gateBeforeHead := some gateA))
    | "/b" => do
        Signal.resolve seenB clientPush
        pure (mkReply "200 OK" [] "b".toUTF8 (gateBeforeHead := some gateB))
    | "/c" => pure (mkReply "200 OK" [] "c".toUTF8)
    | "/d" => pure (mkReply "200 OK" [] "d".toUTF8)
    | path =>
        pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer clientPush handler "CF4" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port (maxConnections := 2) (pendingLimit := 64)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let sOut ← TransportLeanin.Client.Standalone.new e config controls
      match sOut with
      | .error err =>
          let _ ← noteFailures failRef [s!"Standalone.new returned error {reprStr err}"]
          pure ()
      | .ok s => do
          let acceptsNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let requestsNew ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsNew == 0 then []
              else [s!"Standalone.new expected accepts 0, got {acceptsNew}"])
             ++ (if requestsNew.isEmpty then []
                 else [s!"Standalone.new expected no requests, got {pathsOf requestsNew}"]))
          let taskA ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Standalone.run s (getRequest port "/a"))
          let _ ← Signal.await seenA
          let acceptsOne ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let pathsOne ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsOne == 1 then []
              else [s!"after first request expected accepts 1, got {acceptsOne}"])
             ++ (if pathsOf pathsOne == ["/a"] then []
                 else [s!"after first request expected paths [/a], got {pathsOf pathsOne}"]))
          let taskB ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Standalone.run s (getRequest port "/b"))
          let _ ← Signal.await seenB
          let acceptsTwo ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let pathsTwo ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsTwo == 2 then []
              else [s!"after second concurrent request expected accepts 2, got {acceptsTwo}"])
             ++ (if pathsOf pathsTwo == ["/a", "/b"] then []
                 else [s!"after second concurrent request expected paths [/a, /b], got {pathsOf pathsTwo}"]))
          let taskC ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedC clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/c"))
          let _ ← Signal.await startedC
          let acceptsThree ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let pathsThree ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsThree == 2 then []
              else [s!"while both connections held expected accepts 2, got {acceptsThree}"])
             ++ (if pathsOf pathsThree == ["/a", "/b"] then []
                 else [s!"while both connections held expected queued /c not sent, got {pathsOf pathsThree}"]))
          let _ ← LeanIn.Task.Async.ofIO (peer.release gateA)
          let _ ← LeanIn.Task.Async.ofIO (peer.release gateB)
          let aOutcome ← LeanIn.Task.Async.await taskA
          let bOutcome ← LeanIn.Task.Async.await taskB
          let cOutcome ← LeanIn.Task.Async.await taskC
          let _ ← noteFailures failRef (expectOkOutcome "first connection request" 200 "a" [] aOutcome)
          let _ ← noteFailures failRef (expectOkOutcome "second connection request" 200 "b" [] bOutcome)
          let _ ← noteFailures failRef (expectOkOutcome "queued third request" 200 "c" [] cOutcome)
          let acceptsIdle ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsIdle == 2 then [] else [s!"idle client expected accepts still 2, got {acceptsIdle}"])
          let dOutcome ← TransportLeanin.Client.Standalone.run s (getRequest port "/d")
          let _ ← noteFailures failRef (expectOkOutcome "later reused request" 200 "d" [] dOutcome)
          let acceptsAfterD ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let requestsAfterD ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsAfterD == 2 then []
              else [s!"later request expected accepts still 2, got {acceptsAfterD}"])
             ++ (match connOfPath? requestsAfterD "/d" with
                 | some connId =>
                     if connId == 0 || connId == 1 then []
                     else [s!"later request expected reuse of connection 0 or 1, got {connId}"]
                 | none => ["later request was not recorded by the peer"]))
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"Standalone.close returned error {reprStr err}"])
          let _ ← Peer.awaitCloses peer 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let requests ← peer.requestsSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let paths := pathsOf requests
    let expectedPaths := ["/a", "/b", "/c", "/d"]
    let mut failures := driverFailures
    if accepts != 2 then
      failures := failures ++ [s!"expected exactly 2 accepted connections, got {accepts}"]
    if paths != expectedPaths then
      failures := failures ++ [s!"expected request paths {expectedPaths}, got {paths}"]
    if !(closes.contains 0) || !(closes.contains 1) then
      failures := failures ++ [s!"expected the peer to observe both connection ends 0 and 1, got {closes.toList}"]
    pure failures

/-! ## Row CF5 — h1 backpressure, body bound and stream laziness -/

def runCF5 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateHold ← Gate.new
  let gateBody ← Gate.new
  let seenHold ← Signal.new
  let startedAfter ← Signal.new
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/hold" => do
        Signal.resolve seenHold clientPush
        pure (mkReply "200 OK" [] "hold".toUTF8 (gateBeforeHead := some gateHold))
    | "/after" => pure (mkReply "200 OK" [] "after".toUTF8)
    | "/too-big" => pure (mkReply "200 OK" [] "0123456789ab".toUTF8)
    | "/control" => pure (mkReply "200 OK" [("x-peer", "control")] "ok".toUTF8)
    | "/stream" => pure (mkReply "200 OK" [("x-peer", "stream")] "body".toUTF8
        (gateBeforeBody := some gateBody))
    | path => pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer clientPush handler "CF5" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port (maxConnections := 1) (pendingLimit := 64)
      (maxBodyBytes := 5)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let sOut ← TransportLeanin.Client.Standalone.new e config controls
      match sOut with
      | .error err =>
          let _ ← noteFailures failRef [s!"Standalone.new returned error {reprStr err}"]
          pure ()
      | .ok s => do
          let duplexOut ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/duplex") .duplex
          let _ ← noteFailures failRef
            (expectStreamFailure "duplex openStream" (isStreamUnsupported .duplex)
              ".refusal (.unsupportedKind .duplex)" duplexOut)
          let subOut ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/subscription") .subscription
          let _ ← noteFailures failRef
            (expectStreamFailure "subscription openStream" (isStreamUnsupported .subscription)
              ".refusal (.unsupportedKind .subscription)" subOut)
          let acceptsRefused ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let requestsRefused ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsRefused == 0 then []
              else [s!"unsupported kinds expected accepts 0, got {acceptsRefused}"])
             ++ (if requestsRefused.isEmpty then []
                 else [s!"unsupported kinds expected no requests, got {pathsOf requestsRefused}"]))
          let holdTask ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Standalone.run s (getRequest port "/hold"))
          let _ ← Signal.await seenHold
          let afterTask ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedAfter clientPush)
            TransportLeanin.Client.Standalone.run s (getRequest port "/after"))
          let _ ← Signal.await startedAfter
          let requestsHeld ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let acceptsHeld ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if pathsOf requestsHeld == ["/hold"] then []
              else [s!"queued request expected no bytes while first held, got {pathsOf requestsHeld}"])
             ++ (if acceptsHeld == 1 then []
                 else [s!"while first held expected accepts 1, got {acceptsHeld}"]))
          let _ ← LeanIn.Task.Async.ofIO (peer.release gateHold)
          let holdOutcome ← LeanIn.Task.Async.await holdTask
          let afterOutcome ← LeanIn.Task.Async.await afterTask
          let _ ← noteFailures failRef
            (expectOkOutcome "backpressure first request" 200 "hold" [] holdOutcome)
          let _ ← noteFailures failRef
            (expectOkOutcome "backpressure queued request" 200 "after" [] afterOutcome)
          let tooBigOutcome ← TransportLeanin.Client.Standalone.run s (getRequest port "/too-big")
          let _ ← noteFailures failRef
            (expectRunFailure "over-limit response" (isBodyTooLargeFailure 5)
              "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 5))))"
              tooBigOutcome)
          let _ ← Peer.awaitCloses peer 1
          let closesAfterTooBig ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closesAfterTooBig.contains 0 then []
             else [s!"peer did not observe the over-limit connection close, got {closesAfterTooBig.toList}"])
          let controlOutcome ← TransportLeanin.Client.Standalone.run s (getRequest port "/control")
          let _ ← noteFailures failRef
            (expectOkOutcome "under-limit control" 200 "ok"
              [("content-length", "2"), ("x-peer", "control")] controlOutcome)
          let requestsControl ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let acceptsControl ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsControl == 2 then []
              else [s!"following request expected a fresh connection (accepts 2), got {acceptsControl}"])
             ++ (match connOfPath? requestsControl "/control" with
                 | some connId =>
                     if connId == 1 then []
                     else [s!"following request expected connection 1, got {connId}"]
                 | none => ["the peer did not record the control request"]))
          let streamOut ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/stream") .awaitOnly
          match streamOut with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"await-only openStream expected handle, got error {reprStr failure}"]
              pure ()
          | .ok handle => do
              let idOut ← StreamHandle.streamId? handle
              let _ ← noteFailures failRef (expectStreamIdNone "streamId? on open handle" idOut)
              let nextOut ← StreamHandle.next? handle
              let _ ← noteFailures failRef (expectStreamNextNone "next? on open handle" nextOut)
              let completeOut ← StreamHandle.complete handle
              let _ ← noteFailures failRef (expectStreamOkUnit "complete on open handle" completeOut)
              let requestsBeforeRelease ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let _ ← noteFailures failRef
                (if connOfPath? requestsBeforeRelease "/stream" == some 1 then []
                 else [s!"openStream expected /stream on reused connection 1, got requests {pathsOf requestsBeforeRelease}"])
              let _ ← LeanIn.Task.Async.ofIO (peer.release gateBody)
              let awaitOut ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamOkResponse "owner await" 200 "body"
                  [("content-length", "4"), ("x-peer", "stream")] awaitOut)
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let requests ← peer.requestsSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let paths := pathsOf requests
    let expectedPaths := ["/hold", "/after", "/too-big", "/control", "/stream"]
    let mut failures := driverFailures
    if accepts != 2 then
      failures := failures ++ [s!"expected exactly 2 accepted connections, got {accepts}"]
    if paths != expectedPaths then
      failures := failures ++ [s!"expected request paths {expectedPaths}, got {paths}"]
    if connOfPath? requests "/too-big" != some 0 then
      failures := failures ++
        [s!"expected /too-big on connection 0, got {optText toString (connOfPath? requests "/too-big")}"]
    if connOfPath? requests "/control" != some 1 then
      failures := failures ++
        [s!"expected /control on connection 1, got {optText toString (connOfPath? requests "/control")}"]
    if !(closes.contains 0) then
      failures := failures ++ [s!"expected the peer to observe close of the over-limit connection 0, got {closes.toList}"]
    pure failures

/-! ## Row CF13 — h1 standalone worker binding, no registry, close lifecycle -/

def runCF13 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let token0 := laneTokenAt e 0
  let token1 := laneTokenAt e 1
  let gateActive ← Gate.new
  let seenActive ← Signal.new
  let startedQueued ← Signal.new
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/active" => do
        Signal.resolve seenActive driverPush
        pure (mkReply "200 OK" [] "active".toUTF8 (gateBeforeHead := some gateActive))
    | "/owner" => pure (mkReply "200 OK" [] "owner".toUTF8)
    | "/reuse" => pure (mkReply "200 OK" [] "reuse".toUTF8)
    | "/second" => pure (mkReply "200 OK" [] "second".toUTF8)
    | path =>
        pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer driverPush handler "CF13" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port (maxConnections := 1) (pendingLimit := 2)
    let failRef ← Std.Mutex.new ([] : List String)
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async Unit := do
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let sRes ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
          match sRes with
          | .error msg =>
              let _ ← noteFailures failRef [s!"worker-0 Standalone.new: {msg}"]
          | .ok (.error err) =>
              let _ ← noteFailures failRef
                [s!"worker-0 Standalone.new returned error {reprStr err}"]
          | .ok (.ok s) => do
              let acceptsNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsNew == 0 then []
                 else [s!"Standalone.new expected accepts 0, got {acceptsNew}"])
              let ownerRes ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.run s (getRequest port "/owner")))
              let _ ← checkCall failRef "worker-0 run" ownerRes
                (fun outcome => expectOkOutcome "worker-0 run" 200 "owner" [] outcome)
              let requests1 ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let accepts1 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                ((if accepts1 == 1 then [] else [s!"worker-0 run expected accepts 1, got {accepts1}"])
                 ++ (if pathsOf requests1 == ["/owner"] then []
                     else [s!"worker-0 run expected paths [/owner], got {pathsOf requests1}"]))
              let wrongRun ← callOnWorker e 1
                (pinnedAsync (TransportLeanin.Client.Standalone.run s (getRequest port "/wrong")))
              let _ ← checkCall failRef "worker-1 run" wrongRun
                (fun outcome => expectRunFailure "worker-1 run" (isWrongWorkerFailure token0 token1)
                  "Failure.transport (Error.wrongWorker token0 token1)" outcome)
              let wrongOpen ← callOnWorker e 1
                (pinnedAsync (TransportLeanin.Client.Standalone.openStream s
                  (getRequest port "/wrong")))
              let _ ← checkCall failRef "worker-1 openStream" wrongOpen
                (fun outcome => expectStreamFailure "worker-1 openStream" isStreamWrongWorker
                  ".refusal .wrongWorker" outcome)
              let wrongClose ← callOnWorker e 1
                (pinnedAsync (TransportLeanin.Client.Standalone.close s))
              let _ ← checkCall failRef "worker-1 close" wrongClose
                (fun outcome => expectCloseFailure "worker-1 close"
                  (isWrongWorkerError token0 token1) ".wrongWorker token0 token1" outcome)
              let requestsWrong ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let acceptsWrong ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let closesWrong ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                ((if acceptsWrong == 1 then []
                  else [s!"wrong-worker refusals expected accepts 1, got {acceptsWrong}"])
                 ++ (if pathsOf requestsWrong == ["/owner"] then []
                     else [s!"wrong-worker refusals expected paths [/owner], got {pathsOf requestsWrong}"])
                 ++ (if closesWrong.isEmpty then []
                     else [s!"wrong-worker refusals expected no close, got {closesWrong.toList}"]))
              let e2Cell ← LeanIn.Task.Async.ofIO
                (LeanIn.Task.Join.new (α := Except TransportLeanin.Client.Error
                  TransportLeanin.Client.Standalone))
              let e2Action : LeanIn.Task.Async Unit := do
                let res ← TransportLeanin.Client.Standalone.new e config controls
                LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst e2Cell driverPush res)
              let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.Spawn.spawn e2 .normal e2Action)
              let e2Res ← awaitJoinCell e2Cell
              let _ ← noteFailures failRef
                (match e2Res with
                 | .error .wrongExecutor => []
                 | .error err => [s!"foreign-executor Standalone.new expected .error .wrongExecutor, got .error {reprStr err}"]
                 | .ok _ => ["foreign-executor Standalone.new expected .error .wrongExecutor, got .ok"])
              let newUnbound ← LeanIn.Task.Async.ofIO
                (runStepCapture (TransportLeanin.Client.Standalone.new e config controls) unboundCtx)
              let _ ← checkStep failRef "unbound Standalone.new" newUnbound
                (fun outcome => match outcome with
                  | .error .unboundContext => []
                  | .error err => [s!"unbound Standalone.new expected .error .unboundContext, got .error {reprStr err}"]
                  | .ok _ => ["unbound Standalone.new expected .error .unboundContext, got .ok"])
              let runUnbound ← LeanIn.Task.Async.ofIO
                (runStepCapture (TransportLeanin.Client.Standalone.run s (getRequest port "/unbound")) unboundCtx)
              let _ ← checkStep failRef "unbound Standalone.run" runUnbound
                (fun outcome => expectRunFailure "unbound Standalone.run" isUnboundFailure
                  "Failure.transport (Error.unboundContext)" outcome)
              let openUnbound ← LeanIn.Task.Async.ofIO
                (runStepCapture (TransportLeanin.Client.Standalone.openStream s
                  (getRequest port "/unbound")) unboundCtx)
              let _ ← checkStep failRef "unbound Standalone.openStream" openUnbound
                (fun outcome => expectStreamFailure "unbound Standalone.openStream" isStreamUnbound
                  ".refusal .unboundContext" outcome)
              let closeUnbound ← LeanIn.Task.Async.ofIO
                (runStepCapture (TransportLeanin.Client.Standalone.close s) unboundCtx)
              let _ ← checkStep failRef "unbound Standalone.close" closeUnbound
                (fun outcome => match outcome with
                  | .error .unboundContext => []
                  | .error err => [s!"unbound Standalone.close expected .error .unboundContext, got .error {reprStr err}"]
                  | .ok _ => ["unbound Standalone.close expected .error .unboundContext, got .ok"])
              let reuseRes ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.run s (getRequest port "/reuse")))
              let _ ← checkCall failRef "worker-0 reuse run" reuseRes
                (fun outcome => expectOkOutcome "worker-0 reuse run" 200 "reuse" [] outcome)
              let requestsReuse ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let acceptsReuse ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let closesReuse ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                ((if acceptsReuse == 1 then []
                  else [s!"wrong-worker close must leave owner connection open: expected accepts 1, got {acceptsReuse}"])
                 ++ (if connOfPath? requestsReuse "/reuse" == some 0 then []
                     else [s!"expected /reuse on connection 0, got requests {pathsOf requestsReuse}"])
                 ++ (if closesReuse.isEmpty then []
                     else [s!"wrong-worker close expected no close, got {closesReuse.toList}"]))
              let s2Res ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
              match s2Res with
              | .error msg => do
                  noteFailures failRef [s!"second standalone new: {msg}"]
              | .ok (.error err) => do
                  noteFailures failRef [s!"second standalone new returned error {reprStr err}"]
              | .ok (.ok s2) => do
                  let secondRun ← callOnWorker e 0
                    (pinnedAsync (TransportLeanin.Client.Standalone.run s2 (getRequest port "/second")))
                  let _ ← checkCall failRef "second standalone run" secondRun
                    (fun outcome => expectOkOutcome "second standalone run" 200 "second" [] outcome)
                  let requestsSecond ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  let acceptsSecond ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if acceptsSecond == 2 then []
                      else [s!"two standalones expected accepts 2 (no registry sharing), got {acceptsSecond}"])
                     ++ (match connOfPath? requestsSecond "/second" with
                         | some connId =>
                             if connId == 1 then []
                             else [s!"second standalone expected separate connection 1, got {connId}"]
                         | none => ["peer did not record /second"]))
                  let s2Close ← callOnWorker e 0
                    (pinnedAsync (TransportLeanin.Client.Standalone.close s2))
                  let _ ← checkCall failRef "second standalone close" s2Close
                    (fun outcome => match outcome with
                      | .ok none => []
                      | .ok (some err) => [s!"second standalone close expected .ok none, got .ok (some {reprStr err})"]
                      | .error err => [s!"second standalone close returned error {reprStr err}"])
                  let _ ← Peer.awaitCloses peer 1
                  let closesS2 ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let _ ← noteFailures failRef
                    (if closesS2.contains 1 then []
                     else [s!"expected peer to observe close of second standalone connection 1, got {closesS2.toList}"])
              let s3Res ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
              match s3Res with
              | .error msg => do
                  noteFailures failRef [s!"third standalone new: {msg}"]
              | .ok (.error err) => do
                  noteFailures failRef [s!"third standalone new returned error {reprStr err}"]
              | .ok (.ok s3) => do
                  let activeBody := pinnedAsync
                    (TransportLeanin.Client.Standalone.run s3 (getRequest port "/active"))
                  match ← LeanIn.Runtime.Pinned.startOn e 0 activeBody with
                  | .error refusal =>
                      let _ ← noteFailures failRef [s!"active entry start refused: {reprStr refusal}"]
                  | .ok activeEntry => do
                      let _ ← Signal.await seenActive
                      let queuedBody := pinnedAsync (do
                        let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedQueued driverPush)
                        TransportLeanin.Client.Standalone.run s3 (getRequest port "/queued"))
                      match ← LeanIn.Runtime.Pinned.startOn e 0 queuedBody with
                      | .error refusal =>
                          let _ ← noteFailures failRef [s!"queued entry start refused: {reprStr refusal}"]
                      | .ok queuedEntry => do
                          let _ ← Signal.await startedQueued
                          let activeReqs ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                          let activeAccepts ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                          let _ ← noteFailures failRef
                            ((if activeAccepts == 3 then []
                              else [s!"active and queued requests expected accepts 3, got {activeAccepts}"])
                             ++ (if pathsOf activeReqs == ["/owner", "/reuse", "/second", "/active"] then []
                                 else [s!"queued request must not reach peer while active held, got {pathsOf activeReqs}"]))
                          let closeBody := pinnedAsync (TransportLeanin.Client.Standalone.close s3)
                          match ← LeanIn.Runtime.Pinned.startOn e 0 closeBody with
                          | .error refusal =>
                              let _ ← noteFailures failRef [s!"close entry start refused: {reprStr refusal}"]
                          | .ok closeEntry => do
                              let queuedSettlement ← LeanIn.Runtime.PinnedEntry.await queuedEntry
                              let _ ← noteFailures failRef
                                (match queuedSettlement with
                                 | .completed outcome =>
                                     expectRunFailure "queued request during close" isClosingFailure
                                       "Failure.transport (Error.closing)" outcome
                                 | .failed cause => [s!"queued entry failed: {cause}"]
                                 | .cancelled cause => [s!"queued entry cancelled: {cause}"]
                                 | .laneStopped => ["queued entry settled laneStopped"])
                              let _ ← LeanIn.Task.Async.ofIO (peer.release gateActive)
                              let activeSettlement ← LeanIn.Runtime.PinnedEntry.await activeEntry
                              let _ ← noteFailures failRef
                                (match activeSettlement with
                                 | .completed outcome =>
                                     expectOkOutcome "active request drained by close" 200 "active" [] outcome
                                 | .failed cause => [s!"active entry failed: {cause}"]
                                 | .cancelled cause => [s!"active entry cancelled: {cause}"]
                                 | .laneStopped => ["active entry settled laneStopped"])
                              let closeSettlement ← LeanIn.Runtime.PinnedEntry.await closeEntry
                              let _ ← noteFailures failRef
                                (match closeSettlement with
                                 | .completed outcome =>
                                     match outcome with
                                     | .ok none => []
                                     | .ok (some err) => [s!"owner close expected .ok none, got .ok (some {reprStr err})"]
                                     | .error err => [s!"owner close returned error {reprStr err}"]
                                 | .failed cause => [s!"close entry failed: {cause}"]
                                 | .cancelled cause => [s!"close entry cancelled: {cause}"]
                                 | .laneStopped => ["close entry settled laneStopped"])
                              let _ ← Peer.awaitCloses peer 2
                              let closesActive ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                              let _ ← noteFailures failRef
                                (if closesActive.contains 2 then []
                                 else [s!"expected peer to observe close of active connection 2, got {closesActive.toList}"])
                              let secondClose ← callOnWorker e 0
                                (pinnedAsync (TransportLeanin.Client.Standalone.close s3))
                              let _ ← checkCall failRef "second owner close" secondClose
                                (fun outcome => match outcome with
                                  | .ok none => []
                                  | .ok (some err) => [s!"second owner close expected .ok none, got .ok (some {reprStr err})"]
                                  | .error err => [s!"second owner close returned error {reprStr err}"])
                              let closedRun ← callOnWorker e 0
                                (pinnedAsync (TransportLeanin.Client.Standalone.run s3
                                  (getRequest port "/afterclose")))
                              let _ ← checkCall failRef "post-close run" closedRun
                                (fun outcome => expectRunFailure "post-close run" isClosedFailure
                                  "Failure.transport (Error.closed)" outcome)
                              let closedOpen ← callOnWorker e 0
                                (pinnedAsync (TransportLeanin.Client.Standalone.openStream s3
                                  (getRequest port "/afterclose")))
                              let _ ← checkCall failRef "post-close openStream" closedOpen
                                (fun outcome => expectStreamFailure "post-close openStream"
                                  isStreamClosed ".stream (.transport .closed)" outcome)
              let ownerClose ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.close s))
              let _ ← checkCall failRef "owner close" ownerClose
                (fun outcome => match outcome with
                  | .ok none => []
                  | .ok (some err) => [s!"owner close expected .ok none, got .ok (some {reprStr err})"]
                  | .error err => [s!"owner close returned error {reprStr err}"])
              let _ ← Peer.awaitCloses peer 3
              let closesAll ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (if closesAll.contains 0 then []
                 else [s!"expected peer to observe close of main connection 0, got {closesAll.toList}"])
              let ownerClose2 ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.close s))
              let _ ← checkCall failRef "second owner close main" ownerClose2
                (fun outcome => match outcome with
                  | .ok none => []
                  | .ok (some err) => [s!"second main close expected .ok none, got .ok (some {reprStr err})"]
                  | .error err => [s!"second main close returned error {reprStr err}"])
              let postCloseRun ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.run s (getRequest port "/afterclose")))
              let _ ← checkCall failRef "post-close run main" postCloseRun
                (fun outcome => expectRunFailure "post-close run main" isClosedFailure
                  "Failure.transport (Error.closed)" outcome)
              let postCloseOpen ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.openStream s
                  (getRequest port "/afterclose")))
              let _ ← checkCall failRef "post-close openStream main" postCloseOpen
                (fun outcome => expectStreamFailure "post-close openStream main"
                  isStreamClosed ".stream (.transport .closed)" outcome)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let runAll : IO (List String) := do
        LeanIn.Runtime.runFresh e driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let paths := pathsOf requests
        let expectedPaths := ["/owner", "/reuse", "/second", "/active"]
        let mut all := driverFailures
        if accepts != 3 then
          all := all ++ [s!"expected exactly 3 accepted connections, got {accepts}"]
        if paths != expectedPaths then
          all := all ++ [s!"expected request paths {expectedPaths}, got {paths}"]
        if !(closes.contains 0) || !(closes.contains 1) || !(closes.contains 2) then
          all := all ++ [s!"expected closes of connections 0, 1 and 2, got {closes.toList}"]
        pure all
    let failures ←
      try runAll
      catch error => do
        finishCarriers e2Carriers
        finishCarriers worker1Carriers
        throw error
    finishCarriers worker1Carriers
    finishCarriers e2Carriers
    pure failures

/-! ## Row CF14 — owner-bound stream handles, cancellation and body-bound override -/

def runStreamOpOnWorker {α : Type} (e : CheckExecutor) (worker : Nat)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async (Except String α) :=
  callOnWorker e worker (pinnedAsync action)

def runCF14 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let gateLive ← Gate.new
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/live" => pure (mkReply "200 OK" [("x-peer", "live")] "live-body".toUTF8
        (gateBeforeBody := some gateLive))
    | "/live-cancel" => pure (mkReply "200 OK" [] "cancel-body".toUTF8)
    | "/after-cancel" => pure (mkReply "200 OK" [] "after-cancel".toUTF8)
    | "/live-deadline" => pure (mkReply "200 OK" [] "deadline-body".toUTF8)
    | "/after-deadline" => pure (mkReply "200 OK" [] "after-deadline".toUTF8)
    | "/limit" => pure (mkReply "200 OK" [] "123456".toUTF8)
    | path => pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer driverPush handler "CF14" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port
    let failRef ← Std.Mutex.new ([] : List String)
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async Unit := do
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let sRes ← runStreamOpOnWorker e 0 (TransportLeanin.Client.Standalone.new e config controls)
          match sRes with
          | .error msg => let _ ← noteFailures failRef [s!"worker-0 Standalone.new: {msg}"]
          | .ok (.error err) =>
              let _ ← noteFailures failRef [s!"Standalone.new returned error {reprStr err}"]
          | .ok (.ok s) => do
              let liveRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.Standalone.openStream s (getRequest port "/live"))
              match liveRes with
              | .error msg => let _ ← noteFailures failRef [s!"openStream /live: {msg}"]
              | .ok (.error failure) =>
                  let _ ← noteFailures failRef
                    [s!"openStream /live expected handle, got error {reprStr failure}"]
              | .ok (.ok handle) => do
                  -- The handle is live and the peer holds the body gate; every foreign operation
                  -- must be refused without closing the connection or consuming the body.
                  let r1 ← runStreamOpOnWorker e 1 (StreamHandle.streamId? handle)
                  let _ ← checkCall failRef "worker-1 streamId?" r1
                    (fun o => expectStreamIdRefusal "worker-1 streamId?" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let r2 ← runStreamOpOnWorker e 1 (StreamHandle.next? handle)
                  let _ ← checkCall failRef "worker-1 next?" r2
                    (fun o => expectStreamNextRefusal "worker-1 next?" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let r3 ← runStreamOpOnWorker e 1 (StreamHandle.await handle)
                  let _ ← checkCall failRef "worker-1 await" r3
                    (fun o => expectStreamFailure "worker-1 await" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let r4 ← runStreamOpOnWorker e 1 (StreamHandle.complete handle)
                  let _ ← checkCall failRef "worker-1 complete" r4
                    (fun o => expectStreamFailure "worker-1 complete" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let r5 ← runStreamOpOnWorker e 1 (StreamHandle.cancel handle)
                  let _ ← checkCall failRef "worker-1 cancel" r5
                    (fun o => expectStreamFailure "worker-1 cancel" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let r6 ← runStreamOpOnWorker e 1 (StreamHandle.deadline handle)
                  let _ ← checkCall failRef "worker-1 deadline" r6
                    (fun o => expectStreamFailure "worker-1 deadline" isStreamWrongWorker ".refusal .wrongWorker" o)
                  let u1 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.streamId? handle) unboundCtx)
                  let _ ← checkStep failRef "unbound streamId?" u1
                    (fun o => expectStreamIdRefusal "unbound streamId?" isStreamUnbound ".refusal .unboundContext" o)
                  let u2 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.next? handle) unboundCtx)
                  let _ ← checkStep failRef "unbound next?" u2
                    (fun o => expectStreamNextRefusal "unbound next?" isStreamUnbound ".refusal .unboundContext" o)
                  let u3 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.await handle) unboundCtx)
                  let _ ← checkStep failRef "unbound await" u3
                    (fun o => expectStreamFailure "unbound await" isStreamUnbound ".refusal .unboundContext" o)
                  let u4 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.complete handle) unboundCtx)
                  let _ ← checkStep failRef "unbound complete" u4
                    (fun o => expectStreamFailure "unbound complete" isStreamUnbound ".refusal .unboundContext" o)
                  let u5 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.cancel handle) unboundCtx)
                  let _ ← checkStep failRef "unbound cancel" u5
                    (fun o => expectStreamFailure "unbound cancel" isStreamUnbound ".refusal .unboundContext" o)
                  let u6 ← LeanIn.Task.Async.ofIO
                    (runStepCapture (StreamHandle.deadline handle) unboundCtx)
                  let _ ← checkStep failRef "unbound deadline" u6
                    (fun o => expectStreamFailure "unbound deadline" isStreamUnbound ".refusal .unboundContext" o)
                  let f1 ← runOnForeignExecutor e2 driverPush (StreamHandle.streamId? handle)
                  let _ ← noteFailures failRef
                    (expectStreamIdRefusal "foreign-executor streamId?" isStreamWrongWorker
                      ".refusal .wrongWorker" f1)
                  let f2 ← runOnForeignExecutor e2 driverPush (StreamHandle.next? handle)
                  let _ ← noteFailures failRef
                    (expectStreamNextRefusal "foreign-executor next?" isStreamWrongWorker
                      ".refusal .wrongWorker" f2)
                  let f3 ← runOnForeignExecutor e2 driverPush (StreamHandle.await handle)
                  let _ ← noteFailures failRef
                    (expectStreamFailure "foreign-executor await" isStreamWrongWorker
                      ".refusal .wrongWorker" f3)
                  let f4 ← runOnForeignExecutor e2 driverPush (StreamHandle.complete handle)
                  let _ ← noteFailures failRef
                    (expectStreamFailure "foreign-executor complete" isStreamWrongWorker
                      ".refusal .wrongWorker" f4)
                  let f5 ← runOnForeignExecutor e2 driverPush (StreamHandle.cancel handle)
                  let _ ← noteFailures failRef
                    (expectStreamFailure "foreign-executor cancel" isStreamWrongWorker
                      ".refusal .wrongWorker" f5)
                  let f6 ← runOnForeignExecutor e2 driverPush (StreamHandle.deadline handle)
                  let _ ← noteFailures failRef
                    (expectStreamFailure "foreign-executor deadline" isStreamWrongWorker
                      ".refusal .wrongWorker" f6)
                  let requestsRefused ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  let acceptsRefused ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let closesRefused ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let _ ← noteFailures failRef
                    ((if acceptsRefused == 1 then []
                      else [s!"refused handle operations expected accepts 1, got {acceptsRefused}"])
                     ++ (if pathsOf requestsRefused == ["/live"] then []
                         else [s!"refused handle operations expected only /live, got {pathsOf requestsRefused}"])
                     ++ (if closesRefused.isEmpty then []
                         else [s!"refused handle operations expected no close, got {closesRefused.toList}"]))
                  let idOwner ← runStreamOpOnWorker e 0 (StreamHandle.streamId? handle)
                  let _ ← checkCall failRef "owner streamId?" idOwner
                    (fun o => expectStreamIdNone "owner streamId?" o)
                  let nextOwner ← runStreamOpOnWorker e 0 (StreamHandle.next? handle)
                  let _ ← checkCall failRef "owner next?" nextOwner
                    (fun o => expectStreamNextNone "owner next?" o)
                  let completeOwner ← runStreamOpOnWorker e 0 (StreamHandle.complete handle)
                  let _ ← checkCall failRef "owner complete" completeOwner
                    (fun o => expectStreamOkUnit "owner complete" o)
                  let _ ← LeanIn.Task.Async.ofIO (peer.release gateLive)
                  let awaitFirst ← runStreamOpOnWorker e 0 (StreamHandle.await handle)
                  let _ ← checkCall failRef "owner await" awaitFirst
                    (fun o => expectStreamOkResponse "owner await" 200 "live-body"
                      [("content-length", "9"), ("x-peer", "live")] o)
                  let cachedBody ← match awaitFirst with
                    | .ok (.ok response) => pure (some response)
                    | _ => pure (none : Option Response)
                  let awaitSecond ← runStreamOpOnWorker e 0 (StreamHandle.await handle)
                  let _ ← checkCall failRef "second owner await" awaitSecond
                    (fun o => expectStreamOkResponse "second owner await" 200 "live-body"
                      [("content-length", "9"), ("x-peer", "live")] o)
                  match cachedBody, awaitSecond with
                  | some firstResponse, .ok (.ok secondResponse) =>
                      let same := firstResponse.status.code == secondResponse.status.code &&
                        firstResponse.headers == secondResponse.headers &&
                        firstResponse.body == secondResponse.body
                      let _ ← noteFailures failRef
                        (if same then [] else ["second await did not return the cached terminal response"])
                  | _, _ => pure ()
                  -- Cancel a live handle, observe the connection close and the pool slot release.
                  let cancelOut ← runStreamOpOnWorker e 0
                    (TransportLeanin.Client.Standalone.openStream s (getRequest port "/live-cancel"))
                  match cancelOut with
                  | .error msg => let _ ← noteFailures failRef [s!"openStream /live-cancel: {msg}"]
                  | .ok (.error failure) =>
                      let _ ← noteFailures failRef
                        [s!"openStream /live-cancel expected handle, got error {reprStr failure}"]
                  | .ok (.ok handle2) => do
                      let cancelRes ← runStreamOpOnWorker e 0 (StreamHandle.cancel handle2)
                      let _ ← checkCall failRef "owner cancel" cancelRes
                        (fun o => match o with
                          | .ok () => []
                          | .error failure => [s!"owner cancel expected .ok (), got error {reprStr failure}"])
                      let _ ← Peer.awaitCloses peer 1
                      let closesCancel ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesCancel.contains 0 then []
                         else [s!"cancel expected peer to observe close of connection 0, got {closesCancel.toList}"])
                  let afterCancel ← runStreamOpOnWorker e 0
                    (TransportLeanin.Client.Standalone.run s (getRequest port "/after-cancel"))
                  let _ ← checkCall failRef "after cancelled stream" afterCancel
                    (fun o => expectOkOutcome "after cancelled stream" 200 "after-cancel" [] o)
                  let requestsAfterCancel ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  let acceptsAfterCancel ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if acceptsAfterCancel == 2 then []
                      else [s!"after cancelled stream expected a fresh connection (accepts 2), got {acceptsAfterCancel}"])
                     ++ (match connOfPath? requestsAfterCancel "/after-cancel" with
                         | some connId =>
                             if connId == 1 then []
                             else [s!"after cancelled stream expected connection 1, got {connId}"]
                         | none => ["peer did not record /after-cancel"]))
                  -- Deadline on a live handle behaves the same way.
                  let deadlineOut ← runStreamOpOnWorker e 0
                    (TransportLeanin.Client.Standalone.openStream s (getRequest port "/live-deadline"))
                  match deadlineOut with
                  | .error msg => let _ ← noteFailures failRef [s!"openStream /live-deadline: {msg}"]
                  | .ok (.error failure) =>
                      let _ ← noteFailures failRef
                        [s!"openStream /live-deadline expected handle, got error {reprStr failure}"]
                  | .ok (.ok handle4) => do
                      let deadlineRes ← runStreamOpOnWorker e 0 (StreamHandle.deadline handle4)
                      let _ ← checkCall failRef "owner deadline" deadlineRes
                        (fun o => match o with
                          | .ok () => []
                          | .error failure => [s!"owner deadline expected .ok (), got error {reprStr failure}"])
                      let _ ← Peer.awaitCloses peer 2
                      let closesDeadline ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesDeadline.contains 1 then []
                         else [s!"deadline expected peer to observe close of connection 1, got {closesDeadline.toList}"])
                  let afterDeadline ← runStreamOpOnWorker e 0
                    (TransportLeanin.Client.Standalone.run s (getRequest port "/after-deadline"))
                  let _ ← checkCall failRef "after deadline stream" afterDeadline
                    (fun o => expectOkOutcome "after deadline stream" 200 "after-deadline" [] o)
                  let requestsAfterDeadline ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  let acceptsAfterDeadline ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if acceptsAfterDeadline == 3 then []
                      else [s!"after deadline stream expected a fresh connection (accepts 3), got {acceptsAfterDeadline}"])
                     ++ (match connOfPath? requestsAfterDeadline "/after-deadline" with
                         | some connId =>
                             if connId == 2 then []
                             else [s!"after deadline stream expected connection 2, got {connId}"]
                         | none => ["peer did not record /after-deadline"]))
                  -- Per-call body-bound override on await.
                  let limitOut ← runStreamOpOnWorker e 0
                    (TransportLeanin.Client.Standalone.openStream s (getRequest port "/limit")
                      (options := { maxBodyBytes := some 4 }))
                  match limitOut with
                  | .error msg => let _ ← noteFailures failRef [s!"openStream /limit: {msg}"]
                  | .ok (.error failure) =>
                      let _ ← noteFailures failRef
                        [s!"openStream /limit expected handle, got error {reprStr failure}"]
                  | .ok (.ok handle5) => do
                      let limitAwait ← runStreamOpOnWorker e 0 (StreamHandle.await handle5)
                      let _ ← checkCall failRef "overridden body bound await" limitAwait
                        (fun o => expectStreamFailure "overridden body bound await"
                          (isStreamBodyTooLarge 4) "bodyTooLarge 4" o)
                      let _ ← Peer.awaitCloses peer 3
                      let closesLimit ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesLimit.contains 2 then []
                         else [s!"over-limit stream expected peer to observe close of connection 2, got {closesLimit.toList}"])
                  let closeOut ← runStreamOpOnWorker e 0 (TransportLeanin.Client.Standalone.close s)
                  let _ ← checkCall failRef "owner close" closeOut
                    (fun outcome => match outcome with
                      | .ok none => []
                      | .ok (some err) => [s!"owner close expected .ok none, got .ok (some {reprStr err})"]
                      | .error err => [s!"owner close returned error {reprStr err}"])
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let runAll : IO (List String) := do
        LeanIn.Runtime.runFresh e driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let paths := pathsOf requests
        let expectedPaths := ["/live", "/live-cancel", "/after-cancel",
          "/live-deadline", "/after-deadline", "/limit"]
        let mut all := driverFailures
        if accepts != 3 then
          all := all ++ [s!"expected exactly 3 accepted connections, got {accepts}"]
        if paths != expectedPaths then
          all := all ++ [s!"expected request paths {expectedPaths}, got {paths}"]
        if !(closes.contains 0) || !(closes.contains 1) || !(closes.contains 2) then
          all := all ++ [s!"expected closes of connections 0, 1 and 2, got {closes.toList}"]
        pure all
    let failures ←
      try runAll
      catch error => do
        finishCarriers e2Carriers
        finishCarriers worker1Carriers
        throw error
    finishCarriers worker1Carriers
    finishCarriers e2Carriers
    pure failures

/-! ## Row CF16 — P252 owner observation and standalone lifecycle across workers -/

structure WorkerObservation where
  worker : Nat
  lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  workerObs? : Option Nat
  standalone : Option TransportLeanin.Client.Standalone
  runOutcome : Option (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)
  newError : Option TransportLeanin.Client.Error

def runCF16 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let token := LeanIn.Sched.Executor.ownerToken e
  let e2Token := LeanIn.Sched.Executor.ownerToken e2
  let handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/w0" => pure (mkReply "200 OK" [("x-worker", "0")] "worker-0".toUTF8)
    | "/w1" => pure (mkReply "200 OK" [("x-worker", "1")] "worker-1".toUTF8)
    | path => pure (mkReply "200 OK" [("x-peer", path)] path.toUTF8)
  withPeer driverPush handler "CF16" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfig port
    let failRef ← Std.Mutex.new ([] : List String)
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async Unit := do
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let workerBody (w : Nat) (path : String) : LeanIn.Runtime.Pinned WorkerObservation := do
            let lane? ← pinnedAsync LeanIn.Task.Async.currentOwnerLane?
            let workerObs? ← pinnedAsync LeanIn.Task.Async.worker?
            let newRes ← pinnedAsync
              (TransportLeanin.Client.Standalone.new e config controls)
            match newRes with
            | .error err =>
                pure { worker := w, lane? := lane?, workerObs? := workerObs?,
                       standalone := none, runOutcome := none, newError := some err }
            | .ok s => do
                let runOutcome ← pinnedAsync
                  (TransportLeanin.Client.Standalone.run s (getRequest port path))
                pure { worker := w, lane? := lane?, workerObs? := workerObs?,
                       standalone := some s, runOutcome := some runOutcome, newError := none }
          let startObs (w : Nat) (path : String) :=
            LeanIn.Runtime.Pinned.startOn e w (workerBody w path)
          let obs0Start ← startObs 0 "/w0"
          let obs1Start ← startObs 1 "/w1"
          let obs0? ← match obs0Start with
            | .error refusal =>
                let _ ← noteFailures failRef [s!"worker-0 entry start refused: {reprStr refusal}"]
                pure (none : Option WorkerObservation)
            | .ok entry =>
                match ← LeanIn.Runtime.PinnedEntry.await entry with
                | .completed value => pure (some value)
                | .failed cause =>
                    let _ ← noteFailures failRef [s!"worker-0 entry failed: {cause}"]
                    pure none
                | .cancelled cause =>
                    let _ ← noteFailures failRef [s!"worker-0 entry cancelled: {cause}"]
                    pure none
                | .laneStopped =>
                    let _ ← noteFailures failRef ["worker-0 entry settled laneStopped"]
                    pure none
          let obs1? ← match obs1Start with
            | .error refusal =>
                let _ ← noteFailures failRef [s!"worker-1 entry start refused: {reprStr refusal}"]
                pure (none : Option WorkerObservation)
            | .ok entry =>
                match ← LeanIn.Runtime.PinnedEntry.await entry with
                | .completed value => pure (some value)
                | .failed cause =>
                    let _ ← noteFailures failRef [s!"worker-1 entry failed: {cause}"]
                    pure none
                | .cancelled cause =>
                    let _ ← noteFailures failRef [s!"worker-1 entry cancelled: {cause}"]
                    pure none
                | .laneStopped =>
                    let _ ← noteFailures failRef ["worker-1 entry settled laneStopped"]
                    pure none
          let checkObs (obs? : Option WorkerObservation) : LeanIn.Task.Async Unit := do
            match obs? with
            | none => pure ()
            | some obs => do
                let w := obs.worker
                let _ ← noteFailures failRef
                  ((if laneMatches token obs.lane? w then []
                    else [s!"worker-{w} currentOwnerLane? expected the executor token at worker {w}"])
                   ++ (if obs.workerObs? == some w then []
                       else [s!"worker-{w} worker? expected some {w}, got {optText toString obs.workerObs?}"]))
                match obs.newError with
                | some err =>
                    let _ ← noteFailures failRef
                      [s!"worker-{w} Standalone.new returned error {reprStr err}"]
                    pure ()
                | none => pure ()
                match obs.standalone, obs.runOutcome with
                | some _, some outcome =>
                    let _ ← noteFailures failRef
                      (expectOkOutcome s!"worker-{w} run" 200 s!"worker-{w}"
                        [("x-worker", toString w)] outcome)
                | some _, none =>
                    let _ ← noteFailures failRef [s!"worker-{w} run produced no outcome"]
                | none, _ => pure ()
          checkObs obs0?
          checkObs obs1?
          let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let accepts ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let paths := pathsOf requests
          let _ ← noteFailures failRef
            ((if accepts == 2 then []
              else [s!"two workers' standalones expected 2 accepted connections, got {accepts}"])
             ++ (if paths.length == 2 && paths.contains "/w0" && paths.contains "/w1" then []
                 else [s!"expected requests /w0 and /w1 only, got {paths}"])
             ++ (match connOfPath? requests "/w0", connOfPath? requests "/w1" with
                 | some c0, some c1 =>
                     if c0 != c1 then []
                     else [s!"expected separate peer connections for /w0 and /w1, both on {c0}"]
                 | _, _ => ["peer did not record both /w0 and /w1"]))
          -- Wrong-executor and absent-lane P252 observations.
          let e2Result ← runOnForeignExecutor e2 driverPush (do
            let lane? ← LeanIn.Task.Async.currentOwnerLane?
            let workerObs? ← LeanIn.Task.Async.worker?
            let newRes ← TransportLeanin.Client.Standalone.new e config controls
            pure (lane?, workerObs?, newRes))
          let _ ← noteFailures failRef
            (match e2Result with
             | (lane?, workerObs?, .error .wrongExecutor) =>
                 (if laneMatches e2Token lane? 0 then []
                  else ["foreign executor currentOwnerLane? did not match its own token at worker 0"])
                 ++ (if workerObs? == some 0 then []
                     else [s!"foreign executor worker? expected some 0, got {optText toString workerObs?}"])
             | (_, _, .error err) =>
                 [s!"foreign executor Standalone.new expected .error .wrongExecutor, got .error {reprStr err}"]
             | (_, _, .ok _) =>
                 ["foreign executor Standalone.new expected .error .wrongExecutor, got .ok"])
          let laneUnbound ← LeanIn.Task.Async.ofIO
            (runStepCapture LeanIn.Task.Async.currentOwnerLane? unboundCtx)
          let workerUnbound ← LeanIn.Task.Async.ofIO
            (runStepCapture LeanIn.Task.Async.worker? unboundCtx)
          let newUnbound ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Standalone.new e config controls) unboundCtx)
          let _ ← noteFailures failRef
            ((match laneUnbound with
              | some none => []
              | _ => ["unbound currentOwnerLane? expected some none"])
             ++ (match workerUnbound with
                 | some none => []
                 | _ => ["unbound worker? expected some none"])
             ++ (match newUnbound with
                 | some (.error .unboundContext) => []
                 | some (.error err) => [s!"unbound Standalone.new expected .error .unboundContext, got .error {reprStr err}"]
                 | some (.ok _) => ["unbound Standalone.new expected .error .unboundContext, got .ok"]
                 | none => ["unbound Standalone.new did not complete inline"]))
          -- Owner close, idempotence and post-close typed closed refusals.
          let closeOne (obs? : Option WorkerObservation) : LeanIn.Task.Async Unit := do
            match obs? with
            | none => pure ()
            | some obs =>
                match obs.standalone with
                | none => pure ()
                | some s => do
                    let w := obs.worker
                    let closeRes ← callOnWorker e w
                      (pinnedAsync (TransportLeanin.Client.Standalone.close s))
                    let _ ← checkCall failRef s!"worker-{w} owner close" closeRes
                      (fun outcome => match outcome with
                        | .ok none => []
                        | .ok (some err) => [s!"worker-{w} owner close expected .ok none, got .ok (some {reprStr err})"]
                        | .error err => [s!"worker-{w} owner close returned error {reprStr err}"])
                    let closeAgain ← callOnWorker e w
                      (pinnedAsync (TransportLeanin.Client.Standalone.close s))
                    let _ ← checkCall failRef s!"worker-{w} second close" closeAgain
                      (fun outcome => match outcome with
                        | .ok none => []
                        | .ok (some err) => [s!"worker-{w} second close expected .ok none, got .ok (some {reprStr err})"]
                        | .error err => [s!"worker-{w} second close returned error {reprStr err}"])
                    let closedRun ← callOnWorker e w
                      (pinnedAsync (TransportLeanin.Client.Standalone.run s (getRequest port "/after")))
                    let _ ← checkCall failRef s!"worker-{w} post-close run" closedRun
                      (fun outcome => expectRunFailure s!"worker-{w} post-close run"
                        isClosedFailure "Failure.transport (Error.closed)" outcome)
                    let closedOpen ← callOnWorker e w
                      (pinnedAsync (TransportLeanin.Client.Standalone.openStream s
                        (getRequest port "/after")))
                    let _ ← checkCall failRef s!"worker-{w} post-close openStream" closedOpen
                      (fun outcome => expectStreamFailure s!"worker-{w} post-close openStream"
                        isStreamClosed ".stream (.transport .closed)" outcome)
          closeOne obs0?
          closeOne obs1?
          let _ ← Peer.awaitCloses peer 2
          let requestsAfter ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let acceptsAfter ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let closesAfter ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsAfter == 2 then []
              else [s!"post-close expected accepts still 2, got {acceptsAfter}"])
             ++ (if pathsOf requestsAfter == paths then []
                 else [s!"post-close requests must not reach peer, got {pathsOf requestsAfter}"])
             ++ (if closesAfter.contains 0 && closesAfter.contains 1 then []
                 else [s!"expected peer to observe closes of connections 0 and 1, got {closesAfter.toList}"]))
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let runAll : IO (List String) := do
        LeanIn.Runtime.runFresh e driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let paths := pathsOf requests
        let mut all := driverFailures
        if accepts != 2 then
          all := all ++ [s!"expected exactly 2 accepted connections, got {accepts}"]
        if !(paths.contains "/w0") || !(paths.contains "/w1") || paths.length != 2 then
          all := all ++ [s!"expected only /w0 and /w1 requests, got {paths}"]
        match connOfPath? requests "/w0", connOfPath? requests "/w1" with
        | some c0, some c1 =>
            if c0 == c1 then
              all := all ++ [s!"expected separate connections for /w0 and /w1, both on {c0}"]
        | _, _ => all := all ++ ["peer did not record both /w0 and /w1"]
        if !(closes.contains 0) || !(closes.contains 1) then
          all := all ++ [s!"expected closes of connections 0 and 1, got {closes.toList}"]
        pure all
    let failures ←
      try runAll
      catch error => do
        finishCarriers e2Carriers
        finishCarriers worker1Carriers
        throw error
    finishCarriers worker1Carriers
    finishCarriers e2Carriers
    pure failures

/-! ## Slice 2 — in-process h2c peer scripting

  The h2c peer below is check-owned and in-process on `127.0.0.1` at an ephemeral port. It uses
  the public pure `Http.H2.Codec` for framing, SETTINGS, PING/ACK, WINDOW_UPDATE, GOAWAY,
  RST_STREAM, HEADERS/DATA and HPACK, accepts multiple connections on one listener, records every
  client and server frame (order, stream id, flags, payload bytes, decoded request path) and
  accept/close events, and runs a row-supplied per-frame handler. No fixture file, public network,
  wall-clock sleep or elapsed-time assertion is used; row ordering is through in-process gates
  and join signals, and harness clocks supply drain deadlines. -/

structure H2FrameRecord where
  connId : Nat
  direction : String
  kind : String
  streamId : UInt32
  endStream : Bool := false
  ack : Bool := false
  payload : ByteArray := ByteArray.empty
  path? : Option String := none
  increment? : Option Nat := none
  errorCode? : Option UInt32 := none
  lastStreamId? : Option UInt32 := none

structure H2PeerShared where
  clientPush : LeanIn.Task.Item → BaseIO Unit
  accepts : Std.Mutex Nat
  frames : Std.Mutex (List H2FrameRecord)
  events : Std.Mutex (Array String)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

structure H2ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  shared : H2PeerShared
  buf : IO.Ref ByteArray
  recordFrames : Bool := true
  recordFramesRef : Option (IO.Ref Bool) := none

structure H2Behavior where
  settings : Array Http.H2.Codec.Settings.Setting := #[]
  recordFrames : Bool := true
  recordFramesRef : Option (IO.Ref Bool) := none
  closeBeforeSettings : Bool := false
  closeBeforeSettingsOn : Option (Nat → IO Bool) := none
  preSettingsGate : Option Gate := none
  h1ResponseBody : Option ByteArray := none
  onReady : Option (H2ConnCtx → LeanIn.Task.EAsync IO.Error Unit) := none
  onFrame :
    H2ConnCtx → Http.H2.Codec.Frame → H2FrameRecord →
      LeanIn.Task.EAsync IO.Error Bool

structure H2Peer where
  port : Nat
  shared : H2PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def h2ByteAt (bytes : ByteArray) (index : Nat) : UInt32 :=
  if index < bytes.size then (bytes.get! index).toUInt32 else 0

def h2ReadU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  (h2ByteAt bytes offset <<< 24)
    ||| (h2ByteAt bytes (offset + 1) <<< 16)
    ||| (h2ByteAt bytes (offset + 2) <<< 8)
    ||| h2ByteAt bytes (offset + 3)

def h2U32Bytes (value : UInt32) : ByteArray :=
  ByteArray.mk #[((value >>> 24) &&& 0xff).toUInt8,
    ((value >>> 16) &&& 0xff).toUInt8,
    ((value >>> 8) &&& 0xff).toUInt8,
    (value &&& 0xff).toUInt8]

def h2FrameKind (frame : Http.H2.Codec.Frame) : String :=
  match frame.frameType with
  | .data => "DATA"
  | .headers => "HEADERS"
  | .priority => "PRIORITY"
  | .rstStream => "RST_STREAM"
  | .settings =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "SETTINGS_ACK"
      else "SETTINGS"
  | .pushPromise => "PUSH_PROMISE"
  | .ping =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "PING_ACK"
      else "PING"
  | .goAway => "GOAWAY"
  | .windowUpdate => "WINDOW_UPDATE"
  | .continuation => "CONTINUATION"
  | .unknown code => s!"UNKNOWN {code.toNat}"

def h2HpackPath? (frame : Http.H2.Codec.Frame) : Option String :=
  match Http.H2.Codec.applicationPayload? frame with
  | .error _ => none
  | .ok block =>
      match Http.H2.Codec.Hpack.decodeHeaders
          (Http.H2.Codec.Bytes.Slice.ofByteArray block) 65536 with
      | .error _ => none
      | .ok (headers, _) =>
          match headers.find? (fun field => field.name == ":path".toUTF8) with
          | some field => String.fromUTF8? field.value
          | none => none

def h2FrameRecordOf (connId : Nat) (direction : String)
    (frame : Http.H2.Codec.Frame) : H2FrameRecord :=
  let appPayload :=
    match Http.H2.Codec.applicationPayload? frame with
    | .ok bytes => bytes
    | .error _ => frame.payload
  let increment? :=
    if frame.frameType == .windowUpdate && frame.payload.size >= 4 then
      some ((h2ReadU32 frame.payload 0) &&& 0x7fffffff).toNat
    else none
  let errorCode? :=
    if frame.frameType == .rstStream && frame.payload.size >= 4 then
      some (h2ReadU32 frame.payload 0)
    else if frame.frameType == .goAway && frame.payload.size >= 8 then
      some (h2ReadU32 frame.payload 4)
    else none
  let lastStreamId? :=
    if frame.frameType == .goAway && frame.payload.size >= 4 then
      some ((h2ReadU32 frame.payload 0) &&& 0x7fffffff)
    else none
  { connId := connId
    direction := direction
    kind := h2FrameKind frame
    streamId := frame.streamId
    endStream :=
      (frame.frameType == .data || frame.frameType == .headers)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
    ack :=
      (frame.frameType == .settings || frame.frameType == .ping)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack
    payload := appPayload
    path? :=
      if direction == "client" && frame.frameType == .headers then
        h2HpackPath? frame
      else none
    increment? := increment?
    errorCode? := errorCode?
    lastStreamId? := lastStreamId? }

def H2ConnCtx.recordRaw (ctx : H2ConnCtx) (record : H2FrameRecord) : IO Unit := do
  let enabled ← match ctx.recordFramesRef with
    | some ref => ref.get
    | none => pure ctx.recordFrames
  if enabled then
    ctx.shared.frames.atomically do
      set (record :: (← get))

def H2ConnCtx.recordFrame (ctx : H2ConnCtx) (direction : String)
    (frame : Http.H2.Codec.Frame) : IO Unit :=
  ctx.recordRaw (h2FrameRecordOf ctx.connId direction frame)

def H2PeerShared.recordFailure (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def H2PeerShared.nextConnId (shared : H2PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H2PeerShared.appendEvent (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.events.atomically do
    let events ← get
    set (events.push detail)

def H2PeerShared.recordClose (shared : H2PeerShared) (connId : Nat) : IO Unit := do
  let outcome ← shared.closeState.atomically do
    let state ← get
    if state.closed.contains connId then
      pure (([] : List (Nat × LeanIn.Task.Join Unit)), false)
    else
      let closed := state.closed.push connId
      let pairs := state.waiters.toList.partition
        (fun (target, _) => closed.size >= target)
      set { state with closed := closed, waiters := pairs.2.toArray }
      pure (pairs.1, true)
  if outcome.2 then
    shared.appendEvent s!"close {connId}"
  for (_, cell) in outcome.1 do
    LeanIn.Task.Join.resolveFirst cell shared.clientPush ()

def H2PeerShared.push (shared : H2PeerShared) :
    IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

def H2ConnCtx.recordH1Request (ctx : H2ConnCtx) (head : ByteArray) : IO Unit := do
  ctx.recordRaw {
    connId := ctx.connId
    direction := "client"
    kind := "H1_REQUEST"
    streamId := 0
    payload := head }

def H2ConnCtx.appendBytes (ctx : H2ConnCtx) (bytes : ByteArray) : IO Unit := do
  let buffer ← ctx.buf.get
  ctx.buf.set (buffer ++ bytes)

partial def h2RecvMore (ctx : H2ConnCtx) : LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Option (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv ctx.conn ctx.hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => pure false
  | some none => pure false
  | some (some bytes) =>
      if bytes.isEmpty then
        h2RecvMore ctx
      else do
        ioAsync (ctx.appendBytes bytes)
        pure true

partial def h2ReadFrame? (ctx : H2ConnCtx) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync (ctx.buf.get)
  match Http.H2.Codec.decode buffer 0 Http.H2.Codec.defaultMaxFrameSize with
  | .ok (frame, consumed) =>
      ioAsync (ctx.buf.set (buffer.extract consumed buffer.size))
      pure (some frame)
  | .error .incompleteHeader =>
      let more ← h2RecvMore ctx
      if more then h2ReadFrame? ctx
      else
        if buffer.isEmpty then
          pure none
        else do
          ioAsync (ctx.shared.recordFailure
            s!"h2 peer connection {ctx.connId}: truncated frame header at end of stream")
          pure none
  | .error (.incompletePayload _ _) =>
      let more ← h2RecvMore ctx
      if more then h2ReadFrame? ctx
      else do
        ioAsync (ctx.shared.recordFailure
          s!"h2 peer connection {ctx.connId}: truncated frame payload at end of stream")
        pure none
  | .error error => do
      ioAsync (ctx.shared.recordFailure
        s!"h2 peer connection {ctx.connId}: frame decode failed: {reprStr error}")
      pure none

partial def h2ReadAtLeast (ctx : H2ConnCtx) (count : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let buffer ← ioAsync (ctx.buf.get)
  if buffer.size >= count then
    pure true
  else
    let more ← h2RecvMore ctx
    if more then h2ReadAtLeast ctx count else pure false

partial def h2ReadPreface (ctx : H2ConnCtx) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let enough ← h2ReadAtLeast ctx 24
  if !enough then pure false
  else do
    let buffer ← ioAsync (ctx.buf.get)
    if buffer.extract 0 24 == Http.H2.connectionPreface then do
      ioAsync (ctx.buf.set (buffer.extract 24 buffer.size))
      pure true
    else do
      ioAsync (ctx.shared.recordFailure
        s!"h2 peer connection {ctx.connId}: client preface did not match the h2c preface")
      pure false

partial def h2ReadH1Head (ctx : H2ConnCtx) :
    LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  let buffer ← ioAsync (ctx.buf.get)
  match findHeadEnd buffer with
  | some stop => pure (some (buffer.extract 0 stop, buffer.extract stop buffer.size))
  | none =>
      let more ← h2RecvMore ctx
      if more then h2ReadH1Head ctx else pure none

def H2ConnCtx.sendBytes (ctx : H2ConnCtx) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
  pure ()

def H2ConnCtx.sendFrame (ctx : H2ConnCtx) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (IO.userError s!"h2 peer encode failed: {reprStr error}")
  | .ok bytes => do
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      ioAsync (ctx.recordFrame "server" frame)

def H2ConnCtx.sendHeaders (ctx : H2ConnCtx) (streamId : UInt32)
    (extra : Array (String × String) := #[]) (endStream : Bool := false)
    (status : String := "200") :
    LeanIn.Task.EAsync IO.Error Unit := do
  let fields :=
    #[({ name := ":status".toUTF8, value := status.toUTF8 } :
        Http.H2.Codec.Hpack.HeaderField)]
      ++ extra.map fun (name, value) =>
        ({ name := name.toUTF8, value := value.toUTF8 } :
          Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  ctx.sendFrame {
    frameType := .headers
    flags := flags
    streamId := streamId
    payload := block }

def H2ConnCtx.sendData (ctx : H2ConnCtx) (streamId : UInt32) (bytes : ByteArray)
    (endStream : Bool := false) : LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .data
    flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none
    streamId := streamId
    payload := bytes }

def H2ConnCtx.sendResponse (ctx : H2ConnCtx) (streamId : UInt32) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders streamId
  let _ ← ctx.sendData streamId body true
  pure ()

def H2ConnCtx.sendWindowUpdate (ctx : H2ConnCtx) (streamId : UInt32)
    (increment : Nat) : LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .windowUpdate
    flags := Http.H2.Codec.Flags.none
    streamId := streamId
    payload := h2U32Bytes (UInt32.ofNat (increment &&& 0x7fffffff)) }

def H2ConnCtx.sendPing (ctx : H2ConnCtx) (payload : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .ping
    flags := Http.H2.Codec.Flags.none
    streamId := 0
    payload := payload }

def H2ConnCtx.sendGoAway (ctx : H2ConnCtx) (lastStreamId : UInt32)
    (errorCode : UInt32) : LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .goAway
    flags := Http.H2.Codec.Flags.none
    streamId := 0
    payload := h2U32Bytes (lastStreamId &&& 0x7fffffff) ++ h2U32Bytes errorCode }

def H2ConnCtx.sendRstStream (ctx : H2ConnCtx) (streamId : UInt32)
    (errorCode : UInt32 := 8) : LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .rstStream
    flags := Http.H2.Codec.Flags.none
    streamId := streamId
    payload := h2U32Bytes errorCode }

partial def h2H1FallbackLoop (ctx : H2ConnCtx) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2ReadH1Head ctx with
  | none => ioAsync (ctx.shared.recordClose ctx.connId)
  | some (head, rest) => do
      ioAsync (ctx.buf.set rest)
      ioAsync (ctx.recordH1Request head)
      let response :=
        s!"HTTP/1.1 200 OK\r\nContent-Length: {body.size}\r\nConnection: keep-alive\r\n\r\n".toUTF8
          ++ body
      let _ ← ctx.sendBytes response
      h2H1FallbackLoop ctx body

partial def h2FrameLoop (ctx : H2ConnCtx) (behavior : H2Behavior) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2ReadFrame? ctx with
  | none => ioAsync (ctx.shared.recordClose ctx.connId)
  | some frame => do
      ioAsync (ctx.recordFrame "client" frame)
      let record := h2FrameRecordOf ctx.connId "client" frame
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        let _ ← ctx.sendFrame Http.H2.Codec.Settings.ackFrame
        pure ()
      else if frame.frameType == .ping
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        let _ ← ctx.sendFrame {
          frameType := .ping
          flags := Http.H2.Codec.Flags.ack
          streamId := 0
          payload := frame.payload }
        pure ()
      else
        pure ()
      let keepGoing ←
        try
          behavior.onFrame ctx frame record
        catch error => do
          ioAsync (ctx.shared.recordFailure
            s!"h2 peer connection {ctx.connId}: frame handler failed: {error}")
          pure false
      if keepGoing then
        h2FrameLoop ctx behavior
      else do
        ioAsync (do
          try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
        ioAsync (ctx.shared.recordClose ctx.connId)

partial def h2ConnectionMain (shared : H2PeerShared) (behavior : H2Behavior)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let ctx : H2ConnCtx := {
      connId := connId, conn := conn, hooks := hooks, shared := shared, buf := buf,
      recordFrames := behavior.recordFrames, recordFramesRef := behavior.recordFramesRef }
    let closeBefore ←
      if behavior.closeBeforeSettings then
        pure true
      else
      match behavior.closeBeforeSettingsOn with
      | some check => ioAsync (check connId)
      | none => pure false
    if closeBefore then
      match behavior.onReady with
      | some hook => hook ctx
      | none => pure ()
      match behavior.preSettingsGate with
      | some gate =>
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
          pure ()
      | none => pure ()
      ioAsync (do
        try LeanIn.Runtime.Io.close conn catch _ => pure ())
      ioAsync (shared.recordClose connId)
    else do
      let enough ← h2ReadAtLeast ctx 4
      if !enough then
        ioAsync (shared.recordClose connId)
      else do
        let buffer ← ioAsync (ctx.buf.get)
        if buffer.extract 0 4 == "PRI ".toUTF8 then do
          let prefaceOk ← h2ReadPreface ctx
          if !prefaceOk then
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose connId)
          else do
            ioAsync (ctx.recordRaw {
              connId := ctx.connId
              direction := "client"
              kind := "PREFACE"
              streamId := 0
              payload := Http.H2.connectionPreface })
            match ← h2ReadFrame? ctx with
            | none =>
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose connId)
            | some settingsFrame =>
                ioAsync (ctx.recordFrame "client" settingsFrame)
                if settingsFrame.frameType != .settings
                    || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
                  ioAsync (shared.recordFailure
                    s!"h2 peer connection {connId}: first client frame was not SETTINGS")
                  ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                  ioAsync (shared.recordClose connId)
                else do
                  match Http.H2.Codec.Settings.frame behavior.settings with
                  | .error error =>
                      ioAsync (shared.recordFailure
                        s!"h2 peer connection {connId}: invalid server settings: {reprStr error}")
                      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                      ioAsync (shared.recordClose connId)
                  | .ok serverSettingsFrame => do
                      let _ ← ctx.sendFrame serverSettingsFrame
                      let _ ← ctx.sendFrame Http.H2.Codec.Settings.ackFrame
                      match behavior.onReady with
                      | some hook => hook ctx
                      | none => pure ()
                      h2FrameLoop ctx behavior
        else
          match behavior.h1ResponseBody with
          | some body => h2H1FallbackLoop ctx body
          | none =>
              ioAsync (shared.recordFailure
                s!"h2 peer connection {connId}: client did not send the h2c preface")
              ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
              ioAsync (shared.recordClose connId)
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose connId)

partial def h2AcceptLoop (shared : H2PeerShared) (behavior : H2Behavior)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      ioAsync (shared.appendEvent s!"accept {connId}")
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2ConnectionMain shared behavior connId conn hooks)
      h2AcceptLoop shared behavior listener hooks

def h2PeerProgram (shared : H2PeerShared) (behavior : H2Behavior)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn
    (h2AcceptLoop shared behavior listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
    LeanIn.Task.MonadAwait.await acceptHandle
  catch _ => pure ()
  pure ()

def h2PeerThreadMain (ready : Ready) (shared : H2PeerShared) (behavior : H2Behavior)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor
        (h2PeerProgram shared behavior stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h2 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h2 peer thread failed: {error}"

def startH2Peer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (behavior : H2Behavior) : IO H2Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let frames ← Std.Mutex.new ([] : List H2FrameRecord)
  let events ← Std.Mutex.new (#[] : Array String)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : H2PeerShared := {
    clientPush := clientPush
    accepts := accepts
    frames := frames
    events := events
    closeState := closeState
    failure := failure
    ready := ready
    pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (h2PeerThreadMain ready shared behavior stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port => do
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell, thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned h2c peer failed to start: {detail}")

def H2Peer.acceptsCount (peer : H2Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H2Peer.framesSnapshot (peer : H2Peer) : IO (Array H2FrameRecord) :=
  peer.shared.frames.atomically do pure (← get).reverse.toArray

def H2Peer.clearFrameRecords (peer : H2Peer) : IO Unit := do
  peer.shared.frames.atomically do set ([] : List H2FrameRecord)

def H2Peer.eventsSnapshot (peer : H2Peer) : IO (Array String) :=
  peer.shared.events.atomically do pure (← get)

def H2Peer.closesSnapshot (peer : H2Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get).closed

def H2Peer.failureText? (peer : H2Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H2Peer.release (peer : H2Peer) (gate : Gate) : IO Unit := do
  let push ← peer.shared.push
  Gate.resolve gate push

def H2Peer.wantCloses (peer : H2Peer) (count : Nat) :
    IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= count then pure false
    else do
      set { state with waiters := state.waiters.push (count, cell) }
      pure true
  if needed then pure (some cell) else pure none

def H2Peer.awaitCloses (peer : H2Peer) (count : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses count) with
  | none => pure ()
  | some cell => awaitJoinCell cell

def H2Peer.stop (peer : H2Peer) : IO (Except IO.Error Unit) := do
  let first ← peer.stopped.atomically do
    let already ← get
    if already then pure false
    else do
      set true
      pure true
  if first then
    let push ← peer.shared.push
    LeanIn.Task.Join.resolveFirst peer.stopCell push ()
  IO.wait peer.thread

def withH2Peer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (behavior : H2Behavior) (label : String)
    (body : H2Peer → IO (List String)) : IO Bool := do
  let peer? ←
    try
      pure (some (← startH2Peer clientPush behavior))
    catch error => do
      IO.println s!"FAIL {label}: starting the check-owned h2c peer failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
      let failures ←
        try body peer
        catch error => pure [s!"the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      let all := failures
        ++ (match stopOutcome with
            | .error error => [s!"the h2c peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"the h2c peer recorded a failure: {detail}"]
            | none => [])
      finishRow label all

/-! ## Slice 2 row helpers -/

def makeStandaloneConfigFor (scheme : String) (port : Nat)
    (protocol : Http.Protocol.Preference := .negotiate)
    (maxConnections : Nat := 1) (pendingLimit : Nat := 64)
    (maxBodyBytes : Nat := 4096) (drainDeadlineMs : Nat := 5000) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url :=
    { scheme := scheme, host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none =>
      throw (IO.userError s!"{scheme}://127.0.0.1:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          maxBodyBytes := maxBodyBytes }
        maxConnections := maxConnections
        pendingLimit := pendingLimit
        drainDeadlineMs := drainDeadlineMs }

def controlsWithClock {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls × LeanIn.Runtime.HarnessClock) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
    (LeanIn.Runtime.sharedPush e)
  let controls : IO TransportLeanin.Controls :=
    TransportLeanin.Controls.withoutStop hooks clock
  pure (controls, hc)

def yieldOneRound : LeanIn.Task.Async Unit := do
  let task ← LeanIn.Task.Async.spawn (pure () : LeanIn.Task.Async Unit)
  LeanIn.Task.Async.await task

partial def advanceHarnessPending (hc : LeanIn.Runtime.HarnessClock)
    (advances quiet : Nat) : LeanIn.Task.Async Unit := do
  if advances == 0 then
    pure ()
  else do
    yieldOneRound
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then do
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
      advanceHarnessPending hc (advances - 1) 16
    else if quiet > 0 then
      advanceHarnessPending hc advances (quiet - 1)
    else
      pure ()

partial def awaitHarnessPending (hc : LeanIn.Runtime.HarnessClock) (fuel : Nat) :
    LeanIn.Task.Async Unit := do
  if fuel == 0 then pure ()
  else
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then pure ()
    else do
      yieldOneRound
      awaitHarnessPending hc (fuel - 1)

structure SourceGate where
  released : Std.Mutex Bool
  cv : Std.Condvar

def SourceGate.new : IO SourceGate := do
  let released ← Std.Mutex.new (false : Bool)
  let cv ← Std.Condvar.new
  pure { released := released, cv := cv }

def SourceGate.release (gate : SourceGate) : IO Unit := do
  gate.released.atomically do
    set true
  gate.cv.notifyAll

def SourceGate.wait (gate : SourceGate) : IO Unit :=
  gate.released.atomicallyOnce gate.cv
    (pred := do return (← get))
    (k := do pure ())

def gatedBodySource (gate : SourceGate) : BodySource :=
  { length := none
    openReader := pure { next := do
      gate.wait
      pure .end } }

structure UploadSourceState where
  index : Nat := 0
  pulls : Nat := 0

structure UploadSource where
  pieces : Array ByteArray
  state : Std.Mutex UploadSourceState
  firstPull : Signal
  clientPush : LeanIn.Task.Item → BaseIO Unit

def uploadSourceNew (pieces : Array ByteArray)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO UploadSource := do
  let state ← Std.Mutex.new ({} : UploadSourceState)
  let firstPull ← Signal.new
  pure { pieces := pieces, state := state, firstPull := firstPull, clientPush := clientPush }

def UploadSource.source (src : UploadSource) : BodySource :=
  { length := some (src.pieces.foldl (fun acc piece => acc + piece.size) 0)
    openReader := pure { next := do
      let (index, pulls) ← src.state.atomically do
        let current ← get
        set { current with index := current.index + 1, pulls := current.pulls + 1 }
        pure (current.index, current.pulls + 1)
      if pulls == 1 then
        Signal.resolve src.firstPull src.clientPush
      match src.pieces[index]? with
      | some piece => pure (.piece piece)
      | none => pure .end } }

def UploadSource.pullCount (src : UploadSource) : IO Nat :=
  src.state.atomically do pure (← get).pulls

def responseH2Failures (label : String) (expectedStatus : Nat)
    (expectedBody : String) (expectedHeaders : List (String × String) := [])
    (response : Response) : List String :=
  (if response.version.major != 2 then
    [s!"{label}: expected HTTP/2 response version 2, got {response.version.major}"]
   else [])
    ++ responseFailures label expectedStatus expectedBody expectedHeaders response

def expectH2Outcome (label : String) (expectedStatus : Nat) (expectedBody : String)
    (expectedHeaders : List (String × String) := [])
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      responseH2Failures label expectedStatus expectedBody expectedHeaders response
  | .error failure =>
      [s!"{label}: expected HTTP/2 status {expectedStatus} body {reprStr expectedBody}, got error {reprStr failure}"]

def expectH2StreamResponse (label : String) (expectedStatus : Nat)
    (expectedBody : String) (expectedHeaders : List (String × String) := [])
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      Response) : List String :=
  match outcome with
  | .ok response =>
      responseH2Failures label expectedStatus expectedBody expectedHeaders response
  | .error failure =>
      [s!"{label}: expected HTTP/2 status {expectedStatus} body {reprStr expectedBody}, got error {reprStr failure}"]

def isGoAwayUnprocessedFailure (lastStreamId : UInt32) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.goAwayUnprocessed id) => id == lastStreamId
  | _ => false

def isGoAwayUnprocessedStream (lastStreamId : UInt32) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.goAwayUnprocessed id)) => id == lastStreamId
  | _ => false

def isDrainDeadlineFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .drainDeadline => true
  | _ => false

def isDrainDeadlineStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .drainDeadline) => true
  | _ => false

def isConnectionLostFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.connectionLost _) => true
  | _ => false

def isConnectionLostStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.connectionLost _)) => true
  | _ => false

def isStreamCancelled :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .cancelled => true
  | _ => false

def isStreamDeadline :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .deadline => true
  | _ => false

def isStreamClosing :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .closing) => true
  | _ => false

def isStreamBusy :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.busy _)) => true
  | _ => false

def isProtocolRefusedError : TransportLeanin.Client.Error → Bool
  | .protocolRefused _ => true
  | _ => false

def clientFramesOf (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter (fun frame => frame.direction == "client")

def serverFramesOf (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter (fun frame => frame.direction == "server")

def frameCount (frames : Array H2FrameRecord)
    (pred : H2FrameRecord → Bool) : Nat :=
  (frames.toList.filter pred).length

def headerStreamIdForPath? (frames : Array H2FrameRecord) (path : String) :
    Option UInt32 :=
  frames.toList.findSome? fun frame =>
    if frame.direction == "client" && frame.kind == "HEADERS"
        && frame.path? == some path then
      some frame.streamId
    else none

def h2RecordText (frame : H2FrameRecord) : String :=
  s!"{frame.direction} {frame.kind} conn={frame.connId} stream={frame.streamId}"
    ++ (match frame.path? with | some path => s!" path={path}" | none => "")
    ++ (if frame.endStream then " END_STREAM" else "")
    ++ (match frame.increment? with | some n => s!" inc={n}" | none => "")
    ++ (match frame.errorCode? with | some c => s!" code={c}" | none => "")
    ++ (match frame.lastStreamId? with | some id => s!" last={id}" | none => "")

def describeStreamEventOption : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.piece (.data bytes)) => s!"some (.piece (.data {describeBytes bytes}))"
  | some (.piece (.trailers _)) => "some (.piece (.trailers _))"
  | some (.message bytes) => s!"some (.message {describeBytes bytes})"
  | some (.head response) => s!"some (.head status={response.status.code})"
  | some (.data bytes) => s!"some (.data {describeBytes bytes})"
  | some (.trailers fields) => s!"some (.trailers {fields.size} fields)"
  | some .end => "some .end"

def h2CloseEventsOk (events : Array String) (oldConn newConn : Nat) : Bool :=
  let closeTag := s!"close {oldConn}"
  let acceptTag := s!"accept {newConn}"
  let list := events.toList
  match list.findIdx? (fun e => e == closeTag),
      list.findIdx? (fun e => e == acceptTag) with
  | some closeIdx, some acceptIdx => closeIdx < acceptIdx
  | _, _ => false

def headerPathsOf (frames : Array H2FrameRecord) : List String :=
  (frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "HEADERS" && frame.path?.isSome)
    |>.filterMap (fun frame => frame.path?)

def headersForConn (frames : Array H2FrameRecord) (connId : Nat) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "HEADERS"
      && frame.connId == connId

def singleHeaderPath? (frames : Array H2FrameRecord) (connId : Nat) :
    Option String :=
  match headersForConn frames connId with
  | [only] => only.path?
  | _ => none

def singleErrorCode? (frames : List H2FrameRecord) : Option UInt32 :=
  match frames with
  | [only] => only.errorCode?
  | _ => none

def parseHeaderFields (head : ByteArray) : List (String × String) :=
  match String.fromUTF8? head with
  | none => []
  | some text =>
      match text.splitOn "\r\n" with
      | [] => []
      | _ :: rest =>
          rest.filterMap fun line =>
            match line.splitOn ":" with
            | name :: valueParts =>
                let cleanName := name.trimAscii.toString
                let value := String.intercalate ":" valueParts
                let cleanValue := value.trimAscii.toString
                if cleanName.isEmpty then none else some (cleanName, cleanValue)
            | [] => none

def peerHeaders (req : PeerRequest) : List (String × String) :=
  parseHeaderFields req.head

def peerHeaderValues (req : PeerRequest) (name : String) : List String :=
  (peerHeaders req).filterMap fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def peerHeader? (req : PeerRequest) (name : String) : Option String :=
  (peerHeaderValues req name).head?

def peerHeaderSubset (req : PeerRequest) (names : List String) :
    List (String × String) :=
  (peerHeaders req).filterMap fun (fieldName, value) =>
    let lower := fieldName.toLower
    if names.contains lower then some (lower, value) else none

def h2RecordHeaderFields (rec : H2FrameRecord) : List (String × String) :=
  if rec.kind == "HEADERS" then
    match Http.H2.Codec.Hpack.decodeHeaders
        (Http.H2.Codec.Bytes.Slice.ofByteArray rec.payload) 65536 with
    | .error _ => []
    | .ok (fields, _) =>
        fields.toList.map fun field =>
          (String.fromUTF8? field.name |>.getD "",
            String.fromUTF8? field.value |>.getD "")
  else []

def h2HeaderValue? (fields : List (String × String)) (name : String) : Option String :=
  fields.findSome? fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def h2HeadersForPath (frames : Array H2FrameRecord) (path : String) :
    List (List (String × String)) :=
  (frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "HEADERS"
      && frame.path? == some path) |>.map h2RecordHeaderFields

def headerOrError (name value : String) : Except String Header :=
  match Header.of? name value with
  | .ok header => .ok header
  | .error error => .error s!"invalid header {name}: {reprStr error}"

def mkHeaderIO (name value : String) : IO Header := do
  match Header.of? name value with
  | .ok header => pure header
  | .error error => throw (IO.userError s!"invalid header {name}: {reprStr error}")

def mkHeadersIO (pairs : List (String × String)) : IO (Array Header) := do
  pairs.toArray.mapM fun (name, value) => mkHeaderIO name value

def makeRequest (method : Method) (port : Nat) (path : String)
    (headers : Array Header := #[]) (body : ByteArray := ByteArray.empty)
    (bodySource : Option BodySource := none) : Request :=
  { method := method
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    headers := headers
    body := body
    bodySource := bodySource }

def makeStandalonePolicyConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .negotiate)
    (maxConnections : Nat := 1) (pendingLimit : Nat := 64)
    (maxBodyBytes : Nat := 4096) (drainDeadlineMs : Nat := 5000)
    (retry : Http.Policy.Retry.Policy Nat := {})
    (redirectLimits : Http.Policy.Redirect.Limits := {})
    (profile : Option Http.Client.Profile := none)
    (signer : Option Http.Client.RequestSigner := none)
    (now : IO Nat := pure 0) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none =>
      throw (IO.userError s!"http://127.0.0.1:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          retry := retry
          redirectLimits := redirectLimits
          maxBodyBytes := maxBodyBytes }
        maxConnections := maxConnections
        pendingLimit := pendingLimit
        drainDeadlineMs := drainDeadlineMs
        profile := profile
        signer := signer
        now := now }

def makeClientConfig
    (protocol : Http.Protocol.Preference := .negotiate)
    (retry : Http.Policy.Retry.Policy Nat := {})
    (redirectLimits : Http.Policy.Redirect.Limits := {})
    (maxBodyBytes : Nat := 4096)
    (maxConnections : Nat := 1) (pendingLimit : Nat := 64)
    (drainDeadlineMs : Nat := 5000)
    (profile : Option Http.Client.Profile := none)
    (signer : Option Http.Client.RequestSigner := none)
    (now : IO Nat := pure 0)
    (pool : Option TransportLeanin.Client.OriginPool := none)
    (recvChunkSize : UInt64 := 65536) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol, recvChunkSize := recvChunkSize }
    retry := retry
    redirectLimits := redirectLimits
    maxBodyBytes := maxBodyBytes
    maxConnections := maxConnections
    pendingLimit := pendingLimit
    drainDeadlineMs := drainDeadlineMs
    profile := profile
    signer := signer
    now := now
    pool := pool }

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def countingBodySource (pieces : Array ByteArray) (failAt? : Option Nat := none) :
    IO (Http.BodySource × IO.Ref Nat × IO.Ref Nat) := do
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let total := pieces.foldl (fun acc piece => acc + piece.size) 0
  let source : Http.BodySource :=
    { length := some total
      openReader := do
        let opened ← opens.get
        opens.set (opened + 1)
        let indexRef ← IO.mkRef (0 : Nat)
        pure { next := do
          let index ← indexRef.get
          indexRef.set (index + 1)
          let pulled ← pulls.get
          pulls.set (pulled + 1)
          if failAt? == some index then
            pure (.error "boom")
          else
            match pieces[index]? with
            | some piece => pure (.piece piece)
            | none => pure .end } }
  pure (source, opens, pulls)

def isClosedError : TransportLeanin.Client.Error → Bool
  | .closed => true
  | _ => false

def isClosingError : TransportLeanin.Client.Error → Bool
  | .closing => true
  | _ => false

def isBusyError : TransportLeanin.Client.Error → Bool
  | .busy _ => true
  | _ => false

def isWrongExecutorFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .wrongExecutor => true
  | _ => false

def isInvalidRetryBudgetFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .invalidRetryBudget => true
  | _ => false

def isInvalidRetryBudgetStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .invalidRetryBudget => true
  | _ => false

def isUnsupportedLocationFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .unsupportedLocation _ => true
  | _ => false

def isSignerFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .signer _ => true
  | _ => false

def isSignerWrongDestinationFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .signer (.wrongDestination _ _) => true
  | _ => false

def isSignerUnbufferableFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .signer .unbufferableBody => true
  | _ => false

def isSignerSourceReadFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .signer (.sourceReadFailed _) => true
  | _ => false

def isSignerRefusedFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .signer (.refused _) => true
  | _ => false

def isStreamAdapterFailureStarting (headPrefix : String) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.adapterFailure detail) => detail.startsWith headPrefix
  | _ => false

partial def startH2PeerList (push : LeanIn.Task.Item → BaseIO Unit) :
    List H2Behavior → IO (Except String (List H2Peer))
  | [] => pure (.ok [])
  | behavior :: rest => do
      let started : Except String H2Peer ←
        try pure (Except.ok (← startH2Peer push behavior))
        catch error => pure (Except.error (toString error))
      match started with
      | .error detail => pure (Except.error detail)
      | .ok peer =>
          match ← startH2PeerList push rest with
          | .error detail => do
              let _ ← peer.stop
              pure (Except.error detail)
          | .ok peers => pure (Except.ok (peer :: peers))

def stopH2PeerList (peers : List H2Peer) : IO (List String) := do
  let mut failures : List String := []
  for peer in peers.reverse do
    let stopped : Except IO.Error (Except IO.Error Unit) ←
      try pure (Except.ok (← peer.stop))
      catch error => pure (Except.error (.userError (toString error)))
    match stopped with
    | .ok (.ok ()) => pure ()
    | .ok (.error error) => failures := failures ++ [toString error]
    | .error error => failures := failures ++ [toString error]
  pure failures

/-! ## Row CF2 - h2 single connection and stream-limit queue -/

def runCF2 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let seenOne ← Signal.new
  let gateOne ← Gate.new
  let behavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/one" => do
          ioAsync (Signal.resolve seenOne clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateOne)
          let _ ← ctx.sendResponse frame.streamId "one".toUTF8
          pure true
      | "HEADERS", some "/two" => do
          let _ ← ctx.sendResponse frame.streamId "two".toUTF8
          pure true
      | "HEADERS", some "/three" => do
          let _ ← ctx.sendResponse frame.streamId "three".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF2" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
      (maxConnections := 2) (pendingLimit := 2)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"CF2 Standalone.new returned error {reprStr err}"]
      | .ok s => do
          let acceptsNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsNew == 0 then []
             else [s!"Standalone.new opened {acceptsNew} sockets, expected 0"])
          let h1Out ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/one") .awaitOnly
          let _ ← noteFailures failRef
            (match h1Out with
             | .ok _ => []
             | .error failure =>
                 [s!"first openStream failed: {reprStr failure}"])
          let _ ← Signal.await seenOne
          let framesOne ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsOne ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsOne == 1 then []
              else [s!"first request expected 1 accept, got {acceptsOne}"])
             ++ (if headerPathsOf framesOne == ["/one"] then []
                 else [s!"while first stream held expected HEADERS [/one], got {headerPathsOf framesOne}"]))
          let h2Out ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/two") .awaitOnly
          let h3Out ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/three") .awaitOnly
          let _ ← noteFailures failRef
            ((match h2Out with
              | .ok _ => []
              | .error failure => [s!"second queued openStream failed: {reprStr failure}"])
             ++ (match h3Out with
                 | .ok _ => []
                 | .error failure => [s!"third queued openStream failed: {reprStr failure}"]))
          let fourOut ← TransportLeanin.Client.Standalone.run s
            (getRequest port "/four")
          let _ ← noteFailures failRef
            (expectRunFailure "fourth concurrent request" isBusyFailure
              "Failure.transport (Error.busy _)" fourOut)
          let framesHeld ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsHeld ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsHeld == 1 then []
              else [s!"queued requests expected 1 accept, got {acceptsHeld}"])
             ++ (if headerPathsOf framesHeld == ["/one"] then []
                 else [s!"queued streams must not write HEADERS while held, got {headerPathsOf framesHeld}"]))
          LeanIn.Task.Async.ofIO (peer.release gateOne)
          match h1Out, h2Out, h3Out with
          | .ok h1, .ok h2, .ok h3 => do
              let r1 ← TransportLeanin.Client.StreamHandle.await h1
              let _ ← noteFailures failRef
                (expectH2StreamResponse "first await" 200 "one" [] r1)
              let id1? ← TransportLeanin.Client.StreamHandle.streamId? h1
              let framesAfterOne ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match id1? with
                 | .ok (some id) =>
                     if headerStreamIdForPath? framesAfterOne "/one" == some id then []
                     else [s!"first handle streamId? {id} does not equal peer HEADERS id {optText toString (headerStreamIdForPath? framesAfterOne "/one")}"]
                 | .ok none => ["first handle streamId? returned none"]
                 | .error failure => [s!"first handle streamId? failed: {reprStr failure}"])
              let r2 ← TransportLeanin.Client.StreamHandle.await h2
              let _ ← noteFailures failRef
                (expectH2StreamResponse "second await" 200 "two" [] r2)
              let id2? ← TransportLeanin.Client.StreamHandle.streamId? h2
              let framesAfterTwo ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match id2? with
                 | .ok (some id) =>
                     if headerStreamIdForPath? framesAfterTwo "/two" == some id then []
                     else [s!"second handle streamId? {id} does not equal peer HEADERS id {optText toString (headerStreamIdForPath? framesAfterTwo "/two")}"]
                 | .ok none => ["second handle streamId? returned none"]
                 | .error failure => [s!"second handle streamId? failed: {reprStr failure}"])
              let r3 ← TransportLeanin.Client.StreamHandle.await h3
              let _ ← noteFailures failRef
                (expectH2StreamResponse "third await" 200 "three" [] r3)
              let id3? ← TransportLeanin.Client.StreamHandle.streamId? h3
              let framesAfterThree ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match id3? with
                 | .ok (some id) =>
                     if headerStreamIdForPath? framesAfterThree "/three" == some id then []
                     else [s!"third handle streamId? {id} does not equal peer HEADERS id {optText toString (headerStreamIdForPath? framesAfterThree "/three")}"]
                 | .ok none => ["third handle streamId? returned none"]
                 | .error failure => [s!"third handle streamId? failed: {reprStr failure}"])
              let headers := framesAfterThree.toList.filter fun frame =>
                frame.direction == "client" && frame.kind == "HEADERS"
              let headerInfo := headers.map fun frame =>
                (frame.path?.getD "", frame.streamId)
              let _ ← noteFailures failRef
                (if headerInfo == [("/one", 1), ("/two", 3), ("/three", 5)] then []
                 else [s!"expected FIFO HEADERS [(/one,1), (/two,3), (/three,5)], got {reprStr headerInfo}"])
          | _, _, _ => pure ()
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"Standalone.close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 1
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let headers := frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
    let headerInfo := headers.map fun frame =>
      ("conn " ++ toString frame.connId ++ " " ++ (frame.path?.getD ""),
        frame.streamId)
    pure (driverFailures
      ++ (if accepts == 1 then []
          else [s!"expected exactly 1 accepted h2 connection, got {accepts}"])
      ++ (if headerInfo == [("conn 0 /one", 1), ("conn 0 /two", 3), ("conn 0 /three", 5)] then []
          else [s!"expected one-connection FIFO HEADERS, got {reprStr headerInfo}"])
      ++ (if closes.contains 0 then []
          else [s!"expected peer to observe close of connection 0, got {reprStr closes.toList}"]))

/-! ## Row CF6 - per-standalone negotiation -/

def runCF6 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let behavior : H2Behavior := {
    h1ResponseBody := some "h1-ok".toUTF8
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/neg" => do
          let _ ← ctx.sendResponse frame.streamId "h2-neg".toUTF8
          pure true
      | "HEADERS", some "/h2" => do
          let _ ← ctx.sendResponse frame.streamId "h2-direct".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF6" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfgNeg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.negotiate))
      let cfgH2 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.http2))
      let cfgH1 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.http1))
      let cfgHttpsH2 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "https" port (.http2))
      let cfgHttp3 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.http3))
      let h1New ← TransportLeanin.Client.Standalone.new e cfgH1 controls
      let h2New ← TransportLeanin.Client.Standalone.new e cfgH2 controls
      let negNew ← TransportLeanin.Client.Standalone.new e cfgNeg controls
      let _ ← noteFailures failRef
        ((match h1New with
          | .ok _ => []
          | .error err => [s!"http1 Standalone.new failed: {reprStr err}"])
         ++ (match h2New with
             | .ok _ => []
             | .error err => [s!"http2 Standalone.new failed: {reprStr err}"])
         ++ (match negNew with
             | .ok _ => []
             | .error err => [s!"negotiate Standalone.new failed: {reprStr err}"]))
      let acceptsNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
      let _ ← noteFailures failRef
        (if acceptsNew == 0 then []
         else [s!"standalone construction opened {acceptsNew} sockets, expected 0"])
      match h1New, h2New, negNew with
      | .ok sH1, .ok sH2, .ok sNeg => do
          let negRun ← TransportLeanin.Client.Standalone.run sNeg
            (getRequest port "/neg")
          let _ ← noteFailures failRef
            (expectH2Outcome "negotiate run" 200 "h2-neg" [] negRun)
          let framesAfterNeg ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let _ ← noteFailures failRef
            (let conn0Client := framesAfterNeg.toList.filter fun frame =>
                frame.direction == "client" && frame.connId == 0
             let kinds := conn0Client.map (·.kind)
             (if kinds.contains "PREFACE" then []
              else [s!"negotiate run did not send the h2c preface on connection 0"])
             ++ (if kinds.contains "SETTINGS" then []
                 else ["negotiate run did not send client SETTINGS"])
             ++ (if headerPathsOf framesAfterNeg == ["/neg"] then []
                 else [s!"negotiate run expected HEADERS [/neg], got {headerPathsOf framesAfterNeg}"]))
          let negClose ← TransportLeanin.Client.Standalone.close sNeg
          let _ ← noteFailures failRef
            (match negClose with
             | .ok none => []
             | .ok (some err) => [s!"negotiate close returned some error {reprStr err}"]
             | .error err => [s!"negotiate close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 1
          let h1Run ← TransportLeanin.Client.Standalone.run sH1
            (getRequest port "/h1")
          let _ ← noteFailures failRef
            (match h1Run with
             | .ok response =>
                 (if response.status.code != 200 || response.body != "h1-ok".toUTF8 then
                    [s!"http1 run expected 200 body \"h1-ok\", got {describeResponse response}"]
                  else [])
             | .error failure => [s!"http1 run failed: {reprStr failure}"])
          let framesAfterH1 ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let _ ← noteFailures failRef
            (let conn1 := framesAfterH1.toList.filter fun frame =>
                frame.direction == "client" && frame.connId == 1
             let h1Heads := conn1.filter fun frame => frame.kind == "H1_REQUEST"
             let k1 := conn1.map (·.kind)
             (if !k1.contains "PREFACE" && !k1.contains "HEADERS" then []
              else [s!"http1 run sent h2 frames on connection 1: {reprStr k1}"])
             ++              (let h1HeadOk :=
                match h1Heads with
                | [only] =>
                    match String.fromUTF8? only.payload with
                    | some text => text.startsWith "GET /h1 HTTP/1.1"
                    | none => false
                | _ => false
              if h1HeadOk then []
              else [s!"http1 run expected one GET /h1 HTTP/1.1 head, got {reprStr k1}"]))
          let h1Close ← TransportLeanin.Client.Standalone.close sH1
          let _ ← noteFailures failRef
            (match h1Close with
             | .ok none => []
             | .ok (some err) => [s!"http1 close returned some error {reprStr err}"]
             | .error err => [s!"http1 close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 2
          let h2Run ← TransportLeanin.Client.Standalone.run sH2
            (getRequest port "/h2")
          let _ ← noteFailures failRef
            (expectH2Outcome "http2 run" 200 "h2-direct" [] h2Run)
          let framesAfterH2 ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let _ ← noteFailures failRef
            (let conn2Client := framesAfterH2.toList.filter fun frame =>
                frame.direction == "client" && frame.connId == 2
             let k2 := conn2Client.map (·.kind)
             (if k2.contains "PREFACE" && k2.contains "SETTINGS" then []
              else [s!"http2 run missing PREFACE/SETTINGS on connection 2: {reprStr k2}"])
             ++ (if (framesAfterH2.toList.filter fun frame =>
                    frame.direction == "client" && frame.connId == 2
                      && frame.kind == "HEADERS" && frame.path? == some "/h2").length == 1 then []
                 else ["http2 run expected one HEADERS /h2 on connection 2"]))
          let h2Close ← TransportLeanin.Client.Standalone.close sH2
          let _ ← noteFailures failRef
            (match h2Close with
             | .ok none => []
             | .ok (some err) => [s!"http2 close returned some error {reprStr err}"]
             | .error err => [s!"http2 close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 3
      | _, _, _ => pure ()
      let acceptsAfterRuns ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
      let _ ← noteFailures failRef
        (if acceptsAfterRuns == 3 then []
         else [s!"expected exactly 3 accepts for negotiate/http1/http2 runs, got {acceptsAfterRuns}"])
      let httpsH2New ← TransportLeanin.Client.Standalone.new e cfgHttpsH2 controls
      let _ ← noteFailures failRef
        (match httpsH2New with
         | .ok standalone => []
         | .error err => [s!".http2 on https failed construction: {reprStr err}"])
      match httpsH2New with
      | .ok standalone => do
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!".http2 on https close returned some error {reprStr err}"]
             | .error err => [s!".http2 on https close failed: {reprStr err}"])
      | .error _ => pure ()
      let http3New ← TransportLeanin.Client.Standalone.new e cfgHttp3 controls
      let _ ← noteFailures failRef
        (match http3New with
         | .error err =>
             if isProtocolRefusedError err then []
             else [s!".http3 expected protocolRefused, got error {reprStr err}"]
         | .ok _ => [".http3 unexpectedly constructed a standalone"])
      let acceptsAfterRefusals ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
      let _ ← noteFailures failRef
        (if acceptsAfterRefusals == 3 then []
         else [s!"refused constructs opened sockets: accepts {acceptsAfterRefusals}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let conn0HasPreface := (frames.toList.filter fun frame =>
      frame.direction == "client" && frame.connId == 0
        && frame.kind == "PREFACE").length == 1
    let conn1HasH1 := (frames.toList.filter fun frame =>
      frame.direction == "client" && frame.connId == 1
        && frame.kind == "H1_REQUEST").length == 1
    let conn2HasPreface := (frames.toList.filter fun frame =>
      frame.direction == "client" && frame.connId == 2
        && frame.kind == "PREFACE").length == 1
    pure (driverFailures
      ++ (if accepts == 3 then []
          else [s!"expected 3 accepted connections, got {accepts}"])
      ++ (if conn0HasPreface && conn1HasH1 && conn2HasPreface then []
          else [s!"per-connection protocol bytes mismatch: preface0={conn0HasPreface} h1={conn1HasH1} preface2={conn2HasPreface}"])
      ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2 then []
          else [s!"expected closes of connections 0,1,2, got {reprStr closes.toList}"]))

/-! ## Row CF7 - h2 flow-control backpressure and consumer-gated WINDOW_UPDATE -/

def runCF7 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let creditGate ← Gate.new
  let uploadHeadersSeen ← Signal.new
  let pingAckSeen ← Signal.new
  let duplexDataSent ← Signal.new
  let duplexUpdateSeen ← Signal.new
  let uploadStreamRef ← IO.mkRef (none : Option UInt32)
  let uploadBytesRef ← IO.mkRef (ByteArray.empty : ByteArray)
  let uploadStageRef ← IO.mkRef (0 : Nat)
  let duplexStreamRef ← IO.mkRef (none : Option UInt32)
  let duplexStreamUpdateRef ← IO.mkRef (false : Bool)
  let duplexConnUpdateRef ← IO.mkRef (false : Bool)
  let duplexSentRef ← IO.mkRef (false : Bool)
  let behavior : H2Behavior := {
    settings := #[{ id := .initialWindowSize, value := 0 }]
    onFrame := fun ctx frame record => do
      match record.kind with
      | "HEADERS" => do
          match record.path? with
          | some "/upload" => do
              ioAsync (uploadStreamRef.set (some frame.streamId))
              ioAsync (Signal.resolve uploadHeadersSeen clientPush)
              let _ ← ctx.sendPing "pingpong".toUTF8
              pure true
          | some "/duplex" => do
              ioAsync (duplexStreamRef.set (some frame.streamId))
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "duplex")]
              let _ ← ctx.sendData frame.streamId "hello".toUTF8 false
              ioAsync (Signal.resolve duplexDataSent clientPush)
              pure true
          | _ => pure true
      | "PING_ACK" => do
          ioAsync (Signal.resolve pingAckSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await creditGate)
          let _ ← ctx.sendWindowUpdate 1 4
          let _ ← ctx.sendWindowUpdate 0 4
          ioAsync (uploadStageRef.set 1)
          pure true
      | "DATA" => do
          let upload? ← ioAsync uploadStreamRef.get
          match upload? with
          | none => pure true
          | some uploadId =>
              if frame.streamId == uploadId then do
                let current ← ioAsync uploadBytesRef.get
                let next := current ++ record.payload
                ioAsync (uploadBytesRef.set next)
                if record.endStream then do
                  let _ ← ctx.sendResponse uploadId "uploaded-body".toUTF8
                  pure true
                else do
                  let stage ← ioAsync uploadStageRef.get
                  if stage == 1 && next.size >= 4 then do
                    ioAsync (uploadStageRef.set 2)
                    let _ ← ctx.sendWindowUpdate uploadId 2
                    let _ ← ctx.sendWindowUpdate 0 2
                    pure true
                  else pure true
              else pure true
      | "WINDOW_UPDATE" => do
          let duplex? ← ioAsync duplexStreamRef.get
          match duplex? with
          | none => pure true
          | some duplexId => do
              if frame.streamId == duplexId then
                ioAsync (duplexStreamUpdateRef.set true)
              else pure ()
              if frame.streamId == 0 && record.increment? == some 5 then
                ioAsync (duplexConnUpdateRef.set true)
              else pure ()
              let streamSeen ← ioAsync duplexStreamUpdateRef.get
              let connSeen ← ioAsync duplexConnUpdateRef.get
              let sent ← ioAsync duplexSentRef.get
              if streamSeen && connSeen && !sent then do
                ioAsync (duplexSentRef.set true)
                let _ ← ctx.sendData duplexId "world".toUTF8 true
                ioAsync (Signal.resolve duplexUpdateSeen clientPush)
                pure true
              else pure true
      | _ => pure true }
  withH2Peer clientPush behavior "CF7" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let uploadSource ← LeanIn.Task.Async.ofIO (uploadSourceNew
        #["abc".toUTF8, "def".toUTF8] clientPush)
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"CF7 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          let uploadRequest : Request := {
            method := .post
            url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/upload" }
            bodySource := some (uploadSource.source) }
          let uploadOut ← TransportLeanin.Client.Standalone.openStream s
            uploadRequest .awaitOnly
          match uploadOut with
          | .error failure =>
              noteFailures failRef [s!"upload openStream failed: {reprStr failure}"]
          | .ok uploadHandle => do
              let _ ← Signal.await uploadHeadersSeen
              let _ ← Signal.await uploadSource.firstPull
              let _ ← Signal.await pingAckSeen
              let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let uploadId? ← LeanIn.Task.Async.ofIO uploadStreamRef.get
              let pullCount ← LeanIn.Task.Async.ofIO (uploadSource.pullCount)
              let _ ← noteFailures failRef
                (let uploadId := uploadId?.getD 1
                 let dataBefore := (framesBefore.toList.filter fun frame =>
                   frame.direction == "client" && frame.kind == "DATA"
                     && frame.streamId == uploadId).length
                 let clientKinds := (framesBefore.toList.filter fun frame =>
                   frame.direction == "client").map (·.kind)
                 (if pullCount == 1 then []
                  else [s!"zero-credit source pulled {pullCount} times, expected 1"])
                 ++ (if dataBefore == 0 then []
                     else [s!"zero-credit upload sent {dataBefore} DATA frames"])
                 ++ (if clientKinds.contains "PING_ACK" then []
                     else [s!"client did not send PING ACK while credit was zero, kinds {reprStr clientKinds}"])
                 ++ (if clientKinds.contains "SETTINGS_ACK" then []
                     else [s!"client did not send SETTINGS ACK, kinds {reprStr clientKinds}"]))
              LeanIn.Task.Async.ofIO (peer.release creditGate)
              let uploadAwait ← TransportLeanin.Client.StreamHandle.await uploadHandle
              let _ ← noteFailures failRef
                (expectH2StreamResponse "upload await" 200 "uploaded-body" [] uploadAwait)
              let framesAfterUpload ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let framesAfterUploadSnapshot := framesAfterUpload
              let _ ← noteFailures failRef
                (let uploadId := uploadId?.getD 1
                 let uploadData := framesAfterUploadSnapshot.toList.filter fun frame =>
                   frame.direction == "client" && frame.kind == "DATA"
                     && frame.streamId == uploadId
                 let bytes := uploadData.foldl (fun acc frame => acc ++ frame.payload)
                   ByteArray.empty
                 let sawEnd := uploadData.any (fun frame => frame.endStream)
                 (if bytes == "abcdef".toUTF8 then []
                  else [s!"upload DATA bytes expected abcdef, got {describeBytes bytes}"])
                 ++ (if sawEnd then []
                     else ["upload never sent END_STREAM"]))
              let duplexOut ← TransportLeanin.Client.Standalone.openStream s
                (getRequest port "/duplex") .duplex
              match duplexOut with
              | .error failure =>
                  noteFailures failRef [s!"duplex openStream failed: {reprStr failure}"]
              | .ok duplexHandle => do
                  let _ ← Signal.await duplexDataSent
                  let framesBeforeNext ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let dupId? := headerStreamIdForPath? framesBeforeNext "/duplex"
                  let _ ← noteFailures failRef
                    (match dupId? with
                     | some dupId =>
                         let updatesBefore := (framesBeforeNext.toList.filter fun frame =>
                           frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                             && frame.streamId == dupId).length
                         let connUpdatesBefore := (framesBeforeNext.toList.filter fun frame =>
                           frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                             && frame.streamId == 0 && frame.increment? == some 5).length
                         (if updatesBefore == 0 then []
                          else [s!"consumer saw {updatesBefore} duplex stream WINDOW_UPDATEs before next?"])
                         ++ (if connUpdatesBefore == 0 then []
                             else [s!"consumer saw {connUpdatesBefore} connection WINDOW_UPDATEs for 5 octets before next?"])
                     | none => ["peer did not record HEADERS /duplex"])
                  let next1 ← TransportLeanin.Client.StreamHandle.next? duplexHandle
                  let _ ← noteFailures failRef
                    (match next1 with
                     | .ok (some (.piece (.data bytes))) =>
                         if bytes == "hello".toUTF8 then []
                         else [s!"duplex first next? expected hello, got {describeBytes bytes}"]
                     | .ok other => [s!"duplex first next? expected piece hello, got {describeStreamEventOption other}"]
                     | .error failure => [s!"duplex first next? failed: {reprStr failure}"])
                  let _ ← Signal.await duplexUpdateSeen
                  let next2 ← TransportLeanin.Client.StreamHandle.next? duplexHandle
                  let _ ← noteFailures failRef
                    (match next2 with
                     | .ok (some (.piece (.data bytes))) =>
                         if bytes == "world".toUTF8 then []
                         else [s!"duplex second next? expected world, got {describeBytes bytes}"]
                     | .ok other => [s!"duplex second next? expected piece world, got {describeStreamEventOption other}"]
                     | .error failure => [s!"duplex second next? failed: {reprStr failure}"])
                  let next3 ← TransportLeanin.Client.StreamHandle.next? duplexHandle
                  let _ ← noteFailures failRef
                    (expectStreamNextNone "duplex third next?" next3)
                  let duplexAwait ← TransportLeanin.Client.StreamHandle.await duplexHandle
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "duplex await" 200 "helloworld" [] duplexAwait)
                  let dupIdAfter? ← TransportLeanin.Client.StreamHandle.streamId? duplexHandle
                  let framesFinal ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let _ ← noteFailures failRef
                    (match dupIdAfter? with
                     | .ok (some id) =>
                         if headerStreamIdForPath? framesFinal "/duplex" == some id then []
                         else [s!"duplex streamId? {id} does not equal peer HEADERS id"]
                     | .ok none => ["duplex streamId? returned none"]
                     | .error failure => [s!"duplex streamId? failed: {reprStr failure}"])
                  let _ ← noteFailures failRef
                    (let dupId := dupId?.getD 3
                     let updates := framesFinal.toList.filter fun frame =>
                       frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                     let streamUpdate := updates.any fun frame =>
                       frame.streamId == dupId && frame.increment? == some 5
                     let connUpdate := updates.any fun frame =>
                       frame.streamId == 0 && frame.increment? == some 5
                     (if streamUpdate then []
                      else [s!"peer did not observe duplex stream WINDOW_UPDATE increment 5"])
                     ++ (if connUpdate then []
                         else ["peer did not observe duplex connection WINDOW_UPDATE increment 5"]))
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CF7 close returned some error {reprStr err}"]
             | .error err => [s!"CF7 close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 1
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let uploadId? := (frames.toList.findSome? fun frame =>
      if frame.direction == "client" && frame.kind == "HEADERS"
          && frame.path? == some "/upload" then some frame.streamId else none)
    let creditCheck :=
      match uploadId? with
      | none => ["peer did not record HEADERS /upload"]
      | some uploadId =>
          Id.run do
            let mut granted : Nat := 0
            let mut received : Nat := 0
            let mut violation : Option String := none
            for frame in frames.toList do
              if frame.direction == "server" && frame.kind == "WINDOW_UPDATE"
                  && frame.streamId == uploadId then
                granted := granted + (frame.increment?.getD 0)
              if frame.direction == "client" && frame.kind == "DATA"
                  && frame.streamId == uploadId then
                received := received + frame.payload.size
                if received > granted && violation.isNone then
                  violation := some s!"client DATA {received} exceeded granted stream credit {granted}"
            pure (match violation with
              | some detail => [detail]
              | none => [])
    let serverKinds := (frames.toList.filter fun frame => frame.direction == "server").map (·.kind)
    pure (driverFailures
      ++ creditCheck
      ++ (if accepts == 1 then []
          else [s!"expected 1 accepted h2 connection, got {accepts}"])
      ++ (if closes.contains 0 then []
          else [s!"expected peer to observe close of connection 0, got {reprStr closes.toList}"])
      ++ (if serverKinds.contains "SETTINGS" && serverKinds.contains "PING" then []
          else [s!"expected server SETTINGS and PING frames, got {reprStr serverKinds}"]))

/-! ## Row CF8 - GOAWAY lastStreamId classification and no-overlap replacement -/

def runCF8 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let stream1Ref ← IO.mkRef (none : Option UInt32)
  let overflowStreamRef ← IO.mkRef (none : Option UInt32)
  let goAwaySent ← Signal.new
  let overflowGoAwaySeen ← Signal.new
  let gateReleaseOne ← Gate.new
  let gateReleaseOverflow ← Gate.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/one", 0 => do
          ioAsync (stream1Ref.set (some frame.streamId))
          pure true
      | "HEADERS", some "/three", 0 => do
          let _ ← ctx.sendGoAway 1 11
          let _ ← ctx.sendPing "gawapp01".toUTF8
          pure true
      | "PING_ACK", _, 0 => do
          ioAsync (Signal.resolve goAwaySent clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateReleaseOne)
          match ← ioAsync stream1Ref.get with
          | some id => do
              let _ ← ctx.sendResponse id "one".toUTF8
              pure true
          | none => pure false
      | "HEADERS", some "/three", 1 => do
          let _ ← ctx.sendResponse frame.streamId "three".toUTF8
          pure true
      | "HEADERS", some "/deferred", 1 => do
          let _ ← ctx.sendResponse frame.streamId "deferred".toUTF8
          pure true
      | "HEADERS", some "/post-control", 2 => do
          let _ ← ctx.sendResponse frame.streamId "pre-post".toUTF8
          pure true
      | "HEADERS", some "/post-three", 2 => do
          let _ ← ctx.sendGoAway 1 11
          pure true
      | "HEADERS", some "/once-control", 3 => do
          let _ ← ctx.sendResponse frame.streamId "pre-once".toUTF8
          pure true
      | "HEADERS", some "/three-once", 3 => do
          let _ ← ctx.sendGoAway 1 11
          pure true
      | "HEADERS", some "/hold-overflow", 4 => do
          ioAsync (overflowStreamRef.set (some frame.streamId))
          let _ ← ctx.sendGoAway 1 11
          let _ ← ctx.sendPing "ovrpng01".toUTF8
          pure true
      | "PING_ACK", _, 4 => do
          ioAsync (Signal.resolve overflowGoAwaySeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateReleaseOverflow)
          match ← ioAsync overflowStreamRef.get with
          | some id => do
              let _ ← ctx.sendResponse id "hold".toUTF8
              pure true
          | none => pure false
      | "HEADERS", some "/deferred-overflow", 5 => do
          let _ ← ctx.sendResponse frame.streamId "deferred-overflow".toUTF8
          pure true
      | _, _, _ => pure true }
  withH2Peer clientPush behavior "CF8" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      -- Main Option D default-retry phase.
      let cfgMain ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 4))
      match ← TransportLeanin.Client.Standalone.new e cfgMain controls with
      | .error err =>
          noteFailures failRef [s!"CF8 main Standalone.new failed: {reprStr err}"]
      | .ok sMain => do
          let h1Out ← TransportLeanin.Client.Standalone.openStream sMain
            (getRequest port "/one") .awaitOnly
          let h3Out ← TransportLeanin.Client.Standalone.openStream sMain
            (getRequest port "/three") .awaitOnly
          match h1Out, h3Out with
          | .ok h1, .ok h3 => do
              let h3AwaitTask ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.StreamHandle.await h3)
              let _ ← Signal.await goAwaySent
              let deferredStarted ← Signal.new
              let deferredTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve deferredStarted clientPush)
                TransportLeanin.Client.Standalone.run sMain
                  (getRequest port "/deferred"))
              let _ ← Signal.await deferredStarted
              let framesHeld ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let acceptsHeld ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                ((if acceptsHeld == 1 then []
                  else [s!"CF8 main expected 1 accept while stream 1 held, got {acceptsHeld}"])
                 ++ (if headerPathsOf framesHeld == ["/one", "/three"] then []
                     else [s!"CF8 main expected conn0 HEADERS [/one,/three] before release, got {headerPathsOf framesHeld}"])
                 ++ (if headersForConn framesHeld 1 |>.isEmpty then []
                     else [s!"CF8 main opened conn1 before close0"])
                 ++ (let goAway? := framesHeld.toList.findSome? fun frame =>
                       if frame.direction == "server" && frame.kind == "GOAWAY"
                           && frame.connId == 0 then some frame else none
                     match goAway? with
                     | some frame =>
                         if frame.lastStreamId? == some 1 && frame.errorCode? == some 11 then []
                         else [s!"CF8 main GOAWAY expected last 1 code 11, got {h2RecordText frame}"]
                     | none => ["CF8 main peer did not record GOAWAY"]))
              LeanIn.Task.Async.ofIO (peer.release gateReleaseOne)
              let oneAwait ← TransportLeanin.Client.StreamHandle.await h1
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF8 held /one" 200 "one" [] oneAwait)
              let h3Outcome ← LeanIn.Task.Async.await h3AwaitTask
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF8 retried /three" 200 "three" [] h3Outcome)
              let deferredOutcome ← LeanIn.Task.Async.await deferredTask
              let _ ← noteFailures failRef
                (expectH2Outcome "CF8 deferred /deferred" 200 "deferred" [] deferredOutcome)
              let framesMain ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let eventsMain ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let acceptsMain ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let headers0 := headersForConn framesMain 0
              let headers1 := headersForConn framesMain 1
              let _ ← noteFailures failRef
                ((if acceptsMain == 2 then []
                  else [s!"CF8 main expected 2 accepts, got {acceptsMain}"])
                 ++ (if h2CloseEventsOk eventsMain 0 1 then []
                     else [s!"CF8 main expected close0 before accept1, events {reprStr eventsMain.toList}"])
                 ++ (if headers0.map (·.path?) == [some "/one", some "/three"] then []
                     else [s!"CF8 main conn0 expected /one,/three HEADERS, got {reprStr (headers0.map h2RecordText)}"])
                 ++ (if ((headersForConn framesMain 0).filter (fun frame => frame.path? == some "/three")).length == 1 then []
                     else ["CF8 main /three was not sent once on conn0"])
                 ++ (if headers1.length == 2
                       && headers1.any (fun frame => frame.path? == some "/three")
                       && headers1.any (fun frame => frame.path? == some "/deferred")
                       && (match headers1.map (·.streamId) with
                           | [a, b] => a != b
                           | _ => false) then []
                     else [s!"CF8 main conn1 expected distinct /three and /deferred HEADERS, got {reprStr (headers1.map h2RecordText)}"]))
              let closeMain ← TransportLeanin.Client.Standalone.close sMain
              let _ ← noteFailures failRef
                (match closeMain with
                 | .ok none => []
                 | .ok (some err) => [s!"CF8 main close returned some error {reprStr err}"]
                 | .error err => [s!"CF8 main close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 2
          | _, _ =>
              let _ ← noteFailures failRef ["CF8 main openStream /one or /three failed"]
              pure ()
      -- (a) Non-idempotent POST control: stream 3 > lastStreamId 1 is not replayed.
      let cfgPost ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 4))
      match ← TransportLeanin.Client.Standalone.new e cfgPost controls with
      | .error err => noteFailures failRef [s!"CF8 POST control new failed: {reprStr err}"]
      | .ok sPost => do
          let preOut ← TransportLeanin.Client.Standalone.run sPost
            (getRequest port "/post-control")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF8 POST control pre" 200 "pre-post" [] preOut)
          let postOut ← TransportLeanin.Client.Standalone.run sPost
            (makeRequest .post port "/post-three")
          let _ ← noteFailures failRef
            (expectRunFailure "CF8 POST /post-three" (isGoAwayUnprocessedFailure 1)
              "Failure.transport (.goAwayUnprocessed 1)" postOut)
          let closePost ← TransportLeanin.Client.Standalone.close sPost
          let _ ← noteFailures failRef
            (match closePost with
             | .ok none => []
             | .ok (some err) => [s!"CF8 POST control close some error {reprStr err}"]
             | .error err => [s!"CF8 POST control close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 3
      -- (b) Explicit maxAttempts=1 idempotent GET is not replayed.
      let cfgOnce ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 4)
          (retry := { maxAttempts := 1 }))
      match ← TransportLeanin.Client.Standalone.new e cfgOnce controls with
      | .error err => noteFailures failRef [s!"CF8 maxAttempts1 control new failed: {reprStr err}"]
      | .ok sOnce => do
          let preOnce ← TransportLeanin.Client.Standalone.run sOnce
            (getRequest port "/once-control")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF8 maxAttempts1 control pre" 200 "pre-once" [] preOnce)
          let onceOut ← TransportLeanin.Client.Standalone.run sOnce
            (getRequest port "/three-once")
          let _ ← noteFailures failRef
            (expectRunFailure "CF8 maxAttempts1 /three-once" (isGoAwayUnprocessedFailure 1)
              "Failure.transport (.goAwayUnprocessed 1)" onceOut)
          let closeOnce ← TransportLeanin.Client.Standalone.close sOnce
          let _ ← noteFailures failRef
            (match closeOnce with
             | .ok none => []
             | .ok (some err) => [s!"CF8 maxAttempts1 control close some error {reprStr err}"]
             | .error err => [s!"CF8 maxAttempts1 control close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 4
      -- (c) Draining pending-overflow control with pendingLimit=1.
      let cfgOverflow ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 1))
      match ← TransportLeanin.Client.Standalone.new e cfgOverflow controls with
      | .error err => noteFailures failRef [s!"CF8 overflow control new failed: {reprStr err}"]
      | .ok sOverflow => do
          let hHoldOut ← TransportLeanin.Client.Standalone.openStream sOverflow
            (getRequest port "/hold-overflow") .awaitOnly
          match hHoldOut with
          | .ok hHold => do
              let _ ← Signal.await overflowGoAwaySeen
              let acceptsBefore ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsBefore == 5 then []
                 else [s!"CF8 overflow expected 5 accepts before release, got {acceptsBefore}"])
              let deferredOverflowStarted ← Signal.new
              let deferredOverflowTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve deferredOverflowStarted clientPush)
                TransportLeanin.Client.Standalone.run sOverflow
                  (getRequest port "/deferred-overflow"))
              let _ ← Signal.await deferredOverflowStarted
              let overflowOut ← TransportLeanin.Client.Standalone.run sOverflow
                (makeRequest .post port "/overflow-post")
              let _ ← noteFailures failRef
                (expectRunFailure "CF8 overflow POST" isBusyFailure
                  "Failure.transport (.busy _)" overflowOut)
              let framesHeldOverflow ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let acceptsHeldOverflow ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                ((if acceptsHeldOverflow == 5 then []
                  else [s!"CF8 overflow opened connection early: accepts {acceptsHeldOverflow}"])
                 ++ (if ((headersForConn framesHeldOverflow 4).map (·.path?)) == [some "/hold-overflow"] then []
                     else [s!"CF8 overflow conn4 HEADERS expected only /hold-overflow, got {reprStr ((headersForConn framesHeldOverflow 4).map h2RecordText)}"])
                 ++ (if frameCount framesHeldOverflow (fun frame =>
                       frame.direction == "client" && frame.kind == "HEADERS"
                         && (frame.path? == some "/deferred-overflow"
                           || frame.path? == some "/overflow-post")) == 0 then []
                     else ["CF8 overflow deferred/busy requests wrote HEADERS before release"]))
              LeanIn.Task.Async.ofIO (peer.release gateReleaseOverflow)
              let holdAwait ← TransportLeanin.Client.StreamHandle.await hHold
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF8 overflow held /hold-overflow" 200 "hold" [] holdAwait)
              let deferredOverflowOutcome ← LeanIn.Task.Async.await deferredOverflowTask
              let _ ← noteFailures failRef
                (expectH2Outcome "CF8 overflow deferred request" 200 "deferred-overflow" []
                  deferredOverflowOutcome)
              let framesOverflow ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let eventsOverflow ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                ((if singleHeaderPath? framesOverflow 5 == some "/deferred-overflow" then []
                  else [s!"CF8 overflow replacement conn5 expected /deferred-overflow, got {reprStr ((headersForConn framesOverflow 5).map h2RecordText)}"])
                 ++ (if frameCount framesOverflow (fun frame =>
                       frame.direction == "client" && frame.kind == "HEADERS"
                         && frame.path? == some "/overflow-post") == 0 then []
                     else ["CF8 overflow busy POST was written after replacement"])
                 ++ (if h2CloseEventsOk eventsOverflow 4 5 then []
                     else [s!"CF8 overflow expected close4 before accept5, events {reprStr eventsOverflow.toList}"]))
              let closeOverflow ← TransportLeanin.Client.Standalone.close sOverflow
              let _ ← noteFailures failRef
                (match closeOverflow with
                 | .ok none => []
                 | .ok (some err) => [s!"CF8 overflow close some error {reprStr err}"]
                 | .error err => [s!"CF8 overflow close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 6
          | .error failure =>
              noteFailures failRef [s!"CF8 overflow openStream failed: {reprStr failure}"]
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let headers := frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
    let countPathOn (connId : Nat) (path : String) :=
      headers.filter (fun frame => frame.connId == connId && frame.path? == some path) |>.length
    let countPath (path : String) :=
      headers.filter (fun frame => frame.path? == some path) |>.length
    let goAwayServer := frames.toList.filter fun frame =>
      frame.direction == "server" && frame.kind == "GOAWAY"
    let goAwayOn (connId : Nat) (last : UInt32) : Bool :=
      goAwayServer.any fun frame =>
        frame.connId == connId && frame.lastStreamId? == some last && frame.errorCode? == some 11
    pure (driverFailures
      ++ (if accepts == 6 then []
          else [s!"CF8 expected 6 accepted connections, got {accepts}"])
      ++ (if countPathOn 0 "/one" == 1 && countPathOn 0 "/three" == 1 then []
          else [s!"CF8 conn0 expected /one,/three HEADERS, got {reprStr (headersForConn frames 0 |>.map h2RecordText)}"])
      ++ (if countPathOn 1 "/three" == 1 && countPathOn 1 "/deferred" == 1 then []
          else [s!"CF8 conn1 expected /three and /deferred HEADERS, got {reprStr (headersForConn frames 1 |>.map h2RecordText)}"])
      ++ (if countPathOn 2 "/post-control" == 1 && countPathOn 2 "/post-three" == 1
            && countPath "/post-three" == 1 then []
          else [s!"CF8 POST control expected /post-control and one /post-three on conn2, got {reprStr (headers.map h2RecordText)}"])
      ++ (if countPathOn 3 "/once-control" == 1 && countPathOn 3 "/three-once" == 1
            && countPath "/three-once" == 1 then []
          else [s!"CF8 maxAttempts1 control expected one /three-once on conn3, got {reprStr (headers.map h2RecordText)}"])
      ++ (if countPathOn 4 "/hold-overflow" == 1
            && countPathOn 5 "/deferred-overflow" == 1
            && countPath "/overflow-post" == 0 then []
          else [s!"CF8 overflow HEADERS mismatch, got {reprStr (headers.map h2RecordText)}"])
      ++ (if goAwayOn 0 1 && goAwayOn 2 1 && goAwayOn 3 1 && goAwayOn 4 1 then []
          else [s!"CF8 expected GOAWAY last1 code11 on conns 0,2,3,4, got {reprStr (goAwayServer.map h2RecordText)}"])
      ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2
            && closes.contains 3 && closes.contains 4 && closes.contains 5 then []
          else [s!"CF8 expected closes of all connections 0-5, got {reprStr closes.toList}"]))

/-! ## Row CF9 - GOAWAY drain deadline -/

def runCF9 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let pingAckSeen ← Signal.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/held" => do
          let _ ← ctx.sendGoAway 1 0
          let _ ← ctx.sendPing "drainpng".toUTF8
          pure true
      | "PING_ACK", _ => do
          ioAsync (Signal.resolve pingAckSeen clientPush)
          pure true
      | "HEADERS", some "/deferred" => do
          let _ ← ctx.sendResponse frame.streamId "deferred".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF9" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
      (pendingLimit := 4) (drainDeadlineMs := 30)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"CF9 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          let heldOut ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/held") .awaitOnly
          match heldOut with
          | .error failure =>
              noteFailures failRef [s!"held openStream failed: {reprStr failure}"]
          | .ok heldHandle => do
              let _ ← Signal.await pingAckSeen
              let startedDeferred ← Signal.new
              let deferredTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve startedDeferred clientPush)
                TransportLeanin.Client.Standalone.run s
                  (getRequest port "/deferred"))
              let _ ← Signal.await startedDeferred
              awaitHarnessPending hc 1000
              let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
              let heldAwait ← TransportLeanin.Client.StreamHandle.await heldHandle
              let _ ← noteFailures failRef
                (expectStreamFailure "held await at drain deadline" isDrainDeadlineStream
                  ".stream (.transport .drainDeadline)" heldAwait)
              let deferredOutcome ← LeanIn.Task.Async.await deferredTask
              let _ ← noteFailures failRef
                (expectH2Outcome "deferred replacement run" 200 "deferred" []
                  deferredOutcome)
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CF9 close returned some error {reprStr err}"]
             | .error err => [s!"CF9 close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let events ← peer.eventsSnapshot
    let headersConn0 := headersForConn frames 0
    let headersConn1 := headersForConn frames 1
    let goAway? := frames.toList.findSome? fun frame =>
      if frame.direction == "server" && frame.kind == "GOAWAY" then some frame else none
    pure (driverFailures
      ++ (if accepts == 2 then []
          else [s!"expected exactly 2 accepted connections, got {accepts}"])
      ++ (if h2CloseEventsOk events 0 1 then []
          else [s!"expected connection 0 close before replacement accept 1, events {reprStr events.toList}"])
      ++ (if headersConn0.length == 1 && headerPathsOf frames == ["/held", "/deferred"] then []
          else [s!"expected HEADERS /held on conn0 then /deferred on conn1, got {reprStr (headerPathsOf frames)}"])
      ++ (if singleHeaderPath? frames 1 == some "/deferred" then []
          else [s!"replacement connection expected /deferred, got {reprStr (headersConn1.map h2RecordText)}"])
      ++ (match goAway? with
          | some frame =>
              if frame.lastStreamId? == some 1 then []
              else [s!"expected GOAWAY lastStreamId 1, got {h2RecordText frame}"]
          | none => ["peer did not record server GOAWAY"])
      ++ (if closes.contains 0 && closes.contains 1 then []
          else [s!"expected closes of connections 0 and 1, got {reprStr closes.toList}"]))

/-! ## Row CF10 - typed transport loss and failed-open error -/

def runCF10 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let headersSeen ← Signal.new
  let gateCloseLoss ← Gate.new
  let postHeadersSeen ← Signal.new
  let gatePostClose ← Gate.new
  let behaviorLoss : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/lost", 0 => do
          ioAsync (Signal.resolve headersSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateCloseLoss)
          pure false
      | "HEADERS", some "/lost", 1 => do
          let _ ← ctx.sendResponse frame.streamId "lost-retry".toUTF8
          pure true
      | "HEADERS", some "/queued", 1 => do
          let _ ← ctx.sendResponse frame.streamId "queued-retry".toUTF8
          pure true
      | "HEADERS", some "/post-lost", 2 => do
          ioAsync (Signal.resolve postHeadersSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gatePostClose)
          pure false
      | _, _, _ => pure true }
  let gateBadClose ← Gate.new
  let badAccepted ← Signal.new
  let behaviorBad : H2Behavior := {
    closeBeforeSettings := true
    preSettingsGate := some gateBadClose
    onReady := some (fun _ => ioAsync (Signal.resolve badAccepted clientPush))
    onFrame := fun _ _ _ => pure true }
  let behaviorAlwaysClose : H2Behavior := {
    closeBeforeSettings := true
    onFrame := fun _ _ _ => pure true }
  match ← startH2PeerList clientPush [behaviorLoss, behaviorBad, behaviorAlwaysClose] with
  | .error detail => finishRow "CF10" [s!"CF10 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerLoss, peerBad, peerAlways] =>
          let portLoss := peerLoss.port
          let portBad := peerBad.port
          let portAlways := peerAlways.port
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            -- Default retry: active + queued buffered GETs both retry on replacement conn1.
            let cfgLoss ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig portLoss (.negotiate) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgLoss controls with
            | .error err =>
                noteFailures failRef [s!"CF10 loss Standalone.new failed: {reprStr err}"]
            | .ok sLoss => do
                let activeTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sLoss
                    (getRequest portLoss "/lost"))
                let _ ← Signal.await headersSeen
                let queuedStarted ← Signal.new
                let queuedTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO
                    (Signal.resolve queuedStarted clientPush)
                  TransportLeanin.Client.Standalone.run sLoss
                    (getRequest portLoss "/queued"))
                let _ ← Signal.await queuedStarted
                let framesHeld ← LeanIn.Task.Async.ofIO (peerLoss.framesSnapshot)
                let acceptsHeld ← LeanIn.Task.Async.ofIO (peerLoss.acceptsCount)
                let _ ← noteFailures failRef
                  ((if headerPathsOf framesHeld == ["/lost"] then []
                    else [s!"CF10 active loss expected HEADERS [/lost] on conn0, got {headerPathsOf framesHeld}"])
                   ++ (if acceptsHeld == 1 then []
                       else [s!"CF10 active loss expected 1 accept while held, got {acceptsHeld}"]))
                LeanIn.Task.Async.ofIO (peerLoss.release gateCloseLoss)
                let activeOutcome ← LeanIn.Task.Async.await activeTask
                let queuedOutcome ← LeanIn.Task.Async.await queuedTask
                let _ ← noteFailures failRef
                  ((expectH2Outcome "CF10 retried active /lost" 200 "lost-retry" [] activeOutcome)
                   ++ (expectH2Outcome "CF10 retried queued /queued" 200 "queued-retry" [] queuedOutcome))
                let framesAfter ← LeanIn.Task.Async.ofIO (peerLoss.framesSnapshot)
                let eventsAfter ← LeanIn.Task.Async.ofIO (peerLoss.eventsSnapshot)
                let acceptsAfter ← LeanIn.Task.Async.ofIO (peerLoss.acceptsCount)
                let closesAfter ← LeanIn.Task.Async.ofIO (peerLoss.closesSnapshot)
                let headersLoss := framesAfter.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                let countLoss := fun (connId : Nat) (path : String) =>
                  headersLoss.filter (fun frame =>
                    frame.connId == connId && frame.path? == some path) |>.length
                let _ ← noteFailures failRef
                  ((if acceptsAfter == 2 then []
                    else [s!"CF10 loss replacement expected 2 accepts, got {acceptsAfter}"])
                   ++ (if h2CloseEventsOk eventsAfter 0 1 then []
                       else [s!"CF10 loss replacement expected close 0 before accept 1, events {reprStr eventsAfter.toList}"])
                   ++ (if countLoss 0 "/lost" == 1 && countLoss 1 "/lost" == 1
                         && countLoss 1 "/queued" == 1
                         && (headersLoss.filter (fun frame => frame.path? == some "/lost")).length == 2
                         && (headersLoss.filter (fun frame => frame.path? == some "/queued")).length == 1 then []
                       else [s!"CF10 retry HEADERS mismatch, got {reprStr (headersLoss.map h2RecordText)}"])
                   ++ (if closesAfter.contains 0 then []
                       else ["CF10 peer did not observe old connection close on loss"]))
                let closeLossOut ← TransportLeanin.Client.Standalone.close sLoss
                let _ ← noteFailures failRef
                  (match closeLossOut with
                   | .ok none => []
                   | .ok (some err) => [s!"CF10 loss standalone close some error {reprStr err}"]
                   | .error err => [s!"CF10 loss standalone close failed: {reprStr err}"])
                let _ ← peerLoss.awaitCloses 2
            -- Non-idempotent POST control: active loss is not replayed.
            let cfgPost ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig portLoss (.negotiate) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgPost controls with
            | .error err => noteFailures failRef [s!"CF10 POST control new failed: {reprStr err}"]
            | .ok sPost => do
                let postTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sPost
                    (makeRequest .post portLoss "/post-lost"))
                let _ ← Signal.await postHeadersSeen
                LeanIn.Task.Async.ofIO (peerLoss.release gatePostClose)
                let postOutcome ← LeanIn.Task.Async.await postTask
                let _ ← noteFailures failRef
                  (expectRunFailure "CF10 POST /post-lost" isConnectionLostFailure
                    "Failure.transport (.connectionLost _)" postOutcome)
                let framesPost ← LeanIn.Task.Async.ofIO (peerLoss.framesSnapshot)
                let acceptsPost ← LeanIn.Task.Async.ofIO (peerLoss.acceptsCount)
                let postHeaders := (headersForConn framesPost 2).filter (fun frame =>
                  frame.path? == some "/post-lost")
                let _ ← noteFailures failRef
                  ((if acceptsPost == 3 then []
                    else [s!"CF10 POST control expected no replacement accept beyond conn2, got {acceptsPost}"])
                   ++ (if postHeaders.length == 1 then []
                       else [s!"CF10 POST control expected one /post-lost HEADERS on conn2, got {reprStr (postHeaders.map h2RecordText)}"]))
                let closePost ← TransportLeanin.Client.Standalone.close sPost
                let _ ← noteFailures failRef
                  (match closePost with
                   | .ok none => []
                   | .ok (some err) => [s!"CF10 POST control close some error {reprStr err}"]
                   | .error err => [s!"CF10 POST control close failed: {reprStr err}"])
                let _ ← peerLoss.awaitCloses 3
            -- Failed-open controls use buffered Standalone.run.
            let cfgBad ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig portBad (.negotiate) (pendingLimit := 4)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgBad controls with
            | .error err => noteFailures failRef [s!"CF10 bad Standalone.new failed: {reprStr err}"]
            | .ok sBad => do
                let started1 ← Signal.new
                let task1 ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve started1 clientPush)
                  TransportLeanin.Client.Standalone.run sBad
                    (getRequest portBad "/bad1"))
                let _ ← Signal.await started1
                let started2 ← Signal.new
                let task2 ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve started2 clientPush)
                  TransportLeanin.Client.Standalone.run sBad
                    (getRequest portBad "/bad2"))
                let _ ← Signal.await started2
                let _ ← Signal.await badAccepted
                let acceptsBadBefore ← LeanIn.Task.Async.ofIO (peerBad.acceptsCount)
                let closesBadBefore ← LeanIn.Task.Async.ofIO (peerBad.closesSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsBadBefore == 1 then []
                    else [s!"CF10 failed-open maxAttempts1 expected one accept, got {acceptsBadBefore}"])
                   ++ (if closesBadBefore.isEmpty then []
                       else [s!"CF10 failed-open peer closed before gate release: {reprStr closesBadBefore.toList}"]))
                LeanIn.Task.Async.ofIO (peerBad.release gateBadClose)
                let out1 ← LeanIn.Task.Async.await task1
                let out2 ← LeanIn.Task.Async.await task2
                let _ ← noteFailures failRef
                  ((expectRunFailure "CF10 failed-open first wait" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" out1)
                   ++ (expectRunFailure "CF10 failed-open second wait" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" out2))
                let _ ← peerBad.awaitCloses 1
                let acceptsBadAfter ← LeanIn.Task.Async.ofIO (peerBad.acceptsCount)
                let _ ← noteFailures failRef
                  (if acceptsBadAfter == 1 then []
                   else [s!"CF10 failed-open peer accepted {acceptsBadAfter} connections, expected 1"])
                let closeBadOut ← TransportLeanin.Client.Standalone.close sBad
                let _ ← noteFailures failRef
                  (match closeBadOut with
                   | .ok none => []
                   | .ok (some err) => [s!"CF10 failed-open close some error {reprStr err}"]
                   | .error err => [s!"CF10 failed-open close failed: {reprStr err}"])
            -- Default retry against always-close-before-SETTINGS: 3 attempts then connectionLost.
            let cfgAlways ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig portAlways (.negotiate) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgAlways controls with
            | .error err => noteFailures failRef [s!"CF10 always-close Standalone.new failed: {reprStr err}"]
            | .ok sAlways => do
                let alwaysOut ← TransportLeanin.Client.Standalone.run sAlways
                  (getRequest portAlways "/retry-always")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF10 default retry failed-open" isConnectionLostFailure
                    "Failure.transport (.connectionLost _)" alwaysOut)
                let acceptsAlways ← LeanIn.Task.Async.ofIO (peerAlways.acceptsCount)
                let closesAlways ← LeanIn.Task.Async.ofIO (peerAlways.closesSnapshot)
                let eventsAlways ← LeanIn.Task.Async.ofIO (peerAlways.eventsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsAlways == 3 then []
                    else [s!"CF10 default-retry failed-open expected 3 accepts, got {acceptsAlways}"])
                  ++ (if closesAlways.size == 3 then []
                      else [s!"CF10 default-retry failed-open expected 3 closes, got {reprStr closesAlways.toList}"])
                   ++ (if eventsAlways.toList ==
                         ["accept 0", "close 0", "accept 1", "close 1", "accept 2", "close 2"] then []
                       else [s!"CF10 default-retry failed-open expected close before each next accept, events {reprStr eventsAlways.toList}"]))
                let _ ← peerAlways.awaitCloses 3
                -- Stream initial open failure mirrors Session openPolicyCore: no open retry.
                let openFail ← TransportLeanin.Client.Standalone.openStream sAlways
                  (getRequest portAlways "/stream-open-fail") .awaitOnly
                let _ ← noteFailures failRef
                  (expectStreamFailure "CF10 stream initial open failure" isConnectionLostStream
                    ".stream (.transport (.connectionLost _))" openFail)
                let acceptsAfterStream ← LeanIn.Task.Async.ofIO (peerAlways.acceptsCount)
                let _ ← noteFailures failRef
                  (if acceptsAfterStream == 4 then []
                   else [s!"CF10 stream initial open failure expected one more accept (4), got {acceptsAfterStream}"])
                let _ ← peerAlways.awaitCloses 4
                let closeAlways ← TransportLeanin.Client.Standalone.close sAlways
                let _ ← noteFailures failRef
                  (match closeAlways with
                   | .ok none => []
                   | .ok (some err) => [s!"CF10 always-close standalone close some error {reprStr err}"]
                   | .error err => [s!"CF10 always-close standalone close failed: {reprStr err}"])
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF10 driver threw: {error}"])
          let peer1Failure? ← peerLoss.failureText?
          let peer2Failure? ← peerBad.failureText?
          let peer3Failure? ← peerAlways.failureText?
          let stopFailures ← stopH2PeerList peers
          finishRow "CF10" (driverResult?.getD []
            ++ stopFailures.map (fun detail => s!"CF10 peer teardown failed: {detail}")
            ++ (match peer1Failure? with | some detail => [s!"CF10 loss peer failure: {detail}"] | none => [])
            ++ (match peer2Failure? with | some detail => [s!"CF10 failed-open peer failure: {detail}"] | none => [])
            ++ (match peer3Failure? with | some detail => [s!"CF10 always-close peer failure: {detail}"] | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF10" (["CF10 expected three h2 peers"] ++ stopFailures)

def isUnboundError : TransportLeanin.Client.Error → Bool
  | .unboundContext => true
  | _ => false

/-! ## Row CF11 - h2 close lifecycle -/

def runCF11 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let active1Seen ← Signal.new
  let gateActive1 ← Gate.new
  let pingAck2 ← Signal.new
  let behavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/active1", 0 => do
          ioAsync (Signal.resolve active1Seen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateActive1)
          let _ ← ctx.sendResponse frame.streamId "active1".toUTF8
          pure true
      | "HEADERS", some "/held2", 1 => do
          let _ ← ctx.sendGoAway 1 0
          let _ ← ctx.sendPing "drainph2".toUTF8
          pure true
      | "PING_ACK", _, _ => do
          ioAsync (Signal.resolve pingAck2 clientPush)
          pure true
      | _, _, _ => pure true }
  withH2Peer clientPush behavior "CF11" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg1 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.negotiate) (pendingLimit := 2))
      match ← TransportLeanin.Client.Standalone.new e cfg1 controls with
      | .error err =>
          noteFailures failRef [s!"CF11 phase1 Standalone.new failed: {reprStr err}"]
      | .ok s1 => do
          let h1Out ← TransportLeanin.Client.Standalone.openStream s1
            (getRequest port "/active1") .awaitOnly
          match h1Out with
          | .error failure =>
              noteFailures failRef [s!"phase1 active openStream failed: {reprStr failure}"]
          | .ok h1 => do
              let _ ← Signal.await active1Seen
              let startedQueued ← Signal.new
              let queuedTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve startedQueued clientPush)
                TransportLeanin.Client.Standalone.run s1
                  (getRequest port "/queued1"))
              let _ ← Signal.await startedQueued
              let framesHeld ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let acceptsHeld ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                ((if acceptsHeld == 1 then []
                  else [s!"phase1 expected 1 accept, got {acceptsHeld}"])
                 ++ (if headerPathsOf framesHeld == ["/active1"] then []
                     else [s!"phase1 queued stream wrote HEADERS while active held: {headerPathsOf framesHeld}"]))
              let closeStarted ← Signal.new
              let closeTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve closeStarted clientPush)
                TransportLeanin.Client.Standalone.close s1)
              let _ ← Signal.await closeStarted
              let queuedOutcome ← LeanIn.Task.Async.await queuedTask
              let _ ← noteFailures failRef
                (expectRunFailure "phase1 queued while closing" isClosingFailure
                  "Failure.transport (.closing)" queuedOutcome)
              LeanIn.Task.Async.ofIO (peer.release gateActive1)
              let activeAwait ← TransportLeanin.Client.StreamHandle.await h1
              let _ ← noteFailures failRef
                (expectH2StreamResponse "phase1 active await" 200 "active1" [] activeAwait)
              let closeOutcome ← LeanIn.Task.Async.await closeTask
              let _ ← noteFailures failRef
                (match closeOutcome with
                 | .ok none => []
                 | .ok (some err) => [s!"phase1 close returned some error {reprStr err}"]
                 | .error err => [s!"phase1 close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 1
              let secondClose ← TransportLeanin.Client.Standalone.close s1
              let _ ← noteFailures failRef
                (match secondClose with
                 | .ok none => []
                 | .ok (some err) => [s!"phase1 second close returned some error {reprStr err}"]
                 | .error err => [s!"phase1 second close failed: {reprStr err}"])
              let postRun ← TransportLeanin.Client.Standalone.run s1
                (getRequest port "/post1")
              let _ ← noteFailures failRef
                (expectRunFailure "phase1 post-close run" isClosedFailure
                  "Failure.transport (Error.closed)" postRun)
              let postOpen ← TransportLeanin.Client.Standalone.openStream s1
                (getRequest port "/post1") .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure "phase1 post-close openStream" isStreamClosed
                  ".stream (.transport .closed)" postOpen)
      let cfg2 ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfigFor "http" port (.negotiate) (drainDeadlineMs := 30))
      match ← TransportLeanin.Client.Standalone.new e cfg2 controls with
      | .error err =>
          noteFailures failRef [s!"CF11 phase2 Standalone.new failed: {reprStr err}"]
      | .ok s2 => do
          let h2Out ← TransportLeanin.Client.Standalone.openStream s2
            (getRequest port "/held2") .awaitOnly
          match h2Out with
          | .error failure =>
              noteFailures failRef [s!"phase2 held openStream failed: {reprStr failure}"]
          | .ok h2 => do
              let _ ← Signal.await pingAck2
              awaitHarnessPending hc 1000
              let close2Started ← Signal.new
              let close2Task ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve close2Started clientPush)
                TransportLeanin.Client.Standalone.close s2)
              let _ ← Signal.await close2Started
              advanceHarnessPending hc 8 32
              let heldAwait ← TransportLeanin.Client.StreamHandle.await h2
              let _ ← noteFailures failRef
                (expectStreamFailure "phase2 held await at drain deadline" isDrainDeadlineStream
                  ".stream (.transport .drainDeadline)" heldAwait)
              let close2Outcome ← LeanIn.Task.Async.await close2Task
              let _ ← noteFailures failRef
                (match close2Outcome with
                 | .ok none => []
                 | .ok (some err) => [s!"phase2 close returned some error {reprStr err}"]
                 | .error err => [s!"phase2 close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 2
              let secondClose2 ← TransportLeanin.Client.Standalone.close s2
              let _ ← noteFailures failRef
                (match secondClose2 with
                 | .ok none => []
                 | .ok (some err) => [s!"phase2 second close returned some error {reprStr err}"]
                 | .error err => [s!"phase2 second close failed: {reprStr err}"])
              let postRun2 ← TransportLeanin.Client.Standalone.run s2
                (getRequest port "/post2")
              let _ ← noteFailures failRef
                (expectRunFailure "phase2 post-close run" isClosedFailure
                  "Failure.transport (Error.closed)" postRun2)
              let postOpen2 ← TransportLeanin.Client.Standalone.openStream s2
                (getRequest port "/post2") .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure "phase2 post-close openStream" isStreamClosed
                  ".stream (.transport .closed)" postOpen2)
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let paths := headerPathsOf frames
    let goAwayCount := frameCount frames fun frame =>
      frame.direction == "server" && frame.kind == "GOAWAY"
    let clientPingAcks := frameCount frames fun frame =>
      frame.direction == "client" && frame.kind == "PING_ACK"
    pure (driverFailures
      ++ (if accepts == 2 then []
          else [s!"expected 2 accepted connections across phases, got {accepts}"])
      ++ (if paths == ["/active1", "/held2"] then []
          else [s!"expected only /active1 and /held2 HEADERS, got {paths}"])
      ++ (if closes.contains 0 && closes.contains 1 then []
          else [s!"expected closes of connections 0 and 1, got {reprStr closes.toList}"])
      ++ (if goAwayCount == 1 then []
          else [s!"expected one server GOAWAY in phase 2, got {goAwayCount}"])
      ++ (if clientPingAcks >= 1 then []
          else ["client did not acknowledge phase 2 PING"]))

def isStreamBodyTooLargeRefusal (limit : Nat) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal (.bodyTooLarge l) => l == limit
  | _ => false

def checkStreamOpOnWorker {α : Type} (failRef : Std.Mutex (List String))
    (label : String) (e : CheckExecutor) (worker : Nat)
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α))
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : LeanIn.Task.Async Unit := do
  let result ← runStreamOpOnWorker e worker action
  match result with
  | .error msg => noteFailures failRef [s!"{label}: {msg}"]
  | .ok outcome => noteFailures failRef (expectStreamFailure label pred detail outcome)

def checkStreamOpUnbound {α : Type} (failRef : Std.Mutex (List String))
    (label : String) (e : CheckExecutor)
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α))
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : LeanIn.Task.Async Unit := do
  let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
  let result? ← LeanIn.Task.Async.ofIO (runStepCapture action unboundCtx)
  match result? with
  | none => noteFailures failRef [s!"{label}: unbound step did not complete inline"]
  | some outcome => noteFailures failRef (expectStreamFailure label pred detail outcome)

def checkStreamOpForeign {α : Type} (failRef : Std.Mutex (List String))
    (label : String) (target : CheckExecutor)
    (driverPush : LeanIn.Task.Item → BaseIO Unit)
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α))
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : LeanIn.Task.Async Unit := do
  let outcome ← runOnForeignExecutor target driverPush action
  noteFailures failRef (expectStreamFailure label pred detail outcome)

/-! ## Row CF13-h2 - h2 standalone worker binding and no registry -/

def runCF13H2 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := pinnedPushTo e 0
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/owner" => do
          let _ ← ctx.sendResponse frame.streamId "owner".toUTF8
          pure true
      | "HEADERS", some "/reuse" => do
          let _ ← ctx.sendResponse frame.streamId "reuse".toUTF8
          pure true
      | "HEADERS", some "/second" => do
          let _ ← ctx.sendResponse frame.streamId "second".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF13-h2" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
      (maxConnections := 2)
    let token0 := laneTokenAt e 0
    let token1 := laneTokenAt e 1
    let failRef ← Std.Mutex.new ([] : List String)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async Unit := do
      let sRes ← callOnWorker e 0
        (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
      match sRes with
      | .error msg => noteFailures failRef [s!"CF13-h2 new lane call failed: {msg}"]
      | .ok (.error err) =>
          noteFailures failRef [s!"CF13-h2 Standalone.new returned error {reprStr err}"]
      | .ok (.ok s) => do
          let accepts0 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if accepts0 == 0 then []
             else [s!"h2 Standalone.new opened {accepts0} sockets, expected 0"])
          let ownerRun ← callOnWorker e 0
            (pinnedAsync (TransportLeanin.Client.Standalone.run s
              (getRequest port "/owner")))
          let _ ← noteFailures failRef
            (match ownerRun with
             | .error msg => [s!"worker-0 run lane call failed: {msg}"]
             | .ok outcome => expectH2Outcome "worker-0 run" 200 "owner" [] outcome)
          let framesOwner ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsOwner ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsOwner == 1 then []
              else [s!"worker-0 run expected 1 accept, got {acceptsOwner}"])
             ++ (if headerPathsOf framesOwner == ["/owner"] then []
                 else [s!"worker-0 run expected HEADERS [/owner], got {headerPathsOf framesOwner}"]))
          let wrongRun ← callOnWorker e 1
            (pinnedAsync (TransportLeanin.Client.Standalone.run s
              (getRequest port "/wrong")))
          let _ ← noteFailures failRef
            (match wrongRun with
             | .error msg => [s!"worker-1 run lane call failed: {msg}"]
             | .ok outcome =>
                 expectRunFailure "worker-1 run" (isWrongWorkerFailure token0 token1)
                   "Failure.transport (Error.wrongWorker token0 token1)" outcome)
          let wrongOpen ← callOnWorker e 1
            (pinnedAsync (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/wrong") .awaitOnly))
          let _ ← noteFailures failRef
            (match wrongOpen with
             | .error msg => [s!"worker-1 openStream lane call failed: {msg}"]
             | .ok outcome =>
                 expectStreamFailure "worker-1 openStream" isStreamWrongWorker
                   ".refusal .wrongWorker" outcome)
          let wrongClose ← callOnWorker e 1
            (pinnedAsync (TransportLeanin.Client.Standalone.close s))
          let _ ← noteFailures failRef
            (match wrongClose with
             | .error msg => [s!"worker-1 close lane call failed: {msg}"]
             | .ok outcome =>
                 expectCloseFailure "worker-1 close" (isWrongWorkerError token0 token1)
                   "Error.wrongWorker token0 token1" outcome)
          let framesWrong ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsWrong ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let closesWrong ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsWrong == 1 then []
              else [s!"wrong-worker calls changed accepts to {acceptsWrong}"])
             ++ (if headerPathsOf framesWrong == ["/owner"] then []
                 else [s!"wrong-worker calls wrote peer frames: {headerPathsOf framesWrong}"])
             ++ (if closesWrong.isEmpty then []
                 else [s!"wrong-worker calls closed connection: {reprStr closesWrong.toList}"]))
          let e2New ← runOnForeignExecutor e2 clientPush
            (TransportLeanin.Client.Standalone.new e config controls)
          let _ ← noteFailures failRef
            (match e2New with
             | .error .wrongExecutor => []
             | .error err => [s!"foreign-executor new expected wrongExecutor, got {reprStr err}"]
             | .ok _ => ["foreign-executor new unexpectedly returned a standalone"])
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let newUnbound? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Standalone.new e config controls) unboundCtx)
          let _ ← noteFailures failRef
            (match newUnbound? with
             | some (.error .unboundContext) => []
             | some (.error err) => [s!"unbound new expected .unboundContext, got {reprStr err}"]
             | some (.ok _) => ["unbound new unexpectedly returned a standalone"]
             | none => ["unbound new step did not complete inline"])
          let runUnbound? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Standalone.run s
              (getRequest port "/unbound")) unboundCtx)
          let _ ← noteFailures failRef
            (match runUnbound? with
             | some outcome => expectRunFailure "unbound run" isUnboundFailure
                 "Failure.transport (Error.unboundContext)" outcome
             | none => ["unbound run step did not complete inline"])
          let openUnbound? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/unbound") .awaitOnly) unboundCtx)
          let _ ← noteFailures failRef
            (match openUnbound? with
             | some outcome => expectStreamFailure "unbound openStream" isStreamUnbound
                 ".refusal .unboundContext" outcome
             | none => ["unbound openStream step did not complete inline"])
          let closeUnbound? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Standalone.close s) unboundCtx)
          let _ ← noteFailures failRef
            (match closeUnbound? with
             | some outcome => expectCloseFailure "unbound close" isUnboundError
                 "Error.unboundContext" outcome
             | none => ["unbound close step did not complete inline"])
          let reuseRun ← callOnWorker e 0
            (pinnedAsync (TransportLeanin.Client.Standalone.run s
              (getRequest port "/reuse")))
          let _ ← noteFailures failRef
            (match reuseRun with
             | .error msg => [s!"worker-0 reuse lane call failed: {msg}"]
             | .ok outcome => expectH2Outcome "worker-0 reuse run" 200 "reuse" [] outcome)
          let framesReuse ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsReuse ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let closesReuse ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsReuse == 1 then []
              else [s!"wrong-worker close caused a new accept: {acceptsReuse}"])
             ++ (if headerPathsOf framesReuse == ["/owner", "/reuse"] then []
                 else [s!"expected owner/reuse HEADERS, got {headerPathsOf framesReuse}"])
             ++ (if closesReuse.isEmpty then []
                 else [s!"wrong-worker close closed the owner connection: {reprStr closesReuse.toList}"]))
          let s2Res ← callOnWorker e 0
            (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
          match s2Res with
          | .error msg => noteFailures failRef [s!"CF13-h2 second new lane call failed: {msg}"]
          | .ok (.error err) =>
              noteFailures failRef [s!"CF13-h2 second Standalone.new error {reprStr err}"]
          | .ok (.ok s2) => do
              let secondRun ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.run s2
                  (getRequest port "/second")))
              let _ ← noteFailures failRef
                (match secondRun with
                 | .error msg => [s!"worker-0 second run lane call failed: {msg}"]
                 | .ok outcome => expectH2Outcome "worker-0 second run" 200 "second" [] outcome)
              let framesSecond ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let acceptsSecond ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                ((if acceptsSecond == 2 then []
                  else [s!"two h2 standalones expected 2 accepts, got {acceptsSecond}"])
                 ++ (if headerPathsOf framesSecond == ["/owner", "/reuse", "/second"] then []
                     else [s!"expected HEADERS [/owner,/reuse,/second], got {headerPathsOf framesSecond}"])
                 ++ (if singleHeaderPath? framesSecond 1 == some "/second" then []
                     else ["second standalone did not use its own new h2 connection 1"]))
              let s2Close ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.close s2))
              let _ ← noteFailures failRef
                (match s2Close with
                 | .error msg => [s!"second close lane call failed: {msg}"]
                 | .ok outcome =>
                     match outcome with
                     | .ok none => []
                     | .ok (some err) => [s!"second close returned some error {reprStr err}"]
                     | .error err => [s!"second close returned error {reprStr err}"])
              let _ ← peer.awaitCloses 1
              let closesS2 ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (if closesS2.contains 1 then []
                 else [s!"expected peer to observe second connection close 1, got {reprStr closesS2.toList}"])
              let sClose ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.close s))
              let _ ← noteFailures failRef
                (match sClose with
                 | .error msg => [s!"owner close lane call failed: {msg}"]
                 | .ok outcome =>
                     match outcome with
                     | .ok none => []
                     | .ok (some err) => [s!"owner close returned some error {reprStr err}"]
                     | .error err => [s!"owner close returned error {reprStr err}"])
              let _ ← peer.awaitCloses 2
              let secondClose ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.close s))
              let _ ← noteFailures failRef
                (match secondClose with
                 | .error msg => [s!"owner second close lane call failed: {msg}"]
                 | .ok outcome =>
                     match outcome with
                     | .ok none => []
                     | .ok (some err) => [s!"owner second close returned some error {reprStr err}"]
                     | .error err => [s!"owner second close returned error {reprStr err}"])
              let postRun ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.run s
                  (getRequest port "/post")))
              let _ ← noteFailures failRef
                (match postRun with
                 | .error msg => [s!"post-close run lane call failed: {msg}"]
                 | .ok outcome => expectRunFailure "post-close run" isClosedFailure
                     "Failure.transport (Error.closed)" outcome)
              let postOpen ← callOnWorker e 0
                (pinnedAsync (TransportLeanin.Client.Standalone.openStream s
                  (getRequest port "/post") .awaitOnly))
              let _ ← noteFailures failRef
                (match postOpen with
                 | .error msg => [s!"post-close openStream lane call failed: {msg}"]
                 | .ok outcome => expectStreamFailure "post-close openStream" isStreamClosed
                     ".stream (.transport .closed)" outcome)
    let failures ← do
      try
        LeanIn.Runtime.runFresh e driver
        let driverFailures ← failRef.atomically do pure (← get)
        let frames ← peer.framesSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let headers0 := headersForConn frames 0
        let headers1 := headersForConn frames 1
        pure (driverFailures
          ++ (if accepts == 2 then []
              else [s!"expected 2 accepted h2 connections, got {accepts}"])
          ++ (if headerPathsOf frames == ["/owner", "/reuse", "/second"] then []
              else [s!"expected only /owner,/reuse,/second HEADERS, got {headerPathsOf frames}"])
          ++ (if headers0.length == 2 && headers1.length == 1 then []
              else [s!"expected 2 headers on conn0 and 1 on conn1, got {headers0.length}/{headers1.length}"])
          ++ (if closes.contains 0 && closes.contains 1 then []
              else [s!"expected closes of connections 0 and 1, got {reprStr closes.toList}"]))
      finally
        finishCarriers worker1Carriers
        finishCarriers e2Carriers
    pure failures

/-! ## Row CF14-h2 - h2 owner-bound stream handles -/

def runCF14H2 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let subStreamRef ← IO.mkRef (none : Option UInt32)
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind with
      | "HEADERS" => do
          match record.path? with
          | some "/await" => do
              let _ ← ctx.sendResponse frame.streamId "await-body".toUTF8
              pure true
          | some "/duplex" => do
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "duplex")]
              let _ ← ctx.sendData frame.streamId "alpha".toUTF8 false
              let _ ← ctx.sendData frame.streamId "beta".toUTF8 true
              pure true
          | some "/sub" => do
              ioAsync (subStreamRef.set (some frame.streamId))
              let _ ← ctx.sendHeaders frame.streamId
              let _ ← ctx.sendData frame.streamId "m1".toUTF8 false
              pure true
          | some "/cancel-live" => do
              let _ ← ctx.sendHeaders frame.streamId
              pure true
          | some "/deadline-live" => do
              let _ ← ctx.sendHeaders frame.streamId
              pure true
          | some "/sibling" => do
              let _ ← ctx.sendResponse frame.streamId "sibling".toUTF8
              pure true
          | some "/limit" => do
              let _ ← ctx.sendResponse frame.streamId "123456".toUTF8
              pure true
          | _ => pure true
      | "DATA" => do
          let sub? ← ioAsync subStreamRef.get
          match sub? with
          | some subId =>
              if frame.streamId == subId && record.endStream then do
                let _ ← ctx.sendData subId "m2".toUTF8 true
                pure true
              else pure true
          | none => pure true
      | _ => pure true }
  withH2Peer driverPush behavior "CF14-h2" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
    let failRef ← Std.Mutex.new ([] : List String)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async Unit := do
      let sRes ← callOnWorker e 0
        (pinnedAsync (TransportLeanin.Client.Standalone.new e config controls))
      match sRes with
      | .error msg => noteFailures failRef [s!"CF14-h2 new lane call failed: {msg}"]
      | .ok (.error err) =>
          noteFailures failRef [s!"CF14-h2 Standalone.new failed: {reprStr err}"]
      | .ok (.ok s) => do
          -- (a) await-only handle
          let awaitOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/await") .awaitOnly)
          match awaitOut with
          | .error msg => noteFailures failRef [s!"/await openStream lane call failed: {msg}"]
          | .ok (.error failure) =>
              noteFailures failRef [s!"/await openStream failed: {reprStr failure}"]
          | .ok (.ok hAwait) => do
              let nextAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? hAwait)
              let _ ← noteFailures failRef
                (match nextAwait with
                 | .ok outcome => expectStreamNextNone "await-only next?" outcome
                 | .error msg => [s!"await-only next? lane call failed: {msg}"])
              let awaitRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hAwait)
              let _ ← noteFailures failRef
                (match awaitRes with
                 | .ok outcome =>
                     expectH2StreamResponse "await-only await" 200 "await-body" [] outcome
                 | .error msg => [s!"await-only await lane call failed: {msg}"])
              let idAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.streamId? hAwait)
              let framesAwait ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match idAwait with
                 | .ok (.ok (some id)) =>
                     if headerStreamIdForPath? framesAwait "/await" == some id then []
                     else [s!"await-only streamId? {id} does not equal peer HEADERS id"]
                 | .ok (.ok none) => ["await-only streamId? returned none"]
                 | .ok (.error failure) => [s!"await-only streamId? failed: {reprStr failure}"]
                 | .error msg => [s!"await-only streamId? lane call failed: {msg}"])
          -- (b) duplex handle
          let dupOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/duplex") .duplex)
          match dupOut with
          | .error msg => noteFailures failRef [s!"/duplex openStream lane call failed: {msg}"]
          | .ok (.error failure) =>
              noteFailures failRef [s!"/duplex openStream failed: {reprStr failure}"]
          | .ok (.ok duplexHandle) => do
              let dupIdRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.streamId? duplexHandle)
              let dupId? :=
                match dupIdRes with
                | .ok (.ok (some id)) => some id
                | _ => none
              let _ ← noteFailures failRef
                (match dupIdRes with
                 | .ok (.ok (some _)) => []
                 | .ok (.ok none) => ["duplex streamId? returned none"]
                 | .ok (.error failure) => [s!"duplex streamId? failed: {reprStr failure}"]
                 | .error msg => [s!"duplex streamId? lane call failed: {msg}"])
              -- Wrong-worker, unbound and foreign-executor calls on all six operations.
              checkStreamOpOnWorker failRef "duplex worker-1 streamId?" e 1
                (TransportLeanin.Client.StreamHandle.streamId? duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpOnWorker failRef "duplex worker-1 next?" e 1
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpOnWorker failRef "duplex worker-1 await" e 1
                (TransportLeanin.Client.StreamHandle.await duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpOnWorker failRef "duplex worker-1 complete" e 1
                (TransportLeanin.Client.StreamHandle.complete duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpOnWorker failRef "duplex worker-1 cancel" e 1
                (TransportLeanin.Client.StreamHandle.cancel duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpOnWorker failRef "duplex worker-1 deadline" e 1
                (TransportLeanin.Client.StreamHandle.deadline duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpUnbound failRef "duplex unbound streamId?" e
                (TransportLeanin.Client.StreamHandle.streamId? duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpUnbound failRef "duplex unbound next?" e
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpUnbound failRef "duplex unbound await" e
                (TransportLeanin.Client.StreamHandle.await duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpUnbound failRef "duplex unbound complete" e
                (TransportLeanin.Client.StreamHandle.complete duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpUnbound failRef "duplex unbound cancel" e
                (TransportLeanin.Client.StreamHandle.cancel duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpUnbound failRef "duplex unbound deadline" e
                (TransportLeanin.Client.StreamHandle.deadline duplexHandle)
                isStreamUnbound ".refusal .unboundContext"
              checkStreamOpForeign failRef "duplex foreign streamId?" e2 driverPush
                (TransportLeanin.Client.StreamHandle.streamId? duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpForeign failRef "duplex foreign next?" e2 driverPush
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpForeign failRef "duplex foreign await" e2 driverPush
                (TransportLeanin.Client.StreamHandle.await duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpForeign failRef "duplex foreign complete" e2 driverPush
                (TransportLeanin.Client.StreamHandle.complete duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpForeign failRef "duplex foreign cancel" e2 driverPush
                (TransportLeanin.Client.StreamHandle.cancel duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              checkStreamOpForeign failRef "duplex foreign deadline" e2 driverPush
                (TransportLeanin.Client.StreamHandle.deadline duplexHandle)
                isStreamWrongWorker ".refusal .wrongWorker"
              let framesRefused ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let closesRefused ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (let dupId := dupId?.getD 0
                 let extraClient := framesRefused.toList.filter fun frame =>
                   frame.direction == "client" && frame.streamId == dupId
                     && frame.kind != "HEADERS"
                 (if extraClient.isEmpty then []
                  else [s!"owner refusals sent extra client frames for duplex: {reprStr (extraClient.map h2RecordText)}"])
                 ++ (if closesRefused.isEmpty then []
                     else [s!"owner refusals closed connection: {reprStr closesRefused.toList}"]))
              let next1 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
              let _ ← noteFailures failRef
                (match next1 with
                 | .ok (.ok (some (.piece (.data bytes)))) =>
                     if bytes == "alpha".toUTF8 then []
                     else [s!"duplex first next? expected alpha, got {describeBytes bytes}"]
                 | .ok (.ok other) => [s!"duplex first next? expected piece alpha, got {describeStreamEventOption other}"]
                 | .ok (.error failure) => [s!"duplex first next? failed: {reprStr failure}"]
                 | .error msg => [s!"duplex first next? lane call failed: {msg}"])
              let next2 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
              let _ ← noteFailures failRef
                (match next2 with
                 | .ok (.ok (some (.piece (.data bytes)))) =>
                     if bytes == "beta".toUTF8 then []
                     else [s!"duplex second next? expected beta, got {describeBytes bytes}"]
                 | .ok (.ok other) => [s!"duplex second next? expected piece beta, got {describeStreamEventOption other}"]
                 | .ok (.error failure) => [s!"duplex second next? failed: {reprStr failure}"]
                 | .error msg => [s!"duplex second next? lane call failed: {msg}"])
              let next3 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? duplexHandle)
              let _ ← noteFailures failRef
                (match next3 with
                 | .ok outcome => expectStreamNextNone "duplex third next?" outcome
                 | .error msg => [s!"duplex third next? lane call failed: {msg}"])
              let dupAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await duplexHandle)
              let _ ← noteFailures failRef
                (match dupAwait with
                 | .ok outcome => expectH2StreamResponse "duplex await" 200 "alphabeta" [] outcome
                 | .error msg => [s!"duplex await lane call failed: {msg}"])
              let framesDup ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match dupId? with
                 | some dupId =>
                     if headerStreamIdForPath? framesDup "/duplex" == some dupId then []
                     else [s!"duplex streamId? {dupId} does not equal peer HEADERS id"]
                 | none => ["duplex had no stream id"])
          -- (c) subscription handle
          let sourceGate ← LeanIn.Task.Async.ofIO SourceGate.new
          let subRequest : Request := {
            method := .post
            url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/sub" }
            bodySource := some (gatedBodySource sourceGate) }
          let subOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s subRequest .subscription)
          match subOut with
          | .error msg => noteFailures failRef [s!"/sub openStream lane call failed: {msg}"]
          | .ok (.error failure) =>
              noteFailures failRef [s!"/sub openStream failed: {reprStr failure}"]
          | .ok (.ok subHandle) => do
              let subNext1 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? subHandle)
              let _ ← noteFailures failRef
                (match subNext1 with
                 | .ok (.ok (some (.message bytes))) =>
                     if bytes == "m1".toUTF8 then []
                     else [s!"subscription first next? expected m1, got {describeBytes bytes}"]
                 | .ok (.ok other) => [s!"subscription first next? expected message m1, got {describeStreamEventOption other}"]
                 | .ok (.error failure) => [s!"subscription first next? failed: {reprStr failure}"]
                 | .error msg => [s!"subscription first next? lane call failed: {msg}"])
              let subComplete ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.complete subHandle)
              let _ ← noteFailures failRef
                (match subComplete with
                 | .ok outcome => expectStreamOkUnit "subscription complete" outcome
                 | .error msg => [s!"subscription complete lane call failed: {msg}"])
              LeanIn.Task.Async.ofIO sourceGate.release
              let subNext2 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? subHandle)
              let _ ← noteFailures failRef
                (match subNext2 with
                 | .ok (.ok (some (.message bytes))) =>
                     if bytes == "m2".toUTF8 then []
                     else [s!"subscription second next? expected m2, got {describeBytes bytes}"]
                 | .ok (.ok other) => [s!"subscription second next? expected message m2, got {describeStreamEventOption other}"]
                 | .ok (.error failure) => [s!"subscription second next? failed: {reprStr failure}"]
                 | .error msg => [s!"subscription second next? lane call failed: {msg}"])
              let subAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await subHandle)
              let _ ← noteFailures failRef
                (match subAwait with
                 | .ok outcome =>
                     expectH2StreamResponse "subscription await" 200 "m1m2" [] outcome
                 | .error msg => [s!"subscription await lane call failed: {msg}"])
              let framesSub ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match headerStreamIdForPath? framesSub "/sub" with
                 | some subId =>
                     let endStreamData := framesSub.toList.filter fun frame =>
                       frame.direction == "client" && frame.kind == "DATA"
                         && frame.streamId == subId && frame.endStream
                     if !endStreamData.isEmpty then []
                     else ["subscription complete did not send client DATA END_STREAM"]
                 | none => ["peer did not record HEADERS /sub"])
          -- (d) live cancel/deadline beside a sibling stream
          let cancelOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cancel-live") .awaitOnly)
          let deadlineOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/deadline-live") .awaitOnly)
          let siblingOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/sibling") .awaitOnly)
          match cancelOut, deadlineOut, siblingOut with
          | .ok (.ok cancelHandle), .ok (.ok deadlineHandle), .ok (.ok siblingHandle) => do
              let cancelRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.cancel cancelHandle)
              let deadlineRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.deadline deadlineHandle)
              let _ ← noteFailures failRef
                ((match cancelRes with
                  | .ok outcome => expectStreamOkUnit "cancel live" outcome
                  | .error msg => [s!"cancel lane call failed: {msg}"])
                 ++ (match deadlineRes with
                     | .ok outcome => expectStreamOkUnit "deadline live" outcome
                     | .error msg => [s!"deadline lane call failed: {msg}"]))
              let siblingAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await siblingHandle)
              let cancelAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await cancelHandle)
              let deadlineAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await deadlineHandle)
              let _ ← noteFailures failRef
                ((match siblingAwait with
                  | .ok outcome =>
                      expectH2StreamResponse "sibling await" 200 "sibling" [] outcome
                  | .error msg => [s!"sibling await lane call failed: {msg}"])
                 ++ (match cancelAwait with
                     | .ok outcome =>
                         expectStreamFailure "cancelled handle await" isStreamCancelled
                           ".stream .cancelled" outcome
                     | .error msg => [s!"cancelled await lane call failed: {msg}"])
                 ++ (match deadlineAwait with
                     | .ok outcome =>
                         expectStreamFailure "deadline handle await" isStreamDeadline
                           ".stream .deadline" outcome
                     | .error msg => [s!"deadline await lane call failed: {msg}"]))
              let framesRst ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (let cancelId? := headerStreamIdForPath? framesRst "/cancel-live"
                 let deadlineId? := headerStreamIdForPath? framesRst "/deadline-live"
                 let siblingId? := headerStreamIdForPath? framesRst "/sibling"
                 let rstFrames := framesRst.toList.filter fun frame =>
                   frame.direction == "client" && frame.kind == "RST_STREAM"
                 match cancelId?, deadlineId? with
                 | some cancelId, some deadlineId =>
                     let cancelRst := rstFrames.filter (fun frame => frame.streamId == cancelId)
                     let deadlineRst := rstFrames.filter (fun frame => frame.streamId == deadlineId)
                     let siblingRst :=
                       match siblingId? with
                       | some sid => rstFrames.filter (fun (frame : H2FrameRecord) => frame.streamId == sid)
                       | none => []
                     (if cancelRst.length == 1 && singleErrorCode? cancelRst == some 8 then []
                      else [s!"cancel expected one RST_STREAM code 8 for stream {cancelId}, got {reprStr (cancelRst.map h2RecordText)}"])
                     ++ (if deadlineRst.length == 1 && singleErrorCode? deadlineRst == some 8 then []
                         else [s!"deadline expected one RST_STREAM code 8 for stream {deadlineId}, got {reprStr (deadlineRst.map h2RecordText)}"])
                     ++ (if siblingRst.isEmpty then []
                         else [s!"sibling stream received RST_STREAM: {reprStr (siblingRst.map h2RecordText)}"])
                 | _, _ => ["peer did not record cancel/deadline HEADERS for RST assertion"])
          | _, _, _ => noteFailures failRef ["cancel/deadline/sibling openStream failed"]
          -- (e) maxBodyBytes override
          let limitOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/limit") .awaitOnly (options := { maxBodyBytes := some 4 }))
          match limitOut with
          | .ok (.ok limitHandle) => do
              let limitAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await limitHandle)
              let _ ← noteFailures failRef
                (match limitAwait with
                 | .ok outcome =>
                     expectStreamFailure "maxBodyBytes override await"
                       (isStreamBodyTooLargeRefusal 4) ".refusal (.bodyTooLarge 4)" outcome
                 | .error msg => [s!"limit await lane call failed: {msg}"])
          | .ok (.error failure) =>
              noteFailures failRef [s!"./limit openStream failed: {reprStr failure}"]
          | .error msg => noteFailures failRef [s!"/limit openStream lane call failed: {msg}"]
          let closeOut ← callOnWorker e 0
            (pinnedAsync (TransportLeanin.Client.Standalone.close s))
          let _ ← noteFailures failRef
            (match closeOut with
             | .error msg => [s!"CF14-h2 close lane call failed: {msg}"]
             | .ok outcome =>
                 match outcome with
                 | .ok none => []
                 | .ok (some err) => [s!"CF14-h2 close returned some error {reprStr err}"]
                 | .error err => [s!"CF14-h2 close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 1
    let failures ← do
      try
        LeanIn.Runtime.runFresh e driver
        let driverFailures ← failRef.atomically do pure (← get)
        let frames ← peer.framesSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let expectedPaths := ["/await", "/duplex", "/sub", "/cancel-live",
          "/deadline-live", "/sibling", "/limit"]
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"expected one h2 connection for all CF14 streams, got {accepts}"])
          ++ (if headerPathsOf frames == expectedPaths then []
              else [s!"expected handle request order {reprStr expectedPaths}, got {reprStr (headerPathsOf frames)}"])
          ++ (if closes.contains 0 then []
              else [s!"expected peer to observe close of connection 0, got {reprStr closes.toList}"]))
      finally
        finishCarriers worker1Carriers
        finishCarriers e2Carriers
    pure failures

/-! ## Row CF1 - multi-worker Client partition and owner resolution -/

def runCF1 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let firstW0Ref ← IO.mkRef (none : Option (Nat × UInt32))
  let behaviorEcho : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/w0-one" => do
          ioAsync (firstW0Ref.set (some (ctx.connId, frame.streamId)))
          pure true
      | "HEADERS", some "/w0-two" => do
          let _ ← ctx.sendResponse frame.streamId "/w0-two".toUTF8
          match ← ioAsync firstW0Ref.get with
          | some (connId, streamId) =>
              if connId == ctx.connId then do
                let _ ← ctx.sendResponse streamId "/w0-one".toUTF8
                pure true
              else pure true
          | none => pure true
      | "HEADERS", some path => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _ => pure true }
  match ← startH2PeerList driverPush [behaviorEcho, behaviorEcho] with
  | .error detail => finishRow "CF1" [s!"CF1 failed to start peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerA, peerB] =>
          let portA := peerA.port
          let portB := peerB.port
          let cfg := makeClientConfig (.negotiate) (pendingLimit := 16)
          match ← TransportLeanin.Client.Client.new e cfg controls with
          | .error err => do
              let stopFailures ← stopH2PeerList peers
              finishRow "CF1" ([s!"CF1 Client.new failed: {reprStr err}"] ++ stopFailures)
          | .ok client => do
              let acceptsA0 ← peerA.acceptsCount
              let acceptsB0 ← peerB.acceptsCount
              let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
              let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
              let failRef ← Std.Mutex.new ([] : List String)
              let driver : LeanIn.Task.Async Unit := do
                let _ ← noteFailures failRef
                  ((if acceptsA0 == 0 && acceptsB0 == 0 then []
                    else [s!"CF1 Client.new opened sockets: A={acceptsA0} B={acceptsB0}"]))
                let laneToken := LeanIn.Sched.Executor.ownerToken e
                let w0OneBody :
                    LeanIn.Runtime.Pinned
                      (Option (LeanIn.Sched.Executor.OwnerToken × Nat) ×
                        Option Nat ×
                        Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                  pinnedAsync (do
                    let lane? ← LeanIn.Task.Async.currentOwnerLane?
                    let worker? ← LeanIn.Task.Async.worker?
                    let out ← TransportLeanin.Client.Client.run client
                      (getRequest portA "/w0-one")
                    pure (lane?, worker?, out))
                let w0TwoBody :
                    LeanIn.Runtime.Pinned
                      (Option (LeanIn.Sched.Executor.OwnerToken × Nat) ×
                        Option Nat ×
                        Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                  pinnedAsync (do
                    let lane? ← LeanIn.Task.Async.currentOwnerLane?
                    let worker? ← LeanIn.Task.Async.worker?
                    let out ← TransportLeanin.Client.Client.run client
                      (getRequest portA "/w0-two")
                    pure (lane?, worker?, out))
                let start0a ← LeanIn.Runtime.Pinned.startOn e 0 w0OneBody
                let start0b ← LeanIn.Runtime.Pinned.startOn e 0 w0TwoBody
                match start0a, start0b with
                | .ok entry0a, .ok entry0b => do
                    let settle0a ← LeanIn.Runtime.PinnedEntry.await entry0a
                    let settle0b ← LeanIn.Runtime.PinnedEntry.await entry0b
                    match settle0a, settle0b with
                    | .completed (laneA?, workerA?, outA),
                      .completed (laneB?, workerB?, outB) => do
                        let _ ← noteFailures failRef
                          ((if laneMatches laneToken laneA? 0 && workerA? == some 0 then []
                            else [s!"CF1 worker-0 first task lane/worker mismatch: laneOk={laneMatches laneToken laneA? 0} workerOk={workerA? == some 0}"])
                           ++ (if laneMatches laneToken laneB? 0 && workerB? == some 0 then []
                               else [s!"CF1 worker-0 second task lane/worker mismatch: laneOk={laneMatches laneToken laneB? 0} workerOk={workerB? == some 0}"])
                           ++ (expectH2Outcome "CF1 worker-0 /w0-one" 200 "/w0-one" [] outA)
                           ++ (expectH2Outcome "CF1 worker-0 /w0-two" 200 "/w0-two" [] outB))
                        let acceptsAfterConcurrent ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                        let _ ← noteFailures failRef
                          (if acceptsAfterConcurrent == 1 then []
                           else [s!"CF1 same-worker concurrent requests expected 1 connection, got {acceptsAfterConcurrent}"])
                    | _, _ =>
                        noteFailures failRef ["CF1 worker-0 concurrent entries did not complete"]
                | _, _ =>
                    noteFailures failRef ["CF1 worker-0 Pinned.startOn refused"]
                let q1 <- callOnWorker e 0 (pinnedAsync
                  (TransportLeanin.Client.Client.run client
                    (getRequest portA "/w0-q?x=1")))
                match q1 with
                | .error msg => noteFailures failRef [s!"CF1 worker-0 query1 call failed: {msg}"]
                | .ok outcome => noteFailures failRef <| (expectH2Outcome "CF1 worker-0 query1" 200 "/w0-q?x=1" [] outcome)
                let q2 <- callOnWorker e 0 (pinnedAsync
                  (TransportLeanin.Client.Client.run client
                    (getRequest portA "/w0-q?x=2")))
                match q2 with
                | .error msg => noteFailures failRef [s!"CF1 worker-0 query2 call failed: {msg}"]
                | .ok outcome => noteFailures failRef <| (expectH2Outcome "CF1 worker-0 query2" 200 "/w0-q?x=2" [] outcome)
                let acceptsAfterQueries ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                let _ ← noteFailures failRef
                  (if acceptsAfterQueries == 1 then []
                   else [s!"CF1 same-worker query variants opened another connection: accepts {acceptsAfterQueries}"])
                let w1Body :
                    LeanIn.Runtime.Pinned
                      (Option (LeanIn.Sched.Executor.OwnerToken × Nat) ×
                        Option Nat ×
                        Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                  pinnedAsync (do
                    let lane? ← LeanIn.Task.Async.currentOwnerLane?
                    let worker? ← LeanIn.Task.Async.worker?
                    let out ← TransportLeanin.Client.Client.run client
                      (getRequest portA "/w1-run")
                    pure (lane?, worker?, out))
                let w1Res <- callOnWorker e 1 w1Body
                match w1Res with
                | .error msg => noteFailures failRef [s!"CF1 worker-1 call failed: {msg}"]
                | .ok (lane1?, worker1?, out1) =>
                    let _ ← noteFailures failRef
                      ((if laneMatches laneToken lane1? 1 && worker1? == some 1 then []
                        else [s!"CF1 worker-1 lane/worker mismatch: laneOk={laneMatches laneToken lane1? 1} workerOk={worker1? == some 1}"])
                       ++ (expectH2Outcome "CF1 worker-1 /w1-run" 200 "/w1-run" [] out1))
                let acceptsAfterW1 ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                let _ ← noteFailures failRef
                  (if acceptsAfterW1 == 2 then []
                   else [s!"CF1 two workers expected 2 per-worker connections, got {acceptsAfterW1}"])
                let bRes <- callOnWorker e 0 (pinnedAsync
                  (TransportLeanin.Client.Client.run client
                    (getRequest portB "/other-origin")))
                match bRes with
                | .error msg => noteFailures failRef [s!"CF1 second-origin call failed: {msg}"]
                | .ok outcome => noteFailures failRef <| (expectH2Outcome "CF1 second origin" 200 "/other-origin" [] outcome)
                let acceptsAfterB ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                let acceptsB1 ← LeanIn.Task.Async.ofIO (peerB.acceptsCount)
                let _ ← noteFailures failRef
                  ((if acceptsAfterB == 2 then []
                    else [s!"CF1 second origin disturbed existing worker connection: A accepts {acceptsAfterB}"])
                   ++ (if acceptsB1 == 1 then []
                       else [s!"CF1 second origin expected 1 connection, got {acceptsB1}"]))
                let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
                let unboundRun? ← LeanIn.Task.Async.ofIO
                  (runStepCapture
                    (TransportLeanin.Client.Client.run client
                      (getRequest portA "/unbound")) unboundCtx)
                let _ ← checkStep failRef "CF1 unbound Client.run" unboundRun?
                  (fun outcome => expectRunFailure "CF1 unbound Client.run" isUnboundFailure
                    "Failure.transport .unboundContext" outcome)
                let unboundOpen? ← LeanIn.Task.Async.ofIO
                  (runStepCapture
                    (TransportLeanin.Client.Client.openStream client
                      (getRequest portA "/unbound") .awaitOnly) unboundCtx)
                let _ ← checkStep failRef "CF1 unbound Client.openStream" unboundOpen?
                  (fun outcome => expectStreamFailure "CF1 unbound Client.openStream" isStreamUnbound
                    ".refusal .unboundContext" outcome)
                let foreignRun ← runOnForeignExecutor e2 driverPush
                  (TransportLeanin.Client.Client.run client
                    (getRequest portA "/foreign"))
                let _ ← noteFailures failRef
                  (expectRunFailure "CF1 foreign Client.run" isWrongExecutorFailure
                    "Failure.transport .wrongExecutor" foreignRun)
                let foreignOpen ← runOnForeignExecutor e2 driverPush
                  (TransportLeanin.Client.Client.openStream client
                    (getRequest portA "/foreign") .awaitOnly)
                let _ ← noteFailures failRef
                  (expectStreamFailure "CF1 foreign Client.openStream" isStreamWrongWorker
                    ".refusal .wrongWorker" foreignOpen)
                let closeOut ← runUnpinnedIO driverPush
                  (TransportLeanin.Client.Client.close client)
                let _ ← noteFailures failRef
                  (match closeOut with
                   | none => []
                   | some err => [s!"CF1 Client.close failed: {reprStr err}"])
                let _ ← peerA.awaitCloses 2
                let _ ← peerB.awaitCloses 1
              let failures <- do
                try
                  LeanIn.Runtime.runFresh e driver
                  let driverFailures ← failRef.atomically do pure (← get)
                  let framesA ← peerA.framesSnapshot
                  let framesB ← peerB.framesSnapshot
                  let closesA ← peerA.closesSnapshot
                  let closesB ← peerB.closesSnapshot
                  let acceptsA ← peerA.acceptsCount
                  let acceptsB ← peerB.acceptsCount
                  let headersA0 := headersForConn framesA 0
                  let headersA1 := headersForConn framesA 1
                  let headersB0 := headersForConn framesB 0
                  let pathsA0 := headersA0.filterMap (·.path?)
                  pure (driverFailures
                    ++ (if acceptsA == 2 then []
                        else [s!"CF1 peerA expected 2 connections, got {acceptsA}"])
                    ++ (if acceptsB == 1 then []
                        else [s!"CF1 peerB expected 1 connection, got {acceptsB}"])
                    ++ (if ["/w0-one", "/w0-two", "/w0-q?x=1", "/w0-q?x=2"].all (fun path => pathsA0.contains path)
                          && pathsA0.length == 4 then []
                        else [s!"CF1 worker-0 connection HEADERS mismatch: {reprStr pathsA0}"])
                    ++ (if singleHeaderPath? framesA 1 == some "/w1-run" then []
                        else [s!"CF1 worker-1 connection HEADERS mismatch: {reprStr ((headersForConn framesA 1).map h2RecordText)}"])
                    ++ (if singleHeaderPath? framesB 0 == some "/other-origin" then []
                        else [s!"CF1 second-origin HEADERS mismatch: {reprStr (headersB0.map h2RecordText)}"])
                    ++ (if closesA.contains 0 && closesA.contains 1 then []
                        else [s!"CF1 peerA did not observe both closes: {reprStr closesA.toList}"])
                    ++ (if closesB.contains 0 then []
                        else [s!"CF1 peerB did not observe close: {reprStr closesB.toList}"]))
                finally
                  finishCarriers worker1Carriers
                  finishCarriers e2Carriers
              let fa ← peerA.failureText?
              let fb ← peerB.failureText?
              let stopFailures ← stopH2PeerList peers
              finishRow "CF1" (failures
                ++ stopFailures.map (fun detail => s!"CF1 peer teardown failed: {detail}")
                ++ (match fa with | some detail => [s!"CF1 peerA failure: {detail}"] | none => [])
                ++ (match fb with | some detail => [s!"CF1 peerB failure: {detail}"] | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF1" (["CF1 expected two h2 peers"] ++ stopFailures)

/-! ## Row CF12 - OriginPool refcount, compatibility key and closing -/

def runCF12 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let eOther ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _ => pure true }
  let pool1 ← TransportLeanin.Client.OriginPool.new e controls
  let pool2 ← TransportLeanin.Client.OriginPool.new e controls
  let cfg1 := makeClientConfig (.negotiate) (pool := some pool1) (pendingLimit := 16)
  let cfg3 := makeClientConfig (.negotiate) (pool := some pool1) (pendingLimit := 16)
    (recvChunkSize := 32768)
  let newClient (cfg : TransportLeanin.Client.Config) :
      IO (Except TransportLeanin.Client.Error TransportLeanin.Client.Client) :=
    TransportLeanin.Client.Client.new e cfg controls
  match ← newClient cfg1 with
  | .error err => finishRow "CF12" [s!"CF12 client1 new failed: {reprStr err}"]
  | .ok c1 =>
      match ← newClient cfg1 with
      | .error err => finishRow "CF12" [s!"CF12 client2 new failed: {reprStr err}"]
      | .ok c2 =>
          match ← newClient cfg3 with
          | .error err => finishRow "CF12" [s!"CF12 client3 new failed: {reprStr err}"]
          | .ok c3 =>
              withH2Peer clientPush behavior "CF12" fun peer => do
                let port := peer.port
                let failRef ← Std.Mutex.new ([] : List String)
                let driver : LeanIn.Task.Async Unit := do
                  let acceptsStart ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsStart == 0 then []
                     else [s!"CF12 OriginPool/Client.new opened {acceptsStart} sockets"])
                  let aOut ← TransportLeanin.Client.Client.run c1 (getRequest port "/a")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CF12 /a" 200 "/a" [] aOut)
                  let bOut ← TransportLeanin.Client.Client.run c2 (getRequest port "/b")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CF12 /b" 200 "/b" [] bOut)
                  let frames12 ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let accepts12 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if accepts12 == 1 then []
                      else [s!"CF12 shared pool expected 1 connection, got {accepts12}"])
                     ++ (if headerPathsOf frames12 == ["/a", "/b"] then []
                         else [s!"CF12 shared pool HEADERS mismatch: {reprStr (headerPathsOf frames12)}"]))
                  let keyOut ← TransportLeanin.Client.Client.run c3 (getRequest port "/key")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CF12 /key different PoolKey" 200 "/key" [] keyOut)
                  let framesKey ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let acceptsKey ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if acceptsKey == 2 then []
                      else [s!"CF12 differing ConnectionConfig expected 2 connections, got {acceptsKey}"])
                     ++ (if singleHeaderPath? framesKey 1 == some "/key" then []
                         else [s!"CF12 differing PoolKey expected /key on conn1, got {reprStr ((headersForConn framesKey 1).map h2RecordText)}"]))
                  let close1 ← runUnpinnedIO clientPush
                    (TransportLeanin.Client.Client.close c1)
                  let closesAfter1 ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let _ ← noteFailures failRef
                    ((match close1 with | none => [] | some err => [s!"CF12 close c1 returned {reprStr err}"])
                     ++ (if closesAfter1.isEmpty then []
                         else [s!"CF12 closing client1 closed shared connection: {reprStr closesAfter1.toList}"]))
                  let cOut ← TransportLeanin.Client.Client.run c2 (getRequest port "/c")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CF12 /c after client1 close" 200 "/c" [] cOut)
                  let acceptsAfterC ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsAfterC == 2 then []
                     else [s!"CF12 /c after client1 close opened a new connection: accepts {acceptsAfterC}"])
                  let closedRun1 ← TransportLeanin.Client.Client.run c1 (getRequest port "/closed-a")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CF12 closed client1 run" isClosedFailure
                      "Failure.transport .closed" closedRun1)
                  let closedOpen1 ← TransportLeanin.Client.Client.openStream c1
                    (getRequest port "/closed-a") .awaitOnly
                  let _ ← noteFailures failRef
                    (expectStreamFailure "CF12 closed client1 openStream" isStreamClosed
                      ".stream (.transport .closed)" closedOpen1)
                  let close1Again ← runUnpinnedIO clientPush
                    (TransportLeanin.Client.Client.close c1)
                  let _ ← noteFailures failRef
                    (match close1Again with | none => [] | some err => [s!"CF12 second close c1 returned {reprStr err}"])
                  let _ ← runUnpinnedIO clientPush (TransportLeanin.Client.OriginPool.close pool1)
                  let _ ← runUnpinnedIO clientPush (TransportLeanin.Client.OriginPool.close pool1)
                  let newClosed ← LeanIn.Task.Async.ofIO (newClient cfg1)
                  let _ ← noteFailures failRef
                    (match newClosed with
                     | .error .closed => []
                     | .error err => [s!"CF12 new on closed pool expected .closed, got {reprStr err}"]
                     | .ok _ => ["CF12 new on closed pool succeeded"])
                  let closedRun2 ← TransportLeanin.Client.Client.run c2 (getRequest port "/closed-b")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CF12 existing pooled client2 on closed pool" isClosedFailure
                      "Failure.transport .closed" closedRun2)
                  let closedOpen2 ← TransportLeanin.Client.Client.openStream c2
                    (getRequest port "/closed-b") .awaitOnly
                  let _ ← noteFailures failRef
                    (expectStreamFailure "CF12 pooled client2 openStream after pool close" isStreamClosed
                      ".stream (.transport .closed)" closedOpen2)
                  let close2 ← runUnpinnedIO clientPush
                    (TransportLeanin.Client.Client.close c2)
                  let _ ← noteFailures failRef
                    (match close2 with | none => [] | some err => [s!"CF12 close c2 returned {reprStr err}"])
                  let _ ← peer.awaitCloses 1
                  let closesAfter2 ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let _ ← noteFailures failRef
                    (if closesAfter2.contains 0 && !closesAfter2.contains 1 then []
                     else [s!"CF12 closing last ref of client2 expected close0 only, got {reprStr closesAfter2.toList}"])
                  let close3 ← runUnpinnedIO clientPush
                    (TransportLeanin.Client.Client.close c3)
                  let _ ← noteFailures failRef
                    (match close3 with | none => [] | some err => [s!"CF12 close c3 returned {reprStr err}"])
                  let _ ← peer.awaitCloses 2
                  let otherCfg := makeClientConfig (.negotiate) (pool := some pool2)
                  let otherNew ← LeanIn.Task.Async.ofIO
                    (TransportLeanin.Client.Client.new eOther otherCfg controls)
                  let _ ← noteFailures failRef
                    (match otherNew with
                     | .error .wrongExecutor => []
                     | .error err => [s!"CF12 pool other executor expected wrongExecutor, got {reprStr err}"]
                     | .ok _ => ["CF12 pool accepted wrong executor"])
                  let cfg4 := makeClientConfig (.negotiate) (pool := some pool2)
                  match ← LeanIn.Task.Async.ofIO (newClient cfg4) with
                  | .error err => noteFailures failRef [s!"CF12 c4 new failed: {reprStr err}"]
                  | .ok c4 => do
                      let pOut ← TransportLeanin.Client.Client.run c4 (getRequest port "/p")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CF12 pooled /p" 200 "/p" [] pOut)
                      let acceptsP ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                      let _ ← noteFailures failRef
                        (if acceptsP == 3 then []
                         else [s!"CF12 pooled /p expected 3 accepts, got {acceptsP}"])
                      let sCfg ← LeanIn.Task.Async.ofIO
                        (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 16))
                      match ← TransportLeanin.Client.Standalone.new e sCfg controls with
                      | .error err => noteFailures failRef [s!"CF12 Standalone.new failed: {reprStr err}"]
                      | .ok s => do
                          let sOut ← TransportLeanin.Client.Standalone.run s
                            (getRequest port "/standalone")
                          let _ ← noteFailures failRef
                            (expectH2Outcome "CF12 standalone independent" 200 "/standalone" [] sOut)
                          let acceptsS ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                          let _ ← noteFailures failRef
                            (if acceptsS == 4 then []
                             else [s!"CF12 standalone expected independent connection (4 accepts), got {acceptsS}"])
                          let sClose ← TransportLeanin.Client.Standalone.close s
                          let _ ← noteFailures failRef
                            (match sClose with
                             | .ok none => []
                             | .ok (some err) => [s!"CF12 standalone close some error {reprStr err}"]
                             | .error err => [s!"CF12 standalone close failed: {reprStr err}"])
                          let _ ← peer.awaitCloses 3
                          let close4 ← runUnpinnedIO clientPush
                            (TransportLeanin.Client.Client.close c4)
                          let _ ← noteFailures failRef
                            (match close4 with | none => [] | some err => [s!"CF12 close c4 returned {reprStr err}"])
                          let _ ← peer.awaitCloses 4
                          let _ ← runUnpinnedIO clientPush
                            (TransportLeanin.Client.OriginPool.close pool2)
                let _ ← LeanIn.Runtime.runCarriers e 1 driver
                let driverFailures ← failRef.atomically do pure (← get)
                let frames ← peer.framesSnapshot
                let accepts ← peer.acceptsCount
                let closes ← peer.closesSnapshot
                let paths := headerPathsOf frames
                pure (driverFailures
                  ++ (if accepts == 4 then []
                      else [s!"CF12 expected 4 accepted connections, got {accepts}"])
                  ++ (if paths == ["/a", "/b", "/key", "/c", "/p", "/standalone"] then []
                      else [s!"CF12 HEADERS order mismatch: {reprStr paths}"])
                  ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2
                        && closes.contains 3 then []
                      else [s!"CF12 expected closes of connections 0-3, got {reprStr closes.toList}"]))

/-! ## Row CF14-client - Client owner-bound stream handles and refusals -/

def runCF14Client : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let cfg := makeClientConfig (.negotiate) (pendingLimit := 16)
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/c-await" => do
          let _ ← ctx.sendResponse frame.streamId "c-await-body".toUTF8
          pure true
      | "HEADERS", some "/c-duplex" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "duplex")]
          let _ ← ctx.sendData frame.streamId "alpha".toUTF8 false
          let _ ← ctx.sendData frame.streamId "beta".toUTF8 true
          pure true
      | "HEADERS", some "/c-cancel-live" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "cancel")]
          pure true
      | "HEADERS", some "/c-deadline-live" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "deadline")]
          pure true
      | "HEADERS", some "/c-sibling" => do
          let _ ← ctx.sendResponse frame.streamId "sibling".toUTF8
          pure true
      | "HEADERS", some "/w1-run" => do
          let _ ← ctx.sendResponse frame.streamId "w1-ok".toUTF8
          pure true
      | _, _ => pure true }
  match ← TransportLeanin.Client.Client.new e cfg controls with
  | .error err => finishRow "CF14-client" [s!"CF14-client Client.new failed: {reprStr err}"]
  | .ok client =>
      withH2Peer driverPush behavior "CF14-client" fun peer => do
        let port := peer.port
        let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
        let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          -- (a) await-only handle.
          let awaitOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/c-await") .awaitOnly)
          match awaitOut with
          | .error msg => noteFailures failRef [s!"CF14-client await open call failed: {msg}"]
          | .ok (.error failure) =>
              noteFailures failRef [s!"CF14-client await open failed: {reprStr failure}"]
          | .ok (.ok hA) => do
              let nextA ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? hA)
              match nextA with
              | .error msg => noteFailures failRef [s!"CF14-client await next call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamNextNone "CF14-client await next?" outcome)
              let resA ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hA)
              match resA with
              | .error msg => noteFailures failRef [s!"CF14-client await call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectH2StreamResponse "CF14-client await-only response" 200 "c-await-body" [] outcome)
              let idA ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.streamId? hA)
              let framesA ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              match idA with
              | .error msg => noteFailures failRef [s!"CF14-client await streamId? call failed: {msg}"]
              | .ok (.ok (some id)) =>
                  let _ ← noteFailures failRef
                    (if headerStreamIdForPath? framesA "/c-await" == some id then []
                     else [s!"CF14-client await streamId {id} != peer HEADERS {optText toString (headerStreamIdForPath? framesA "/c-await")}"])
              | .ok (.ok none) =>
                  noteFailures failRef ["CF14-client await streamId? expected some id, got ok none"]
              | .ok (.error failure) =>
                  noteFailures failRef [s!"CF14-client await streamId? expected some id, got error {reprStr failure}"]
          -- (b) duplex handle with wrong-lane refusals and owner pieces.
          let dupOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/c-duplex") .duplex)
          match dupOut with
          | .error msg => noteFailures failRef [s!"CF14-client duplex open call failed: {msg}"]
          | .ok (.error failure) =>
              noteFailures failRef [s!"CF14-client duplex open failed: {reprStr failure}"]
          | .ok (.ok hD) => do
              let idDRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.streamId? hD)
              let dupId? := match idDRes with
                | .ok (.ok id?) => id?
                | _ => none
              let _ ← noteFailures failRef
                (match idDRes with
                 | .ok (.ok (some _)) => []
                 | .ok (.ok none) => ["CF14-client duplex streamId? returned none"]
                 | .ok (.error failure) => [s!"CF14-client duplex streamId? failed: {reprStr failure}"]
                 | .error msg => [s!"CF14-client duplex streamId? call failed: {msg}"])
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 streamId?" e 1
                (TransportLeanin.Client.StreamHandle.streamId? hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 next?" e 1
                (TransportLeanin.Client.StreamHandle.next? hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 await" e 1
                (TransportLeanin.Client.StreamHandle.await hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 complete" e 1
                (TransportLeanin.Client.StreamHandle.complete hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 cancel" e 1
                (TransportLeanin.Client.StreamHandle.cancel hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpOnWorker failRef "duplex worker-1 deadline" e 1
                (TransportLeanin.Client.StreamHandle.deadline hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpUnbound failRef "duplex unbound streamId?" e
                (TransportLeanin.Client.StreamHandle.streamId? hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpUnbound failRef "duplex unbound next?" e
                (TransportLeanin.Client.StreamHandle.next? hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpUnbound failRef "duplex unbound await" e
                (TransportLeanin.Client.StreamHandle.await hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpUnbound failRef "duplex unbound complete" e
                (TransportLeanin.Client.StreamHandle.complete hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpUnbound failRef "duplex unbound cancel" e
                (TransportLeanin.Client.StreamHandle.cancel hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpUnbound failRef "duplex unbound deadline" e
                (TransportLeanin.Client.StreamHandle.deadline hD) isStreamUnbound ".refusal .unboundContext"
              let _ ← checkStreamOpForeign failRef "duplex foreign streamId?" e2 driverPush
                (TransportLeanin.Client.StreamHandle.streamId? hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpForeign failRef "duplex foreign next?" e2 driverPush
                (TransportLeanin.Client.StreamHandle.next? hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpForeign failRef "duplex foreign await" e2 driverPush
                (TransportLeanin.Client.StreamHandle.await hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpForeign failRef "duplex foreign complete" e2 driverPush
                (TransportLeanin.Client.StreamHandle.complete hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpForeign failRef "duplex foreign cancel" e2 driverPush
                (TransportLeanin.Client.StreamHandle.cancel hD) isStreamWrongWorker ".refusal .wrongWorker"
              let _ ← checkStreamOpForeign failRef "duplex foreign deadline" e2 driverPush
                (TransportLeanin.Client.StreamHandle.deadline hD) isStreamWrongWorker ".refusal .wrongWorker"
              let framesRef ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let closesRef ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let dupId := dupId?.getD 0
              let dupClientFrames := framesRef.toList.filter fun frame =>
                frame.direction == "client" && frame.streamId == dupId
              let _ ← noteFailures failRef
                ((if closesRef.isEmpty then []
                  else [s!"CF14-client wrong-lane handle ops closed connection: {reprStr closesRef.toList}"])
                 ++ (if dupClientFrames.all (fun frame => frame.kind == "HEADERS") then []
                     else [s!"CF14-client wrong-lane handle ops sent frames: {reprStr (dupClientFrames.map h2RecordText)}"]))
              let next1 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? hD)
              match next1 with
              | .error msg => noteFailures failRef [s!"CF14-client duplex next1 call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (match outcome with
                   | .ok (some (.piece (.data bytes))) =>
                       if bytes == "alpha".toUTF8 then [] else [s!"CF14-client duplex first piece mismatch {describeBytes bytes}"]
                   | _ => [s!"CF14-client duplex first next? expected alpha, got {describeStreamEventOption (match outcome with | .ok v => v | .error _ => none)}"])
              let next2 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? hD)
              match next2 with
              | .error msg => noteFailures failRef [s!"CF14-client duplex next2 call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (match outcome with
                   | .ok (some (.piece (.data bytes))) =>
                       if bytes == "beta".toUTF8 then [] else [s!"CF14-client duplex second piece mismatch {describeBytes bytes}"]
                   | _ => [s!"CF14-client duplex second next? expected beta, got {describeStreamEventOption (match outcome with | .ok v => v | .error _ => none)}"])
              let next3 ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.next? hD)
              match next3 with
              | .error msg => noteFailures failRef [s!"CF14-client duplex next3 call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamNextNone "CF14-client duplex end next?" outcome)
              let awaitD ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hD)
              match awaitD with
              | .error msg => noteFailures failRef [s!"CF14-client duplex await call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectH2StreamResponse "CF14-client duplex await" 200 "alphabeta" [] outcome)
              let completeD ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.complete hD)
              match completeD with
              | .error msg => noteFailures failRef [s!"CF14-client duplex complete call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamOkUnit "CF14-client duplex complete" outcome)
          -- (c) cancel/deadline independent streams and sibling completion.
          let liveOutC ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/c-cancel-live") .awaitOnly)
          let liveOutD ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/c-deadline-live") .awaitOnly)
          let sibOut ← runStreamOpOnWorker e 0
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/c-sibling") .awaitOnly)
          match liveOutC, liveOutD, sibOut with
          | .ok (.ok hC), .ok (.ok hD2), .ok (.ok hS) => do
              let cancelRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.cancel hC)
              match cancelRes with
              | .error msg => noteFailures failRef [s!"CF14-client cancel call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamOkUnit "CF14-client cancel" outcome)
              let deadlineRes ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.deadline hD2)
              match deadlineRes with
              | .error msg => noteFailures failRef [s!"CF14-client deadline call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamOkUnit "CF14-client deadline" outcome)
              let sibAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hS)
              match sibAwait with
              | .error msg => noteFailures failRef [s!"CF14-client sibling await call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectH2StreamResponse "CF14-client sibling await" 200 "sibling" [] outcome)
              let cAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hC)
              match cAwait with
              | .error msg => noteFailures failRef [s!"CF14-client cancelled await call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamFailure "CF14-client cancelled await" isStreamCancelled
                    ".stream .cancelled" outcome)
              let dAwait ← runStreamOpOnWorker e 0
                (TransportLeanin.Client.StreamHandle.await hD2)
              match dAwait with
              | .error msg => noteFailures failRef [s!"CF14-client deadline await call failed: {msg}"]
              | .ok outcome => noteFailures failRef <|
                  (expectStreamFailure "CF14-client deadline await" isStreamDeadline
                    ".stream .deadline" outcome)
              let framesRst ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let cancelId? := headerStreamIdForPath? framesRst "/c-cancel-live"
              let deadlineId? := headerStreamIdForPath? framesRst "/c-deadline-live"
              let siblingId? := headerStreamIdForPath? framesRst "/c-sibling"
              let rstFrames := framesRst.toList.filter fun frame =>
                frame.direction == "client" && frame.kind == "RST_STREAM"
              let _ ← noteFailures failRef
                ((match cancelId?, deadlineId?, siblingId? with
                  | some cId, some dId, some sId =>
                      let cRst := rstFrames.filter (fun frame => frame.streamId == cId)
                      let dRst := rstFrames.filter (fun frame => frame.streamId == dId)
                      let sRst := rstFrames.filter (fun frame => frame.streamId == sId)
                      (if cRst.length == 1 && singleErrorCode? cRst == some 8 then []
                       else [s!"CF14-client cancel expected RST code 8, got {reprStr (cRst.map h2RecordText)}"])
                      ++ (if dRst.length == 1 && singleErrorCode? dRst == some 8 then []
                          else [s!"CF14-client deadline expected RST code 8, got {reprStr (dRst.map h2RecordText)}"])
                      ++ (if sRst.isEmpty then []
                          else [s!"CF14-client sibling unexpected RST: {reprStr (sRst.map h2RecordText)}"])
                  | _, _, _ => ["CF14-client missing cancel/deadline/sibling HEADERS"]))
          | _, _, _ =>
              noteFailures failRef ["CF14-client cancel/deadline/sibling open failed"]
          -- (d) Client.run on worker 1 is valid and uses worker-1 state.
          let w1Run ← callOnWorker e 1 (pinnedAsync
            (TransportLeanin.Client.Client.run client
              (getRequest port "/w1-run")))
          match w1Run with
          | .error msg => noteFailures failRef [s!"CF14-client worker-1 run call failed: {msg}"]
          | .ok outcome => noteFailures failRef <|
              (expectH2Outcome "CF14-client worker-1 run" 200 "w1-ok" [] outcome)
          let framesW1 ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsW1 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsW1 == 2 then []
              else [s!"CF14-client worker-1 run expected 2 connections, got {acceptsW1}"])
             ++ (if singleHeaderPath? framesW1 1 == some "/w1-run" then []
                 else [s!"CF14-client worker-1 connection expected /w1-run, got {reprStr ((headersForConn framesW1 1).map h2RecordText)}"]))
          -- Unbound and foreign-executor run/openStream refusals.
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let unboundRun? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Client.run client
              (getRequest port "/unbound")) unboundCtx)
          let _ ← checkStep failRef "CF14-client unbound run" unboundRun?
            (fun outcome => expectRunFailure "CF14-client unbound run" isUnboundFailure
              "Failure.transport .unboundContext" outcome)
          let unboundOpen? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Client.openStream client
              (getRequest port "/unbound") .awaitOnly) unboundCtx)
          let _ ← checkStep failRef "CF14-client unbound openStream" unboundOpen?
            (fun outcome => expectStreamFailure "CF14-client unbound openStream" isStreamUnbound
              ".refusal .unboundContext" outcome)
          let foreignRun ← runOnForeignExecutor e2 driverPush
            (TransportLeanin.Client.Client.run client (getRequest port "/foreign"))
          let _ ← noteFailures failRef
            (expectRunFailure "CF14-client foreign run" isWrongExecutorFailure
              "Failure.transport .wrongExecutor" foreignRun)
          let foreignOpen ← runOnForeignExecutor e2 driverPush
            (TransportLeanin.Client.Client.openStream client
              (getRequest port "/foreign") .awaitOnly)
          let _ ← noteFailures failRef
            (expectStreamFailure "CF14-client foreign openStream" isStreamWrongWorker
              ".refusal .wrongWorker" foreignOpen)
          let closeOut ← runUnpinnedIO driverPush
            (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CF14-client close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 2
        let failures <- do
          try
            LeanIn.Runtime.runFresh e driver
            let driverFailures ← failRef.atomically do pure (← get)
            let frames ← peer.framesSnapshot
            let accepts ← peer.acceptsCount
            let closes ← peer.closesSnapshot
            let headers0 := headersForConn frames 0
            let headers1 := headersForConn frames 1
            pure (driverFailures
              ++ (if accepts == 2 then []
                  else [s!"CF14-client expected 2 accepted connections, got {accepts}"])
              ++ (if headers0.length == 5 then []
                  else [s!"CF14-client conn0 expected 5 HEADERS, got {reprStr (headers0.map h2RecordText)}"])
              ++ (if singleHeaderPath? frames 1 == some "/w1-run" then []
                  else [s!"CF14-client conn1 expected /w1-run, got {reprStr (headers1.map h2RecordText)}"])
              ++ (if closes.contains 0 && closes.contains 1 then []
                  else [s!"CF14-client expected closes of connections 0 and 1, got {reprStr closes.toList}"]))
          finally
            finishCarriers worker1Carriers
            finishCarriers e2Carriers
        let fa ← peer.failureText?
        pure (failures ++ (match fa with
          | some detail => [s!"CF14-client peer failure: {detail}"]
          | none => []))

partial def waitForClientClosing (e : CheckExecutor)
    (client : TransportLeanin.Client.Client) (port : Nat) (fuel : Nat) :
    LeanIn.Task.Async
      (Option (Except String
        (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
          TransportLeanin.Client.StreamHandle))) := do
  if fuel == 0 then
    pure none
  else do
    let out ← runStreamOpOnWorker e 0
      (TransportLeanin.Client.Client.openStream client
        (getRequest port "/closing-probe") .awaitOnly)
    match out with
    | .ok (.ok handle) => do
        let _ ← runStreamOpOnWorker e 0
          (TransportLeanin.Client.StreamHandle.cancel handle)
        yieldOneRound
        waitForClientClosing e client port (fuel - 1)
    | _ => pure (some out)

/-! ## Row CF11-client - multi-worker Client.close and worker stop -/

def runCF11Client : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let (controls, hc) ← controlsWithClock e
  let driverPush := pinnedPushTo e 0
  let active0Seen ← Signal.new
  let active1Seen ← Signal.new
  let gateActive0 ← Gate.new
  let gateActive1 ← Gate.new
  let drainPingSeen ← Signal.new
  let behavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/w0-active", 0 => do
          ioAsync (Signal.resolve active0Seen driverPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateActive0)
          let _ ← ctx.sendResponse frame.streamId "w0-active-ok".toUTF8
          pure true
      | "HEADERS", some "/w1-active", 1 => do
          ioAsync (Signal.resolve active1Seen driverPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateActive1)
          let _ ← ctx.sendResponse frame.streamId "w1-active-ok".toUTF8
          pure true
      | "HEADERS", some "/drain-active", 2 => do
          ioAsync (Signal.resolve drainPingSeen driverPush)
          pure true
      | "HEADERS", some path, _ => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _, _ => pure true }
  withH2Peer driverPush behavior "CF11-client" fun peer => do
    let port := peer.port
    let cfg1 := makeClientConfig (.negotiate) (pendingLimit := 16)
    let cfg2 := makeClientConfig (.negotiate) (pendingLimit := 16)
      (drainDeadlineMs := 30)
    match ← TransportLeanin.Client.Client.new e cfg1 controls with
    | .error err =>
        pure [s!"CF11-client client1 new failed: {reprStr err}"]
    | .ok client1 =>
        match ← TransportLeanin.Client.Client.new e cfg2 controls with
        | .error err =>
            pure [s!"CF11-client client2 new failed: {reprStr err}"]
        | .ok client2 => do
            let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
            let failRef ← Std.Mutex.new ([] : List String)
            let driver : LeanIn.Task.Async Unit := do
              -- Busy close from a worker lane leaves state usable.
              let busyOut ← callOnWorker e 0 (pinnedAsync
                (LeanIn.Task.Async.ofIO
                  (TransportLeanin.Client.Client.close client1)))
              let _ ← noteFailures failRef
                (match busyOut with
                 | .error msg => [s!"CF11-client worker-lane close call failed: {msg}"]
                 | .ok (some err) =>
                     if isBusyError err then []
                     else [s!"CF11-client worker-lane close expected .busy _, got {reprStr err}"]
                 | .ok none => ["CF11-client worker-lane close returned none instead of busy"])
              let usable0 ← callOnWorker e 0 (pinnedAsync
                (TransportLeanin.Client.Client.run client1
                  (getRequest port "/w0-usable")))
              let _ ← checkCall failRef "CF11-client w0-usable" usable0
                (fun outcome => expectH2Outcome "CF11-client w0-usable" 200 "/w0-usable" [] outcome)
              let usable1 ← callOnWorker e 0 (pinnedAsync
                (TransportLeanin.Client.Client.run client1
                  (getRequest port "/w0-usable2")))
              let _ ← checkCall failRef "CF11-client w0-usable2" usable1
                (fun outcome => expectH2Outcome "CF11-client w0-usable2" 200 "/w0-usable2" [] outcome)
              -- Start active tasks on both workers.
              let active0Body : LeanIn.Runtime.Pinned
                  (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                pinnedAsync
                  (TransportLeanin.Client.Client.run client1
                    (getRequest port "/w0-active"))
              let active1Body : LeanIn.Runtime.Pinned
                  (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                pinnedAsync
                  (TransportLeanin.Client.Client.run client1
                    (getRequest port "/w1-active"))
              let startA0 ← LeanIn.Runtime.Pinned.startOn e 0 active0Body
              let startA1 ← LeanIn.Runtime.Pinned.startOn e 1 active1Body
              match startA0, startA1 with
              | .ok active0Entry, .ok active1Entry => do
                  let _ ← Signal.await active0Seen
                  let _ ← Signal.await active1Seen
                  -- Start queued tasks on both workers.
                  let q0Started ← Signal.new
                  let q1Started ← Signal.new
                  let queued0Body : LeanIn.Runtime.Pinned
                      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                    pinnedAsync (do
                      let _ ← LeanIn.Task.Async.ofIO
                        (Signal.resolve q0Started driverPush)
                      TransportLeanin.Client.Client.run client1
                        (getRequest port "/w0-queued"))
                  let queued1Body : LeanIn.Runtime.Pinned
                      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
                    pinnedAsync (do
                      let _ ← LeanIn.Task.Async.ofIO
                        (Signal.resolve q1Started driverPush)
                      TransportLeanin.Client.Client.run client1
                        (getRequest port "/w1-queued"))
                  let startQ0 ← LeanIn.Runtime.Pinned.startOn e 0 queued0Body
                  let startQ1 ← LeanIn.Runtime.Pinned.startOn e 1 queued1Body
                  match startQ0, startQ1 with
                  | .ok queued0Entry, .ok queued1Entry => do
                      let _ ← Signal.await q0Started
                      let _ ← Signal.await q1Started
                      -- Unpinned close while carriers run.
                      let closeCell ← LeanIn.Task.Async.ofIO
                        (LeanIn.Task.Join.new (α := Option TransportLeanin.Client.Error))
                      let _closeTask ← LeanIn.Task.Async.ofIO (IO.asTask (do
                        let outcome ← TransportLeanin.Client.Client.close client1
                        LeanIn.Task.Join.resolveFirst closeCell driverPush outcome))
                      let probe? ← waitForClientClosing e client1 port 100
                      let _ ← noteFailures failRef
                        (match probe? with
                         | some (.ok (.error failure)) =>
                             if isStreamClosing failure then []
                             else [s!"CF11-client closing probe expected .stream (.transport .closing), got {reprStr failure}"]
                         | some (.ok (.ok _)) => ["CF11-client closing probe unexpectedly opened a handle"]
                         | some (.error msg) => [s!"CF11-client closing probe call failed: {msg}"]
                         | none => ["CF11-client did not observe closing state"])
                      let newRun0 ← callOnWorker e 0 (pinnedAsync
                        (TransportLeanin.Client.Client.run client1
                          (getRequest port "/w0-new")))
                      let _ ← checkCall failRef "CF11-client new run while closing" newRun0
                        (fun outcome => expectRunFailure "CF11-client new run while closing"
                          isClosingFailure "Failure.transport .closing" outcome)
                      let newOpen1 ← callOnWorker e 1 (pinnedAsync
                        (TransportLeanin.Client.Client.openStream client1
                          (getRequest port "/w1-new") .awaitOnly))
                      let _ ← checkCall failRef "CF11-client new open while closing" newOpen1
                        (fun outcome => expectStreamFailure "CF11-client new open while closing"
                          isStreamClosing ".stream (.transport .closing)" outcome)
                      let framesClosing ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let _ ← noteFailures failRef
                        ((if headerPathsOf framesClosing ==
                            ["/w0-usable", "/w0-usable2", "/w0-active", "/w1-active"] then []
                          else [s!"CF11-client queued/new calls wrote HEADERS: {reprStr (headerPathsOf framesClosing)}"]))
                      -- Queued tasks fail typed closing.
                      let q0Settle ← LeanIn.Runtime.PinnedEntry.await queued0Entry
                      let q1Settle ← LeanIn.Runtime.PinnedEntry.await queued1Entry
                      let _ ← noteFailures failRef
                        ((match q0Settle with
                          | .completed outcome => expectRunFailure "CF11-client queued worker0"
                              isClosingFailure "Failure.transport .closing" outcome
                          | _ => ["CF11-client queued worker0 entry did not complete"])
                         ++ (match q1Settle with
                          | .completed outcome => expectRunFailure "CF11-client queued worker1"
                              isClosingFailure "Failure.transport .closing" outcome
                          | _ => ["CF11-client queued worker1 entry did not complete"]))
                      -- Release active gates; active requests finish, close returns none.
                      LeanIn.Task.Async.ofIO (peer.release gateActive0)
                      LeanIn.Task.Async.ofIO (peer.release gateActive1)
                      let a0Settle ← LeanIn.Runtime.PinnedEntry.await active0Entry
                      let a1Settle ← LeanIn.Runtime.PinnedEntry.await active1Entry
                      let _ ← noteFailures failRef
                        ((match a0Settle with
                          | .completed outcome => expectH2Outcome "CF11-client active worker0"
                              200 "w0-active-ok" [] outcome
                          | _ => ["CF11-client active worker0 entry did not complete"])
                         ++ (match a1Settle with
                          | .completed outcome => expectH2Outcome "CF11-client active worker1"
                              200 "w1-active-ok" [] outcome
                          | _ => ["CF11-client active worker1 entry did not complete"]))
                      let closeOutcome ← awaitJoinCell closeCell
                      let _ ← noteFailures failRef
                        (match closeOutcome with
                         | none => []
                         | some err => [s!"CF11-client close returned {reprStr err}"])
                      let _ ← peer.awaitCloses 2
                      let secondClose ← runUnpinnedIO driverPush
                        (TransportLeanin.Client.Client.close client1)
                      let _ ← noteFailures failRef
                        (match secondClose with
                         | none => []
                         | some err => [s!"CF11-client second close returned {reprStr err}"])
                      let postRun ← callOnWorker e 0 (pinnedAsync
                        (TransportLeanin.Client.Client.run client1
                          (getRequest port "/post-close")))
                      let _ ← checkCall failRef "CF11-client post-close run" postRun
                        (fun outcome => expectRunFailure "CF11-client post-close run"
                          isClosedFailure "Failure.transport .closed" outcome)
                      let postOpen ← callOnWorker e 0 (pinnedAsync
                        (TransportLeanin.Client.Client.openStream client1
                          (getRequest port "/post-close") .awaitOnly))
                      let _ ← checkCall failRef "CF11-client post-close open" postOpen
                        (fun outcome => expectStreamFailure "CF11-client post-close open"
                          isStreamClosed ".stream (.transport .closed)" outcome)
                      -- Drain-deadline phase.
                      let drainBody : LeanIn.Runtime.Pinned
                          (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :=
                        pinnedAsync do
                          match ← TransportLeanin.Client.Client.openStream client2
                              (getRequest port "/drain-active") .awaitOnly with
                          | .error failure => pure (.error failure)
                          | .ok handle =>
                              TransportLeanin.Client.StreamHandle.await handle
                      let startDrain ← LeanIn.Runtime.Pinned.startOn e 0 drainBody
                      match startDrain with
                      | .ok drainEntry => do
                          let _ ← Signal.await drainPingSeen
                          let closeCell2 ← LeanIn.Task.Async.ofIO
                            (LeanIn.Task.Join.new (α := Option TransportLeanin.Client.Error))
                          let _closeTask2 ← LeanIn.Task.Async.ofIO (IO.asTask (do
                            let outcome ← TransportLeanin.Client.Client.close client2
                            LeanIn.Task.Join.resolveFirst closeCell2 driverPush outcome))
                          yieldOneRound
                          yieldOneRound
                          awaitHarnessPending hc 1000
                          advanceHarnessPending hc 8 32
                          let drainSettle ← LeanIn.Runtime.PinnedEntry.await drainEntry
                          let _ ← noteFailures failRef
                            (match drainSettle with
                             | .completed outcome =>
                                 expectStreamFailure "CF11-client drain active"
                                   isDrainDeadlineStream
                                   ".stream (.transport .drainDeadline)" outcome
                             | _ => ["CF11-client drain active entry did not complete"])
                          let close2Outcome ← awaitJoinCell closeCell2
                          let _ ← noteFailures failRef
                            (match close2Outcome with
                             | none => []
                             | some err => [s!"CF11-client phase2 close returned {reprStr err}"])
                          let _ ← peer.awaitCloses 3
                          let secondClose2 ← runUnpinnedIO driverPush
                            (TransportLeanin.Client.Client.close client2)
                          let _ ← noteFailures failRef
                            (match secondClose2 with
                             | none => []
                             | some err => [s!"CF11-client phase2 second close returned {reprStr err}"])
                          -- Pooled Client close releases only its own reference.
                          let pool ← LeanIn.Task.Async.ofIO
                            (TransportLeanin.Client.OriginPool.new e controls)
                          let cfgPool := makeClientConfig (.negotiate) (pendingLimit := 16)
                            (pool := some pool)
                          match ← LeanIn.Task.Async.ofIO
                              (TransportLeanin.Client.Client.new e cfgPool controls) with
                          | .error err => noteFailures failRef [s!"CF11-client pooled Client A new failed: {reprStr err}"]
                          | .ok clientA =>
                              match ← LeanIn.Task.Async.ofIO
                                  (TransportLeanin.Client.Client.new e cfgPool controls) with
                              | .error err => noteFailures failRef [s!"CF11-client pooled Client B new failed: {reprStr err}"]
                              | .ok clientB => do
                                  let paCall ← callOnWorker e 0 (pinnedAsync
                                    (TransportLeanin.Client.Client.run clientA
                                      (getRequest port "/pool-a")))
                                  let _ ← checkCall failRef "CF11-client pooled A" paCall
                                    (fun outcome => expectH2Outcome "CF11-client pooled A"
                                      200 "/pool-a" [] outcome)
                                  let pbCall ← callOnWorker e 0 (pinnedAsync
                                    (TransportLeanin.Client.Client.run clientB
                                      (getRequest port "/pool-b")))
                                  let _ ← checkCall failRef "CF11-client pooled B" pbCall
                                    (fun outcome => expectH2Outcome "CF11-client pooled B"
                                      200 "/pool-b" [] outcome)
                                  let closeA ← runUnpinnedIO driverPush
                                    (TransportLeanin.Client.Client.close clientA)
                                  let _ ← noteFailures failRef
                                    (match closeA with | none => [] | some err => [s!"CF11-client pooled A close returned {reprStr err}"])
                                  let closesMid ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                                  let _ ← noteFailures failRef
                                    (if !(closesMid.contains 3) then []
                                     else ["CF11-client pooled Client A close closed shared connection 3"])
                                  let pcCall ← callOnWorker e 0 (pinnedAsync
                                    (TransportLeanin.Client.Client.run clientB
                                      (getRequest port "/pool-c")))
                                  let _ ← checkCall failRef "CF11-client pooled B after A close" pcCall
                                    (fun outcome => expectH2Outcome "CF11-client pooled B after A close"
                                      200 "/pool-c" [] outcome)
                                  let closeB ← runUnpinnedIO driverPush
                                    (TransportLeanin.Client.Client.close clientB)
                                  let _ ← noteFailures failRef
                                    (match closeB with | none => [] | some err => [s!"CF11-client pooled B close returned {reprStr err}"])
                                  let _ ← peer.awaitCloses 4
                                  let _ ← runUnpinnedIO driverPush
                                    (TransportLeanin.Client.OriginPool.close pool)
                                  pure ()
                      | .error refusal =>
                          noteFailures failRef [s!"CF11-client drain start refused: {reprStr refusal}"]
                  | _, _ => noteFailures failRef ["CF11-client queued Pinned.startOn refused"]
              | _, _ => noteFailures failRef ["CF11-client active Pinned.startOn refused"]
            let driverFailures <- do
              try
                LeanIn.Runtime.runFresh e driver
                failRef.atomically do pure (← get)
              finally
                finishCarriers worker1Carriers
            let frames ← peer.framesSnapshot
            let accepts ← peer.acceptsCount
            let closes ← peer.closesSnapshot
            let headers0 := headersForConn frames 0 |>.filterMap (·.path?)
            let headers1 := headersForConn frames 1 |>.filterMap (·.path?)
            let headers2 := headersForConn frames 2 |>.filterMap (·.path?)
            let headerFailures :=
              (if accepts == 4 then []
               else [s!"CF11-client expected 4 accepted connections, got {accepts}"])
              ++ (if headers0 == ["/w0-usable", "/w0-usable2", "/w0-active"] then []
                  else [s!"CF11-client conn0 HEADERS mismatch: {reprStr headers0}"])
              ++ (if headers1 == ["/w1-active"] then []
                  else [s!"CF11-client conn1 HEADERS mismatch: {reprStr headers1}"])
              ++ (if headers2 == ["/drain-active"] then []
                  else [s!"CF11-client conn2 HEADERS mismatch: {reprStr headers2}"])
              ++ (if ((headersForConn frames 3).filterMap (·.path?)) == ["/pool-a", "/pool-b", "/pool-c"] then []
                  else [s!"CF11-client conn3 HEADERS mismatch: {reprStr ((headersForConn frames 3).filterMap (·.path?))}"])
              ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2
                    && closes.contains 3 then []
                  else [s!"CF11-client expected closes 0,1,2,3, got {reprStr closes.toList}"])
            -- Stopped-executor controls (no peer traffic).
            let eStop ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
            let controlsStop ← freshControlsIO eStop
            let cfgStopClient := makeClientConfig (.negotiate) (pendingLimit := 4)
            let cfgStopStandalone ← makeStandalonePolicyConfig 1 (.negotiate) (pendingLimit := 4)
            let stopFailures ← do
              let (_, standaloneOut) ← LeanIn.Runtime.runCarriers eStop 1
                (TransportLeanin.Client.Standalone.new eStop cfgStopStandalone controlsStop)
              match ← TransportLeanin.Client.Client.new eStop cfgStopClient controlsStop with
              | .error err => pure [s!"CF11-client stopped Client.new failed: {reprStr err}"]
              | .ok clientStop =>
                  match standaloneOut with
                  | .error err => pure [s!"CF11-client stopped Standalone.new before stop failed: {reprStr err}"]
                  | .ok standaloneStop => do
                      let closeStop ← TransportLeanin.Client.Client.close clientStop
                      let mut failures : List String := []
                      match closeStop with
                      | none => pure ()
                      | some err => failures := failures ++ [s!"CF11-client stopped Client.close returned {reprStr err}"]
                      let runStop ← LeanIn.Runtime.runFresh eStop
                        (TransportLeanin.Client.Client.run clientStop
                          (makeRequest .get 1 "/stopped"))
                      failures := failures ++ expectRunFailure
                        "CF11-client stopped Client.run" isClosedFailure
                        "Failure.transport .closed" runStop
                      let openStop ← LeanIn.Runtime.runFresh eStop
                        (TransportLeanin.Client.Client.openStream clientStop
                          (makeRequest .get 1 "/stopped") .awaitOnly)
                      failures := failures ++ expectStreamFailure
                        "CF11-client stopped Client.openStream" isStreamClosed
                        ".stream (.transport .closed)" openStop
                      let standaloneRunStop ← LeanIn.Runtime.runFresh eStop
                        (TransportLeanin.Client.Standalone.run standaloneStop
                          (makeRequest .get 1 "/stopped"))
                      failures := failures ++ expectRunFailure
                        "CF11-client stopped Standalone.run" isClosedFailure
                        "Failure.transport .closed" standaloneRunStop
                      let standaloneOpenStop ← LeanIn.Runtime.runFresh eStop
                        (TransportLeanin.Client.Standalone.openStream standaloneStop
                          (makeRequest .get 1 "/stopped") .awaitOnly)
                      failures := failures ++ expectStreamFailure
                        "CF11-client stopped Standalone.openStream" isStreamClosed
                        ".stream (.transport .closed)" standaloneOpenStop
                      let standaloneNewStop ← LeanIn.Runtime.runFresh eStop
                        (TransportLeanin.Client.Standalone.new eStop cfgStopStandalone controlsStop)
                      failures := failures ++ (match standaloneNewStop with
                        | .error .closed => []
                        | .error err => [s!"CF11-client stopped Standalone.new expected .closed, got {reprStr err}"]
                        | .ok _ => ["CF11-client stopped Standalone.new succeeded"])
                      pure failures
            let fa ← peer.failureText?
            pure (driverFailures ++ headerFailures ++ stopFailures
              ++ (match fa with | some detail => [s!"CF11-client peer failure: {detail}"] | none => []))

partial def startH1PeerList (push : LeanIn.Task.Item → BaseIO Unit) :
    List (PeerRequest → IO ReplySpec) → IO (Except String (List Peer))
  | [] => pure (.ok [])
  | handler :: rest => do
      let started : Except String Peer ←
        try pure (Except.ok (← startPeer push handler))
        catch error => pure (Except.error (toString error))
      match started with
      | .error detail => pure (Except.error detail)
      | .ok peer =>
          match ← startH1PeerList push rest with
          | .error detail => do
              let _ ← peer.stop
              pure (Except.error detail)
          | .ok peers => pure (Except.ok (peer :: peers))

def stopH1PeerList (peers : List Peer) : IO (List String) := do
  let mut failures : List String := []
  for peer in peers.reverse do
    let stopped : Except IO.Error (Except IO.Error Unit) ←
      try pure (Except.ok (← peer.stop))
      catch error => pure (Except.error (.userError (toString error)))
    match stopped with
    | .ok (.ok ()) => pure ()
    | .ok (.error error) => failures := failures ++ [toString error]
    | .error error => failures := failures ++ [toString error]
  pure failures

/-! ## Row CF15-profile - profile defaults, redirects and body bounds -/

def runCF15Profile : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let defaultHeaders ← mkHeadersIO
    [("X-Default", "default"), ("X-Same", "keep"),
     ("Cookie", "sid=abc"), ("Proxy-Authorization", "Basic cHJveHk=")]
  let overrides ← mkHeadersIO [("X-Default", "override"), ("X-Override", "yes")]
  let requestHeaders ← mkHeadersIO [("x-default", "request"), ("X-Request", "1")]
  let profile : Http.Client.Profile := {
    defaultHeaders := defaultHeaders
    auth := some (.bearer "tok")
    overrides := overrides }
  let expectedFull : List (String × String) := [
    ("authorization", "Bearer tok"), ("cookie", "sid=abc"),
    ("proxy-authorization", "Basic cHJveHk="), ("x-default", "request"),
    ("x-override", "yes"), ("x-request", "1"), ("x-same", "keep")]
  let expectedStripped : List (String × String) := [
    ("x-default", "request"), ("x-override", "yes"),
    ("x-request", "1"), ("x-same", "keep")]
  let headerNames := ["authorization", "cookie", "proxy-authorization",
    "x-default", "x-override", "x-request", "x-same"]
  let behaviorH2 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/stream-big" => do
          let _ ← ctx.sendResponse frame.streamId "12345".toUTF8
          pure true
      | "HEADERS", some "/stream-small" => do
          let _ ← ctx.sendResponse frame.streamId "1234".toUTF8
          pure true
      | _, _ => pure true }
  let port2Ref ← IO.mkRef (0 : Nat)
  let handler1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/profile-start" =>
        pure (mkReply "302 Found" [("Location", "/profile-next")] ByteArray.empty)
    | "/profile-next" =>
        pure (mkReply "200 OK" [("x-peer", "profile-next")] "profile-final".toUTF8)
    | "/client-start" => do
        let port2 ← port2Ref.get
        pure (mkReply "302 Found"
          [("Location", s!"http://127.0.0.1:{port2}/client-final")] ByteArray.empty)
    | "/foreign-redirect" => do
        let port2 ← port2Ref.get
        pure (mkReply "302 Found"
          [("Location", s!"http://127.0.0.1:{port2}/foreign-final")] ByteArray.empty)
    | "/hop1" => pure (mkReply "302 Found" [("Location", "/hop2")] "redir1".toUTF8)
    | "/hop2" => pure (mkReply "302 Found" [("Location", "/hop3")] "redir2".toUTF8)
    | "/hop3" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | "/badloc" => pure (mkReply "302 Found" [("Location", "http://[")] ByteArray.empty)
    | "/big" => pure (mkReply "200 OK" [("x-peer", "big")] "12345".toUTF8)
    | "/small" => pure (mkReply "200 OK" [("x-peer", "small")] "1234".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  let handler2 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/client-final" =>
        pure (mkReply "200 OK" [("x-peer", "client-final")] "client-final".toUTF8)
    | "/foreign-final" =>
        pure (mkReply "200 OK" [] "foreign-should-not-be-contacted".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  withH2Peer driverPush behaviorH2 "CF15-profile" fun peerH2 => do
    match ← startH1PeerList driverPush [handler1, handler2] with
    | .error detail => pure [s!"CF15-profile H1 peer start failed: {detail}"]
    | .ok h1Peers =>
        match h1Peers with
        | [peer1, peer2] => do
            port2Ref.set peer2.port
            let port1 := peer1.port
            let port2 := peer2.port
            let portH2 := peerH2.port
            let cfgProfile := makeClientConfig (.http1) (profile := some profile)
              (pendingLimit := 16)
            let cfgBound := makeClientConfig (.http1) (maxBodyBytes := 4)
              (pendingLimit := 16)
            match ← TransportLeanin.Client.Client.new e cfgProfile controls,
                  ← TransportLeanin.Client.Client.new e cfgBound controls with
            | .error err, _ => pure [s!"CF15-profile profile Client.new failed: {reprStr err}"]
            | _, .error err => pure [s!"CF15-profile bound Client.new failed: {reprStr err}"]
            | .ok clientProfile, .ok clientBound => do
                let failRef ← Std.Mutex.new ([] : List String)
                let driver : LeanIn.Task.Async Unit := do
                  -- Client same-origin relative redirect with profile defaults/auth/overrides.
                  let c1 ← TransportLeanin.Client.Client.run clientProfile
                    (makeRequest .get port1 "/profile-start" requestHeaders)
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CF15-profile client same-origin redirect" 200 "profile-final"
                      [("x-peer", "profile-next")] c1)
                  -- Client cross-origin redirect: credentials stripped, non-credential defaults kept.
                  let c2 ← TransportLeanin.Client.Client.run clientProfile
                    (makeRequest .get port1 "/client-start" requestHeaders)
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CF15-profile client cross-origin redirect" 200 "client-final"
                      [("x-peer", "client-final")] c2)
                  -- Standalone same-origin relative redirect keeps defaults and credentials.
                  let sProfileCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profile))
                  match ← TransportLeanin.Client.Standalone.new e sProfileCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-profile standalone new failed: {reprStr err}"]
                  | .ok sProfile => do
                      let s1 ← TransportLeanin.Client.Standalone.run sProfile
                        (makeRequest .get port1 "/profile-start" requestHeaders)
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-profile standalone same-origin redirect" 200 "profile-final"
                          [("x-peer", "profile-next")] s1)
                      let closeS ← TransportLeanin.Client.Standalone.close sProfile
                      let _ ← noteFailures failRef
                        (match closeS with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-profile standalone close some error {reprStr err}"]
                         | .error err => [s!"CF15-profile standalone close failed: {reprStr err}"])
                  -- Standalone cross-origin redirect is refused as wrongDestination.
                  let sOutCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sOutCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-profile standalone outbound new failed: {reprStr err}"]
                  | .ok sOut => do
                      let foreign ← TransportLeanin.Client.Standalone.run sOut
                        (getRequest port1 "/foreign-redirect")
                      let _ ← noteFailures failRef
                        (match foreign with
                         | .error (.transport (.wrongDestination _ _)) => []
                         | .error failure => [s!"CF15-profile standalone cross-origin expected wrongDestination, got {reprStr failure}"]
                         | .ok response => [s!"CF15-profile standalone cross-origin succeeded: {describeResponse response}"])
                      -- Redirect hop cap returns last 3xx response.
                      let sHopCfg ← LeanIn.Task.Async.ofIO
                        (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                          (redirectLimits := { maxRedirects := 1 }))
                      match ← TransportLeanin.Client.Standalone.new e sHopCfg controls with
                      | .error err => noteFailures failRef [s!"CF15-profile hop-cap new failed: {reprStr err}"]
                      | .ok sHop => do
                          let hopOut ← TransportLeanin.Client.Standalone.run sHop
                            (getRequest port1 "/hop1")
                          let _ ← noteFailures failRef
                            (match hopOut with
                             | .ok response =>
                                 responseFailures "CF15-profile hop cap" 302 "redir2" [] response
                             | .error failure =>
                                 [s!"CF15-profile hop cap expected last response 302 redir2, got error {reprStr failure}"])
                          let closeHop ← TransportLeanin.Client.Standalone.close sHop
                          let _ ← noteFailures failRef
                            (match closeHop with
                             | .ok none => []
                             | .ok (some err) => [s!"CF15-profile hop-cap close some error {reprStr err}"]
                             | .error err => [s!"CF15-profile hop-cap close failed: {reprStr err}"])
                      -- Unrepresentable Location.
                      let badLoc ← TransportLeanin.Client.Standalone.run sOut
                        (getRequest port1 "/badloc")
                      let _ ← noteFailures failRef
                        (match badLoc with
                         | .error (.unsupportedLocation value) =>
                             if value == "http://[" then []
                             else [s!"CF15-profile unsupported Location raw value {reprStr value}"]
                         | .error failure =>
                             [s!"CF15-profile unsupported Location expected Failure.unsupportedLocation, got {reprStr failure}"]
                         | .ok response =>
                             [s!"CF15-profile unsupported Location succeeded: {describeResponse response}"])
                      let closeOut ← TransportLeanin.Client.Standalone.close sOut
                      let _ ← noteFailures failRef
                        (match closeOut with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-profile standalone outbound close some error {reprStr err}"]
                         | .error err => [s!"CF15-profile standalone outbound close failed: {reprStr err}"])
                  -- Buffered body bound: Client and Standalone over/under-limit controls.
                  let cBig ← TransportLeanin.Client.Client.run clientBound
                    (getRequest port1 "/big")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CF15-profile client over-limit" (isBodyTooLargeFailure 4)
                      "Failure.transport (protocolFailed wire bodyTooLarge 4)" cBig)
                  let cSmall ← TransportLeanin.Client.Client.run clientBound
                    (getRequest port1 "/small")
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CF15-profile client under-limit" 200 "1234"
                      [("x-peer", "small")] cSmall)
                  let sBoundCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (maxBodyBytes := 4)
                      (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sBoundCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-profile bound standalone new failed: {reprStr err}"]
                  | .ok sBound => do
                      let sBig ← TransportLeanin.Client.Standalone.run sBound
                        (getRequest port1 "/big")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-profile standalone over-limit" (isBodyTooLargeFailure 4)
                          "Failure.transport (protocolFailed wire bodyTooLarge 4)" sBig)
                      let sSmall ← TransportLeanin.Client.Standalone.run sBound
                        (getRequest port1 "/small")
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-profile standalone under-limit" 200 "1234"
                          [("x-peer", "small")] sSmall)
                      let sClose ← TransportLeanin.Client.Standalone.close sBound
                      let _ ← noteFailures failRef
                        (match sClose with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-profile bound standalone close some error {reprStr err}"]
                         | .error err => [s!"CF15-profile bound standalone close failed: {reprStr err}"])
                  -- Stream options.maxBodyBytes override over h2.
                  let sH2Cfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sH2Cfg controls with
                  | .error err => noteFailures failRef [s!"CF15-profile h2 standalone new failed: {reprStr err}"]
                  | .ok sH2 => do
                      let bigOut ← TransportLeanin.Client.Standalone.openStream sH2
                        (getRequest portH2 "/stream-big") .awaitOnly
                        (options := { maxBodyBytes := some 4 })
                      match bigOut with
                      | .error failure => noteFailures failRef [s!"CF15-profile h2 big open failed: {reprStr failure}"]
                      | .ok bigHandle => do
                          let awaitBig ← TransportLeanin.Client.StreamHandle.await bigHandle
                          let _ ← noteFailures failRef
                            (expectStreamFailure "CF15-profile stream options over-limit"
                              (isStreamBodyTooLargeRefusal 4) ".refusal (.bodyTooLarge 4)" awaitBig)
                      let smallOut ← TransportLeanin.Client.Standalone.openStream sH2
                        (getRequest portH2 "/stream-small") .awaitOnly
                        (options := { maxBodyBytes := some 4 })
                      match smallOut with
                      | .error failure => noteFailures failRef [s!"CF15-profile h2 small open failed: {reprStr failure}"]
                      | .ok smallHandle => do
                          let awaitSmall ← TransportLeanin.Client.StreamHandle.await smallHandle
                          let _ ← noteFailures failRef
                            (expectH2StreamResponse "CF15-profile stream options under-limit" 200 "1234" [] awaitSmall)
                      let sH2Close ← TransportLeanin.Client.Standalone.close sH2
                      let _ ← noteFailures failRef
                        (match sH2Close with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-profile h2 close some error {reprStr err}"]
                         | .error err => [s!"CF15-profile h2 close failed: {reprStr err}"])
                  -- Close clients from unpinned IO while carriers run.
                  let closeC1 ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientProfile)
                  let _ ← noteFailures failRef
                    (match closeC1 with | none => [] | some err => [s!"CF15-profile clientProfile close {reprStr err}"])
                  let closeC2 ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientBound)
                  let _ ← noteFailures failRef
                    (match closeC2 with | none => [] | some err => [s!"CF15-profile clientBound close {reprStr err}"])
                let _ ← LeanIn.Runtime.runCarriers e 1 driver
                let driverFailures ← failRef.atomically do pure (← get)
                let requests1 ← peer1.requestsSnapshot
                let requests2 ← peer2.requestsSnapshot
                let requests1List := requests1.toList
                let profileStarts := requests1List.filter (fun req => req.path == "/profile-start")
                let profileNexts := requests1List.filter (fun req => req.path == "/profile-next")
                let clientStart := requests1List.filter (fun req => req.path == "/client-start")
                let hopRequests := requests1List.filter (fun req =>
                  req.path == "/hop1" || req.path == "/hop2" || req.path == "/hop3")
                let peer2Requests := requests2.toList
                let profileHeaderChecks :=
                  (profileStarts.map (fun req =>
                    peerHeaderSubset req headerNames == expectedFull)
                   ++ profileNexts.map (fun req =>
                    peerHeaderSubset req headerNames == expectedFull)
                   ++ clientStart.map (fun req =>
                    peerHeaderSubset req headerNames == expectedFull))
                let peer2Final := peer2Requests.filter (fun req => req.path == "/client-final")
                let peer2Foreign := peer2Requests.filter (fun req => req.path == "/foreign-final")
                let checks :=
                  (if profileStarts.length == 2 && profileNexts.length == 2
                      && profileHeaderChecks.all id then []
                   else [s!"CF15-profile same-origin profile headers mismatch: starts={profileStarts.length} nexts={profileNexts.length} headers={reprStr profileHeaderChecks}"])
                  ++ (if clientStart.length == 1
                        && (match clientStart with
                            | [req] => peerHeaderSubset req headerNames == expectedFull
                            | _ => false) then []
                      else [s!"CF15-profile client cross-origin first hop headers mismatch"])
                  ++ (if peer2Final.length == 1
                        && (match peer2Final with
                            | [req] => peerHeaderSubset req headerNames == expectedStripped
                            | _ => false) then []
                      else [s!"CF15-profile cross-origin peer2 headers expected stripped {reprStr expectedStripped}, got {reprStr (peer2Final.map (fun req => peerHeaderSubset req headerNames))}"])
                  ++ (if peer2Foreign.isEmpty then []
                      else [s!"CF15-profile standalone cross-origin contacted foreign peer"])
                  ++ (if hopRequests.map (·.path) == ["/hop1", "/hop2"] then []
                      else [s!"CF15-profile hop cap expected only /hop1,/hop2, got {reprStr (hopRequests.map (·.path))}"])
                let p1Failure? ← peer1.failureText?
                let p2Failure? ← peer2.failureText?
                let stopFailures ← stopH1PeerList h1Peers
                pure (driverFailures ++ checks
                  ++ stopFailures.map (fun detail => s!"CF15-profile H1 peer teardown failed: {detail}")
                  ++ (match p1Failure? with | some detail => [s!"CF15-profile peer1 failure: {detail}"] | none => [])
                  ++ (match p2Failure? with | some detail => [s!"CF15-profile peer2 failure: {detail}"] | none => []))
        | _ =>
            let stopFailures ← stopH1PeerList h1Peers
            pure (["CF15-profile expected two H1 peers"] ++ stopFailures)

def originOfPort? (port : Nat) : Option Http.Client.Origin :=
  Http.Client.Origin.ofUrl?
    { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }

/-! ## Row CF15-signer - signer per attempt/hop/destination/body/replay gate -/

def runCF15Signer : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let h2SignRetryBlockedCount ← IO.mkRef (0 : Nat)
  let h2SignRetryOkCount ← IO.mkRef (0 : Nat)
  let h2SignProfileBlockedCount ← IO.mkRef (0 : Nat)
  let h2NoSignerRetryCount ← IO.mkRef (0 : Nat)
  let behaviorH2 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/sign-retry-blocked" => do
          let count ← ioAsync h2SignRetryBlockedCount.get
          ioAsync (h2SignRetryBlockedCount.set (count + 1))
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/sign-retry-ok" => do
          let count ← ioAsync h2SignRetryOkCount.get
          ioAsync (h2SignRetryOkCount.set (count + 1))
          if count == 0 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "retry-ok".toUTF8
            pure true
      | "HEADERS", some "/sign-profile-blocked" => do
          let count ← ioAsync h2SignProfileBlockedCount.get
          ioAsync (h2SignProfileBlockedCount.set (count + 1))
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/no-signer-retry" => do
          let count ← ioAsync h2NoSignerRetryCount.get
          ioAsync (h2NoSignerRetryCount.set (count + 1))
          if count == 0 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "no-signer-ok".toUTF8
            pure true
      | _, _ => pure true }
  let port2Ref ← IO.mkRef (0 : Nat)
  let handler1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/none" => pure (mkReply "200 OK" [("x-peer", "none")] "none-ok".toUTF8)
    | "/sign-order" => pure (mkReply "200 OK" [("x-peer", "sign")] "sign-ok".toUTF8)
    | "/sign-redirect" =>
        pure (mkReply "302 Found" [("Location", "/sign-hop2")] ByteArray.empty)
    | "/sign-hop2" => pure (mkReply "200 OK" [] "hop2-ok".toUTF8)
    | "/cross-start" => do
        let port2 ← port2Ref.get
        pure (mkReply "302 Found"
          [("Location", s!"http://127.0.0.1:{port2}/cross-final")] ByteArray.empty)
    | "/body-pre" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/body-fold" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/body-err" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/whole-refuse" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/hook-refuse" => pure (mkReply "200 OK" [] "sign-ok".toUTF8)
    | "/wrong-dest" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/wrong-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/wrong-profile" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  let handler2 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/cross-final" => pure (mkReply "200 OK" [] "cross-ok".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  withH2Peer driverPush behaviorH2 "CF15-signer" fun peerH2 => do
    let portH2 := peerH2.port
    match ← startH1PeerList driverPush [handler1, handler2] with
    | .error detail => pure [s!"CF15-signer H1 peer start failed: {detail}"]
    | .ok h1Peers =>
        match h1Peers with
        | [peer1, peer2] => do
            port2Ref.set peer2.port
            let port1 := peer1.port
            let port2 := peer2.port
            match originOfPort? port1, originOfPort? port2, originOfPort? portH2 with
            | some origin1, some origin2, some originH2 => do
                let nowRef ← IO.mkRef (0 : Nat)
                let nowFn : IO Nat := do
                  let current ← nowRef.get
                  nowRef.set (current + 1)
                  pure (1000 + current)
                let profileSigner1 : Http.Client.Signer := {
                  origin := origin1
                  sign := fun _ => do
                    let header ← headerOrError "X-Profile" "yes"
                    pure #[header] }
                let profileWithSigner : Http.Client.Profile := {
                  defaultHeaders := #[]
                  auth := none
                  signer := some profileSigner1
                  overrides := #[] }
                let signerOrder : Http.Client.RequestSigner := {
                  destination := .bound origin1
                  allowRetry := true
                  sign := fun context req => do
                    let hAttempt ← headerOrError "X-Attempt" (toString context.attempt)
                    let hHop ← headerOrError "X-Hop" (toString context.hop)
                    let hTs ← headerOrError "X-Ts" (toString context.timestampMs)
                    let order := match headerOf? req.headers "X-Profile" with
                      | some "yes" => "profile-first"
                      | _ => "missing"
                    let hOrder ← headerOrError "X-Order" order
                    let hMerge ← headerOrError "X-Merge" "signer"
                    pure #[hAttempt, hHop, hTs, hOrder, hMerge] }
                let signerAny : Http.Client.RequestSigner := {
                  destination := .any
                  allowRetry := true
                  sign := fun context _ => do
                    let hAttempt ← headerOrError "X-Attempt" (toString context.attempt)
                    let hHop ← headerOrError "X-Hop" (toString context.hop)
                    let hTs ← headerOrError "X-Ts" (toString context.timestampMs)
                    let hAny ← headerOrError "X-Any" "yes"
                    pure #[hAttempt, hHop, hTs, hAny] }
                let signerPre : Http.Client.RequestSigner := {
                  destination := .bound origin1
                  allowRetry := true
                  precomputedDigest? := fun _ => some
                    { algorithm := "sum", value := "pre".toUTF8 }
                  sign := fun _ req => do
                    match req.body with
                    | .streaming (some digest) => do
                        let originText := match digest.origin with
                          | .precomputed => "precomputed"
                          | .streaming => "streaming"
                        let hOrigin ← headerOrError "X-Body-Origin" originText
                        let hDigest ← headerOrError "X-Body-Digest"
                          (String.fromUTF8? digest.value |>.getD "")
                        pure #[hOrigin, hDigest]
                    | _ => .error "expected streaming digest" }
                let streamingDigest : Http.Client.StreamingDigest := {
                  algorithm := "concat"
                  initial := ByteArray.empty
                  update := fun acc piece => acc ++ piece
                  finish := fun acc => acc }
                let signerFold : Http.Client.RequestSigner := {
                  destination := .bound origin1
                  allowRetry := true
                  streamingDigest? := some streamingDigest
                  sign := fun _ req => do
                    match req.body with
                    | .streaming (some digest) => do
                        let originText := match digest.origin with
                          | .precomputed => "precomputed"
                          | .streaming => "streaming"
                        let hOrigin ← headerOrError "X-Body-Origin" originText
                        let hDigest ← headerOrError "X-Body-Digest"
                          (String.fromUTF8? digest.value |>.getD "")
                        pure #[hOrigin, hDigest]
                    | _ => .error "expected streaming digest" }
                let signerWhole : Http.Client.RequestSigner := {
                  destination := .bound origin1
                  bodyRequirement := .wholeBytes
                  sign := fun _ _ => pure #[] }
                let signerRefuse : Http.Client.RequestSigner := {
                  destination := .bound origin1
                  sign := fun _ _ => .error "denied" }
                let signerWrong : Http.Client.RequestSigner := {
                  destination := .bound origin2
                  allowRetry := true
                  sign := fun _ _ => pure #[] }
                let profileSignerWrong : Http.Client.Signer := {
                  origin := origin2
                  sign := fun _ => do
                    let header ← headerOrError "X-Profile" "yes"
                    pure #[header] }
                let profileWrong : Http.Client.Profile := {
                  defaultHeaders := #[]
                  auth := none
                  signer := some profileSignerWrong
                  overrides := #[] }
                let reqHeader1 ← mkHeaderIO "x-unchanged" "yes"
                let reqHeaderMerge ← mkHeaderIO "x-merge" "request"
                let reqHeaderReq ← mkHeaderIO "x-request" "yes"
                let reqHeaderDefault ← mkHeaderIO "x-default" "keep"
                let failRef ← Std.Mutex.new ([] : List String)
                let driver : LeanIn.Task.Async Unit := do
                  -- No-signer control: request headers and bytes unchanged.
                  let sNoneCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sNoneCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer no-signer new failed: {reprStr err}"]
                  | .ok sNone => do
                      let noOut ← TransportLeanin.Client.Standalone.run sNone
                        (makeRequest .post port1 "/none" #[reqHeader1] "rawbody".toUTF8)
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer no-signer" 200 "none-ok" [] noOut)
                      let closeNone ← TransportLeanin.Client.Standalone.close sNone
                      let _ ← noteFailures failRef
                        (match closeNone with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer no-signer close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer no-signer close failed: {reprStr err}"])
                  -- Profile signer runs before RequestSigner; now sampled once; headers merge deterministically.
                  let sOrderCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profileWithSigner) (signer := some signerOrder)
                      (now := nowFn))
                  match ← TransportLeanin.Client.Standalone.new e sOrderCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer order new failed: {reprStr err}"]
                  | .ok sOrder => do
                      let orderOut ← TransportLeanin.Client.Standalone.run sOrder
                        (makeRequest .get port1 "/sign-order" #[reqHeaderMerge, reqHeaderReq])
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer order" 200 "sign-ok" [] orderOut)
                      let nowAfterOrder ← LeanIn.Task.Async.ofIO nowRef.get
                      let _ ← noteFailures failRef
                        (if nowAfterOrder == 1 then []
                         else [s!"CF15-signer now sampled {nowAfterOrder} times for one signing call"])
                      let redirectOut ← TransportLeanin.Client.Standalone.run sOrder
                        (makeRequest .get port1 "/sign-redirect" #[reqHeaderMerge, reqHeaderReq])
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer redirect" 200 "hop2-ok" [] redirectOut)
                      let nowAfterRedirect ← LeanIn.Task.Async.ofIO nowRef.get
                      let _ ← noteFailures failRef
                        (if nowAfterRedirect == 3 then []
                         else [s!"CF15-signer now sampled {nowAfterRedirect} times for two-hop redirect, expected 3"])
                      let closeOrder ← TransportLeanin.Client.Standalone.close sOrder
                      let _ ← noteFailures failRef
                        (match closeOrder with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer order close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer order close failed: {reprStr err}"])
                  -- Cross-origin .any signs after stripping credentials; profile defaults retained.
                  let credHeaders ← mkHeadersIO
                    [("Cookie", "sid=abc"), ("Authorization", "Bearer old")]
                  let credProfile : Http.Client.Profile := {
                    defaultHeaders := credHeaders
                    auth := none
                    signer := none
                    overrides := #[reqHeaderDefault] }
                  let cfgAny := makeClientConfig (.http1) (profile := some credProfile)
                    (signer := some signerAny) (pendingLimit := 16)
                  match ← TransportLeanin.Client.Client.new e cfgAny controls with
                  | .error err => noteFailures failRef [s!"CF15-signer any Client.new failed: {reprStr err}"]
                  | .ok clientAny => do
                      let anyOut ← TransportLeanin.Client.Client.run clientAny
                        (getRequest port1 "/cross-start")
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer .any cross-origin" 200 "cross-ok" [] anyOut)
                      let closeAny ← runUnpinnedIO driverPush
                        (TransportLeanin.Client.Client.close clientAny)
                      let _ ← noteFailures failRef
                        (match closeAny with | none => [] | some err => [s!"CF15-signer clientAny close {reprStr err}"])
                  -- Wrong-destination bound signer refuses before any send/accept.
                  let sWrongCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerWrong))
                  match ← TransportLeanin.Client.Standalone.new e sWrongCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer wrong new failed: {reprStr err}"]
                  | .ok sWrong => do
                      let wrongOut ← TransportLeanin.Client.Standalone.run sWrong
                        (getRequest port1 "/wrong-dest")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer wrong-destination buffered"
                          isSignerWrongDestinationFailure "Failure.signer (.wrongDestination _ _)" wrongOut)
                      let wrongStream ← TransportLeanin.Client.Standalone.openStream sWrong
                        (getRequest port1 "/wrong-stream") .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CF15-signer wrong-destination stream"
                          (isStreamAdapterFailureStarting "signer: wrongDestination")
                          ".stream (.adapterFailure \"signer: wrongDestination ...\")" wrongStream)
                      let closeWrong ← TransportLeanin.Client.Standalone.close sWrong
                      let _ ← noteFailures failRef
                        (match closeWrong with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer wrong close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer wrong close failed: {reprStr err}"])
                  let sWrongProfileCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profileWrong))
                  match ← TransportLeanin.Client.Standalone.new e sWrongProfileCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer wrong-profile new failed: {reprStr err}"]
                  | .ok sWrongProfile => do
                      let wrongP ← TransportLeanin.Client.Standalone.run sWrongProfile
                        (getRequest port1 "/wrong-profile")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer profile wrong-destination"
                          isSignerWrongDestinationFailure "Failure.signer (.wrongDestination _ _)" wrongP)
                      let closeWP ← TransportLeanin.Client.Standalone.close sWrongProfile
                      let _ ← noteFailures failRef
                        (match closeWP with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer wrong-profile close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer wrong-profile close failed: {reprStr err}"])
                  -- Body source digests/refusals.
                  let (preSource, preOpens, prePulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8, "def".toUTF8])
                  let sPreCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerPre))
                  match ← TransportLeanin.Client.Standalone.new e sPreCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer precomputed new failed: {reprStr err}"]
                  | .ok sPre => do
                      let preOut ← TransportLeanin.Client.Standalone.run sPre
                        (makeRequest .post port1 "/body-pre" #[] ByteArray.empty (some preSource))
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer precomputed digest" 200 "body-ok" [] preOut)
                      let opens ← LeanIn.Task.Async.ofIO preOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 1 then []
                         else [s!"CF15-signer precomputed digest expected 1 source open (send only), got {opens}"])
                      let closePre ← TransportLeanin.Client.Standalone.close sPre
                      let _ ← noteFailures failRef
                        (match closePre with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer pre close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer pre close failed: {reprStr err}"])
                  let (foldSource, foldOpens, foldPulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8, "def".toUTF8])
                  let sFoldCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerFold))
                  match ← TransportLeanin.Client.Standalone.new e sFoldCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer fold new failed: {reprStr err}"]
                  | .ok sFold => do
                      let foldOut ← TransportLeanin.Client.Standalone.run sFold
                        (makeRequest .post port1 "/body-fold" #[] ByteArray.empty (some foldSource))
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CF15-signer streaming digest" 200 "body-ok" [] foldOut)
                      let opens ← LeanIn.Task.Async.ofIO foldOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 2 then []
                         else [s!"CF15-signer streaming digest expected 2 source opens, got {opens}"])
                      let closeFold ← TransportLeanin.Client.Standalone.close sFold
                      let _ ← noteFailures failRef
                        (match closeFold with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer fold close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer fold close failed: {reprStr err}"])
                  let (errSource, errOpens, _) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8] (failAt? := some 0))
                  let sErrCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerFold))
                  match ← TransportLeanin.Client.Standalone.new e sErrCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer read-error new failed: {reprStr err}"]
                  | .ok sErr => do
                      let errOut ← TransportLeanin.Client.Standalone.run sErr
                        (makeRequest .post port1 "/body-err" #[] ByteArray.empty (some errSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer source read error"
                          isSignerSourceReadFailure "Failure.signer (.sourceReadFailed _)" errOut)
                      let opens ← LeanIn.Task.Async.ofIO errOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 1 then []
                         else [s!"CF15-signer read error expected 1 source open, got {opens}"])
                      let streamErr ← TransportLeanin.Client.Standalone.openStream sErr
                        (makeRequest .post port1 "/body-err-stream" #[] ByteArray.empty (some errSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CF15-signer stream source read error"
                          (isStreamAdapterFailureStarting "signer: sourceReadFailed")
                          ".stream (.adapterFailure \"signer: sourceReadFailed ...\")" streamErr)
                      let closeErr ← TransportLeanin.Client.Standalone.close sErr
                      let _ ← noteFailures failRef
                        (match closeErr with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer err close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer err close failed: {reprStr err}"])
                  let (wholeSource, wholeOpens, wholePulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8])
                  let sWholeCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerWhole))
                  match ← TransportLeanin.Client.Standalone.new e sWholeCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer whole-bytes new failed: {reprStr err}"]
                  | .ok sWhole => do
                      let wholeOut ← TransportLeanin.Client.Standalone.run sWhole
                        (makeRequest .post port1 "/whole-refuse" #[] ByteArray.empty (some wholeSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer wholeBytes streaming refusal"
                          isSignerUnbufferableFailure "Failure.signer .unbufferableBody" wholeOut)
                      let opens ← LeanIn.Task.Async.ofIO wholeOpens.get
                      let pulls ← LeanIn.Task.Async.ofIO wholePulls.get
                      let _ ← noteFailures failRef
                        ((if opens == 0 then [] else [s!"CF15-signer wholeBytes opened source {opens} times"])
                         ++ (if pulls == 0 then [] else [s!"CF15-signer wholeBytes pulled source {pulls} times"]))
                      let wholeStream ← TransportLeanin.Client.Standalone.openStream sWhole
                        (makeRequest .post port1 "/whole-refuse-stream" #[] ByteArray.empty (some wholeSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CF15-signer stream wholeBytes refusal"
                          (isStreamAdapterFailureStarting "signer: unbufferableBody")
                          ".stream (.adapterFailure \"signer: unbufferableBody\")" wholeStream)
                      let closeWhole ← TransportLeanin.Client.Standalone.close sWhole
                      let _ ← noteFailures failRef
                        (match closeWhole with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer whole close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer whole close failed: {reprStr err}"])
                  let sRefuseCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerRefuse))
                  match ← TransportLeanin.Client.Standalone.new e sRefuseCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer refuse new failed: {reprStr err}"]
                  | .ok sRefuse => do
                      let refuseOut ← TransportLeanin.Client.Standalone.run sRefuse
                        (getRequest port1 "/hook-refuse")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer hook refusal"
                          isSignerRefusedFailure "Failure.signer (.refused _)" refuseOut)
                      let refuseStream ← TransportLeanin.Client.Standalone.openStream sRefuse
                        (getRequest port1 "/hook-refuse-stream") .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CF15-signer stream hook refusal"
                          (isStreamAdapterFailureStarting "signer: refused denied")
                          ".stream (.adapterFailure \"signer: refused denied\")" refuseStream)
                      let closeRefuse ← TransportLeanin.Client.Standalone.close sRefuse
                      let _ ← noteFailures failRef
                        (match closeRefuse with
                         | .ok none => []
                         | .ok (some err) => [s!"CF15-signer refuse close some error {reprStr err}"]
                         | .error err => [s!"CF15-signer refuse close failed: {reprStr err}"])
                  -- allowRetry over GOAWAY on h2.
                  let signerRetry : Http.Client.RequestSigner := {
                    destination := .bound originH2
                    allowRetry := true
                    sign := fun context _ => do
                      let hAttempt ← headerOrError "X-Attempt" (toString context.attempt)
                      let hTs ← headerOrError "X-Ts" (toString context.timestampMs)
                      pure #[hAttempt, hTs] }
                  let signerBlocked : Http.Client.RequestSigner := {
                    destination := .bound originH2
                    allowRetry := false
                    sign := fun context _ => do
                      let hAttempt ← headerOrError "X-Attempt" (toString context.attempt)
                      pure #[hAttempt] }
                  let profileH2Signer : Http.Client.Signer := {
                    origin := originH2
                    sign := fun _ => do
                      let header ← headerOrError "X-Profile" "blocked"
                      pure #[header] }
                  let profileH2 : Http.Client.Profile := {
                    defaultHeaders := #[]
                    auth := none
                    signer := some profileH2Signer
                    overrides := #[] }
                  let sBlockedCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (signer := some signerBlocked))
                  match ← TransportLeanin.Client.Standalone.new e sBlockedCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer retry-blocked new failed: {reprStr err}"]
                  | .ok sBlocked => do
                      let blockedOut ← TransportLeanin.Client.Standalone.run sBlocked
                        (getRequest portH2 "/sign-retry-blocked")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer allowRetry false GOAWAY"
                          (isGoAwayUnprocessedFailure 0)
                          "Failure.transport (.goAwayUnprocessed 0)" blockedOut)
                      let _ ← TransportLeanin.Client.Standalone.close sBlocked
                      pure ()
                  let sRetryCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (signer := some signerRetry) (now := nowFn))
                  match ← TransportLeanin.Client.Standalone.new e sRetryCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer retry-ok new failed: {reprStr err}"]
                  | .ok sRetry => do
                      let retryOut ← TransportLeanin.Client.Standalone.run sRetry
                        (getRequest portH2 "/sign-retry-ok")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CF15-signer allowRetry true GOAWAY" 200 "retry-ok" [] retryOut)
                      let _ ← TransportLeanin.Client.Standalone.close sRetry
                      pure ()
                  let sProfileBlockedCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (profile := some profileH2))
                  match ← TransportLeanin.Client.Standalone.new e sProfileBlockedCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer profile-blocked new failed: {reprStr err}"]
                  | .ok sProfileBlocked => do
                      let pBlocked ← TransportLeanin.Client.Standalone.run sProfileBlocked
                        (getRequest portH2 "/sign-profile-blocked")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF15-signer profile-only blocks replay"
                          (isGoAwayUnprocessedFailure 0)
                          "Failure.transport (.goAwayUnprocessed 0)" pBlocked)
                      let _ ← TransportLeanin.Client.Standalone.close sProfileBlocked
                      pure ()
                  let sNoSignerCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sNoSignerCfg controls with
                  | .error err => noteFailures failRef [s!"CF15-signer no-signer-retry new failed: {reprStr err}"]
                  | .ok sNoSigner => do
                      let nsOut ← TransportLeanin.Client.Standalone.run sNoSigner
                        (getRequest portH2 "/no-signer-retry")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CF15-signer no-signer preserves retry" 200 "no-signer-ok" [] nsOut)
                      let _ ← TransportLeanin.Client.Standalone.close sNoSigner
                      pure ()
                let _ ← LeanIn.Runtime.runCarriers e 1 driver
                let driverFailures ← failRef.atomically do pure (← get)
                let requests1 ← peer1.requestsSnapshot
                let requests2 ← peer2.requestsSnapshot
                let reqs1 := requests1.toList
                let byPath (path : String) := reqs1.filter (fun req => req.path == path)
                let noneReqs := byPath "/none"
                let orderReqs := byPath "/sign-order"
                let redirectStart := byPath "/sign-redirect"
                let redirectNext := byPath "/sign-hop2"
                let crossStart := byPath "/cross-start"
                let crossFinal := (requests2.toList).filter (fun req => req.path == "/cross-final")
                let bodyPre := byPath "/body-pre"
                let bodyFold := byPath "/body-fold"
                let wrongReqs := byPath "/wrong-dest" ++ byPath "/wrong-stream"
                  ++ byPath "/wrong-profile" ++ byPath "/body-err"
                  ++ byPath "/whole-refuse" ++ byPath "/hook-refuse"
                  ++ byPath "/body-err-stream" ++ byPath "/whole-refuse-stream"
                  ++ byPath "/hook-refuse-stream"
                let orderNames := ["x-attempt", "x-hop", "x-merge", "x-order",
                  "x-profile", "x-request", "x-ts"]
                let orderExpected : List (String × String) := [
                  ("x-attempt", "1"), ("x-hop", "0"), ("x-merge", "signer"),
                  ("x-order", "profile-first"), ("x-profile", "yes"),
                  ("x-request", "yes"), ("x-ts", "1000")]
                let reqChecks :=
                  (if noneReqs.length == 1 then
                    match noneReqs with
                    | [req] =>
                        (if peerHeaderSubset req ["x-unchanged"] == [("x-unchanged", "yes")] then []
                         else [s!"CF15-signer no-signer headers changed: {reprStr (peerHeaderSubset req ["x-unchanged"])}"])
                        ++ (if req.body == "rawbody".toUTF8 then []
                            else [s!"CF15-signer no-signer body changed: {describeBytes req.body}"])
                    | _ => []
                   else [s!"CF15-signer expected one /none request, got {noneReqs.length}"])
                  ++ (if orderReqs.length == 1 then
                        (match orderReqs with
                         | [req] =>
                             if peerHeaderSubset req orderNames == orderExpected then []
                             else [s!"CF15-signer order headers expected {reprStr orderExpected}, got {reprStr (peerHeaderSubset req orderNames)}"]
                         | _ => [])
                      else [s!"CF15-signer expected one /sign-order request, got {orderReqs.length}"])
                  ++ (if redirectStart.length == 1 && redirectNext.length == 1
                        && (match redirectStart, redirectNext with
                            | [r0], [r1] =>
                                (peerHeaderSubset r0 orderNames ==
                                  [("x-attempt", "1"), ("x-hop", "0"), ("x-merge", "signer"),
                                   ("x-order", "profile-first"), ("x-profile", "yes"),
                                   ("x-request", "yes"), ("x-ts", "1001")])
                                && (peerHeaderSubset r1 orderNames ==
                                  [("x-attempt", "1"), ("x-hop", "1"), ("x-merge", "signer"),
                                   ("x-order", "profile-first"), ("x-profile", "yes"),
                                   ("x-request", "yes"), ("x-ts", "1002")])
                            | _, _ => false) then []
                      else [s!"CF15-signer redirect hop headers mismatch: start={reprStr (redirectStart.map (fun r => peerHeaderSubset r orderNames))} next={reprStr (redirectNext.map (fun r => peerHeaderSubset r orderNames))}"])
                  ++ (if crossStart.length == 1 && crossFinal.length == 1
                        && (match crossStart, crossFinal with
                            | [r0], [r1] =>
                                peerHeaderValues r0 "authorization" == ["Bearer old"]
                                && peerHeaderValues r0 "cookie" == ["sid=abc"]
                                && peerHeaderValues r0 "x-attempt" == ["1"]
                                && peerHeaderValues r0 "x-hop" == ["0"]
                                && peerHeaderValues r0 "x-any" == ["yes"]
                                && peerHeaderValues r1 "authorization" == []
                                && peerHeaderValues r1 "cookie" == []
                                && peerHeaderValues r1 "x-default" == ["keep"]
                                && peerHeaderValues r1 "x-attempt" == ["1"]
                                && peerHeaderValues r1 "x-hop" == ["1"]
                                && peerHeaderValues r1 "x-any" == ["yes"]
                            | _, _ => false) then []
                      else [s!"CF15-signer .any cross-origin headers mismatch: start={reprStr (crossStart.map (fun r => peerHeaders r))} final={reprStr (crossFinal.map (fun r => peerHeaders r))}"])
                  ++ (if bodyPre.length == 1 && (match bodyPre with
                        | [req] =>
                            req.body == "abcdef".toUTF8
                            && peerHeaderValues req "x-body-origin" == ["precomputed"]
                            && peerHeaderValues req "x-body-digest" == ["pre"]
                        | _ => false) then []
                      else [s!"CF15-signer precomputed request mismatch: {reprStr (bodyPre.map (fun r => (peerHeaders r, describeBytes r.body)))}"])
                  ++ (if bodyFold.length == 1 && (match bodyFold with
                        | [req] =>
                            req.body == "abcdef".toUTF8
                            && peerHeaderValues req "x-body-origin" == ["streaming"]
                            && peerHeaderValues req "x-body-digest" == ["abcdef"]
                        | _ => false) then []
                      else [s!"CF15-signer streaming-digest request mismatch: {reprStr (bodyFold.map (fun r => (peerHeaders r, describeBytes r.body)))}"])
                  ++ (if wrongReqs.isEmpty then []
                      else [s!"CF15-signer refused/missing cases reached peer: {reprStr (wrongReqs.map (fun r => r.path))}"])
                let framesH2 ← peerH2.framesSnapshot
                let h2Headers := framesH2.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                let h2PathHeaders (path : String) :=
                  h2Headers.filter (fun frame => frame.path? == some path)
                let headersBlocked := h2PathHeaders "/sign-retry-blocked"
                let headersRetry := h2PathHeaders "/sign-retry-ok"
                let headersProfileBlocked := h2PathHeaders "/sign-profile-blocked"
                let headersNone := h2PathHeaders "/no-signer-retry"
                let attemptsRetry := headersRetry.map (fun frame =>
                  h2HeaderValue? (h2RecordHeaderFields frame) "x-attempt")
                let noneAttempts := headersNone.map (fun frame =>
                  h2HeaderValue? (h2RecordHeaderFields frame) "x-attempt")
                let h2Checks :=
                  (if headersBlocked.length == 1 then []
                   else [s!"CF15-signer allowRetry false expected 1 attempt, got {headersBlocked.length}"])
                  ++ (if headersRetry.length == 2
                        && attemptsRetry == [some "1", some "2"] then []
                      else [s!"CF15-signer allowRetry true expected attempts 1,2, got {reprStr attemptsRetry}"])
                  ++ (if headersProfileBlocked.length == 1 then []
                      else [s!"CF15-signer profile-only expected 1 attempt, got {headersProfileBlocked.length}"])
                  ++ (if headersNone.length == 2
                        && noneAttempts.all (fun value => value.isNone) then []
                      else [s!"CF15-signer no-signer expected 2 unsigned attempts, got {reprStr noneAttempts}"])
                  ++ (if frameCount framesH2 (fun frame =>
                        frame.direction == "server" && frame.kind == "GOAWAY") == 4 then []
                      else [s!"CF15-signer expected 4 GOAWAY frames"])
                let p1Failure? ← peer1.failureText?
                let p2Failure? ← peer2.failureText?
                let stopFailures ← stopH1PeerList h1Peers
                pure (driverFailures ++ reqChecks ++ h2Checks
                  ++ stopFailures.map (fun detail => s!"CF15-signer H1 peer teardown failed: {detail}")
                  ++ (match p1Failure? with | some detail => [s!"CF15-signer peer1 failure: {detail}"] | none => [])
                  ++ (match p2Failure? with | some detail => [s!"CF15-signer peer2 failure: {detail}"] | none => []))
            | _, _, _ => pure ["CF15-signer could not form loopback origins"]
        | _ =>
            let stopFailures ← stopH1PeerList h1Peers
            pure (["CF15-signer expected two H1 peers"] ++ stopFailures)

def bumpRef (ref : IO.Ref Nat) : IO Nat := do
  let current ← ref.get
  ref.set (current + 1)
  pure current

/-! ## Row CF15-retry - retry policy outcomes and stream replay gates -/

def runCF15Retry : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let onceLossCount ← IO.mkRef (0 : Nat)
  let alwaysLossCount ← IO.mkRef (0 : Nat)
  let postLossCount ← IO.mkRef (0 : Nat)
  let onceLossM1Count ← IO.mkRef (0 : Nat)
  let status503Count ← IO.mkRef (0 : Nat)
  let clientLossCount ← IO.mkRef (0 : Nat)
  let clientAlwaysCount ← IO.mkRef (0 : Nat)
  let goAwayRetryCount ← IO.mkRef (0 : Nat)
  let streamLossCount ← IO.mkRef (0 : Nat)
  let bodyLostStreamRef ← IO.mkRef (none : Option UInt32)
  let deliveredSent ← Signal.new
  let gateDeliverClose ← Gate.new
  let behaviorH2 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/once-loss" => do
          let count ← ioAsync (bumpRef onceLossCount)
          if count == 0 then pure false
          else do
            let _ ← ctx.sendResponse frame.streamId "loss-ok".toUTF8
            pure true
      | "HEADERS", some "/always-loss" => do
          let _ ← ioAsync (bumpRef alwaysLossCount)
          pure false
      | "HEADERS", some "/post-loss" => do
          let count ← ioAsync (bumpRef postLossCount)
          if count == 0 then pure false
          else do
            let _ ← ctx.sendResponse frame.streamId "should-not".toUTF8
            pure true
      | "HEADERS", some "/once-loss-m1" => do
          let count ← ioAsync (bumpRef onceLossM1Count)
          if count == 0 then pure false
          else do
            let _ ← ctx.sendResponse frame.streamId "should-not".toUTF8
            pure true
      | "HEADERS", some "/status-503" => do
          let count ← ioAsync (bumpRef status503Count)
          if count == 0 then do
            let _ ← ctx.sendHeaders frame.streamId #[] false "503"
            let _ ← ctx.sendData frame.streamId "try-again".toUTF8 true
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "status-ok".toUTF8
            pure true
      | "HEADERS", some "/client-loss" => do
          let count ← ioAsync (bumpRef clientLossCount)
          if count == 0 then pure false
          else do
            let _ ← ctx.sendResponse frame.streamId "client-ok".toUTF8
            pure true
      | "HEADERS", some "/client-always-loss" => do
          let _ ← ioAsync (bumpRef clientAlwaysCount)
          pure false
      | "HEADERS", some "/goaway-retry" => do
          let count ← ioAsync (bumpRef goAwayRetryCount)
          if count == 0 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "goaway-ok".toUTF8
            pure true
      | "HEADERS", some "/stream-loss" => do
          let count ← ioAsync (bumpRef streamLossCount)
          if count == 0 then do
            let _ ← ctx.sendHeaders frame.streamId #[]
            pure false
          else do
            let _ ← ctx.sendResponse frame.streamId "stream-retry".toUTF8
            pure true
      | "HEADERS", some "/stream-body-lost" => do
          ioAsync (bodyLostStreamRef.set (some frame.streamId))
          pure true
      | "DATA", _ => do
          let target? ← ioAsync bodyLostStreamRef.get
          match target? with
          | some target =>
              if frame.streamId == target then pure false
              else pure true
          | none => pure true
      | "HEADERS", some "/delivered-loss" => do
          let _ ← ctx.sendHeaders frame.streamId #[]
          let _ ← ctx.sendData frame.streamId "part".toUTF8 false
          ioAsync (Signal.resolve deliveredSent driverPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateDeliverClose)
          pure false
      | _, _ => pure true }
  withH2Peer driverPush behaviorH2 "CF15-retry" fun peerH2 => do
    let port := peerH2.port
    match ← TransportLeanin.Client.Client.new e
        (makeClientConfig (.http2) (pendingLimit := 16)) controls with
    | .error err => pure [s!"CF15-retry Client.new failed: {reprStr err}"]
    | .ok client => do
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfgDefault ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16))
          match ← TransportLeanin.Client.Standalone.new e cfgDefault controls with
          | .error err => noteFailures failRef [s!"CF15-retry default new failed: {reprStr err}"]
          | .ok sDefault => do
              let onceOut ← TransportLeanin.Client.Standalone.run sDefault
                (getRequest port "/once-loss")
              let _ ← noteFailures failRef
                (expectH2Outcome "CF15-retry Standalone once-loss retry" 200 "loss-ok" [] onceOut)
              let postOut ← TransportLeanin.Client.Standalone.run sDefault
                (makeRequest .post port "/post-loss")
              let _ ← noteFailures failRef
                (expectRunFailure "CF15-retry POST no replay"
                  isConnectionLostFailure "Failure.transport (.connectionLost _)" postOut)
              let goAwayOut ← TransportLeanin.Client.Standalone.run sDefault
                (getRequest port "/goaway-retry")
              let _ ← noteFailures failRef
                (expectH2Outcome "CF15-retry GOAWAY retry" 200 "goaway-ok" [] goAwayOut)
              let closeDefault ← TransportLeanin.Client.Standalone.close sDefault
              let _ ← noteFailures failRef
                (match closeDefault with
                 | .ok none => []
                 | .ok (some err) => [s!"CF15-retry default close some error {reprStr err}"]
                 | .error err => [s!"CF15-retry default close failed: {reprStr err}"])
          let cfg503 ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16)
              (retry := { retryableCodes := [503] }))
          match ← TransportLeanin.Client.Standalone.new e cfg503 controls with
          | .error err => noteFailures failRef [s!"CF15-retry 503 new failed: {reprStr err}"]
          | .ok s503 => do
              let s503Out ← TransportLeanin.Client.Standalone.run s503
                (getRequest port "/status-503")
              let _ ← noteFailures failRef
                (expectH2Outcome "CF15-retry status 503 replay" 200 "status-ok" [] s503Out)
              let close503 ← TransportLeanin.Client.Standalone.close s503
              let _ ← noteFailures failRef
                (match close503 with
                 | .ok none => []
                 | .ok (some err) => [s!"CF15-retry 503 close some error {reprStr err}"]
                 | .error err => [s!"CF15-retry 503 close failed: {reprStr err}"])
          let cfgOne ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16)
              (retry := { maxAttempts := 1 }))
          match ← TransportLeanin.Client.Standalone.new e cfgOne controls with
          | .error err => noteFailures failRef [s!"CF15-retry maxAttempts1 new failed: {reprStr err}"]
          | .ok sOne => do
              let oneOut ← TransportLeanin.Client.Standalone.run sOne
                (getRequest port "/once-loss-m1")
              let _ ← noteFailures failRef
                (expectRunFailure "CF15-retry maxAttempts1 GET"
                  isConnectionLostFailure "Failure.transport (.connectionLost _)" oneOut)
              let closeOne ← TransportLeanin.Client.Standalone.close sOne
              let _ ← noteFailures failRef
                (match closeOne with
                 | .ok none => []
                 | .ok (some err) => [s!"CF15-retry maxAttempts1 close some error {reprStr err}"]
                 | .error err => [s!"CF15-retry maxAttempts1 close failed: {reprStr err}"])
          let acceptsBeforeZero ← LeanIn.Task.Async.ofIO (peerH2.acceptsCount)
          let cfgZero ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16)
              (retry := { maxAttempts := 0 }))
          match ← TransportLeanin.Client.Standalone.new e cfgZero controls with
          | .error err => noteFailures failRef [s!"CF15-retry maxAttempts0 new failed: {reprStr err}"]
          | .ok sZero => do
              let zeroOut ← TransportLeanin.Client.Standalone.run sZero
                (getRequest port "/zero-budget")
              let _ ← noteFailures failRef
                (expectRunFailure "CF15-retry maxAttempts0 run"
                  isInvalidRetryBudgetFailure "Failure.invalidRetryBudget" zeroOut)
              let zeroStream ← TransportLeanin.Client.Standalone.openStream sZero
                (getRequest port "/zero-budget-stream") .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure "CF15-retry maxAttempts0 stream"
                  isInvalidRetryBudgetStream ".stream .invalidRetryBudget" zeroStream)
              let acceptsAfterZero ← LeanIn.Task.Async.ofIO (peerH2.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsAfterZero == acceptsBeforeZero then []
                 else [s!"CF15-retry maxAttempts0 opened {acceptsAfterZero - acceptsBeforeZero} connections"])
              let closeZero ← TransportLeanin.Client.Standalone.close sZero
              let _ ← noteFailures failRef
                (match closeZero with
                 | .ok none => []
                 | .ok (some err) => [s!"CF15-retry maxAttempts0 close some error {reprStr err}"]
                 | .error err => [s!"CF15-retry maxAttempts0 close failed: {reprStr err}"])
          let clientOnce ← TransportLeanin.Client.Client.run client
            (getRequest port "/client-loss")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF15-retry Client once-loss" 200 "client-ok" [] clientOnce)
          let clientAlways ← TransportLeanin.Client.Client.run client
            (getRequest port "/client-always-loss")
          let _ ← noteFailures failRef
            (expectRunFailure "CF15-retry Client always-loss"
              isConnectionLostFailure "Failure.transport (.connectionLost _)" clientAlways)
          let closeClient ← runUnpinnedIO driverPush
            (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeClient with | none => [] | some err => [s!"CF15-retry Client.close returned {reprStr err}"])
          let cfgH2 ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16))
          match ← TransportLeanin.Client.Standalone.new e cfgH2 controls with
          | .error err => noteFailures failRef [s!"CF15-retry stream new failed: {reprStr err}"]
          | .ok sH2 => do
              let openLoss ← TransportLeanin.Client.Standalone.openStream sH2
                (getRequest port "/stream-loss") .awaitOnly
              match openLoss with
              | .error failure => noteFailures failRef [s!"CF15-retry stream-loss open failed: {reprStr failure}"]
              | .ok lossHandle => do
                  let lossAwait ← TransportLeanin.Client.StreamHandle.await lossHandle
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CF15-retry stream await retry" 200 "stream-retry" [] lossAwait)
              let (bodySource, bodyOpens, _) ← LeanIn.Task.Async.ofIO
                (countingBodySource #["abc".toUTF8])
              let bodyReq := makeRequest .post port "/stream-body-lost" #[] ByteArray.empty
                (some bodySource)
              let bodyOpen ← TransportLeanin.Client.Standalone.openStream sH2 bodyReq .awaitOnly
              match bodyOpen with
              | .error failure => noteFailures failRef [s!"CF15-retry body-loss open failed: {reprStr failure}"]
              | .ok bodyHandle => do
                  let bodyAwait ← TransportLeanin.Client.StreamHandle.await bodyHandle
                  let _ ← noteFailures failRef
                    (expectStreamFailure "CF15-retry started body no replay"
                      isConnectionLostStream ".stream (.transport (.connectionLost _))" bodyAwait)
                  let opens ← LeanIn.Task.Async.ofIO bodyOpens.get
                  let _ ← noteFailures failRef
                    (if opens >= 1 then [] else ["CF15-retry body-loss source was never opened"])
              let delOpen ← TransportLeanin.Client.Standalone.openStream sH2
                (getRequest port "/delivered-loss") .duplex
              match delOpen with
              | .error failure => noteFailures failRef [s!"CF15-retry delivered open failed: {reprStr failure}"]
              | .ok delHandle => do
                  let piece ← TransportLeanin.Client.StreamHandle.next? delHandle
                  let _ ← noteFailures failRef
                    (match piece with
                     | .ok (some (.piece (.data bytes))) =>
                         if bytes == "part".toUTF8 then []
                         else [s!"CF15-retry delivered first piece {describeBytes bytes}"]
                     | .ok other => [s!"CF15-retry delivered next? expected piece part, got {describeStreamEventOption other}"]
                     | .error failure => [s!"CF15-retry delivered next? failed: {reprStr failure}"])
                  let _ ← Signal.await deliveredSent
                  LeanIn.Task.Async.ofIO (peerH2.release gateDeliverClose)
                  let delAwait ← TransportLeanin.Client.StreamHandle.await delHandle
                  let _ ← noteFailures failRef
                    (expectStreamFailure "CF15-retry delivered data no replay"
                      isConnectionLostStream ".stream (.transport (.connectionLost _))" delAwait)
              let closeH2 ← TransportLeanin.Client.Standalone.close sH2
              let _ ← noteFailures failRef
                (match closeH2 with
                 | .ok none => []
                 | .ok (some err) => [s!"CF15-retry h2 close some error {reprStr err}"]
                 | .error err => [s!"CF15-retry h2 close failed: {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let frames ← peerH2.framesSnapshot
        let h2Headers := frames.toList.filter fun frame =>
          frame.direction == "client" && frame.kind == "HEADERS"
        let countH2 (path : String) :=
          (h2Headers.filter (fun frame => frame.path? == some path)).length
        let streamLossFrames := h2Headers.filter (fun frame => frame.path? == some "/stream-loss")
        let streamLossConns := streamLossFrames.map (fun frame => frame.connId)
        let checks :=
          (if countH2 "/once-loss" == 2 then []
           else [s!"CF15-retry once-loss expected 2 attempts, got {countH2 "/once-loss"}"])
          ++ (if countH2 "/post-loss" == 1 then []
              else [s!"CF15-retry POST expected 1 attempt, got {countH2 "/post-loss"}"])
          ++ (if countH2 "/goaway-retry" == 2 then []
              else [s!"CF15-retry GOAWAY expected 2 attempts, got {countH2 "/goaway-retry"}"])
          ++ (if countH2 "/status-503" == 2 then []
              else [s!"CF15-retry 503 expected 2 attempts, got {countH2 "/status-503"}"])
          ++ (if countH2 "/once-loss-m1" == 1 then []
              else [s!"CF15-retry maxAttempts1 expected 1 attempt, got {countH2 "/once-loss-m1"}"])
          ++ (if countH2 "/zero-budget" == 0 && countH2 "/zero-budget-stream" == 0 then []
              else ["CF15-retry maxAttempts0 reached peer"])
          ++ (if countH2 "/client-loss" == 2 then []
              else [s!"CF15-retry Client once-loss expected 2 attempts, got {countH2 "/client-loss"}"])
          ++ (if countH2 "/client-always-loss" == 3 then []
              else [s!"CF15-retry Client always-loss expected 3 attempts, got {countH2 "/client-always-loss"}"])
          ++ (if countH2 "/stream-loss" == 2
                && (match streamLossConns with | [a, b] => a != b | _ => false) then []
              else [s!"CF15-retry stream-loss expected 2 HEADERS on distinct connections, got {reprStr (streamLossFrames.map h2RecordText)}"])
          ++ (if countH2 "/stream-body-lost" == 1 then []
              else [s!"CF15-retry started body expected 1 HEADERS, got {countH2 "/stream-body-lost"}"])
          ++ (if countH2 "/delivered-loss" == 1 then []
              else [s!"CF15-retry delivered data expected 1 HEADERS, got {countH2 "/delivered-loss"}"])
        let fa ← peerH2.failureText?
        pure (driverFailures ++ checks ++ (match fa with
          | some detail => [s!"CF15-retry peer failure: {detail}"]
          | none => []))

/-! ## Row CF15-retry-buffered - buffered started-body retry/redirect control -/

def runCF15RetryBuffered : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let behaviorLoss : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/body-loss" => pure true
      | "DATA", _ =>
          if record.payload.size > 0 then pure false else pure true
      | _, _ => pure true }
  let behaviorBefore : H2Behavior := {
    closeBeforeSettingsOn := some (fun connId => pure (connId == 0))
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/body-before-start" => pure true
      | "DATA", _ =>
          if record.endStream then do
            let _ ← ctx.sendResponse frame.streamId "before-start-ok".toUTF8
            pure true
          else pure true
      | _, _ => pure true }
  let behavior307 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/body-307" => pure true
      | "DATA", _ =>
          if record.endStream then do
            let _ ← ctx.sendHeaders frame.streamId
              #[("location", "/body-307-target")] true "307"
            pure true
          else pure true
      | "HEADERS", some "/body-307-target" => do
          let _ ← ctx.sendResponse frame.streamId "target-should-not".toUTF8
          pure true
      | _, _ => pure true }
  let behavior303 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/body-303" => pure true
      | "DATA", _ =>
          if record.endStream then do
            let _ ← ctx.sendHeaders frame.streamId
              #[("location", "/body-303-final")] true "303"
            pure true
          else pure true
      | "HEADERS", some "/body-303-final" => do
          let _ ← ctx.sendResponse frame.streamId "303-final-ok".toUTF8
          pure true
      | _, _ => pure true }
  let behaviorClientLoss : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/client-body-loss" => pure true
      | "DATA", _ =>
          if record.payload.size > 0 then pure false else pure true
      | _, _ => pure true }
  match ← startH2PeerList driverPush
      [behaviorLoss, behaviorBefore, behavior307, behavior303, behaviorClientLoss] with
  | .error detail => finishRow "CF15-retry-buffered" [s!"CF15-retry-buffered peer start failed: {detail}"]
  | .ok peers =>
      match peers with
      | [peerLoss, peerBefore, peer307, peer303, peerClient] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            -- Phase 1: started body loss blocks replay.
            let cfgLoss ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerLoss.port (.http2) (pendingLimit := 16))
            match ← TransportLeanin.Client.Standalone.new e cfgLoss controls with
            | .error err => noteFailures failRef [s!"CF15-retry-buffered loss new failed: {reprStr err}"]
            | .ok sLoss => do
                let (sourceLoss, opensLossRef, pullsLossRef) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let lossOut ← TransportLeanin.Client.Standalone.run sLoss
                  (makeRequest .put peerLoss.port "/body-loss" #[] ByteArray.empty
                    (some sourceLoss))
                let _ ← noteFailures failRef
                  (expectRunFailure "CF15-retry-buffered phase1 body loss"
                    isConnectionLostFailure "Failure.transport (.connectionLost _)" lossOut)
                let opensLoss ← LeanIn.Task.Async.ofIO opensLossRef.get
                let pullsLoss ← LeanIn.Task.Async.ofIO pullsLossRef.get
                let _ ← noteFailures failRef
                  ((if opensLoss == 1 then []
                    else [s!"CF15-retry-buffered phase1 source opens {opensLoss}, expected 1"])
                   ++ (if pullsLoss >= 1 then []
                       else ["CF15-retry-buffered phase1 source was never pulled"]))
                let closeLoss ← TransportLeanin.Client.Standalone.close sLoss
                let _ ← noteFailures failRef
                  (match closeLoss with
                   | .ok none => []
                   | .ok (some err) => [s!"CF15-retry-buffered phase1 close some error {reprStr err}"]
                   | .error err => [s!"CF15-retry-buffered phase1 close failed: {reprStr err}"])
            -- Phase 2: before-start loss retries on a replacement connection.
            let cfgBefore ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerBefore.port (.http2) (pendingLimit := 16))
            match ← TransportLeanin.Client.Standalone.new e cfgBefore controls with
            | .error err => noteFailures failRef [s!"CF15-retry-buffered before new failed: {reprStr err}"]
            | .ok sBefore => do
                let (sourceBefore, opensBeforeRef, pullsBeforeRef) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let beforeOut ← TransportLeanin.Client.Standalone.run sBefore
                  (makeRequest .put peerBefore.port "/body-before-start" #[] ByteArray.empty
                    (some sourceBefore))
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF15-retry-buffered phase2 before-start" 200
                    "before-start-ok" [] beforeOut)
                let opensBefore ← LeanIn.Task.Async.ofIO opensBeforeRef.get
                let pullsBefore ← LeanIn.Task.Async.ofIO pullsBeforeRef.get
                let _ ← noteFailures failRef
                  ((if opensBefore == 1 then []
                    else [s!"CF15-retry-buffered phase2 source opens {opensBefore}, expected 1"])
                   ++ (if pullsBefore >= 1 then []
                       else ["CF15-retry-buffered phase2 source was never pulled"]))
                let closeBefore ← TransportLeanin.Client.Standalone.close sBefore
                let _ ← noteFailures failRef
                  (match closeBefore with
                   | .ok none => []
                   | .ok (some err) => [s!"CF15-retry-buffered phase2 close some error {reprStr err}"]
                   | .error err => [s!"CF15-retry-buffered phase2 close failed: {reprStr err}"])
            -- Phase 3: 307 retaining the source is not followed.
            let cfg307 ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peer307.port (.http2) (pendingLimit := 16))
            match ← TransportLeanin.Client.Standalone.new e cfg307 controls with
            | .error err => noteFailures failRef [s!"CF15-retry-buffered 307 new failed: {reprStr err}"]
            | .ok s307 => do
                let (source307, opens307Ref, _) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let out307 ← TransportLeanin.Client.Standalone.run s307
                  (makeRequest .put peer307.port "/body-307" #[] ByteArray.empty
                    (some source307))
                let _ ← noteFailures failRef
                  (match out307 with
                   | .ok response =>
                       (if response.version.major == 2 then []
                        else [s!"CF15-retry-buffered phase3 response version {response.version.major}"])
                       ++ (if response.status.code == 307 then []
                           else [s!"CF15-retry-buffered phase3 expected status 307, got {response.status.code}"])
                       ++ (if headerOf? response.headers "Location" == some "/body-307-target" then []
                           else [s!"CF15-retry-buffered phase3 Location header {optText reprStr (headerOf? response.headers "Location")}"])
                   | .error failure =>
                       [s!"CF15-retry-buffered phase3 expected 307 response, got error {reprStr failure}"])
                let opens307 ← LeanIn.Task.Async.ofIO opens307Ref.get
                let _ ← noteFailures failRef
                  (if opens307 == 1 then []
                   else [s!"CF15-retry-buffered phase3 source opens {opens307}, expected 1"])
                let close307 ← TransportLeanin.Client.Standalone.close s307
                let _ ← noteFailures failRef
                  (match close307 with
                   | .ok none => []
                   | .ok (some err) => [s!"CF15-retry-buffered phase3 close some error {reprStr err}"]
                   | .error err => [s!"CF15-retry-buffered phase3 close failed: {reprStr err}"])
            -- Phase 4: 303 drops the started source and follows with a bodyless GET.
            let cfg303 ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peer303.port (.http2) (pendingLimit := 16))
            match ← TransportLeanin.Client.Standalone.new e cfg303 controls with
            | .error err => noteFailures failRef [s!"CF15-retry-buffered 303 new failed: {reprStr err}"]
            | .ok s303 => do
                let (source303, opens303Ref, _) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let out303 ← TransportLeanin.Client.Standalone.run s303
                  (makeRequest .put peer303.port "/body-303" #[] ByteArray.empty
                    (some source303))
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF15-retry-buffered phase4 303 follow" 200
                    "303-final-ok" [] out303)
                let opens303 ← LeanIn.Task.Async.ofIO opens303Ref.get
                let _ ← noteFailures failRef
                  (if opens303 == 1 then []
                   else [s!"CF15-retry-buffered phase4 source opens {opens303}, expected 1"])
                let close303 ← TransportLeanin.Client.Standalone.close s303
                let _ ← noteFailures failRef
                  (match close303 with
                   | .ok none => []
                   | .ok (some err) => [s!"CF15-retry-buffered phase4 close some error {reprStr err}"]
                   | .error err => [s!"CF15-retry-buffered phase4 close failed: {reprStr err}"])
            -- Phase 5: Client.run shares the buffered started-body control.
            let cfgClient := makeClientConfig (.http2) (pendingLimit := 16)
            match ← LeanIn.Task.Async.ofIO
                (TransportLeanin.Client.Client.new e cfgClient controls) with
            | .error err => noteFailures failRef [s!"CF15-retry-buffered phase5 Client.new failed: {reprStr err}"]
            | .ok client => do
                let (sourceClient, opensClientRef, pullsClientRef) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let clientOut ← TransportLeanin.Client.Client.run client
                  (makeRequest .put peerClient.port "/client-body-loss" #[] ByteArray.empty
                    (some sourceClient))
                let _ ← noteFailures failRef
                  (expectRunFailure "CF15-retry-buffered phase5 Client.run loss"
                    isConnectionLostFailure "Failure.transport (.connectionLost _)" clientOut)
                let opensClient ← LeanIn.Task.Async.ofIO opensClientRef.get
                let pullsClient ← LeanIn.Task.Async.ofIO pullsClientRef.get
                let _ ← noteFailures failRef
                  ((if opensClient == 1 then []
                    else [s!"CF15-retry-buffered phase5 source opens {opensClient}, expected 1"])
                   ++ (if pullsClient >= 1 then []
                       else ["CF15-retry-buffered phase5 source was never pulled"]))
                let closeClient ← runUnpinnedIO driverPush
                  (TransportLeanin.Client.Client.close client)
                let _ ← noteFailures failRef
                  (match closeClient with | none => [] | some err => [s!"CF15-retry-buffered phase5 close {reprStr err}"])
          let _ ← LeanIn.Runtime.runCarriers e 1 driver
          let driverFailures ← failRef.atomically do pure (← get)
          let framesLoss ← peerLoss.framesSnapshot
          let framesBefore ← peerBefore.framesSnapshot
          let eventsBefore ← peerBefore.eventsSnapshot
          let acceptsBefore ← peerBefore.acceptsCount
          let frames307 ← peer307.framesSnapshot
          let accepts307 ← peer307.acceptsCount
          let frames303 ← peer303.framesSnapshot
          let accepts303 ← peer303.acceptsCount
          let framesClient ← peerClient.framesSnapshot
          let acceptsClient ← peerClient.acceptsCount
          let acceptsLoss ← peerLoss.acceptsCount
          let clientFrames (frames : Array H2FrameRecord) :=
            frames.toList.filter (fun frame => frame.direction == "client")
          let headersOf (frames : Array H2FrameRecord) :=
            (clientFrames frames).filter (fun frame => frame.kind == "HEADERS")
          let countHeadersFor (frames : Array H2FrameRecord) (path : String) :=
            (headersOf frames).filter (fun frame => frame.path? == some path) |>.length
          let dataFramesOf (frames : Array H2FrameRecord) :=
            (clientFrames frames).filter (fun frame => frame.kind == "DATA")
          let lossFrames := clientFrames framesLoss
          let lossHeaders := countHeadersFor framesLoss "/body-loss"
          let lossNonemptyData := (dataFramesOf framesLoss).any (fun frame => frame.payload.size > 0)
          let beforeHeaders0 := headersForConn framesBefore 0
          let beforeHeaders1 := headersForConn framesBefore 1
          let headers307 := countHeadersFor frames307 "/body-307"
          let target307 := headersOf frames307 |>.filter (fun frame => frame.path? == some "/body-307-target") |>.length
          let headers303Start := countHeadersFor frames303 "/body-303"
          let finalHeaders303 := (headersOf frames303).filter (fun frame => frame.path? == some "/body-303-final")
          let finalMethod303 :=
            match finalHeaders303 with
            | [frame] => h2HeaderValue? (h2RecordHeaderFields frame) ":method"
            | _ => none
          let finalEndStream303 :=
            match finalHeaders303 with
            | [frame] => frame.endStream
            | _ => false
          let finalId303 :=
            match finalHeaders303 with
            | [frame] => some frame.streamId
            | _ => none
          let finalData303 := (dataFramesOf frames303).filter fun frame =>
            match finalId303 with
            | some id => frame.streamId == id
            | none => true
          let headers303Final := countHeadersFor frames303 "/body-303-final"
          let clientHeaders := countHeadersFor framesClient "/client-body-loss"
          let checks :=
            (if acceptsLoss == 1 && lossHeaders == 1 && lossNonemptyData then []
             else [s!"CF15-retry-buffered phase1 peer mismatch: accepts {acceptsLoss}, headers {lossHeaders}, nonempty data {lossNonemptyData}, frames {reprStr (lossFrames.map h2RecordText)}"])
            ++ (if acceptsBefore == 2 && h2CloseEventsOk eventsBefore 0 1
                  && beforeHeaders0.isEmpty
                  && beforeHeaders1.filterMap (·.path?) == ["/body-before-start"] then []
                else [s!"CF15-retry-buffered phase2 peer mismatch: accepts {acceptsBefore}, events {reprStr eventsBefore.toList}, h0 {reprStr (beforeHeaders0.map h2RecordText)}, h1 {reprStr (beforeHeaders1.map h2RecordText)}"])
            ++ (if accepts307 == 1 && headers307 == 1 && target307 == 0 then []
                else [s!"CF15-retry-buffered phase3 peer mismatch: accepts {accepts307}, headers {headers307}, target {target307}"])
            ++ (if accepts303 == 1 && headers303Start == 1 && headers303Final == 1
                  && finalMethod303 == some "GET" && finalEndStream303 && finalData303.isEmpty then []
                else [s!"CF15-retry-buffered phase4 peer mismatch: accepts {accepts303}, start {headers303Start}, final {headers303Final}, method {reprStr finalMethod303}, endStream {finalEndStream303}, finalData {reprStr (finalData303.map h2RecordText)}"])
            ++ (if acceptsClient == 1 && clientHeaders == 1 then []
                else [s!"CF15-retry-buffered phase5 peer mismatch: accepts {acceptsClient}, headers {clientHeaders}"])
          let failuresPeer? ← (do
            let parts ← [peerLoss, peerBefore, peer307, peer303, peerClient].mapM (fun peer => peer.failureText?)
            pure (parts.findSome? id))
          let stopFailures ← stopH2PeerList peers
          finishRow "CF15-retry-buffered" (driverFailures ++ checks
            ++ stopFailures.map (fun detail => s!"CF15-retry-buffered peer teardown failed: {detail}")
            ++ (match failuresPeer? with
                | some detail => [s!"CF15-retry-buffered peer failure: {detail}"]
                | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF15-retry-buffered" (["CF15-retry-buffered expected five peers"] ++ stopFailures)

def cf17PooledCarrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.Connection TransportLeanin.Error :=
  @TransportLeanin.pooledCarrier

def cf17PooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.pooledPool

def cf17SharedPooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.sharedPooledPool

def cf17Connection : Type := TransportLeanin.Connection
def cf17Stream : Type := TransportLeanin.Stream
def cf17Takeover : Type := TransportLeanin.Takeover
def cf17Exchange : Type := TransportLeanin.Exchange

def cf17H2CarrierConnection : Type := TransportLeanin.H2.Connection

def cf17H2CarrierConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (request : Http.Request) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Connection) :=
  @TransportLeanin.H2.connect

def cf17H2PoolH2Carrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.H2.Connection TransportLeanin.Error :=
  @TransportLeanin.H2.h2Carrier

def cf17H2PoolH2Pool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) :=
  @TransportLeanin.H2.h2Pool

def cf17H2OutboundSession : Type := TransportLeanin.H2.Outbound.Session

def cf17H2OutboundConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (addr : Std.Net.SocketAddress) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Outbound.Session) :=
  @TransportLeanin.H2.Outbound.connect

/-! ## Row CF17-preserve - compile-time preservation control -/

def runCF17 : IO Bool := do
  let _ : Type := cf17Connection
  let _ : Type := cf17Stream
  let _ : Type := cf17Takeover
  let _ : Type := cf17Exchange
  let _ : Type := cf17H2CarrierConnection
  let _ : Type := cf17H2OutboundSession
  let _ := @cf17PooledCarrier
  let _ := @cf17PooledPool
  let _ := @cf17SharedPooledPool
  let _ := @cf17H2CarrierConnect
  let _ := @cf17H2PoolH2Carrier
  let _ := @cf17H2PoolH2Pool
  let _ := @cf17H2OutboundConnect
  finishRow "CF17-preserve" []

/-! ## Fast-path client rows — shared helpers -/

structure CF19Upload where
  connId : Nat
  streamId : UInt32
  path : String

def h2ClientHeadersOnConn (frames : Array H2FrameRecord) (connId : Nat)
    (path : String) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.connId == connId
      && frame.kind == "HEADERS" && frame.path? == some path

def h2ClientFramesOnConnStream (frames : Array H2FrameRecord) (connId : Nat)
    (streamId : UInt32) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.connId == connId
      && frame.streamId == streamId

def h2HeadersForConnPath (frames : Array H2FrameRecord) (connId : Nat)
    (path : String) : List (List (String × String)) :=
  (h2ClientHeadersOnConn frames connId path).map h2RecordHeaderFields

def h2BodylessRequestsWireFailures (label : String) (frames : Array H2FrameRecord)
    (connId : Nat) (path : String) (expectedMethod : String) (expectedCount : Nat) :
    List String :=
  let headers := h2ClientHeadersOnConn frames connId path
  (if headers.length == expectedCount then []
   else [s!"{label}: expected {expectedCount} HEADERS for {path} on connection {connId}, got {headers.length}: {reprStr (headers.map h2RecordText)}"])
  ++ headers.flatMap fun headersFrame =>
      let fields := h2RecordHeaderFields headersFrame
      let streamFrames := h2ClientFramesOnConnStream frames connId headersFrame.streamId
      let requestFrames := streamFrames.filter fun frame =>
        frame.kind == "HEADERS" || frame.kind == "DATA"
      (if h2HeaderValue? fields ":method" != some expectedMethod then
        [s!"{label}: expected :method {expectedMethod} for {path}, got {reprStr (h2HeaderValue? fields ":method")}"]
       else [])
      ++ (if h2HeaderValue? fields ":path" != some path then
        [s!"{label}: expected :path {path}, got {reprStr (h2HeaderValue? fields ":path")}"]
       else [])
      ++ (if h2HeaderValue? fields "content-length" != none then
        [s!"{label}: expected no content-length for bodyless {path}, got {optText reprStr (h2HeaderValue? fields "content-length")}"]
       else [])
      ++ (if !headersFrame.endStream then
        [s!"{label}: expected HEADERS END_STREAM for bodyless {path} stream {headersFrame.streamId}"]
       else [])
      ++ (if requestFrames.length != 1 then
        [s!"{label}: expected only one HEADERS and no DATA for bodyless {path} stream {headersFrame.streamId}, got {reprStr (requestFrames.map h2RecordText)}"]
       else [])

def h2BodyRequestWireFailures (label : String) (frames : Array H2FrameRecord)
    (connId : Nat) (path : String) (expectedContentLength : String)
    (expectedMethod : String) (expectedBody : String) : List String :=
  match h2ClientHeadersOnConn frames connId path with
  | [headersFrame] =>
      let fields := h2RecordHeaderFields headersFrame
      let streamId := headersFrame.streamId
      let streamFrames := h2ClientFramesOnConnStream frames connId streamId
      let requestFrames := streamFrames.filter fun frame =>
        frame.kind == "HEADERS" || frame.kind == "DATA"
      let streamOrderOk :=
        match requestFrames with
        | frame :: rest =>
            frame.kind == "HEADERS" && rest.all (fun item => item.kind == "DATA")
        | [] => false
      let dataFrames := requestFrames.filter fun frame => frame.kind == "DATA"
      let joined := dataFrames.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty
      let endCount := (dataFrames.filter fun frame => frame.endStream).length
      let lastEnd :=
        match dataFrames.reverse with
        | last :: _ => last.endStream
        | [] => false
      (if h2HeaderValue? fields ":method" != some expectedMethod then
        [s!"{label}: expected :method {expectedMethod}, got {reprStr (h2HeaderValue? fields ":method")}"]
       else [])
      ++ (if h2HeaderValue? fields ":path" != some path then
        [s!"{label}: expected :path {path}, got {reprStr (h2HeaderValue? fields ":path")}"]
       else [])
      ++ (if h2HeaderValue? fields "content-length" != some expectedContentLength then
        [s!"{label}: expected content-length {reprStr expectedContentLength}, got {optText reprStr (h2HeaderValue? fields "content-length")}"]
       else [])
      ++ (if headersFrame.endStream then
        [s!"{label}: expected HEADERS without END_STREAM for body request {path}"]
       else [])
      ++ (if !streamOrderOk then
        [s!"{label}: expected HEADERS then DATA frames for {path} stream {streamId}, got {reprStr (requestFrames.map h2RecordText)}"]
       else [])
      ++ (if joined != expectedBody.toUTF8 then
        [s!"{label}: expected request DATA bytes {reprStr expectedBody}, got {describeBytes joined}"]
       else [])
      ++ (if endCount != 1 || !lastEnd then
        [s!"{label}: expected one DATA END_STREAM on the last frame for {path} stream {streamId}, got endCount {endCount}, lastEnd {lastEnd}"]
       else [])
  | other =>
      [s!"{label}: expected one HEADERS for {path} on connection {connId}, got {reprStr (other.map h2RecordText)}"]

/-! ## Row CF18 - h2 buffered fast path control -/

def runCF18 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let standalonePostRef ← IO.mkRef (none : Option UInt32)
  let clientPostRef ← IO.mkRef (none : Option UInt32)
  let mkBehavior (postRef : IO.Ref (Option UInt32)) : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/warmup" => do
          let _ ← ctx.sendResponse frame.streamId "warmup".toUTF8
          pure true
      | "HEADERS", some "/buffered" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "buffered")] false "200"
          let _ ← ctx.sendData frame.streamId "buffered".toUTF8 true
          pure true
      | "HEADERS", some "/small-post" => do
          ioAsync (postRef.set (some frame.streamId))
          pure true
      | "DATA", _ => do
          match ← ioAsync postRef.get with
          | some id =>
              if frame.streamId == id && record.endStream then do
                let _ ← ctx.sendHeaders id #[("x-peer", "posted")] false "200"
                let _ ← ctx.sendData id "post-ok".toUTF8 true
                pure true
              else pure true
          | none => pure true
      | "HEADERS", some "/over-limit" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "over")] false "200"
          let _ ← ctx.sendData frame.streamId "over-limit-body".toUTF8 true
          pure true
      | "HEADERS", some "/under-limit" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "under")] false "200"
          let _ ← ctx.sendData frame.streamId "12345678".toUTF8 true
          pure true
      | _, _ => pure true }
  match ← startH2PeerList clientPush [mkBehavior standalonePostRef, mkBehavior clientPostRef] with
  | .error detail =>
      finishRow "CF18-fastpath-h2-buffered" [s!"CF18 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerStandalone, peerClient] => do
          let portStandalone := peerStandalone.port
          let portClient := peerClient.port
          let failRef ← Std.Mutex.new ([] : List String)
          let postHeaders ← mkHeadersIO [("content-length", "5")]
          let driver : LeanIn.Task.Async Unit := do
            let cfgStandalone ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig portStandalone (.http2)
                (pendingLimit := 16) (maxBodyBytes := 8))
            match ← TransportLeanin.Client.Standalone.new e cfgStandalone controls with
            | .error err =>
                noteFailures failRef [s!"CF18 Standalone.new failed: {reprStr err}"]
            | .ok s => do
                let warm ← TransportLeanin.Client.Standalone.run s
                  (getRequest portStandalone "/warmup")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 standalone warmup" 200 "warmup" [] warm)
                let bufferedOut ← TransportLeanin.Client.Standalone.run s
                  (getRequest portStandalone "/buffered")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 standalone buffered GET" 200 "buffered"
                    [("x-peer", "buffered")] bufferedOut)
                let postOut ← TransportLeanin.Client.Standalone.run s
                  (makeRequest .post portStandalone "/small-post" postHeaders "hello".toUTF8)
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 standalone body POST" 200 "post-ok"
                    [("x-peer", "posted")] postOut)
                let overOut ← TransportLeanin.Client.Standalone.run s
                  (getRequest portStandalone "/over-limit")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF18 standalone over-limit" (isBodyTooLargeFailure 8)
                    "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 8))))"
                    overOut)
                let underOut ← TransportLeanin.Client.Standalone.run s
                  (getRequest portStandalone "/under-limit")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 standalone under-limit" 200 "12345678"
                    [("x-peer", "under")] underOut)
                let acceptsMid ← LeanIn.Task.Async.ofIO (peerStandalone.acceptsCount)
                let closesMid ← LeanIn.Task.Async.ofIO (peerStandalone.closesSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsMid == 1 then []
                    else [s!"CF18 standalone sequential reuse expected 1 accept, got {acceptsMid}"])
                   ++ (if closesMid.isEmpty then []
                       else [s!"CF18 standalone closed the connection before close: {reprStr closesMid.toList}"]))
                let closeOut ← TransportLeanin.Client.Standalone.close s
                let _ ← noteFailures failRef
                  (match closeOut with
                   | .ok none => []
                   | .ok (some err) => [s!"CF18 standalone close returned some error {reprStr err}"]
                   | .error err => [s!"CF18 standalone close failed: {reprStr err}"])
                let _ ← peerStandalone.awaitCloses 1
            let cfgClient := makeClientConfig (.http2) (pendingLimit := 16)
              (maxBodyBytes := 8)
            match ← LeanIn.Task.Async.ofIO
                (TransportLeanin.Client.Client.new e cfgClient controls) with
            | .error err => noteFailures failRef [s!"CF18 Client.new failed: {reprStr err}"]
            | .ok client => do
                let warmC ← TransportLeanin.Client.Client.run client
                  (getRequest portClient "/warmup")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 client warmup" 200 "warmup" [] warmC)
                let bufC ← TransportLeanin.Client.Client.run client
                  (getRequest portClient "/buffered")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 client buffered GET" 200 "buffered"
                    [("x-peer", "buffered")] bufC)
                let postC ← TransportLeanin.Client.Client.run client
                  (makeRequest .post portClient "/small-post" postHeaders "hello".toUTF8)
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 client body POST" 200 "post-ok"
                    [("x-peer", "posted")] postC)
                let overC ← TransportLeanin.Client.Client.run client
                  (getRequest portClient "/over-limit")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF18 client over-limit" (isBodyTooLargeFailure 8)
                    "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 8))))"
                    overC)
                let underC ← TransportLeanin.Client.Client.run client
                  (getRequest portClient "/under-limit")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF18 client under-limit" 200 "12345678"
                    [("x-peer", "under")] underC)
                let acceptsClientMid ← LeanIn.Task.Async.ofIO (peerClient.acceptsCount)
                let closesClientMid ← LeanIn.Task.Async.ofIO (peerClient.closesSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsClientMid == 1 then []
                    else [s!"CF18 client sequential reuse expected 1 accept, got {acceptsClientMid}"])
                   ++ (if closesClientMid.isEmpty then []
                       else [s!"CF18 client closed the connection before close: {reprStr closesClientMid.toList}"]))
                let closeC ← runUnpinnedIO clientPush
                  (TransportLeanin.Client.Client.close client)
                let _ ← noteFailures failRef
                  (match closeC with
                   | none => []
                   | some err => [s!"CF18 client close returned {reprStr err}"])
                let _ ← peerClient.awaitCloses 1
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF18 driver threw: {error}"])
          let driverFailures := driverResult?.getD []
          let framesStandalone ← peerStandalone.framesSnapshot
          let framesClient ← peerClient.framesSnapshot
          let acceptsStandalone ← peerStandalone.acceptsCount
          let acceptsClient ← peerClient.acceptsCount
          let closesStandalone ← peerStandalone.closesSnapshot
          let closesClient ← peerClient.closesSnapshot
          let failureStandalone? ← peerStandalone.failureText?
          let failureClient? ← peerClient.failureText?
          let expectedStandalonePaths :=
            ["/warmup", "/buffered", "/small-post", "/over-limit", "/under-limit"]
          let expectedClientPaths :=
            ["/warmup", "/buffered", "/small-post", "/over-limit", "/under-limit"]
          let wireFailures :=
            h2BodylessRequestsWireFailures "CF18 standalone warmup" framesStandalone 0
              "/warmup" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 standalone buffered" framesStandalone 0
              "/buffered" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 standalone over-limit" framesStandalone 0
              "/over-limit" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 standalone under-limit" framesStandalone 0
              "/under-limit" "GET" 1
            ++ h2BodyRequestWireFailures "CF18 standalone POST" framesStandalone 0
              "/small-post" "5" "POST" "hello"
            ++ h2BodylessRequestsWireFailures "CF18 client warmup" framesClient 0
              "/warmup" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 client buffered" framesClient 0
              "/buffered" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 client over-limit" framesClient 0
              "/over-limit" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF18 client under-limit" framesClient 0
              "/under-limit" "GET" 1
            ++ h2BodyRequestWireFailures "CF18 client POST" framesClient 0
              "/small-post" "5" "POST" "hello"
          let checks :=
            (if acceptsStandalone == 1 then []
             else [s!"CF18 standalone expected exactly 1 accepted connection, got {acceptsStandalone}"])
            ++ (if acceptsClient == 1 then []
                else [s!"CF18 client expected exactly 1 accepted connection, got {acceptsClient}"])
            ++ (if closesStandalone.contains 0 then []
                else [s!"CF18 standalone expected peer close of connection 0, got {reprStr closesStandalone.toList}"])
            ++ (if closesClient.contains 0 then []
                else [s!"CF18 client expected peer close of connection 0, got {reprStr closesClient.toList}"])
            ++ (if headerPathsOf framesStandalone == expectedStandalonePaths then []
                else [s!"CF18 standalone HEADERS paths expected {reprStr expectedStandalonePaths}, got {reprStr (headerPathsOf framesStandalone)}"])
            ++ (if headerPathsOf framesClient == expectedClientPaths then []
                else [s!"CF18 client HEADERS paths expected {reprStr expectedClientPaths}, got {reprStr (headerPathsOf framesClient)}"])
            ++ wireFailures
          let stopFailures ← stopH2PeerList peers
          finishRow "CF18-fastpath-h2-buffered"
            (driverFailures ++ checks
              ++ stopFailures.map (fun detail => s!"CF18 peer teardown failed: {detail}")
              ++ (match failureStandalone? with
                  | some detail => [s!"CF18 standalone peer failure: {detail}"]
                  | none => [])
              ++ (match failureClient? with
                  | some detail => [s!"CF18 client peer failure: {detail}"]
                  | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF18-fastpath-h2-buffered"
            (["CF18 expected two h2 peers"] ++ stopFailures)

/-! ## Row CF19 - h2 fallback body-source and stream controls -/

def runCF19 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let pendingUploadsRef ← IO.mkRef ([] : List CF19Upload)
  let streamResponseStreamRef ← IO.mkRef (none : Option UInt32)
  let concurrentARef ← IO.mkRef (none : Option UInt32)
  let concurrentBRef ← IO.mkRef (none : Option UInt32)
  let concurrentDoneRef ← IO.mkRef (false : Bool)
  let streamPingSeen ← Signal.new
  let streamUpdateSeen ← Signal.new
  let connUpdateSeen ← Signal.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          if path == "/upload" || path == "/client-upload" then do
            let entries ← ioAsync pendingUploadsRef.get
            ioAsync (pendingUploadsRef.set
              (entries ++ [{ connId := ctx.connId, streamId := frame.streamId, path := path }]))
            pure true
          else if path == "/stream" then do
            ioAsync (streamResponseStreamRef.set (some frame.streamId))
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "stream")] false "200"
            let _ ← ctx.sendData frame.streamId "lazy-stream-body".toUTF8 true
            let _ ← ctx.sendPing "lazyack!".toUTF8
            pure true
          else if path == "/concurrent-a" || path == "/concurrent-b" then do
            if path == "/concurrent-a" then
              ioAsync (concurrentARef.set (some frame.streamId))
            else
              ioAsync (concurrentBRef.set (some frame.streamId))
            let a? ← ioAsync concurrentARef.get
            let b? ← ioAsync concurrentBRef.get
            let done ← ioAsync concurrentDoneRef.get
            if a?.isSome && b?.isSome && !done then do
              ioAsync (concurrentDoneRef.set true)
              match b? with
              | some bId => do
                  let _ ← ctx.sendHeaders bId #[("x-peer", "concurrent-b")] false "200"
                  let _ ← ctx.sendData bId "concurrent-b-ok".toUTF8 true
                  pure ()
              | none => pure ()
              match a? with
              | some aId => do
                  let _ ← ctx.sendHeaders aId #[("x-peer", "concurrent-a")] false "200"
                  let _ ← ctx.sendData aId "concurrent-a-ok".toUTF8 true
                  pure ()
              | none => pure ()
            pure true
          else pure true
      | "DATA", _ => do
          let entries ← ioAsync pendingUploadsRef.get
          match entries.find? (fun entry =>
              entry.connId == ctx.connId && entry.streamId == frame.streamId) with
          | some entry =>
              if record.endStream then
                if entry.path == "/upload" then do
                  let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "upload")] false "200"
                  let _ ← ctx.sendData frame.streamId "uploaded-ok".toUTF8 true
                  pure true
                else do
                  let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "client")] false "200"
                  let _ ← ctx.sendData frame.streamId "client-uploaded".toUTF8 true
                  pure true
              else pure true
          | none => pure true
      | "PING_ACK", _ => do
          if record.payload == "lazyack!".toUTF8 then
            ioAsync (Signal.resolve streamPingSeen clientPush)
          pure true
      | "WINDOW_UPDATE", _ => do
          match ← ioAsync streamResponseStreamRef.get with
          | some id =>
              if frame.streamId == id && record.increment? == some 16 then
                ioAsync (Signal.resolve streamUpdateSeen clientPush)
              if frame.streamId == 0 && record.increment? == some 16 then
                ioAsync (Signal.resolve connUpdateSeen clientPush)
          | none => pure ()
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF19-fastpath-h2-fallback" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfgStandalone ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16))
      match ← TransportLeanin.Client.Standalone.new e cfgStandalone controls with
      | .error err => noteFailures failRef [s!"CF19 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          let (uploadSource, uploadOpensRef, uploadPullsRef) ← LeanIn.Task.Async.ofIO
            (countingBodySource #["abc".toUTF8, "def".toUTF8])
          let uploadOut ← TransportLeanin.Client.Standalone.run s
            (makeRequest .post port "/upload" #[] ByteArray.empty (some uploadSource))
          let _ ← noteFailures failRef
            (expectH2Outcome "CF19 standalone body-source upload" 200 "uploaded-ok"
              [("x-peer", "upload")] uploadOut)
          let uploadOpens ← LeanIn.Task.Async.ofIO uploadOpensRef.get
          let uploadPulls ← LeanIn.Task.Async.ofIO uploadPullsRef.get
          let _ ← noteFailures failRef
            ((if uploadOpens == 1 then []
              else [s!"CF19 standalone upload source opens {uploadOpens}, expected 1"])
             ++ (if uploadPulls == 3 then []
                 else [s!"CF19 standalone upload source pulls {uploadPulls}, expected 3"]))
          let streamOpen ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/stream") .awaitOnly
          match streamOpen with
          | .error failure =>
              noteFailures failRef [s!"CF19 await-only openStream failed: {reprStr failure}"]
          | .ok handle => do
              let _ ← Signal.await streamPingSeen
              let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let idRes ← TransportLeanin.Client.StreamHandle.streamId? handle
              let streamId? :=
                match idRes with
                | .ok (some id) => some id
                | _ => none
              let _ ← noteFailures failRef
                (match idRes with
                 | .ok (some _) => []
                 | .ok none => ["CF19 await-only streamId? returned none"]
                 | .error failure => [s!"CF19 await-only streamId? failed: {reprStr failure}"])
              let _ ← noteFailures failRef
                (match streamId? with
                 | some id =>
                     if headerStreamIdForPath? framesBefore "/stream" == some id then []
                     else [s!"CF19 await-only streamId? {id} does not equal peer HEADERS id"]
                 | none => [])
              let _ ← noteFailures failRef
                (let updates := framesBefore.toList.filter fun frame =>
                   frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                 let streamUpdates := updates.filter fun frame =>
                   match streamId? with
                   | some id => frame.streamId == id
                   | none => false
                 let connUpdates := updates.filter fun frame =>
                   frame.streamId == 0 && frame.increment? == some 16
                 (if streamUpdates.isEmpty then []
                  else [s!"CF19 await-only stream WINDOW_UPDATE before await: {reprStr (streamUpdates.map h2RecordText)}"])
                 ++ (if connUpdates.isEmpty then []
                     else [s!"CF19 await-only connection WINDOW_UPDATE inc 16 before await: {reprStr (connUpdates.map h2RecordText)}"]))
              let nextOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectStreamNextNone "CF19 await-only next?" nextOut)
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF19 await-only await" 200 "lazy-stream-body"
                  [("x-peer", "stream")] awaitOut)
              let _ ← Signal.await streamUpdateSeen
              let _ ← Signal.await connUpdateSeen
          let cfgClient := makeClientConfig (.http2) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfgClient controls) with
          | .error err => noteFailures failRef [s!"CF19 Client.new failed: {reprStr err}"]
          | .ok client => do
              let (clientSource, clientOpensRef, clientPullsRef) ← LeanIn.Task.Async.ofIO
                (countingBodySource #["xyz".toUTF8])
              let clientOut ← TransportLeanin.Client.Client.run client
                (makeRequest .post port "/client-upload" #[] ByteArray.empty (some clientSource))
              let _ ← noteFailures failRef
                (expectH2Outcome "CF19 Client.run body-source" 200 "client-uploaded"
                  [("x-peer", "client")] clientOut)
              let clientOpens ← LeanIn.Task.Async.ofIO clientOpensRef.get
              let clientPulls ← LeanIn.Task.Async.ofIO clientPullsRef.get
              let _ ← noteFailures failRef
                ((if clientOpens == 1 then []
                  else [s!"CF19 Client.run source opens {clientOpens}, expected 1"])
                 ++ (if clientPulls == 2 then []
                     else [s!"CF19 Client.run source pulls {clientPulls}, expected 2"]))
              let startedA ← LeanIn.Task.Async.ofIO Signal.new
              let taskA ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedA clientPush)
                TransportLeanin.Client.Standalone.run s
                  (getRequest port "/concurrent-a"))
              let _ ← Signal.await startedA
              let startedB ← LeanIn.Task.Async.ofIO Signal.new
              let taskB ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedB clientPush)
                TransportLeanin.Client.Standalone.run s
                  (getRequest port "/concurrent-b"))
              let _ ← Signal.await startedB
              let outA ← LeanIn.Task.Async.await taskA
              let outB ← LeanIn.Task.Async.await taskB
              let _ ← noteFailures failRef
                ((expectH2Outcome "CF19 concurrent binding a" 200 "concurrent-a-ok"
                    [("x-peer", "concurrent-a")] outA)
                 ++ (expectH2Outcome "CF19 concurrent binding b" 200 "concurrent-b-ok"
                    [("x-peer", "concurrent-b")] outB))
              let closeClient ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                (match closeClient with
                 | none => []
                 | some err => [s!"CF19 client close returned {reprStr err}"])
              let closeStandalone ← TransportLeanin.Client.Standalone.close s
              let _ ← noteFailures failRef
                (match closeStandalone with
                 | .ok none => []
                 | .ok (some err) => [s!"CF19 standalone close some error {reprStr err}"]
                 | .error err => [s!"CF19 standalone close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let headers0 := headersForConn frames 0
    let headers1 := headersForConn frames 1
    let streamId? := headerStreamIdForPath? frames "/stream"
    let updates := frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
    let streamUpdateOk :=
      match streamId? with
      | some id => updates.any (fun frame => frame.streamId == id && frame.increment? == some 16)
      | none => false
    let connUpdateOk := updates.any fun frame =>
      frame.streamId == 0 && frame.increment? == some 16
    pure (driverFailures
      ++ (if accepts == 2 then []
          else [s!"CF19 expected 2 accepted connections (standalone and client), got {accepts}"])
      ++ (if closes.contains 0 && closes.contains 1 then []
          else [s!"CF19 expected closes of connections 0 and 1, got {reprStr closes.toList}"])
      ++ (if headers0.map (·.path?) ==
            [some "/upload", some "/stream", some "/concurrent-a", some "/concurrent-b"] then []
          else [s!"CF19 conn0 expected /upload,/stream,/concurrent-a,/concurrent-b HEADERS, got {reprStr (headers0.map h2RecordText)}"])
      ++ (if headers1.map (·.path?) == [some "/client-upload"] then []
          else [s!"CF19 conn1 expected /client-upload HEADERS, got {reprStr (headers1.map h2RecordText)}"])
      ++ h2BodyRequestWireFailures "CF19 standalone upload" frames 0 "/upload" "6" "POST" "abcdef"
      ++ h2BodyRequestWireFailures "CF19 client upload" frames 1 "/client-upload" "3" "POST" "xyz"
      ++ (if streamUpdateOk then []
          else ["CF19 did not observe stream WINDOW_UPDATE increment 16 after await"])
      ++ (if connUpdateOk then []
          else ["CF19 did not observe connection WINDOW_UPDATE increment 16 after await"]))

/-! ## Row CF20 - h2 buffered failure and queue controls -/

def runCF20 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let queueFirstSeen ← Signal.new
  let queueGate ← Gate.new
  let behaviorQueue : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/q-first" => do
          ioAsync (Signal.resolve queueFirstSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await queueGate)
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "q-first")] false "200"
          let _ ← ctx.sendData frame.streamId "q-first-ok".toUTF8 true
          pure true
      | "HEADERS", some "/q-second" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "q-second")] false "200"
          let _ ← ctx.sendData frame.streamId "q-second-ok".toUTF8 true
          pure true
      | "HEADERS", some "/q-overflow" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "q-overflow")] false "200"
          let _ ← ctx.sendData frame.streamId "q-overflow-unexpected".toUTF8 true
          pure true
      | _, _ => pure true }
  let goLowerStreamRef ← IO.mkRef (none : Option UInt32)
  let goLowerSeen ← Signal.new
  let behaviorGoRetry : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/go-lower" => do
          ioAsync (goLowerStreamRef.set (some frame.streamId))
          ioAsync (Signal.resolve goLowerSeen clientPush)
          pure true
      | 0, "HEADERS", some "/go-trigger" => do
          let _ ← ctx.sendGoAway 1 11
          match ← ioAsync goLowerStreamRef.get with
          | some id => do
              let _ ← ctx.sendHeaders id #[("x-peer", "lower")] false "200"
              let _ ← ctx.sendData id "go-lower-ok".toUTF8 true
              pure true
          | none => pure true
      | 1, "HEADERS", some "/go-trigger" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "retried")] false "200"
          let _ ← ctx.sendData frame.streamId "go-trigger-retried".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let behaviorGoPost : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/go-post-pre" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "post-pre")] false "200"
          let _ ← ctx.sendData frame.streamId "go-post-pre-ok".toUTF8 true
          pure true
      | 0, "HEADERS", some "/go-post" => do
          let _ ← ctx.sendGoAway 1 11
          pure true
      | _, "HEADERS", _ => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "unexpected")] false "200"
          let _ ← ctx.sendData frame.streamId "unexpected".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let behaviorGoOnce : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/go-once-pre" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "once-pre")] false "200"
          let _ ← ctx.sendData frame.streamId "go-once-pre-ok".toUTF8 true
          pure true
      | 0, "HEADERS", some "/go-once" => do
          let _ ← ctx.sendGoAway 1 11
          pure true
      | _, "HEADERS", _ => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "unexpected")] false "200"
          let _ ← ctx.sendData frame.streamId "unexpected".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let behaviorLoss : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/loss-pre" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "loss-pre")] false "200"
          let _ ← ctx.sendData frame.streamId "loss-pre-ok".toUTF8 true
          pure true
      | 0, "HEADERS", some "/loss-get" => pure false
      | 1, "HEADERS", some "/loss-get" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "retried")] false "200"
          let _ ← ctx.sendData frame.streamId "loss-retried".toUTF8 true
          pure true
      | _, "HEADERS", _ => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "unexpected")] false "200"
          let _ ← ctx.sendData frame.streamId "unexpected".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let behaviorLossPost : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/loss-post-pre" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "loss-post-pre")] false "200"
          let _ ← ctx.sendData frame.streamId "loss-post-pre-ok".toUTF8 true
          pure true
      | 0, "HEADERS", some "/loss-post" => pure false
      | _, "HEADERS", _ => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "unexpected")] false "200"
          let _ ← ctx.sendData frame.streamId "unexpected".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let closeHeldSeen ← Signal.new
  let closeGate ← Gate.new
  let behaviorClose : H2Behavior := {
    onFrame := fun ctx frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/held-close" => do
          ioAsync (Signal.resolve closeHeldSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await closeGate)
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "close")] false "200"
          let _ ← ctx.sendData frame.streamId "held-close-ok".toUTF8 true
          pure true
      | _, "HEADERS", some "/after-close" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "after")] false "200"
          let _ ← ctx.sendData frame.streamId "after-close-ok".toUTF8 true
          pure true
      | _, _, _ => pure true }
  let drainHeldSeen ← Signal.new
  let drainGate ← Gate.new
  let behaviorDrain : H2Behavior := {
    onFrame := fun ctx _frame record => do
      match ctx.connId, record.kind, record.path? with
      | 0, "HEADERS", some "/drain-held" => do
          ioAsync (Signal.resolve drainHeldSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await drainGate)
          pure false
      | _, _, _ => pure true }
  match ← startH2PeerList clientPush
      [behaviorQueue, behaviorGoRetry, behaviorGoPost, behaviorGoOnce,
       behaviorLoss, behaviorLossPost, behaviorClose, behaviorDrain] with
  | .error detail =>
      finishRow "CF20-fastpath-h2-failures" [s!"CF20 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerQueue, peerGoRetry, peerGoPost, peerGoOnce,
         peerLoss, peerLossPost, peerClose, peerDrain] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            let cfgQueue ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerQueue.port (.http2) (pendingLimit := 1))
            match ← TransportLeanin.Client.Standalone.new e cfgQueue controls with
            | .error err =>
                noteFailures failRef [s!"CF20 queue Standalone.new failed: {reprStr err}"]
            | .ok sQueue => do
                let task1 ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sQueue
                    (getRequest peerQueue.port "/q-first"))
                let _ ← Signal.await queueFirstSeen
                let started2 ← LeanIn.Task.Async.ofIO Signal.new
                let task2 ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve started2 clientPush)
                  TransportLeanin.Client.Standalone.run sQueue
                    (getRequest peerQueue.port "/q-second"))
                let _ ← Signal.await started2
                yieldOneRound
                let framesHeld ← LeanIn.Task.Async.ofIO (peerQueue.framesSnapshot)
                let acceptsHeld ← LeanIn.Task.Async.ofIO (peerQueue.acceptsCount)
                let _ ← noteFailures failRef
                  ((if acceptsHeld == 1 then []
                    else [s!"CF20 queue expected 1 accept while held, got {acceptsHeld}"])
                   ++ (if headerPathsOf framesHeld == ["/q-first"] then []
                       else [s!"CF20 queue expected only /q-first HEADERS while held, got {reprStr (headerPathsOf framesHeld)}"]))
                let overflowOut ← TransportLeanin.Client.Standalone.run sQueue
                  (getRequest peerQueue.port "/q-overflow")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF20 pending overflow" isBusyFailure
                    "Failure.transport (.busy _)" overflowOut)
                let framesStill ← LeanIn.Task.Async.ofIO (peerQueue.framesSnapshot)
                let acceptsStill ← LeanIn.Task.Async.ofIO (peerQueue.acceptsCount)
                let _ ← noteFailures failRef
                  ((if headerPathsOf framesStill == ["/q-first"] then []
                    else [s!"CF20 overflow/queued wrote HEADERS before release: {reprStr (headerPathsOf framesStill)}"])
                   ++ (if acceptsStill == 1 then []
                       else [s!"CF20 overflow changed accepts to {acceptsStill}"]))
                LeanIn.Task.Async.ofIO (peerQueue.release queueGate)
                let out1 ← LeanIn.Task.Async.await task1
                let out2 ← LeanIn.Task.Async.await task2
                let _ ← noteFailures failRef
                  ((expectH2Outcome "CF20 queued first" 200 "q-first-ok"
                      [("x-peer", "q-first")] out1)
                   ++ (expectH2Outcome "CF20 queued second" 200 "q-second-ok"
                      [("x-peer", "q-second")] out2))
                let closeQueue ← TransportLeanin.Client.Standalone.close sQueue
                let _ ← noteFailures failRef
                  (match closeQueue with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 queue close some error {reprStr err}"]
                   | .error err => [s!"CF20 queue close failed: {reprStr err}"])
                let _ ← peerQueue.awaitCloses 1
            let cfgGoRetry ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerGoRetry.port (.http2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgGoRetry controls with
            | .error err =>
                noteFailures failRef [s!"CF20 goaway-retry new failed: {reprStr err}"]
            | .ok sGoRetry => do
                let lowerTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sGoRetry
                    (getRequest peerGoRetry.port "/go-lower"))
                let _ ← Signal.await goLowerSeen
                let triggerTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sGoRetry
                    (getRequest peerGoRetry.port "/go-trigger"))
                let lowerOut ← LeanIn.Task.Async.await lowerTask
                let triggerOut ← LeanIn.Task.Async.await triggerTask
                let _ ← noteFailures failRef
                  ((expectH2Outcome "CF20 goaway lower" 200 "go-lower-ok"
                      [("x-peer", "lower")] lowerOut)
                   ++ (expectH2Outcome "CF20 goaway retried trigger" 200 "go-trigger-retried"
                      [("x-peer", "retried")] triggerOut))
                let closeGoRetry ← TransportLeanin.Client.Standalone.close sGoRetry
                let _ ← noteFailures failRef
                  (match closeGoRetry with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 goaway-retry close some error {reprStr err}"]
                   | .error err => [s!"CF20 goaway-retry close failed: {reprStr err}"])
                let _ ← peerGoRetry.awaitCloses 2
            let cfgGoPost ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerGoPost.port (.http2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgGoPost controls with
            | .error err =>
                noteFailures failRef [s!"CF20 goaway-post new failed: {reprStr err}"]
            | .ok sGoPost => do
                let preOut ← TransportLeanin.Client.Standalone.run sGoPost
                  (getRequest peerGoPost.port "/go-post-pre")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF20 goaway-post pre" 200 "go-post-pre-ok"
                    [("x-peer", "post-pre")] preOut)
                let postOut ← TransportLeanin.Client.Standalone.run sGoPost
                  (makeRequest .post peerGoPost.port "/go-post")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF20 goaway POST no replay" (isGoAwayUnprocessedFailure 1)
                    "Failure.transport (.goAwayUnprocessed 1)" postOut)
                let closeGoPost ← TransportLeanin.Client.Standalone.close sGoPost
                let _ ← noteFailures failRef
                  (match closeGoPost with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 goaway-post close some error {reprStr err}"]
                   | .error err => [s!"CF20 goaway-post close failed: {reprStr err}"])
                let _ ← peerGoPost.awaitCloses 1
            let cfgGoOnce ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerGoOnce.port (.http2) (pendingLimit := 4)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgGoOnce controls with
            | .error err =>
                noteFailures failRef [s!"CF20 goaway-once new failed: {reprStr err}"]
            | .ok sGoOnce => do
                let preOnce ← TransportLeanin.Client.Standalone.run sGoOnce
                  (getRequest peerGoOnce.port "/go-once-pre")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF20 goaway-once pre" 200 "go-once-pre-ok"
                    [("x-peer", "once-pre")] preOnce)
                let onceOut ← TransportLeanin.Client.Standalone.run sGoOnce
                  (getRequest peerGoOnce.port "/go-once")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF20 maxAttempts1 goaway no replay"
                    (isGoAwayUnprocessedFailure 1)
                    "Failure.transport (.goAwayUnprocessed 1)" onceOut)
                let closeGoOnce ← TransportLeanin.Client.Standalone.close sGoOnce
                let _ ← noteFailures failRef
                  (match closeGoOnce with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 goaway-once close some error {reprStr err}"]
                   | .error err => [s!"CF20 goaway-once close failed: {reprStr err}"])
                let _ ← peerGoOnce.awaitCloses 1
            let cfgLoss ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerLoss.port (.http2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgLoss controls with
            | .error err =>
                noteFailures failRef [s!"CF20 loss new failed: {reprStr err}"]
            | .ok sLoss => do
                let preLoss ← TransportLeanin.Client.Standalone.run sLoss
                  (getRequest peerLoss.port "/loss-pre")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF20 loss pre" 200 "loss-pre-ok"
                    [("x-peer", "loss-pre")] preLoss)
                let lossOut ← TransportLeanin.Client.Standalone.run sLoss
                  (getRequest peerLoss.port "/loss-get")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF20 loss retried GET" 200 "loss-retried"
                    [("x-peer", "retried")] lossOut)
                let closeLoss ← TransportLeanin.Client.Standalone.close sLoss
                let _ ← noteFailures failRef
                  (match closeLoss with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 loss close some error {reprStr err}"]
                   | .error err => [s!"CF20 loss close failed: {reprStr err}"])
                let _ ← peerLoss.awaitCloses 2
            let cfgLossPost ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerLossPost.port (.http2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgLossPost controls with
            | .error err =>
                noteFailures failRef [s!"CF20 loss-post new failed: {reprStr err}"]
            | .ok sLossPost => do
                let preLossPost ← TransportLeanin.Client.Standalone.run sLossPost
                  (getRequest peerLossPost.port "/loss-post-pre")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF20 loss-post pre" 200 "loss-post-pre-ok"
                    [("x-peer", "loss-post-pre")] preLossPost)
                let lossPostOut ← TransportLeanin.Client.Standalone.run sLossPost
                  (makeRequest .post peerLossPost.port "/loss-post")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF20 loss POST no replay" isConnectionLostFailure
                    "Failure.transport (.connectionLost _)" lossPostOut)
                let closeLossPost ← TransportLeanin.Client.Standalone.close sLossPost
                let _ ← noteFailures failRef
                  (match closeLossPost with
                   | .ok none => []
                   | .ok (some err) => [s!"CF20 loss-post close some error {reprStr err}"]
                   | .error err => [s!"CF20 loss-post close failed: {reprStr err}"])
                let _ ← peerLossPost.awaitCloses 1
            let cfgClose ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerClose.port (.http2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgClose controls with
            | .error err =>
                noteFailures failRef [s!"CF20 close-held new failed: {reprStr err}"]
            | .ok sClose => do
                let activeStarted ← LeanIn.Task.Async.ofIO Signal.new
                let activeTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve activeStarted clientPush)
                  TransportLeanin.Client.Standalone.run sClose
                    (getRequest peerClose.port "/held-close"))
                let _ ← Signal.await activeStarted
                let _ ← Signal.await closeHeldSeen
                let closeStarted ← LeanIn.Task.Async.ofIO Signal.new
                let closeTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve closeStarted clientPush)
                  TransportLeanin.Client.Standalone.close sClose)
                let _ ← Signal.await closeStarted
                yieldOneRound
                let closesBefore ← LeanIn.Task.Async.ofIO (peerClose.closesSnapshot)
                let _ ← noteFailures failRef
                  (if closesBefore.isEmpty then []
                   else [s!"CF20 close-held closed before gate release: {reprStr closesBefore.toList}"])
                LeanIn.Task.Async.ofIO (peerClose.release closeGate)
                let heldOut ← LeanIn.Task.Async.await activeTask
                let closeOut ← LeanIn.Task.Async.await closeTask
                let _ ← noteFailures failRef
                  ((expectH2Outcome "CF20 close-held request" 200 "held-close-ok"
                      [("x-peer", "close")] heldOut)
                   ++ (match closeOut with
                       | .ok none => []
                       | .ok (some err) => [s!"CF20 close-held close some error {reprStr err}"]
                       | .error err => [s!"CF20 close-held close failed: {reprStr err}"]))
                let _ ← peerClose.awaitCloses 1
                let postClosed ← TransportLeanin.Client.Standalone.run sClose
                  (getRequest peerClose.port "/after-close")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF20 post-close run" isClosedFailure
                    "Failure.transport (Error.closed)" postClosed)
                let cfgAfter ← LeanIn.Task.Async.ofIO
                  (makeStandalonePolicyConfig peerClose.port (.http2) (pendingLimit := 4))
                match ← TransportLeanin.Client.Standalone.new e cfgAfter controls with
                | .error err =>
                    noteFailures failRef [s!"CF20 after-close new failed: {reprStr err}"]
                | .ok sAfter => do
                    let afterOut ← TransportLeanin.Client.Standalone.run sAfter
                      (getRequest peerClose.port "/after-close")
                    let _ ← noteFailures failRef
                      (expectH2Outcome "CF20 after-close positive control" 200
                        "after-close-ok" [("x-peer", "after")] afterOut)
                    let closeAfter ← TransportLeanin.Client.Standalone.close sAfter
                    let _ ← noteFailures failRef
                      (match closeAfter with
                       | .ok none => []
                       | .ok (some err) => [s!"CF20 after-close close some error {reprStr err}"]
                       | .error err => [s!"CF20 after-close close failed: {reprStr err}"])
                    let _ ← peerClose.awaitCloses 2
            let cfgDrain ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerDrain.port (.http2) (pendingLimit := 4)
                (drainDeadlineMs := 30))
            match ← TransportLeanin.Client.Standalone.new e cfgDrain controls with
            | .error err =>
                noteFailures failRef [s!"CF20 drain-held new failed: {reprStr err}"]
            | .ok sDrain => do
                let drainTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sDrain
                    (getRequest peerDrain.port "/drain-held"))
                let _ ← Signal.await drainHeldSeen
                awaitHarnessPending hc 1000
                let drainCloseStarted ← LeanIn.Task.Async.ofIO Signal.new
                let drainCloseTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve drainCloseStarted clientPush)
                  TransportLeanin.Client.Standalone.close sDrain)
                let _ ← Signal.await drainCloseStarted
                advanceHarnessPending hc 8 32
                let drainOut ← LeanIn.Task.Async.await drainTask
                let drainCloseOut ← LeanIn.Task.Async.await drainCloseTask
                let _ ← noteFailures failRef
                  ((expectRunFailure "CF20 drain-deadline buffered request"
                      isDrainDeadlineFailure "Failure.transport (.drainDeadline)" drainOut)
                   ++ (match drainCloseOut with
                       | .ok none => []
                       | .ok (some err) => [s!"CF20 drain-held close some error {reprStr err}"]
                       | .error err => [s!"CF20 drain-held close failed: {reprStr err}"]))
                LeanIn.Task.Async.ofIO (peerDrain.release drainGate)
                let _ ← peerDrain.awaitCloses 1
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF20 driver threw: {error}"])
          let driverFailures := driverResult?.getD []
          let framesQueue ← peerQueue.framesSnapshot
          let framesGoRetry ← peerGoRetry.framesSnapshot
          let framesGoPost ← peerGoPost.framesSnapshot
          let framesGoOnce ← peerGoOnce.framesSnapshot
          let framesLoss ← peerLoss.framesSnapshot
          let framesLossPost ← peerLossPost.framesSnapshot
          let framesClose ← peerClose.framesSnapshot
          let framesDrain ← peerDrain.framesSnapshot
          let acceptsQueue ← peerQueue.acceptsCount
          let acceptsGoRetry ← peerGoRetry.acceptsCount
          let acceptsGoPost ← peerGoPost.acceptsCount
          let acceptsGoOnce ← peerGoOnce.acceptsCount
          let acceptsLoss ← peerLoss.acceptsCount
          let acceptsLossPost ← peerLossPost.acceptsCount
          let acceptsClose ← peerClose.acceptsCount
          let acceptsDrain ← peerDrain.acceptsCount
          let closesQueue ← peerQueue.closesSnapshot
          let closesGoRetry ← peerGoRetry.closesSnapshot
          let closesGoPost ← peerGoPost.closesSnapshot
          let closesGoOnce ← peerGoOnce.closesSnapshot
          let closesLoss ← peerLoss.closesSnapshot
          let closesLossPost ← peerLossPost.closesSnapshot
          let closesClose ← peerClose.closesSnapshot
          let closesDrain ← peerDrain.closesSnapshot
          let eventsGoRetry ← peerGoRetry.eventsSnapshot
          let eventsLoss ← peerLoss.eventsSnapshot
          let countPathIn (frames : Array H2FrameRecord) (path : String) : Nat :=
            frameCount frames fun frame =>
              frame.direction == "client" && frame.kind == "HEADERS"
                && frame.path? == some path
          let goPostFields := h2HeadersForConnPath framesGoPost 0 "/go-post"
          let goPostMethodOk :=
            match goPostFields with
            | [fields] => h2HeaderValue? fields ":method" == some "POST"
            | _ => false
          let lossPostFields := h2HeadersForConnPath framesLossPost 0 "/loss-post"
          let lossPostMethodOk :=
            match lossPostFields with
            | [fields] => h2HeaderValue? fields ":method" == some "POST"
            | _ => false
          let checks :=
            (if acceptsQueue == 1 && headerPathsOf framesQueue == ["/q-first", "/q-second"]
                && countPathIn framesQueue "/q-overflow" == 0
                && closesQueue.contains 0 then []
             else [s!"CF20 queue peer mismatch: accepts {acceptsQueue}, headers {reprStr (headerPathsOf framesQueue)}, overflow {countPathIn framesQueue "/q-overflow"}, closes {reprStr closesQueue.toList}"])
            ++ (if acceptsGoRetry == 2 && h2CloseEventsOk eventsGoRetry 0 1
                  && (headersForConn framesGoRetry 0).map (·.path?) == [some "/go-lower", some "/go-trigger"]
                  && (headersForConn framesGoRetry 1).map (·.path?) == [some "/go-trigger"]
                  && countPathIn framesGoRetry "/go-trigger" == 2
                  && closesGoRetry.contains 0 && closesGoRetry.contains 1 then []
                else [s!"CF20 goaway-retry peer mismatch: accepts {acceptsGoRetry}, events {reprStr eventsGoRetry.toList}, h0 {reprStr ((headersForConn framesGoRetry 0).map h2RecordText)}, h1 {reprStr ((headersForConn framesGoRetry 1).map h2RecordText)}, closes {reprStr closesGoRetry.toList}"])
            ++ (if acceptsGoPost == 1
                  && (headersForConn framesGoPost 0).map (·.path?) == [some "/go-post-pre", some "/go-post"]
                  && countPathIn framesGoPost "/go-post" == 1 && goPostMethodOk
                  && closesGoPost.contains 0 then []
                else [s!"CF20 goaway-post peer mismatch: accepts {acceptsGoPost}, h0 {reprStr ((headersForConn framesGoPost 0).map h2RecordText)}, methodOk {goPostMethodOk}, closes {reprStr closesGoPost.toList}"])
            ++ (if acceptsGoOnce == 1
                  && (headersForConn framesGoOnce 0).map (·.path?) == [some "/go-once-pre", some "/go-once"]
                  && countPathIn framesGoOnce "/go-once" == 1
                  && closesGoOnce.contains 0 then []
                else [s!"CF20 goaway-once peer mismatch: accepts {acceptsGoOnce}, h0 {reprStr ((headersForConn framesGoOnce 0).map h2RecordText)}, closes {reprStr closesGoOnce.toList}"])
            ++ (if acceptsLoss == 2 && h2CloseEventsOk eventsLoss 0 1
                  && (headersForConn framesLoss 0).map (·.path?) == [some "/loss-pre", some "/loss-get"]
                  && (headersForConn framesLoss 1).map (·.path?) == [some "/loss-get"]
                  && countPathIn framesLoss "/loss-get" == 2
                  && closesLoss.contains 0 && closesLoss.contains 1 then []
                else [s!"CF20 loss peer mismatch: accepts {acceptsLoss}, events {reprStr eventsLoss.toList}, h0 {reprStr ((headersForConn framesLoss 0).map h2RecordText)}, h1 {reprStr ((headersForConn framesLoss 1).map h2RecordText)}, closes {reprStr closesLoss.toList}"])
            ++ (if acceptsLossPost == 1
                  && (headersForConn framesLossPost 0).map (·.path?) == [some "/loss-post-pre", some "/loss-post"]
                  && countPathIn framesLossPost "/loss-post" == 1 && lossPostMethodOk
                  && closesLossPost.contains 0 then []
                else [s!"CF20 loss-post peer mismatch: accepts {acceptsLossPost}, h0 {reprStr ((headersForConn framesLossPost 0).map h2RecordText)}, methodOk {lossPostMethodOk}, closes {reprStr closesLossPost.toList}"])
            ++ (if acceptsClose == 2
                  && headerPathsOf framesClose == ["/held-close", "/after-close"]
                  && (headersForConn framesClose 0).map (·.path?) == [some "/held-close"]
                  && (headersForConn framesClose 1).map (·.path?) == [some "/after-close"]
                  && closesClose.contains 0 && closesClose.contains 1 then []
                else [s!"CF20 close peer mismatch: accepts {acceptsClose}, headers {reprStr (headerPathsOf framesClose)}, h0 {reprStr ((headersForConn framesClose 0).map h2RecordText)}, h1 {reprStr ((headersForConn framesClose 1).map h2RecordText)}, closes {reprStr closesClose.toList}"])
            ++ (if acceptsDrain == 1 && headerPathsOf framesDrain == ["/drain-held"]
                  && closesDrain.contains 0 then []
                else [s!"CF20 drain peer mismatch: accepts {acceptsDrain}, headers {reprStr (headerPathsOf framesDrain)}, closes {reprStr closesDrain.toList}"])
          let peerList := [peerQueue, peerGoRetry, peerGoPost, peerGoOnce,
            peerLoss, peerLossPost, peerClose, peerDrain]
          let peerFailureS? ← do
            let parts ← peerList.mapM (fun peer => peer.failureText?)
            pure (parts.findSome? id)
          let stopFailures ← stopH2PeerList peers
          finishRow "CF20-fastpath-h2-failures"
            (driverFailures ++ checks
              ++ stopFailures.map (fun detail => s!"CF20 peer teardown failed: {detail}")
              ++ (match peerFailureS? with
                  | some detail => [s!"CF20 peer failure: {detail}"]
                  | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF20-fastpath-h2-failures"
            (["CF20 expected eight h2 peers"] ++ stopFailures)

/-! ## Fast-path H1 rows — shared helpers -/

partial def yieldRounds (fuel : Nat) : LeanIn.Task.Async Unit := do
  if fuel == 0 then pure ()
  else do
    yieldOneRound
    yieldRounds (fuel - 1)

def awaitRoundsUntil (fuel : Nat) (check : IO Bool) : LeanIn.Task.Async Bool := do
  let rec go : Nat → LeanIn.Task.Async Bool
    | 0 => pure false
    | remaining + 1 => do
        yieldOneRound
        let done ← LeanIn.Task.Async.ofIO check
        if done then pure true else go remaining
  go fuel

def captureRun {α : Type} (action : LeanIn.Task.Async α) :
    LeanIn.Task.Async (IO.Ref Bool × IO.Ref (Option α)) := do
  let doneRef ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
  let resultRef ← LeanIn.Task.Async.ofIO (IO.mkRef (none : Option α))
  let _ ← LeanIn.Task.Async.spawn (do
    let res ← action
    LeanIn.Task.Async.ofIO (resultRef.set (some res))
    LeanIn.Task.Async.ofIO (doneRef.set true)
    pure res)
  pure (doneRef, resultRef)

def awaitCaptured {α : Type} (fuel : Nat)
    (pair : IO.Ref Bool × IO.Ref (Option α)) : LeanIn.Task.Async (Option α) := do
  let (doneRef, resultRef) := pair
  let _ ← awaitRoundsUntil fuel doneRef.get
  LeanIn.Task.Async.ofIO resultRef.get

def isClosingOrClosedFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closing => true
  | .transport .closed => true
  | _ => false

def isH1TransportFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.connectionLost _) => true
  | .transport (.transport _) => true
  | _ => false

def isResolveFailedFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.resolveFailed _)) => true
  | _ => false

def h1RequestHeadFailures (label : String) (req : PeerRequest) (port : Nat)
    (expectedMethod expectedPath : String) (expectedContentLength : Option String) :
    List String :=
  let headText :=
    match String.fromUTF8? req.head with
    | some text => text
    | none => ""
  let requestLine := s!"{expectedMethod} {expectedPath} HTTP/1.1"
  (if !headText.startsWith (requestLine ++ "\r\n") then
    [s!"{label}: expected request line {reprStr requestLine}, got head {reprStr headText}"]
   else [])
  ++ (if req.method != expectedMethod then
      [s!"{label}: expected method {expectedMethod}, got {reprStr req.method}"]
     else [])
  ++ (if req.path != expectedPath then
      [s!"{label}: expected path {expectedPath}, got {reprStr req.path}"]
     else [])
  ++ (if peerHeader? req "host" != some s!"127.0.0.1:{port}" then
      [s!"{label}: expected Host 127.0.0.1:{port}, got {optText reprStr (peerHeader? req "host")}"]
     else [])
  ++ (match expectedContentLength with
      | some length =>
          if peerHeader? req "content-length" == some length then []
          else [s!"{label}: expected content-length {reprStr length}, got {optText reprStr (peerHeader? req "content-length")}"]
      | none =>
          if peerHeader? req "content-length" == none then []
          else [s!"{label}: expected no content-length, got {optText reprStr (peerHeader? req "content-length")}"])
  ++ (if peerHeader? req "connection" == none then []
      else [s!"{label}: expected keep-alive request without Connection header, got {optText reprStr (peerHeader? req "connection")}"])
  ++ (if peerHeader? req "transfer-encoding" == none then []
      else [s!"{label}: expected no transfer-encoding, got {optText reprStr (peerHeader? req "transfer-encoding")}"])

def h1RequestBodyFailures (label : String) (req : PeerRequest)
    (expectedBody : String) : List String :=
  if req.body == expectedBody.toUTF8 then []
  else [s!"{label}: expected request body {reprStr expectedBody}, got {describeBytes req.body}"]

def plainLoopbackResolver : LeanIn.Net.Resolver := {
  source := .custom
  resolve := fun _ port =>
    pure #[LeanIn.Net.Resolved.ofAddress
      (LeanIn.Runtime.loopback port.toUInt16)] }

def gatedLoopbackResolver (entered : Signal) (gate : Gate)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) (failFirst : Bool) :
    IO (LeanIn.Net.Resolver × IO.Ref Nat) := do
  let calls ← IO.mkRef (0 : Nat)
  let resolver : LeanIn.Net.Resolver := {
    source := .custom
    resolve := fun _ port => do
      let index ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let n ← calls.get
        calls.set (n + 1)
        pure n)
      if failFirst && index == 0 then do
        let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
          (Signal.resolve entered clientPush))
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
        throw (.failed "gated connect failure")
      else do
        if index == 0 then do
          let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
            (Signal.resolve entered clientPush))
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
          pure ()
        pure #[LeanIn.Net.Resolved.ofAddress
          (LeanIn.Runtime.loopback port.toUInt16)] }
  pure (resolver, calls)

/-! ## Row CF21 - h1 pool fast paths and fallback controls -/

def runCF21 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateG1 ← Gate.new
  let gateG2 ← Gate.new
  let seenG1 ← Signal.new
  let seenG2 ← Signal.new
  let gateSingle ← Gate.new
  let seenSingle ← Signal.new
  let reserveEntered ← Signal.new
  let reserveGate ← Gate.new
  let reserveResolverPair ← gatedLoopbackResolver reserveEntered reserveGate clientPush true
  let reserveResolver := reserveResolverPair.1
  let reserveCalls := reserveResolverPair.2
  let reuseHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/one" => pure (mkReply "200 OK" [("x-peer", "one")] "one".toUTF8)
    | "/two" => pure (mkReply "200 OK" [("x-peer", "two")] "two".toUTF8)
    | "/c1" => pure (mkReply "200 OK" [("x-peer", "c1")] "c1".toUTF8)
    | "/c2" => pure (mkReply "200 OK" [("x-peer", "c2")] "c2".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let closeHead :=
    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\nX-Peer: close\r\n\r\n".toUTF8
  let nonReuseHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/keep" => pure (mkReply "200 OK" [("x-peer", "keep")] "keep".toUTF8)
    | "/close" => pure { head := closeHead, body := "cl".toUTF8 }
    | "/over" => pure (mkReply "200 OK" [] "0123456789ab".toUTF8)
    | "/after1" => pure (mkReply "200 OK" [("x-peer", "after1")] "after1".toUTF8)
    | "/after2" => pure (mkReply "200 OK" [("x-peer", "after2")] "after2".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let growHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/g1" => do
        Signal.resolve seenG1 clientPush
        pure (mkReply "200 OK" [("x-peer", "g1")] "g1".toUTF8
          (gateBeforeHead := some gateG1))
    | "/g2" => do
        Signal.resolve seenG2 clientPush
        pure (mkReply "200 OK" [("x-peer", "g2")] "g2".toUTF8
          (gateBeforeHead := some gateG2))
    | "/g3" => pure (mkReply "200 OK" [("x-peer", "g3")] "g3".toUTF8)
    | "/g4" => pure (mkReply "200 OK" [("x-peer", "g4")] "g4".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let singleHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/s-hold" => do
        Signal.resolve seenSingle clientPush
        pure (mkReply "200 OK" [("x-peer", "s-hold")] "s-hold".toUTF8
          (gateBeforeHead := some gateSingle))
    | "/s-q1" => pure (mkReply "200 OK" [("x-peer", "s-q1")] "s-q1".toUTF8)
    | "/s-q2" => pure (mkReply "200 OK" [("x-peer", "s-q2")] "s-q2".toUTF8)
    | "/s-later" => pure (mkReply "200 OK" [("x-peer", "s-later")] "s-later".toUTF8)
    | "/s-tail" => pure (mkReply "200 OK" [("x-peer", "s-tail")] "s-tail".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let reservationHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/r-second" => pure (mkReply "200 OK" [("x-peer", "r-second")] "r-second".toUTF8)
    | "/r-control" => pure (mkReply "200 OK" [("x-peer", "r-control")] "r-control".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  match ← startH1PeerList clientPush
      [reuseHandler, nonReuseHandler, growHandler, singleHandler, reservationHandler] with
  | .error detail =>
      finishRow "CF21-fastpath-h1-pool" [s!"CF21 failed to start h1 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerReuse, peerNonReuse, peerGrow, peerSingle, peerReservation] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            -- Sequential idle-slot reuse for Standalone and Client.
            let cfgReuse ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerReuse.port (.http1)
                (maxConnections := 1) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgReuse controls with
            | .error err =>
                noteFailures failRef [s!"CF21 reuse Standalone.new failed: {reprStr err}"]
            | .ok sReuse => do
                let out1 ← TransportLeanin.Client.Standalone.run sReuse
                  (getRequest peerReuse.port "/one")
                let out2 ← TransportLeanin.Client.Standalone.run sReuse
                  (getRequest peerReuse.port "/two")
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF21 standalone reuse /one" 200 "one"
                      [("x-peer", "one"), ("content-length", "3")] out1)
                   ++ (expectOkOutcome "CF21 standalone reuse /two" 200 "two"
                      [("x-peer", "two"), ("content-length", "3")] out2))
                let cfgClient := makeClientConfig (.http1) (pendingLimit := 4)
                  (maxConnections := 1)
                match ← LeanIn.Task.Async.ofIO
                    (TransportLeanin.Client.Client.new e cfgClient controls) with
                | .error err =>
                    noteFailures failRef [s!"CF21 reuse Client.new failed: {reprStr err}"]
                | .ok client => do
                    let c1 ← TransportLeanin.Client.Client.run client
                      (getRequest peerReuse.port "/c1")
                    let c2 ← TransportLeanin.Client.Client.run client
                      (getRequest peerReuse.port "/c2")
                    let _ ← noteFailures failRef
                      ((expectOkOutcome "CF21 client reuse /c1" 200 "c1"
                          [("x-peer", "c1"), ("content-length", "2")] c1)
                       ++ (expectOkOutcome "CF21 client reuse /c2" 200 "c2"
                          [("x-peer", "c2"), ("content-length", "2")] c2))
                    let closeClient ← runUnpinnedIO clientPush
                      (TransportLeanin.Client.Client.close client)
                    let _ ← noteFailures failRef
                      (match closeClient with
                       | none => []
                       | some err => [s!"CF21 client close returned {reprStr err}"])
                let closeReuse ← TransportLeanin.Client.Standalone.close sReuse
                let _ ← noteFailures failRef
                  (match closeReuse with
                   | .ok none => []
                   | .ok (some err) => [s!"CF21 reuse close some error {reprStr err}"]
                   | .error err => [s!"CF21 reuse close failed: {reprStr err}"])
                let _ ← peerReuse.awaitCloses 2
            -- Non-reusable response and error release close slots; next request opens fresh.
            let cfgNR ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerNonReuse.port (.http1)
                (maxConnections := 1) (pendingLimit := 4) (maxBodyBytes := 8))
            match ← TransportLeanin.Client.Standalone.new e cfgNR controls with
            | .error err =>
                noteFailures failRef [s!"CF21 nonreuse Standalone.new failed: {reprStr err}"]
            | .ok sNR => do
                let keepOut ← TransportLeanin.Client.Standalone.run sNR
                  (getRequest peerNonReuse.port "/keep")
                let closeOut ← TransportLeanin.Client.Standalone.run sNR
                  (getRequest peerNonReuse.port "/close")
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF21 nonreuse keep" 200 "keep"
                      [("x-peer", "keep"), ("content-length", "4")] keepOut)
                   ++ (expectOkOutcome "CF21 nonreuse close header" 200 "cl"
                      [("x-peer", "close"), ("content-length", "2")] closeOut))
                let _ ← peerNonReuse.awaitCloses 1
                let after1 ← TransportLeanin.Client.Standalone.run sNR
                  (getRequest peerNonReuse.port "/after1")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 nonreuse fresh after close" 200 "after1"
                    [("x-peer", "after1"), ("content-length", "6")] after1)
                let overOut ← TransportLeanin.Client.Standalone.run sNR
                  (getRequest peerNonReuse.port "/over")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF21 nonreuse over-limit" (isBodyTooLargeFailure 8)
                    "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 8))))"
                    overOut)
                let _ ← peerNonReuse.awaitCloses 2
                let after2 ← TransportLeanin.Client.Standalone.run sNR
                  (getRequest peerNonReuse.port "/after2")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 nonreuse fresh after error" 200 "after2"
                    [("x-peer", "after2"), ("content-length", "6")] after2)
                let closeNR ← TransportLeanin.Client.Standalone.close sNR
                let _ ← noteFailures failRef
                  (match closeNR with
                   | .ok none => []
                   | .ok (some err) => [s!"CF21 nonreuse close some error {reprStr err}"]
                   | .error err => [s!"CF21 nonreuse close failed: {reprStr err}"])
                let _ ← peerNonReuse.awaitCloses 3
            -- Lazy growth to maxConnections=2, queue third, slot handoff and idle reuse.
            let cfgGrow ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerGrow.port (.http1)
                (maxConnections := 2) (pendingLimit := 4))
            match ← TransportLeanin.Client.Standalone.new e cfgGrow controls with
            | .error err =>
                noteFailures failRef [s!"CF21 grow Standalone.new failed: {reprStr err}"]
            | .ok sGrow => do
                let g1Task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sGrow
                    (getRequest peerGrow.port "/g1"))
                let _ ← Signal.await seenG1
                let accepts1 ← LeanIn.Task.Async.ofIO (peerGrow.acceptsCount)
                let reqs1 ← LeanIn.Task.Async.ofIO (peerGrow.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if accepts1 == 1 then []
                    else [s!"CF21 grow first request expected 1 accept, got {accepts1}"])
                   ++ (if pathsOf reqs1 == ["/g1"] then []
                       else [s!"CF21 grow first request expected [/g1], got {pathsOf reqs1}"]))
                let g2Task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sGrow
                    (getRequest peerGrow.port "/g2"))
                let _ ← Signal.await seenG2
                let accepts2 ← LeanIn.Task.Async.ofIO (peerGrow.acceptsCount)
                let reqs2 ← LeanIn.Task.Async.ofIO (peerGrow.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if accepts2 == 2 then []
                    else [s!"CF21 grow second connection expected 2 accepts, got {accepts2}"])
                   ++ (if pathsOf reqs2 == ["/g1", "/g2"] then []
                       else [s!"CF21 grow held requests expected [/g1, /g2], got {pathsOf reqs2}"]))
                let startedG3 ← LeanIn.Task.Async.ofIO Signal.new
                let g3Task ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedG3 clientPush)
                  TransportLeanin.Client.Standalone.run sGrow
                    (getRequest peerGrow.port "/g3"))
                let _ ← Signal.await startedG3
                yieldOneRound
                let accepts3 ← LeanIn.Task.Async.ofIO (peerGrow.acceptsCount)
                let reqs3 ← LeanIn.Task.Async.ofIO (peerGrow.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if accepts3 == 2 then []
                    else [s!"CF21 grow queued third expected 2 accepts, got {accepts3}"])
                   ++ (if pathsOf reqs3 == ["/g1", "/g2"] then []
                       else [s!"CF21 grow queued third wrote before release: {pathsOf reqs3}"]))
                LeanIn.Task.Async.ofIO (peerGrow.release gateG1)
                let g1Out ← LeanIn.Task.Async.await g1Task
                let g3Out ← LeanIn.Task.Async.await g3Task
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF21 grow held /g1" 200 "g1"
                      [("x-peer", "g1"), ("content-length", "2")] g1Out)
                   ++ (expectOkOutcome "CF21 grow handed-off /g3" 200 "g3"
                      [("x-peer", "g3"), ("content-length", "2")] g3Out))
                let reqsMid ← LeanIn.Task.Async.ofIO (peerGrow.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if pathsOf reqsMid == ["/g1", "/g2", "/g3"] then []
                    else [s!"CF21 grow expected [/g1, /g2, /g3], got {pathsOf reqsMid}"])
                   ++ (match connOfPath? reqsMid "/g3" with
                       | some id =>
                           if id == 0 then []
                           else [s!"CF21 grow handed-off /g3 expected conn 0, got {id}"]
                       | none => ["CF21 grow peer did not record /g3"]))
                LeanIn.Task.Async.ofIO (peerGrow.release gateG2)
                let g2Out ← LeanIn.Task.Async.await g2Task
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 grow held /g2" 200 "g2"
                    [("x-peer", "g2"), ("content-length", "2")] g2Out)
                let g4Out ← TransportLeanin.Client.Standalone.run sGrow
                  (getRequest peerGrow.port "/g4")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 grow idle /g4" 200 "g4"
                    [("x-peer", "g4"), ("content-length", "2")] g4Out)
                let closeGrow ← TransportLeanin.Client.Standalone.close sGrow
                let _ ← noteFailures failRef
                  (match closeGrow with
                   | .ok none => []
                   | .ok (some err) => [s!"CF21 grow close some error {reprStr err}"]
                   | .error err => [s!"CF21 grow close failed: {reprStr err}"])
                let _ ← peerGrow.awaitCloses 2
            -- maxConnections=1 queue, busy overflow, queued cancellation, FIFO and idle reuse.
            let cfgSingle ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerSingle.port (.http1)
                (maxConnections := 1) (pendingLimit := 2))
            match ← TransportLeanin.Client.Standalone.new e cfgSingle controls with
            | .error err =>
                noteFailures failRef [s!"CF21 single Standalone.new failed: {reprStr err}"]
            | .ok sSingle => do
                let holdTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sSingle
                    (getRequest peerSingle.port "/s-hold"))
                let _ ← Signal.await seenSingle
                let startedQ1 ← LeanIn.Task.Async.ofIO Signal.new
                let q1Task ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedQ1 clientPush)
                  TransportLeanin.Client.Standalone.run sSingle
                    (getRequest peerSingle.port "/s-q1"))
                let _ ← Signal.await startedQ1
                let startedQ2 ← LeanIn.Task.Async.ofIO Signal.new
                let q2Task ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedQ2 clientPush)
                  TransportLeanin.Client.Standalone.run sSingle
                    (getRequest peerSingle.port "/s-q2"))
                let _ ← Signal.await startedQ2
                yieldOneRound
                let reqsHeld ← LeanIn.Task.Async.ofIO (peerSingle.requestsSnapshot)
                let acceptsHeld ← LeanIn.Task.Async.ofIO (peerSingle.acceptsCount)
                let _ ← noteFailures failRef
                  ((if acceptsHeld == 1 then []
                    else [s!"CF21 single queued expected 1 accept, got {acceptsHeld}"])
                   ++ (if pathsOf reqsHeld == ["/s-hold"] then []
                       else [s!"CF21 single queued wrote before release: {pathsOf reqsHeld}"]))
                let overflowOut ← TransportLeanin.Client.Standalone.run sSingle
                  (getRequest peerSingle.port "/s-overflow")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF21 single pending overflow" isBusyFailure
                    "Failure.transport (.busy _)" overflowOut)
                let reqsOver ← LeanIn.Task.Async.ofIO (peerSingle.requestsSnapshot)
                let acceptsOver ← LeanIn.Task.Async.ofIO (peerSingle.acceptsCount)
                let _ ← noteFailures failRef
                  ((if pathsOf reqsOver == ["/s-hold"] then []
                    else [s!"CF21 single overflow wrote request bytes: {pathsOf reqsOver}"])
                   ++ (if acceptsOver == 1 then []
                       else [s!"CF21 single overflow changed accepts to {acceptsOver}"]))
                let sentinel : Except (Http.Session.Failure TransportLeanin.Client.Error) Response :=
                  .error (.transport (.busy "cancelled-by-check"))
                let _ ← LeanIn.Task.Async.ofIO
                  (LeanIn.Task.Task.cancel q2Task clientPush sentinel)
                let q2Out ← LeanIn.Task.Async.await q2Task
                let _ ← noteFailures failRef
                  (match q2Out with
                   | .error (.transport (.busy _)) => []
                   | _ => ["CF21 cancelled queued task did not settle with the harness cancellation value"])
                let startedLater ← LeanIn.Task.Async.ofIO Signal.new
                let laterTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedLater clientPush)
                  TransportLeanin.Client.Standalone.run sSingle
                    (getRequest peerSingle.port "/s-later"))
                let _ ← Signal.await startedLater
                yieldOneRound
                let reqsStill ← LeanIn.Task.Async.ofIO (peerSingle.requestsSnapshot)
                let _ ← noteFailures failRef
                  (if pathsOf reqsStill == ["/s-hold"] then []
                   else [s!"CF21 single post-cancel queued wrote bytes: {pathsOf reqsStill}"])
                LeanIn.Task.Async.ofIO (peerSingle.release gateSingle)
                let holdOut ← LeanIn.Task.Async.await holdTask
                let q1Out ← LeanIn.Task.Async.await q1Task
                let laterOut ← LeanIn.Task.Async.await laterTask
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF21 single held /s-hold" 200 "s-hold"
                      [("x-peer", "s-hold"), ("content-length", "6")] holdOut)
                   ++ (expectOkOutcome "CF21 single queued /s-q1" 200 "s-q1"
                      [("x-peer", "s-q1"), ("content-length", "4")] q1Out)
                   ++ (expectOkOutcome "CF21 single queued /s-later" 200 "s-later"
                      [("x-peer", "s-later"), ("content-length", "7")] laterOut))
                let reqsAfter ← LeanIn.Task.Async.ofIO (peerSingle.requestsSnapshot)
                let _ ← noteFailures failRef
                  (if pathsOf reqsAfter == ["/s-hold", "/s-q1", "/s-later"] then []
                   else [s!"CF21 single admission order mismatch: {pathsOf reqsAfter}"])
                let tailOut ← TransportLeanin.Client.Standalone.run sSingle
                  (getRequest peerSingle.port "/s-tail")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 single idle /s-tail" 200 "s-tail"
                    [("x-peer", "s-tail"), ("content-length", "6")] tailOut)
                let closeSingle ← TransportLeanin.Client.Standalone.close sSingle
                let _ ← noteFailures failRef
                  (match closeSingle with
                   | .ok none => []
                   | .ok (some err) => [s!"CF21 single close some error {reprStr err}"]
                   | .error err => [s!"CF21 single close failed: {reprStr err}"])
                let _ ← peerSingle.awaitCloses 1
            -- Gated resolver opening reservation, pendingLimit overflow and connect failure.
            let cfgResBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerReservation.port (.http1)
                (maxConnections := 1) (pendingLimit := 1)
                (retry := { maxAttempts := 1 }))
            let cfgRes := { cfgResBase with resolver := reserveResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgRes controls with
            | .error err =>
                noteFailures failRef [s!"CF21 reservation Standalone.new failed: {reprStr err}"]
            | .ok sRes => do
                let firstTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sRes
                    (getRequest peerReservation.port "/r-first"))
                let _ ← Signal.await reserveEntered
                let calls1 ← LeanIn.Task.Async.ofIO reserveCalls.get
                let accepts0 ← LeanIn.Task.Async.ofIO (peerReservation.acceptsCount)
                let reqs0 ← LeanIn.Task.Async.ofIO (peerReservation.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if calls1 == 1 then []
                    else [s!"CF21 reservation expected 1 resolver call while opening, got {calls1}"])
                   ++ (if accepts0 == 0 && reqs0.isEmpty then []
                       else [s!"CF21 reservation opening opened accepts {accepts0} requests {pathsOf reqs0}"]))
                let startedSecond ← LeanIn.Task.Async.ofIO Signal.new
                let secondTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedSecond clientPush)
                  TransportLeanin.Client.Standalone.run sRes
                    (getRequest peerReservation.port "/r-second"))
                let _ ← Signal.await startedSecond
                yieldOneRound
                let calls2 ← LeanIn.Task.Async.ofIO reserveCalls.get
                let accepts1 ← LeanIn.Task.Async.ofIO (peerReservation.acceptsCount)
                let reqs1 ← LeanIn.Task.Async.ofIO (peerReservation.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if calls2 == 1 then []
                    else [s!"CF21 reservation queued second opened a second connect: calls {calls2}"])
                   ++ (if accepts1 == 0 && reqs1.isEmpty then []
                       else [s!"CF21 reservation queued second reached peer: accepts {accepts1} requests {pathsOf reqs1}"]))
                let overflowPair ← captureRun
                  (TransportLeanin.Client.Standalone.run sRes
                    (getRequest peerReservation.port "/r-overflow"))
                let overflowDone ← awaitRoundsUntil 256 overflowPair.1.get
                let overflowHold? ← LeanIn.Task.Async.ofIO overflowPair.2.get
                let _ ← noteFailures failRef
                  (match overflowHold? with
                   | some outcome =>
                       expectRunFailure "CF21 reservation pending overflow" isBusyFailure
                         "Failure.transport (.busy _)" outcome
                   | none =>
                       if overflowDone then
                         ["CF21 reservation pending overflow completed without an outcome"]
                       else
                         ["CF21 reservation pending overflow did not settle typed busy within bounded rounds"])
                let calls3 ← LeanIn.Task.Async.ofIO reserveCalls.get
                let accepts2 ← LeanIn.Task.Async.ofIO (peerReservation.acceptsCount)
                let reqs2 ← LeanIn.Task.Async.ofIO (peerReservation.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if calls3 == 1 then []
                    else [s!"CF21 reservation overflow opened a connect: calls {calls3}"])
                   ++ (if accepts2 == 0 && reqs2.isEmpty then []
                       else [s!"CF21 reservation overflow reached peer: accepts {accepts2} requests {pathsOf reqs2}"]))
                LeanIn.Task.Async.ofIO (Gate.resolve reserveGate clientPush)
                let firstOut ← LeanIn.Task.Async.await firstTask
                let _ ← noteFailures failRef
                  (expectRunFailure "CF21 reservation first connect failure"
                    isResolveFailedFailure "Failure.transport (.transport (.resolveFailed _))"
                    firstOut)
                let secondOut ← LeanIn.Task.Async.await secondTask
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 reservation queued waiter after failure" 200 "r-second"
                    [("x-peer", "r-second"), ("content-length", "8")] secondOut)
                let overflowOut? ← awaitCaptured 256 overflowPair
                let _ ← noteFailures failRef
                  (match overflowOut? with
                   | some outcome =>
                       expectRunFailure "CF21 reservation overflow typed busy" isBusyFailure
                         "Failure.transport (.busy _)" outcome
                   | none =>
                       ["CF21 reservation pending overflow did not settle typed busy after release"])
                let calls4 ← LeanIn.Task.Async.ofIO reserveCalls.get
                let accepts3 ← LeanIn.Task.Async.ofIO (peerReservation.acceptsCount)
                let reqs3 ← LeanIn.Task.Async.ofIO (peerReservation.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if calls4 == 2 then []
                    else [s!"CF21 reservation expected 2 resolver calls after queued open, got {calls4}"])
                   ++ (if accepts3 == 1 && pathsOf reqs3 == ["/r-second"] then []
                       else [s!"CF21 reservation queued waiter peer mismatch: accepts {accepts3} requests {pathsOf reqs3}"]))
                let controlOut ← TransportLeanin.Client.Standalone.run sRes
                  (getRequest peerReservation.port "/r-control")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF21 reservation positive control" 200 "r-control"
                    [("x-peer", "r-control"), ("content-length", "9")] controlOut)
                let calls5 ← LeanIn.Task.Async.ofIO reserveCalls.get
                let accepts4 ← LeanIn.Task.Async.ofIO (peerReservation.acceptsCount)
                let _ ← noteFailures failRef
                  ((if calls5 == 2 then []
                    else [s!"CF21 reservation control opened a new connect: calls {calls5}"])
                   ++ (if accepts4 == 1 then []
                       else [s!"CF21 reservation control expected accepts still 1, got {accepts4}"]))
                let closeRes ← TransportLeanin.Client.Standalone.close sRes
                let _ ← noteFailures failRef
                  (match closeRes with
                   | .ok none => []
                   | .ok (some err) => [s!"CF21 reservation close some error {reprStr err}"]
                   | .error err => [s!"CF21 reservation close failed: {reprStr err}"])
                let _ ← peerReservation.awaitCloses 1
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF21 driver threw: {error}"])
          -- Two-worker owner/worker/unbound/foreign-executor refusal control.
          let eOwn ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
          let eOther ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          let controlsOwn ← freshControlsIO eOwn
          let pushOwn := pinnedPushTo eOwn 0
          let tokenOwn0 := laneTokenAt eOwn 0
          let tokenOwn1 := laneTokenAt eOwn 1
          let ownerHandler : PeerRequest → IO ReplySpec := fun req => do
            match req.path with
            | "/owner-ok" => pure (mkReply "200 OK" [("x-peer", "owner")] "owner-ok".toUTF8)
            | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
          let peerOwner? ←
            try pure (some (← startPeer pushOwn ownerHandler))
            catch error => pure (none : Option Peer)
          let ownerFailures ←
            match peerOwner? with
            | none => pure ["CF21 owner peer failed to start"]
            | some peerOwner => do
                let worker1Carriers ← LeanIn.Runtime.startCarriersFrom eOwn 1 1
                let otherCarriers ← LeanIn.Runtime.startCarriers eOther 1
                let portOwner := peerOwner.port
                let ownerDriver : LeanIn.Task.Async Unit := do
                  let cfgOwner ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portOwner (.http1) (pendingLimit := 4))
                  match ← callOnWorker eOwn 0
                      (pinnedAsync (TransportLeanin.Client.Standalone.new eOwn cfgOwner controlsOwn)) with
                  | .error msg => noteFailures failRef [s!"CF21 owner new lane call: {msg}"]
                  | .ok (.error err) =>
                      noteFailures failRef [s!"CF21 owner new failed: {reprStr err}"]
                  | .ok (.ok sOwner) => do
                      let ownerRes ← callOnWorker eOwn 0
                        (pinnedAsync (TransportLeanin.Client.Standalone.run sOwner
                          (getRequest portOwner "/owner-ok")))
                      let _ ← noteFailures failRef
                        (match ownerRes with
                         | .error msg => [s!"CF21 owner run lane call: {msg}"]
                         | .ok outcome =>
                             expectOkOutcome "CF21 owner run" 200 "owner-ok"
                               [("x-peer", "owner"), ("content-length", "8")] outcome)
                      let wrongRun ← callOnWorker eOwn 1
                        (pinnedAsync (TransportLeanin.Client.Standalone.run sOwner
                          (getRequest portOwner "/wrong")))
                      let _ ← noteFailures failRef
                        (match wrongRun with
                         | .error msg => [s!"CF21 wrong-worker run lane call: {msg}"]
                         | .ok outcome =>
                             expectRunFailure "CF21 wrong-worker run"
                               (isWrongWorkerFailure tokenOwn0 tokenOwn1)
                               "Failure.transport (Error.wrongWorker token0 token1)" outcome)
                      let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx eOwn)
                      let unboundRun? ← LeanIn.Task.Async.ofIO
                        (runStepCapture (TransportLeanin.Client.Standalone.run sOwner
                          (getRequest portOwner "/unbound")) unboundCtx)
                      let _ ← noteFailures failRef
                        (match unboundRun? with
                         | none => ["CF21 unbound run step did not complete inline"]
                         | some outcome =>
                             expectRunFailure "CF21 unbound run" isUnboundFailure
                               "Failure.transport (Error.unboundContext)" outcome)
                      let foreignRun ← runOnForeignExecutor eOther pushOwn
                        (TransportLeanin.Client.Standalone.run sOwner
                          (getRequest portOwner "/foreign"))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CF21 foreign-executor run" isWrongExecutorFailure
                          "Failure.transport Error.wrongExecutor" foreignRun)
                      let closeOwner ← callOnWorker eOwn 0
                        (pinnedAsync (TransportLeanin.Client.Standalone.close sOwner))
                      let _ ← noteFailures failRef
                        (match closeOwner with
                         | .error msg => [s!"CF21 owner close lane call: {msg}"]
                         | .ok outcome =>
                             match outcome with
                             | .ok none => []
                             | .ok (some err) => [s!"CF21 owner close some error {reprStr err}"]
                             | .error err => [s!"CF21 owner close failed: {reprStr err}"])
                      let _ ← peerOwner.awaitCloses 1
                let ownerErr ←
                  try
                    LeanIn.Runtime.runFresh eOwn ownerDriver
                    pure (none : Option String)
                  catch error => pure (some (toString error))
                finishCarriers worker1Carriers
                finishCarriers otherCarriers
                let driverFailures ← failRef.atomically do pure (← get)
                let reqsOwner ← peerOwner.requestsSnapshot
                let acceptsOwner ← peerOwner.acceptsCount
                let closesOwner ← peerOwner.closesSnapshot
                let failOwner? ← peerOwner.failureText?
                let stopOwner ← stopH1PeerList [peerOwner]
                let wireOwner :=
                  match reqsOwner.toList with
                  | [only] =>
                      h1RequestHeadFailures "CF21 owner request" only portOwner
                        "GET" "/owner-ok" none
                      ++ h1RequestBodyFailures "CF21 owner request" only ""
                  | _ => ["CF21 owner peer expected exactly one recorded request"]
                let baseOwner :=
                  driverFailures
                  ++ (match ownerErr with
                      | some detail => [s!"CF21 owner driver threw: {detail}"]
                      | none => [])
                  ++ (if acceptsOwner == 1 then []
                      else [s!"CF21 owner peer expected 1 accept, got {acceptsOwner}"])
                  ++ (if pathsOf reqsOwner == ["/owner-ok"] then []
                      else [s!"CF21 owner peer expected [/owner-ok], got {pathsOf reqsOwner}"])
                  ++ (if closesOwner.contains 0 then []
                      else [s!"CF21 owner peer expected close 0, got {reprStr closesOwner.toList}"])
                  ++ wireOwner
                pure (baseOwner ++ stopOwner.map (fun d => s!"CF21 owner peer teardown: {d}")
                  ++ (match failOwner? with | some d => [s!"CF21 owner peer failure: {d}"] | none => []))
          let driverFailures := driverResult?.getD []
          let reqsReuse ← peerReuse.requestsSnapshot
          let reqsNR ← peerNonReuse.requestsSnapshot
          let reqsGrow ← peerGrow.requestsSnapshot
          let reqsSingle ← peerSingle.requestsSnapshot
          let reqsRes ← peerReservation.requestsSnapshot
          let acceptsReuse ← peerReuse.acceptsCount
          let acceptsNR ← peerNonReuse.acceptsCount
          let acceptsGrow ← peerGrow.acceptsCount
          let acceptsSingle ← peerSingle.acceptsCount
          let acceptsRes ← peerReservation.acceptsCount
          let closesReuse ← peerReuse.closesSnapshot
          let closesNR ← peerNonReuse.closesSnapshot
          let closesGrow ← peerGrow.closesSnapshot
          let closesSingle ← peerSingle.closesSnapshot
          let closesRes ← peerReservation.closesSnapshot
          let reusePort := peerReuse.port
          let nrPort := peerNonReuse.port
          let growPort := peerGrow.port
          let singlePort := peerSingle.port
          let resPort := peerReservation.port
          let connIdsOf (reqs : Array PeerRequest) : List (String × Nat) :=
            reqs.toList.map (fun req => (req.path, req.connId))
          let reuseReqs := reqsReuse.toList
          let nrReqs := reqsNR.toList
          let growReqs := reqsGrow.toList
          let singleReqs := reqsSingle.toList
          let resReqs := reqsRes.toList
          let wireReuse :=
            (reuseReqs.zip ["/one", "/two", "/c1", "/c2"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF21 reuse {path}" req reusePort "GET" path none
              ++ h1RequestBodyFailures s!"CF21 reuse {path}" req ""
          let wireNR :=
            (nrReqs.zip ["/keep", "/close", "/after1", "/over", "/after2"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF21 nonreuse {path}" req nrPort "GET" path none
              ++ h1RequestBodyFailures s!"CF21 nonreuse {path}" req ""
          let wireGrow :=
            (growReqs.zip ["/g1", "/g2", "/g3", "/g4"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF21 grow {path}" req growPort "GET" path none
              ++ h1RequestBodyFailures s!"CF21 grow {path}" req ""
          let wireSingle :=
            (singleReqs.zip ["/s-hold", "/s-q1", "/s-later", "/s-tail"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF21 single {path}" req singlePort "GET" path none
              ++ h1RequestBodyFailures s!"CF21 single {path}" req ""
          let wireRes :=
            (resReqs.zip ["/r-second", "/r-control"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF21 reservation {path}" req resPort "GET" path none
              ++ h1RequestBodyFailures s!"CF21 reservation {path}" req ""
          let peerFailureS? ← do
            let parts ← [peerReuse, peerNonReuse, peerGrow, peerSingle, peerReservation].mapM
              (fun peer => peer.failureText?)
            pure (parts.findSome? id)
          let finalResolverCalls ← reserveCalls.get
          let stopFailures ← stopH1PeerList peers
          let checks :=
            (if acceptsReuse == 2 && connIdsOf reqsReuse ==
                  [("/one", 0), ("/two", 0), ("/c1", 1), ("/c2", 1)]
                && closesReuse.contains 0 && closesReuse.contains 1 then []
             else [s!"CF21 reuse peer mismatch: accepts {acceptsReuse}, requests {reprStr (connIdsOf reqsReuse)}, closes {reprStr closesReuse.toList}"])
            ++ (if acceptsNR == 3 && connIdsOf reqsNR ==
                  [("/keep", 0), ("/close", 0), ("/after1", 1), ("/over", 1), ("/after2", 2)]
                && closesNR.contains 0 && closesNR.contains 1 && closesNR.contains 2 then []
                else [s!"CF21 nonreuse peer mismatch: accepts {acceptsNR}, requests {reprStr (connIdsOf reqsNR)}, closes {reprStr closesNR.toList}"])
            ++ (if acceptsGrow == 2 && connIdsOf reqsGrow ==
                  [("/g1", 0), ("/g2", 1), ("/g3", 0), ("/g4", 0)]
                && closesGrow.contains 0 && closesGrow.contains 1 then []
                else [s!"CF21 grow peer mismatch: accepts {acceptsGrow}, requests {reprStr (connIdsOf reqsGrow)}, closes {reprStr closesGrow.toList}"])
            ++ (if acceptsSingle == 1 && connIdsOf reqsSingle ==
                  [("/s-hold", 0), ("/s-q1", 0), ("/s-later", 0), ("/s-tail", 0)]
                && closesSingle.contains 0 then []
                else [s!"CF21 single peer mismatch: accepts {acceptsSingle}, requests {reprStr (connIdsOf reqsSingle)}, closes {reprStr closesSingle.toList}"])
            ++ (if acceptsRes == 1 && connIdsOf reqsRes ==
                  [("/r-second", 0), ("/r-control", 0)]
                && closesRes.contains 0 then []
                else [s!"CF21 reservation peer mismatch: accepts {acceptsRes}, requests {reprStr (connIdsOf reqsRes)}, closes {reprStr closesRes.toList}"])
            ++ (if finalResolverCalls == 2 then []
                else [s!"CF21 reservation expected final 2 resolver calls, got {finalResolverCalls}"])
            ++ wireReuse ++ wireNR ++ wireGrow ++ wireSingle ++ wireRes
          finishRow "CF21-fastpath-h1-pool"
            (driverFailures ++ checks ++ ownerFailures
              ++ stopFailures.map (fun detail => s!"CF21 peer teardown failed: {detail}")
              ++ (match peerFailureS? with
                  | some detail => [s!"CF21 peer failure: {detail}"]
                  | none => []))
      | _ =>
          let stopFailures ← stopH1PeerList peers
          finishRow "CF21-fastpath-h1-pool"
            (["CF21 expected five h1 peers"] ++ stopFailures)

/-! ## Row CF22 - h1 buffered/stream fallback and body-source controls -/

def runCF22 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateStreamBody ← Gate.new
  let seenStreamBody ← Signal.new
  let gateCancel ← Gate.new
  let seenCancel ← Signal.new
  let gateDeadline ← Gate.new
  let seenDeadline ← Signal.new
  let gateDrain ← Gate.new
  let seenDrain ← Signal.new
  let bufHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/ok" => pure (mkReply "200 OK" [("x-peer", "ok")] "ok-body".toUTF8)
    | "/chunked" => pure {
        head := ("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Peer: chunked\r\nConnection: keep-alive\r\n\r\n").toUTF8
        body := ("3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n").toUTF8 }
    | "/close-header" => pure {
        head := ("HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\nX-Peer: close\r\n\r\n").toUTF8
        body := "done".toUTF8 }
    | "/close-delimited" => pure {
        head := ("HTTP/1.1 200 OK\r\nConnection: close\r\nX-Peer: delim\r\n\r\n").toUTF8
        body := "delim".toUTF8
        closeAfter := true }
    | "/over" => pure (mkReply "200 OK" [] "0123456789ab".toUTF8)
    | "/after" => pure (mkReply "200 OK" [("x-peer", "after")] "after-ok".toUTF8)
    | "/close-before" => pure {
        head := ByteArray.empty, body := ByteArray.empty, closeBeforeReply := true }
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let clientHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/c-ok" => pure (mkReply "200 OK" [("x-peer", "client")] "client".toUTF8)
    | "/c-big" => pure (mkReply "200 OK" [] "0123456789".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let drainHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/drain" => do
        Signal.resolve seenDrain clientPush
        pure (mkReply "200 OK" [("x-peer", "drain")] "drain-body".toUTF8
          (gateBeforeHead := some gateDrain))
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let streamHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/s-gated" => do
        Signal.resolve seenStreamBody clientPush
        pure (mkReply "200 OK" [("x-peer", "stream")] "stream-body".toUTF8
          (gateBeforeBody := some gateStreamBody))
    | "/s-ok" => pure (mkReply "200 OK" [("x-peer", "ok")] "ok".toUTF8)
    | "/s-big" => pure (mkReply "200 OK" [] "0123456789ab".toUTF8)
    | "/cancel" => do
        Signal.resolve seenCancel clientPush
        pure (mkReply "200 OK" [("x-peer", "cancel")] "cancel-body".toUTF8
          (gateBeforeBody := some gateCancel))
    | "/deadline" => do
        Signal.resolve seenDeadline clientPush
        pure (mkReply "200 OK" [("x-peer", "deadline")] "deadline-body".toUTF8
          (gateBeforeBody := some gateDeadline))
    | "/body-upload" => pure (mkReply "200 OK" [("x-peer", "upload")] "uploaded".toUTF8)
    | "/body-stream" => pure (mkReply "200 OK" [("x-peer", "bstream")] "bstream-ok".toUTF8)
    | "/body-307" => pure (mkReply "307 Temporary Redirect"
        [("location", "/body-307-target")] ByteArray.empty)
    | "/body-303" => pure (mkReply "303 See Other"
        [("location", "/body-303-target")] ByteArray.empty)
    | "/body-303-target" => pure (mkReply "200 OK" [("x-peer", "target")] "target-ok".toUTF8)
    | "/post-control" => pure (mkReply "200 OK" [("x-peer", "control")] "ctrl".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  match ← startH1PeerList clientPush
      [bufHandler, clientHandler, drainHandler, streamHandler] with
  | .error detail =>
      finishRow "CF22-fastpath-h1-stream-fallback" [s!"CF22 failed to start h1 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerBuf, peerClient, peerDrain, peerStream] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            -- Buffered standalone success/reuse/chunked/close/over-limit/loss controls.
            let cfgBuf ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerBuf.port (.http1)
                (maxConnections := 1) (pendingLimit := 4) (maxBodyBytes := 8)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgBuf controls with
            | .error err =>
                noteFailures failRef [s!"CF22 buf Standalone.new failed: {reprStr err}"]
            | .ok sBuf => do
                let ok1 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok first" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok1)
                let ok2 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok reuse" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok2)
                let chunked ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/chunked")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /chunked" 200 "abcdef"
                    [("x-peer", "chunked"), ("transfer-encoding", "chunked")] chunked)
                let ok3 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok after chunked" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok3)
                let closeHeader ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/close-header")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /close-header" 200 "done"
                    [("x-peer", "close"), ("content-length", "4")] closeHeader)
                let _ ← peerBuf.awaitCloses 1
                let ok4 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok fresh after close header" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok4)
                let delim ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/close-delimited")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /close-delimited" 200 "delim"
                    [("x-peer", "delim")] delim)
                let _ ← peerBuf.awaitCloses 2
                let ok5 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok fresh after delim" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok5)
                let over ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/over")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF22 buf over-limit" (isBodyTooLargeFailure 8)
                    "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 8))))"
                    over)
                let _ ← peerBuf.awaitCloses 3
                let after ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/after")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /after over-limit" 200 "after-ok"
                    [("x-peer", "after"), ("content-length", "8")] after)
                let closeBefore ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/close-before")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF22 buf close-before-reply" isH1TransportFailure
                    "Failure.transport (.connectionLost _ or .transport _)" closeBefore)
                let _ ← peerBuf.awaitCloses 4
                let ok6 ← TransportLeanin.Client.Standalone.run sBuf
                  (getRequest peerBuf.port "/ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 buf /ok fresh after loss" 200 "ok-body"
                    [("x-peer", "ok"), ("content-length", "7")] ok6)
                let closeBuf ← TransportLeanin.Client.Standalone.close sBuf
                let _ ← noteFailures failRef
                  (match closeBuf with
                   | .ok none => []
                   | .ok (some err) => [s!"CF22 buf close some error {reprStr err}"]
                   | .error err => [s!"CF22 buf close failed: {reprStr err}"])
                let _ ← peerBuf.awaitCloses 5
            -- Client h1 buffered reuse and over-limit replacement.
            let cfgClient := makeClientConfig (.http1) (maxBodyBytes := 6)
              (maxConnections := 1) (pendingLimit := 4)
            match ← LeanIn.Task.Async.ofIO
                (TransportLeanin.Client.Client.new e cfgClient controls) with
            | .error err => noteFailures failRef [s!"CF22 Client.new failed: {reprStr err}"]
            | .ok client => do
                let c1 ← TransportLeanin.Client.Client.run client
                  (getRequest peerClient.port "/c-ok")
                let c2 ← TransportLeanin.Client.Client.run client
                  (getRequest peerClient.port "/c-ok")
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF22 client /c-ok first" 200 "client"
                      [("x-peer", "client"), ("content-length", "6")] c1)
                   ++ (expectOkOutcome "CF22 client /c-ok reuse" 200 "client"
                      [("x-peer", "client"), ("content-length", "6")] c2))
                let cBig ← TransportLeanin.Client.Client.run client
                  (getRequest peerClient.port "/c-big")
                let _ ← noteFailures failRef
                  (expectRunFailure "CF22 client over-limit" (isBodyTooLargeFailure 6)
                    "Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge 6))))"
                    cBig)
                let c3 ← TransportLeanin.Client.Client.run client
                  (getRequest peerClient.port "/c-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 client /c-ok fresh after over-limit" 200 "client"
                    [("x-peer", "client"), ("content-length", "6")] c3)
                let closeClient ← runUnpinnedIO clientPush
                  (TransportLeanin.Client.Client.close client)
                let _ ← noteFailures failRef
                  (match closeClient with
                   | none => []
                   | some err => [s!"CF22 client close returned {reprStr err}"])
                let _ ← peerClient.awaitCloses 2
            -- Harness-clock drain deadline maps to typed drainDeadline.
            let cfgDrain ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerDrain.port (.http1)
                (maxConnections := 1) (pendingLimit := 4)
                (maxBodyBytes := 64) (drainDeadlineMs := 30))
            match ← TransportLeanin.Client.Standalone.new e cfgDrain controls with
            | .error err =>
                noteFailures failRef [s!"CF22 drain Standalone.new failed: {reprStr err}"]
            | .ok sDrain => do
                let drainTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sDrain
                    (getRequest peerDrain.port "/drain"))
                let _ ← Signal.await seenDrain
                awaitHarnessPending hc 1000
                let drainCloseStarted ← LeanIn.Task.Async.ofIO Signal.new
                let drainCloseTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve drainCloseStarted clientPush)
                  TransportLeanin.Client.Standalone.close sDrain)
                let _ ← Signal.await drainCloseStarted
                advanceHarnessPending hc 8 32
                let drainOut ← LeanIn.Task.Async.await drainTask
                let drainCloseOut ← LeanIn.Task.Async.await drainCloseTask
                let _ ← noteFailures failRef
                  ((expectRunFailure "CF22 drain-deadline request" isDrainDeadlineFailure
                      "Failure.transport (.drainDeadline)" drainOut)
                   ++ (match drainCloseOut with
                       | .ok none => []
                       | .ok (some err) => [s!"CF22 drain close some error {reprStr err}"]
                       | .error err => [s!"CF22 drain close failed: {reprStr err}"]))
                LeanIn.Task.Async.ofIO (peerDrain.release gateDrain)
                let _ ← peerDrain.awaitCloses 1
            -- H1 openStream fallback, bound, cancel/deadline and body-source policy controls.
            let controlsStream ← LeanIn.Task.Async.ofIO (freshControlsIO e)
            let cfgStreamBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerStream.port (.http1)
                (maxConnections := 1) (pendingLimit := 4) (maxBodyBytes := 16))
            let cfgStream := { cfgStreamBase with resolver := plainLoopbackResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgStream controlsStream with
            | .error err =>
                noteFailures failRef [s!"CF22 stream Standalone.new failed: {reprStr err}"]
            | .ok sStream => do
                let openGated ← TransportLeanin.Client.Standalone.openStream sStream
                  (getRequest peerStream.port "/s-gated") .awaitOnly
                match openGated with
                | .error failure =>
                    noteFailures failRef [s!"CF22 /s-gated open failed: {reprStr failure}"]
                | .ok handle => do
                    let _ ← Signal.await seenStreamBody
                    let idOut ← TransportLeanin.Client.StreamHandle.streamId? handle
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let completeOut ← TransportLeanin.Client.StreamHandle.complete handle
                    let _ ← noteFailures failRef
                      ((expectStreamIdNone "CF22 stream streamId?" idOut)
                       ++ (expectStreamNextNone "CF22 stream next?" nextOut)
                       ++ (expectStreamOkUnit "CF22 stream complete" completeOut))
                    LeanIn.Task.Async.ofIO (peerStream.release gateStreamBody)
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      (expectStreamOkResponse "CF22 stream await" 200 "stream-body"
                        [("x-peer", "stream"), ("content-length", "11")] awaitOut)
                let okAfterAwait ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream reusable after await" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterAwait)
                let openBig ← TransportLeanin.Client.Standalone.openStream sStream
                  (getRequest peerStream.port "/s-big") .awaitOnly
                  (options := { maxBodyBytes := some 8 })
                match openBig with
                | .error failure =>
                    noteFailures failRef [s!"CF22 /s-big open failed: {reprStr failure}"]
                | .ok handle => do
                    let bigAwait ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF22 stream over-limit await"
                        (isStreamBodyTooLarge 8) "bodyTooLarge 8" bigAwait)
                let _ ← peerStream.awaitCloses 1
                let okAfterBig ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream fresh after over-limit" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterBig)
                let openCancel ← TransportLeanin.Client.Standalone.openStream sStream
                  (getRequest peerStream.port "/cancel") .awaitOnly
                match openCancel with
                | .error failure =>
                    noteFailures failRef [s!"CF22 /cancel open failed: {reprStr failure}"]
                | .ok handle => do
                    let _ ← Signal.await seenCancel
                    let cancelRes ← TransportLeanin.Client.StreamHandle.cancel handle
                    let _ ← noteFailures failRef
                      (match cancelRes with
                       | .ok () => []
                       | .error failure => [s!"CF22 cancel returned {reprStr failure}"])
                    LeanIn.Task.Async.ofIO (peerStream.release gateCancel)
                    let term ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      (expectStreamOkResponse "CF22 cancel synthetic head" 200 ""
                        [("x-peer", "cancel"), ("content-length", "11")] term)
                let _ ← peerStream.awaitCloses 2
                let okAfterCancel ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream fresh after cancel" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterCancel)
                let openDeadline ← TransportLeanin.Client.Standalone.openStream sStream
                  (getRequest peerStream.port "/deadline") .awaitOnly
                match openDeadline with
                | .error failure =>
                    noteFailures failRef [s!"CF22 /deadline open failed: {reprStr failure}"]
                | .ok handle => do
                    let _ ← Signal.await seenDeadline
                    let deadlineRes ← TransportLeanin.Client.StreamHandle.deadline handle
                    let _ ← noteFailures failRef
                      (match deadlineRes with
                       | .ok () => []
                       | .error failure => [s!"CF22 deadline returned {reprStr failure}"])
                    LeanIn.Task.Async.ofIO (peerStream.release gateDeadline)
                    let term ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      (expectStreamOkResponse "CF22 deadline synthetic head" 200 ""
                        [("x-peer", "deadline"), ("content-length", "13")] term)
                let _ ← peerStream.awaitCloses 3
                let okAfterDeadline ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream fresh after deadline" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterDeadline)
                let (src1, opens1Ref, pulls1Ref) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let uploadOut ← TransportLeanin.Client.Standalone.run sStream
                  (makeRequest .post peerStream.port "/body-upload" #[] ByteArray.empty (some src1))
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 standalone body-source upload" 200 "uploaded"
                    [("x-peer", "upload"), ("content-length", "8")] uploadOut)
                let opens1 ← LeanIn.Task.Async.ofIO opens1Ref.get
                let pulls1 ← LeanIn.Task.Async.ofIO pulls1Ref.get
                let _ ← noteFailures failRef
                  ((if opens1 == 1 then []
                    else [s!"CF22 body-source upload opens {opens1}, expected 1"])
                   ++ (if pulls1 == 3 then []
                       else [s!"CF22 body-source upload pulls {pulls1}, expected 3"]))
                let okAfterUpload ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream reusable after upload" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterUpload)
                let (src2, opens2Ref, pulls2Ref) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let openBodyStream ← TransportLeanin.Client.Standalone.openStream sStream
                  (makeRequest .post peerStream.port "/body-stream" #[] ByteArray.empty (some src2))
                  .awaitOnly
                match openBodyStream with
                | .error failure =>
                    noteFailures failRef [s!"CF22 openStream body-source open failed: {reprStr failure}"]
                | .ok handle => do
                    let bodyAwait ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      (expectStreamOkResponse "CF22 openStream body-source await" 200
                        "bstream-ok" [("x-peer", "bstream"), ("content-length", "10")] bodyAwait)
                let opens2 ← LeanIn.Task.Async.ofIO opens2Ref.get
                let pulls2 ← LeanIn.Task.Async.ofIO pulls2Ref.get
                let _ ← noteFailures failRef
                  ((if opens2 == 1 then []
                    else [s!"CF22 openStream body-source opens {opens2}, expected 1"])
                   ++ (if pulls2 == 3 then []
                       else [s!"CF22 openStream body-source pulls {pulls2}, expected 3"]))
                let okAfterBodyStream ← TransportLeanin.Client.Standalone.run sStream
                  (getRequest peerStream.port "/s-ok")
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 stream reusable after handle upload" 200 "ok"
                    [("x-peer", "ok"), ("content-length", "2")] okAfterBodyStream)
                let (src307, opens307Ref, pulls307Ref) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let out307 ← TransportLeanin.Client.Standalone.run sStream
                  (makeRequest .post peerStream.port "/body-307" #[] ByteArray.empty (some src307))
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 body-source 307 no follow" 307 ""
                    [("location", "/body-307-target"), ("content-length", "0")] out307)
                let opens307 ← LeanIn.Task.Async.ofIO opens307Ref.get
                let pulls307 ← LeanIn.Task.Async.ofIO pulls307Ref.get
                let _ ← noteFailures failRef
                  ((if opens307 == 1 then []
                    else [s!"CF22 body-source 307 opens {opens307}, expected 1"])
                   ++ (if pulls307 == 3 then []
                       else [s!"CF22 body-source 307 pulls {pulls307}, expected 3"]))
                let (src303, opens303Ref, pulls303Ref) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["abc".toUTF8, "def".toUTF8])
                let out303 ← TransportLeanin.Client.Standalone.run sStream
                  (makeRequest .post peerStream.port "/body-303" #[] ByteArray.empty (some src303))
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 body-source 303 follow" 200 "target-ok"
                    [("x-peer", "target"), ("content-length", "9")] out303)
                let opens303 ← LeanIn.Task.Async.ofIO opens303Ref.get
                let pulls303 ← LeanIn.Task.Async.ofIO pulls303Ref.get
                let _ ← noteFailures failRef
                  ((if opens303 == 1 then []
                    else [s!"CF22 body-source 303 opens {opens303}, expected 1"])
                   ++ (if pulls303 == 3 then []
                       else [s!"CF22 body-source 303 pulls {pulls303}, expected 3"]))
                let postControl ← TransportLeanin.Client.Standalone.run sStream
                  (makeRequest .post peerStream.port "/post-control" #[] "hi".toUTF8)
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF22 whole-body POST control" 200 "ctrl"
                    [("x-peer", "control"), ("content-length", "4")] postControl)
                let closeStream ← TransportLeanin.Client.Standalone.close sStream
                let _ ← noteFailures failRef
                  (match closeStream with
                   | .ok none => []
                   | .ok (some err) => [s!"CF22 stream close some error {reprStr err}"]
                   | .error err => [s!"CF22 stream close failed: {reprStr err}"])
                let _ ← peerStream.awaitCloses 4
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF22 driver threw: {error}"])
          let driverFailures := driverResult?.getD []
          let reqsBuf ← peerBuf.requestsSnapshot
          let reqsClient ← peerClient.requestsSnapshot
          let reqsDrain ← peerDrain.requestsSnapshot
          let reqsStream ← peerStream.requestsSnapshot
          let acceptsBuf ← peerBuf.acceptsCount
          let acceptsClient ← peerClient.acceptsCount
          let acceptsDrain ← peerDrain.acceptsCount
          let acceptsStream ← peerStream.acceptsCount
          let closesBuf ← peerBuf.closesSnapshot
          let closesClient ← peerClient.closesSnapshot
          let closesDrain ← peerDrain.closesSnapshot
          let closesStream ← peerStream.closesSnapshot
          let bufPort := peerBuf.port
          let clientPort := peerClient.port
          let drainPort := peerDrain.port
          let streamPort := peerStream.port
          let connIdsOf (reqs : Array PeerRequest) : List (String × Nat) :=
            reqs.toList.map (fun req => (req.path, req.connId))
          let expectedBufPaths :=
            ["/ok", "/ok", "/chunked", "/ok", "/close-header", "/ok",
             "/close-delimited", "/ok", "/over", "/after", "/close-before", "/ok"]
          let expectedStreamPaths :=
            ["/s-gated", "/s-ok", "/s-big", "/s-ok", "/cancel",
             "/s-ok", "/deadline", "/s-ok", "/body-upload", "/s-ok",
             "/body-stream", "/s-ok", "/body-307", "/body-303",
             "/body-303-target", "/post-control"]
          let bufReqs := reqsBuf.toList
          let clientReqs := reqsClient.toList
          let drainReqs := reqsDrain.toList
          let streamReqs := reqsStream.toList
          let wireBuf :=
            (bufReqs.zip expectedBufPaths).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF22 buf {path}" req bufPort "GET" path none
              ++ h1RequestBodyFailures s!"CF22 buf {path}" req ""
          let wireClient :=
            (clientReqs.zip ["/c-ok", "/c-ok", "/c-big", "/c-ok"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF22 client {path}" req clientPort "GET" path none
              ++ h1RequestBodyFailures s!"CF22 client {path}" req ""
          let wireDrain :=
            (drainReqs.zip ["/drain"]).flatMap fun (req, path) =>
              h1RequestHeadFailures s!"CF22 drain {path}" req drainPort "GET" path none
              ++ h1RequestBodyFailures s!"CF22 drain {path}" req ""
          let wireStream :=
            (streamReqs.zip expectedStreamPaths).flatMap fun (req, path) =>
              match path with
              | "/body-upload" | "/body-stream" | "/body-307" | "/body-303" =>
                  h1RequestHeadFailures s!"CF22 stream {path}" req streamPort
                    "POST" path (some "6")
                  ++ h1RequestBodyFailures s!"CF22 stream {path}" req "abcdef"
              | "/post-control" =>
                  h1RequestHeadFailures s!"CF22 stream {path}" req streamPort
                    "POST" path (some "2")
                  ++ h1RequestBodyFailures s!"CF22 stream {path}" req "hi"
              | _ =>
                  h1RequestHeadFailures s!"CF22 stream {path}" req streamPort
                    "GET" path none
                  ++ h1RequestBodyFailures s!"CF22 stream {path}" req ""
          let peerFailureS? ← do
            let parts ← [peerBuf, peerClient, peerDrain, peerStream].mapM
              (fun peer => peer.failureText?)
            pure (parts.findSome? id)
          let stopFailures ← stopH1PeerList peers
          let checks :=
            (if acceptsBuf == 5 && connIdsOf reqsBuf ==
                  [("/ok", 0), ("/ok", 0), ("/chunked", 0), ("/ok", 0),
                   ("/close-header", 0), ("/ok", 1), ("/close-delimited", 1),
                   ("/ok", 2), ("/over", 2), ("/after", 3),
                   ("/close-before", 3), ("/ok", 4)]
                && closesBuf.contains 0 && closesBuf.contains 1
                && closesBuf.contains 2 && closesBuf.contains 3
                && closesBuf.contains 4 then []
             else [s!"CF22 buf peer mismatch: accepts {acceptsBuf}, requests {reprStr (connIdsOf reqsBuf)}, closes {reprStr closesBuf.toList}"])
            ++ (if acceptsClient == 2 && connIdsOf reqsClient ==
                  [("/c-ok", 0), ("/c-ok", 0), ("/c-big", 0), ("/c-ok", 1)]
                && closesClient.contains 0 && closesClient.contains 1 then []
                else [s!"CF22 client peer mismatch: accepts {acceptsClient}, requests {reprStr (connIdsOf reqsClient)}, closes {reprStr closesClient.toList}"])
            ++ (if acceptsDrain == 1 && connIdsOf reqsDrain == [("/drain", 0)]
                && closesDrain.contains 0 then []
                else [s!"CF22 drain peer mismatch: accepts {acceptsDrain}, requests {reprStr (connIdsOf reqsDrain)}, closes {reprStr closesDrain.toList}"])
            ++ (if acceptsStream == 4 && connIdsOf reqsStream ==
                  [("/s-gated", 0), ("/s-ok", 0), ("/s-big", 0),
                   ("/s-ok", 1), ("/cancel", 1),
                   ("/s-ok", 2), ("/deadline", 2),
                   ("/s-ok", 3), ("/body-upload", 3), ("/s-ok", 3),
                   ("/body-stream", 3), ("/s-ok", 3), ("/body-307", 3),
                   ("/body-303", 3), ("/body-303-target", 3),
                   ("/post-control", 3)]
                && closesStream.contains 0 && closesStream.contains 1
                && closesStream.contains 2 && closesStream.contains 3 then []
                else [s!"CF22 stream peer mismatch: accepts {acceptsStream}, requests {reprStr (connIdsOf reqsStream)}, closes {reprStr closesStream.toList}"])
            ++ wireBuf ++ wireClient ++ wireDrain ++ wireStream
          finishRow "CF22-fastpath-h1-stream-fallback"
            (driverFailures ++ checks
              ++ stopFailures.map (fun detail => s!"CF22 peer teardown failed: {detail}")
              ++ (match peerFailureS? with
                  | some detail => [s!"CF22 peer failure: {detail}"]
                  | none => []))
      | _ =>
          let stopFailures ← stopH1PeerList peers
          finishRow "CF22-fastpath-h1-stream-fallback"
            (["CF22 expected four h1 peers"] ++ stopFailures)

/-! ## Row CF23 - h1 close-ordering and queue FIFO controls -/

def runCF23 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, _hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let connEntered ← Signal.new
  let connGate ← Gate.new
  let connResolverPair ← gatedLoopbackResolver connEntered connGate clientPush false
  let connResolver := connResolverPair.1
  let connResolverCalls := connResolverPair.2
  let gateCWActive ← Gate.new
  let seenCWActive ← Signal.new
  let gateFH1 ← Gate.new
  let gateFH2 ← Gate.new
  let seenFH1 ← Signal.new
  let seenFH2 ← Signal.new
  let connHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/conn-close" => pure (mkReply "200 OK" [("x-peer", "conn-close")] "late-open-ok".toUTF8)
    | "/fresh-control" => pure (mkReply "200 OK" [("x-peer", "fresh")] "fresh-ok".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let idleHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/after-close-begin" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | "/fresh-idle" => pure (mkReply "200 OK" [("x-peer", "fresh-idle")] "fresh-idle".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let waiterHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/cw-active" => do
        Signal.resolve seenCWActive clientPush
        pure (mkReply "200 OK" [("x-peer", "cw-active")] "cw-active".toUTF8
          (gateBeforeHead := some gateCWActive))
    | "/cw-waiter" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | "/cw-after" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  let fifoHandler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/f-hold1" => do
        Signal.resolve seenFH1 clientPush
        pure (mkReply "200 OK" [("x-peer", "f1")] "f1".toUTF8
          (gateBeforeHead := some gateFH1))
    | "/f-hold2" => do
        Signal.resolve seenFH2 clientPush
        pure (mkReply "200 OK" [("x-peer", "f2")] "f2".toUTF8
          (gateBeforeHead := some gateFH2))
    | "/f-w1" => pure (mkReply "200 OK" [("x-peer", "w1")] "w1".toUTF8)
    | "/f-w2" => pure (mkReply "200 OK" [("x-peer", "w2")] "w2".toUTF8)
    | "/f-late" => pure (mkReply "200 OK" [("x-peer", "late")] "late".toUTF8)
    | "/f-overflow" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | _ => pure (mkReply "200 OK" [] "unexpected".toUTF8)
  match ← startH1PeerList clientPush [connHandler, idleHandler, waiterHandler, fifoHandler] with
  | .error detail =>
      finishRow "CF23-fastpath-h1-close-ordering" [s!"CF23 failed to start h1 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerConn, peerIdle, peerWaiter, peerFifo] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            -- Close during gated connect: close must wait for the in-flight opening.
            let cfgConnBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerConn.port (.http1)
                (maxConnections := 1) (pendingLimit := 2) (drainDeadlineMs := 5000))
            let cfgConn := { cfgConnBase with resolver := connResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgConn controls with
            | .error err =>
                noteFailures failRef [s!"CF23 gated-connect new failed: {reprStr err}"]
            | .ok sConn => do
                let lateTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sConn
                    (getRequest peerConn.port "/conn-close"))
                let _ ← Signal.await connEntered
                let startedClose ← LeanIn.Task.Async.ofIO Signal.new
                let closeDoneRef ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
                let closeResultRef ← LeanIn.Task.Async.ofIO
                  (IO.mkRef (none : Option
                    (Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error))))
                let closeTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedClose clientPush)
                  let res ← TransportLeanin.Client.Standalone.close sConn
                  LeanIn.Task.Async.ofIO (closeResultRef.set (some res))
                  LeanIn.Task.Async.ofIO (closeDoneRef.set true)
                  pure res)
                let _ ← Signal.await startedClose
                yieldRounds 8
                let doneBefore ← LeanIn.Task.Async.ofIO closeDoneRef.get
                let resultBefore ← LeanIn.Task.Async.ofIO closeResultRef.get
                let acceptsHeld ← LeanIn.Task.Async.ofIO (peerConn.acceptsCount)
                let reqsHeld ← LeanIn.Task.Async.ofIO (peerConn.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if !doneBefore && resultBefore.isNone then []
                    else ["CF23 close resolved before the held connect/request settled"])
                   ++ (if acceptsHeld == 0 then []
                       else [s!"CF23 held connect accepted before resolver release: {acceptsHeld}"])
                   ++ (if reqsHeld.isEmpty then []
                       else [s!"CF23 held connect wrote request bytes: {pathsOf reqsHeld}"]))
                LeanIn.Task.Async.ofIO (Gate.resolve connGate clientPush)
                let lateOut ← LeanIn.Task.Async.await lateTask
                let closeOut ← LeanIn.Task.Async.await closeTask
                let _ ← noteFailures failRef
                  ((expectRunFailure "CF23 close-during-connect request" isClosingOrClosedFailure
                      "Failure.transport (.closing or .closed)" lateOut)
                   ++ (match closeOut with
                       | .ok none => []
                       | .ok (some err) => [s!"CF23 close-during-connect close some error {reprStr err}"]
                       | .error err => [s!"CF23 close-during-connect close failed: {reprStr err}"]))
                let _ ← peerConn.awaitCloses 1
                let closesLate ← LeanIn.Task.Async.ofIO (peerConn.closesSnapshot)
                let acceptsLate ← LeanIn.Task.Async.ofIO (peerConn.acceptsCount)
                let reqsLate ← LeanIn.Task.Async.ofIO (peerConn.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsLate == 1 then []
                    else [s!"CF23 close-during-connect expected 1 late accept, got {acceptsLate}"])
                   ++ (if closesLate.contains 0 then []
                       else [s!"CF23 close-during-connect expected late close 0, got {reprStr closesLate.toList}"])
                   ++ (if reqsLate.isEmpty then []
                       else [s!"CF23 close-during-connect sent request bytes: {pathsOf reqsLate}"]))
                let cfgFreshBase ← LeanIn.Task.Async.ofIO
                  (makeStandalonePolicyConfig peerConn.port (.http1)
                    (maxConnections := 1) (pendingLimit := 2))
                let cfgFresh := { cfgFreshBase with resolver := plainLoopbackResolver }
                match ← TransportLeanin.Client.Standalone.new e cfgFresh controls with
                | .error err =>
                    noteFailures failRef [s!"CF23 fresh-control new failed: {reprStr err}"]
                | .ok sFresh => do
                    let freshOut ← TransportLeanin.Client.Standalone.run sFresh
                      (getRequest peerConn.port "/fresh-control")
                    let _ ← noteFailures failRef
                      (expectOkOutcome "CF23 fresh control after close-during-connect" 200 "fresh-ok"
                        [("x-peer", "fresh"), ("content-length", "8")] freshOut)
                    let closeFresh ← TransportLeanin.Client.Standalone.close sFresh
                    let _ ← noteFailures failRef
                      (match closeFresh with
                       | .ok none => []
                       | .ok (some err) => [s!"CF23 fresh control close some error {reprStr err}"]
                       | .error err => [s!"CF23 fresh control close failed: {reprStr err}"])
                    let _ ← peerConn.awaitCloses 2
            -- Idle close-command priority over a later acquire.
            let cfgIdleBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerIdle.port (.http1)
                (maxConnections := 1) (pendingLimit := 2))
            let cfgIdle := { cfgIdleBase with resolver := plainLoopbackResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgIdle controls with
            | .error err =>
                noteFailures failRef [s!"CF23 idle-close new failed: {reprStr err}"]
            | .ok sIdle => do
                let startedIdleClose ← LeanIn.Task.Async.ofIO Signal.new
                let idleClosePair ← captureRun (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedIdleClose clientPush)
                  TransportLeanin.Client.Standalone.close sIdle)
                let _ ← Signal.await startedIdleClose
                let afterPair ← captureRun
                  (TransportLeanin.Client.Standalone.run sIdle
                    (getRequest peerIdle.port "/after-close-begin"))
                let afterOut? ← awaitCaptured 256 afterPair
                let idleCloseOut? ← awaitCaptured 256 idleClosePair
                let _ ← noteFailures failRef
                  ((match afterOut? with
                    | some outcome =>
                        expectRunFailure "CF23 request after close begins"
                          isClosingOrClosedFailure
                          "Failure.transport (.closing or .closed)" outcome
                    | none =>
                        ["CF23 request after close begins did not settle typed closing/closed within bounded rounds"])
                   ++ (match idleCloseOut? with
                       | some (.ok none) => []
                       | some (.ok (some err)) => [s!"CF23 idle close some error {reprStr err}"]
                       | some (.error err) => [s!"CF23 idle close failed: {reprStr err}"]
                       | none => ["CF23 idle close did not resolve within bounded rounds"]))
                let acceptsIdle ← LeanIn.Task.Async.ofIO (peerIdle.acceptsCount)
                let reqsIdle ← LeanIn.Task.Async.ofIO (peerIdle.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsIdle == 0 then []
                    else [s!"CF23 idle close admitted an accept: {acceptsIdle}"])
                   ++ (if reqsIdle.isEmpty then []
                       else [s!"CF23 idle close admitted request bytes: {pathsOf reqsIdle}"]))
                let cfgFreshIdleBase ← LeanIn.Task.Async.ofIO
                  (makeStandalonePolicyConfig peerIdle.port (.http1)
                    (maxConnections := 1) (pendingLimit := 2))
                let cfgFreshIdle := { cfgFreshIdleBase with resolver := plainLoopbackResolver }
                match ← TransportLeanin.Client.Standalone.new e cfgFreshIdle controls with
                | .error err =>
                    noteFailures failRef [s!"CF23 fresh-idle new failed: {reprStr err}"]
                | .ok sFreshIdle => do
                    let freshIdleOut ← TransportLeanin.Client.Standalone.run sFreshIdle
                      (getRequest peerIdle.port "/fresh-idle")
                    let _ ← noteFailures failRef
                      (expectOkOutcome "CF23 fresh control after idle close" 200 "fresh-idle"
                        [("x-peer", "fresh-idle"), ("content-length", "10")] freshIdleOut)
                    let closeFreshIdle ← TransportLeanin.Client.Standalone.close sFreshIdle
                    let _ ← noteFailures failRef
                      (match closeFreshIdle with
                       | .ok none => []
                       | .ok (some err) => [s!"CF23 fresh-idle close some error {reprStr err}"]
                       | .error err => [s!"CF23 fresh-idle close failed: {reprStr err}"])
                    let _ ← peerIdle.awaitCloses 1
            -- Close with active request and queued waiter: waiter rejected closing, no handoff.
            let cfgCWBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerWaiter.port (.http1)
                (maxConnections := 1) (pendingLimit := 2) (drainDeadlineMs := 5000))
            let cfgCW := { cfgCWBase with resolver := plainLoopbackResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgCW controls with
            | .error err => noteFailures failRef [s!"CF23 close-waiter new failed: {reprStr err}"]
            | .ok sCW => do
                let activeTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sCW
                    (getRequest peerWaiter.port "/cw-active"))
                let _ ← Signal.await seenCWActive
                let startedCWWait ← LeanIn.Task.Async.ofIO Signal.new
                let waiterPair ← captureRun (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedCWWait clientPush)
                  TransportLeanin.Client.Standalone.run sCW
                    (getRequest peerWaiter.port "/cw-waiter"))
                let _ ← Signal.await startedCWWait
                yieldOneRound
                let reqsCW1 ← LeanIn.Task.Async.ofIO (peerWaiter.requestsSnapshot)
                let acceptsCW1 ← LeanIn.Task.Async.ofIO (peerWaiter.acceptsCount)
                let _ ← noteFailures failRef
                  ((if acceptsCW1 == 1 then []
                    else [s!"CF23 close-waiter expected 1 accept while active held, got {acceptsCW1}"])
                   ++ (if pathsOf reqsCW1 == ["/cw-active"] then []
                       else [s!"CF23 close-waiter queued wrote bytes: {pathsOf reqsCW1}"]))
                let startedCWClose ← LeanIn.Task.Async.ofIO Signal.new
                let closePair ← captureRun (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedCWClose clientPush)
                  TransportLeanin.Client.Standalone.close sCW)
                let _ ← Signal.await startedCWClose
                yieldRounds 4
                let doneBeforeCW ← LeanIn.Task.Async.ofIO closePair.1.get
                let _ ← noteFailures failRef
                  (if !doneBeforeCW then []
                   else ["CF23 close resolved while active request was held"])
                LeanIn.Task.Async.ofIO (peerWaiter.release gateCWActive)
                let activeOut ← LeanIn.Task.Async.await activeTask
                let waiterOut? ← awaitCaptured 256 waiterPair
                let closeOutCW? ← awaitCaptured 256 closePair
                let waiterCorrect :=
                  match waiterOut? with
                  | some (.error failure) => isClosingFailure failure
                  | _ => false
                let closeCorrectCW :=
                  match closeOutCW? with
                  | some (.ok none) => true
                  | _ => false
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF23 close-waiter active request" 200 "cw-active"
                      [("x-peer", "cw-active"), ("content-length", "9")] activeOut)
                   ++ (match waiterOut? with
                       | some outcome =>
                           expectRunFailure "CF23 close-waiter queued waiter" isClosingFailure
                             "Failure.transport (.closing)" outcome
                       | none =>
                           ["CF23 close-waiter queued waiter did not settle typed closing within bounded rounds"])
                   ++ (match closeOutCW? with
                       | some (.ok none) => []
                       | some (.ok (some err)) => [s!"CF23 close-waiter close some error {reprStr err}"]
                       | some (.error err) => [s!"CF23 close-waiter close failed: {reprStr err}"]
                       | none => ["CF23 close-waiter close did not resolve within bounded rounds"]))
                if waiterCorrect && closeCorrectCW then
                  let _ ← peerWaiter.awaitCloses 1
                else
                  yieldRounds 32
                let postPair ← captureRun
                  (TransportLeanin.Client.Standalone.run sCW
                    (getRequest peerWaiter.port "/cw-after"))
                let postOut? ← awaitCaptured 256 postPair
                let _ ← noteFailures failRef
                  (match postOut? with
                   | some outcome =>
                       expectRunFailure "CF23 post-close request" isClosingOrClosedFailure
                         "Failure.transport (.closing or .closed)" outcome
                   | none =>
                       ["CF23 post-close request did not settle typed closing/closed within bounded rounds"])
            -- Queued-waiter FIFO with pending commands, cancellation and pending-limit busy.
            let cfgFifoBase ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerFifo.port (.http1)
                (maxConnections := 2) (pendingLimit := 2) (drainDeadlineMs := 5000))
            let cfgFifo := { cfgFifoBase with resolver := plainLoopbackResolver }
            match ← TransportLeanin.Client.Standalone.new e cfgFifo controls with
            | .error err => noteFailures failRef [s!"CF23 fifo new failed: {reprStr err}"]
            | .ok sFifo => do
                let h1Task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-hold1"))
                let _ ← Signal.await seenFH1
                let h2Task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-hold2"))
                let _ ← Signal.await seenFH2
                let acceptsF1 ← LeanIn.Task.Async.ofIO (peerFifo.acceptsCount)
                let reqsF1 ← LeanIn.Task.Async.ofIO (peerFifo.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsF1 == 2 then []
                    else [s!"CF23 fifo expected 2 accepts with both held, got {acceptsF1}"])
                   ++ (if pathsOf reqsF1 == ["/f-hold1", "/f-hold2"] then []
                       else [s!"CF23 fifo expected [/f-hold1, /f-hold2], got {pathsOf reqsF1}"]))
                let startedW1 ← LeanIn.Task.Async.ofIO Signal.new
                let w1Task ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedW1 clientPush)
                  TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-w1"))
                let _ ← Signal.await startedW1
                let startedW2 ← LeanIn.Task.Async.ofIO Signal.new
                let w2Task ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedW2 clientPush)
                  TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-w2"))
                let _ ← Signal.await startedW2
                yieldOneRound
                let acceptsF2 ← LeanIn.Task.Async.ofIO (peerFifo.acceptsCount)
                let reqsF2 ← LeanIn.Task.Async.ofIO (peerFifo.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsF2 == 2 then []
                    else [s!"CF23 fifo queued waiters expected 2 accepts, got {acceptsF2}"])
                   ++ (if pathsOf reqsF2 == ["/f-hold1", "/f-hold2"] then []
                       else [s!"CF23 fifo queued waiters wrote bytes: {pathsOf reqsF2}"]))
                let overflowPair ← captureRun
                  (TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-overflow"))
                let overflowDone ← awaitRoundsUntil 256 overflowPair.1.get
                let overflowHold? ← LeanIn.Task.Async.ofIO overflowPair.2.get
                let _ ← noteFailures failRef
                  (match overflowHold? with
                   | some outcome =>
                       expectRunFailure "CF23 fifo pending overflow" isBusyFailure
                         "Failure.transport (.busy _)" outcome
                   | none =>
                       if overflowDone then
                         ["CF23 fifo pending overflow completed without an outcome"]
                       else
                         ["CF23 fifo pending overflow did not settle typed busy within bounded rounds"])
                let acceptsF3 ← LeanIn.Task.Async.ofIO (peerFifo.acceptsCount)
                let reqsF3 ← LeanIn.Task.Async.ofIO (peerFifo.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsF3 == 2 then []
                    else [s!"CF23 fifo overflow changed accepts to {acceptsF3}"])
                   ++ (if pathsOf reqsF3 == ["/f-hold1", "/f-hold2"] then []
                       else [s!"CF23 fifo overflow wrote bytes: {pathsOf reqsF3}"]))
                let sentinel : Except (Http.Session.Failure TransportLeanin.Client.Error) Response :=
                  .error (.transport (.busy "cancelled-by-check"))
                let _ ← LeanIn.Task.Async.ofIO
                  (LeanIn.Task.Task.cancel w2Task clientPush sentinel)
                let w2Out ← LeanIn.Task.Async.await w2Task
                let _ ← noteFailures failRef
                  (match w2Out with
                   | .error (.transport (.busy _)) => []
                   | _ => ["CF23 fifo cancelled waiter did not settle with the harness cancellation value"])
                let startedLate ← LeanIn.Task.Async.ofIO Signal.new
                let lateTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedLate clientPush)
                  TransportLeanin.Client.Standalone.run sFifo
                    (getRequest peerFifo.port "/f-late"))
                let _ ← Signal.await startedLate
                yieldOneRound
                let acceptsF4 ← LeanIn.Task.Async.ofIO (peerFifo.acceptsCount)
                let reqsF4 ← LeanIn.Task.Async.ofIO (peerFifo.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsF4 == 2 then []
                    else [s!"CF23 fifo late queued expected 2 accepts, got {acceptsF4}"])
                   ++ (if pathsOf reqsF4 == ["/f-hold1", "/f-hold2"] then []
                       else [s!"CF23 fifo late queued wrote bytes: {pathsOf reqsF4}"]))
                LeanIn.Task.Async.ofIO (peerFifo.release gateFH1)
                let h1Out ← LeanIn.Task.Async.await h1Task
                let w1Out ← LeanIn.Task.Async.await w1Task
                let lateOut ← LeanIn.Task.Async.await lateTask
                let _ ← noteFailures failRef
                  ((expectOkOutcome "CF23 fifo held /f-hold1" 200 "f1"
                      [("x-peer", "f1"), ("content-length", "2")] h1Out)
                   ++ (expectOkOutcome "CF23 fifo oldest waiter /f-w1" 200 "w1"
                      [("x-peer", "w1"), ("content-length", "2")] w1Out)
                   ++ (expectOkOutcome "CF23 fifo later /f-late" 200 "late"
                      [("x-peer", "late"), ("content-length", "4")] lateOut))
                let reqsF5 ← LeanIn.Task.Async.ofIO (peerFifo.requestsSnapshot)
                let _ ← noteFailures failRef
                  ((if pathsOf reqsF5 == ["/f-hold1", "/f-hold2", "/f-w1", "/f-late"] then []
                    else [s!"CF23 fifo admission order mismatch: {pathsOf reqsF5}"])
                   ++ (match connOfPath? reqsF5 "/f-w1", connOfPath? reqsF5 "/f-late" with
                       | some w1Conn, some lateConn =>
                           if w1Conn == 0 && lateConn == 0 then []
                           else [s!"CF23 fifo handed-off slots expected conn0 for /f-w1 and /f-late, got {w1Conn}/{lateConn}"]
                       | _, _ => ["CF23 fifo peer did not record /f-w1 or /f-late"]))
                LeanIn.Task.Async.ofIO (peerFifo.release gateFH2)
                let h2Out ← LeanIn.Task.Async.await h2Task
                let _ ← noteFailures failRef
                  (expectOkOutcome "CF23 fifo held /f-hold2" 200 "f2"
                    [("x-peer", "f2"), ("content-length", "2")] h2Out)
                let closeFifo ← TransportLeanin.Client.Standalone.close sFifo
                let _ ← noteFailures failRef
                  (match closeFifo with
                   | .ok none => []
                   | .ok (some err) => [s!"CF23 fifo close some error {reprStr err}"]
                   | .error err => [s!"CF23 fifo close failed: {reprStr err}"])
                let _ ← peerFifo.awaitCloses 2
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF23 driver threw: {error}"])
          let driverFailures := driverResult?.getD []
          let reqsConn ← peerConn.requestsSnapshot
          let reqsIdle ← peerIdle.requestsSnapshot
          let reqsWaiter ← peerWaiter.requestsSnapshot
          let reqsFifo ← peerFifo.requestsSnapshot
          let acceptsConn ← peerConn.acceptsCount
          let acceptsIdle ← peerIdle.acceptsCount
          let acceptsWaiter ← peerWaiter.acceptsCount
          let acceptsFifo ← peerFifo.acceptsCount
          let closesConn ← peerConn.closesSnapshot
          let closesIdle ← peerIdle.closesSnapshot
          let closesWaiter ← peerWaiter.closesSnapshot
          let closesFifo ← peerFifo.closesSnapshot
          let connPort := peerConn.port
          let idlePort := peerIdle.port
          let waiterPort := peerWaiter.port
          let fifoPort := peerFifo.port
          let connIdsOf (reqs : Array PeerRequest) : List (String × Nat) :=
            reqs.toList.map (fun req => (req.path, req.connId))
          let wireConn :=
            match reqsConn.toList with
            | [only] =>
                h1RequestHeadFailures "CF23 fresh-control" only connPort
                  "GET" "/fresh-control" none
                ++ h1RequestBodyFailures "CF23 fresh-control" only ""
            | _ => ["CF23 conn-close peer expected only /fresh-control"]
          let wireIdle :=
            match reqsIdle.toList with
            | [only] =>
                h1RequestHeadFailures "CF23 fresh-idle" only idlePort
                  "GET" "/fresh-idle" none
                ++ h1RequestBodyFailures "CF23 fresh-idle" only ""
            | _ => ["CF23 close-idle peer expected only /fresh-idle"]
          let wireWaiter :=
            match reqsWaiter.toList with
            | [only] =>
                h1RequestHeadFailures "CF23 cw-active" only waiterPort
                  "GET" "/cw-active" none
                ++ h1RequestBodyFailures "CF23 cw-active" only ""
            | _ => ["CF23 close-waiter peer expected only /cw-active"]
          let wireFifo :=
            (reqsFifo.toList.zip ["/f-hold1", "/f-hold2", "/f-w1", "/f-late"]).flatMap
              fun (req, path) =>
                h1RequestHeadFailures s!"CF23 fifo {path}" req fifoPort "GET" path none
                ++ h1RequestBodyFailures s!"CF23 fifo {path}" req ""
          let resolverCallsFinal ← connResolverCalls.get
          let peerFailureS? ← do
            let parts ← [peerConn, peerIdle, peerWaiter, peerFifo].mapM
              (fun peer => peer.failureText?)
            pure (parts.findSome? id)
          let stopFailures ← stopH1PeerList peers
          let checks :=
            (if acceptsConn == 2 && closesConn.contains 0 && closesConn.contains 1
                && connIdsOf reqsConn == [("/fresh-control", 1)] then []
             else [s!"CF23 conn peer mismatch: accepts {acceptsConn}, requests {reprStr (connIdsOf reqsConn)}, closes {reprStr closesConn.toList}"])
            ++ (if resolverCallsFinal == 1 then []
                else [s!"CF23 gated resolver expected 1 call, got {resolverCallsFinal}"])
            ++ (if acceptsIdle == 1 && closesIdle.contains 0
                && connIdsOf reqsIdle == [("/fresh-idle", 0)] then []
                else [s!"CF23 idle peer mismatch: accepts {acceptsIdle}, requests {reprStr (connIdsOf reqsIdle)}, closes {reprStr closesIdle.toList}"])
            ++ (if acceptsWaiter == 1 && closesWaiter.contains 0
                && connIdsOf reqsWaiter == [("/cw-active", 0)] then []
                else [s!"CF23 waiter peer mismatch: accepts {acceptsWaiter}, requests {reprStr (connIdsOf reqsWaiter)}, closes {reprStr closesWaiter.toList}"])
            ++ (if acceptsFifo == 2 && closesFifo.contains 0 && closesFifo.contains 1
                && connIdsOf reqsFifo ==
                  [("/f-hold1", 0), ("/f-hold2", 1), ("/f-w1", 0), ("/f-late", 0)] then []
                else [s!"CF23 fifo peer mismatch: accepts {acceptsFifo}, requests {reprStr (connIdsOf reqsFifo)}, closes {reprStr closesFifo.toList}"])
            ++ wireConn ++ wireIdle ++ wireWaiter ++ wireFifo
          finishRow "CF23-fastpath-h1-close-ordering"
            (driverFailures ++ checks
              ++ stopFailures.map (fun detail => s!"CF23 peer teardown failed: {detail}")
              ++ (match peerFailureS? with
                  | some detail => [s!"CF23 peer failure: {detail}"]
                  | none => []))
      | _ =>
          let stopFailures ← stopH1PeerList peers
          finishRow "CF23-fastpath-h1-close-ordering"
            (["CF23 expected four h1 peers"] ++ stopFailures)

/-! ## Fast-path H2 stream rows - helpers -/

def H2ConnCtx.sendSplitDataFrame (ctx : H2ConnCtx) (streamId : UInt32)
    (bytes : ByteArray) (endStream : Bool) (splitAt : Nat)
    (between : LeanIn.Task.EAsync IO.Error Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let frame : Http.H2.Codec.Frame :=
    { frameType := .data
      flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none
      streamId := streamId
      payload := bytes }
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (IO.userError s!"h2 peer encode failed: {reprStr error}")
  | .ok encoded => do
      let cut := min splitAt encoded.size
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks (encoded.extract 0 cut)
      between
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks (encoded.extract cut encoded.size)
      ioAsync (ctx.recordFrame "server" frame)

def isResetStream (code : UInt32) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.streamProtocol (.reset actualCode))) => actualCode == code
  | _ => false

def expectStreamMessage (label : String) (expected : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some (.message bytes)) =>
      if bytes == expected.toUTF8 then []
      else [s!"{label}: expected message {reprStr expected}, got {describeBytes bytes}"]
  | .ok other =>
      [s!"{label}: expected message {reprStr expected}, got {describeStreamEventOption other}"]
  | .error failure =>
      [s!"{label}: expected message {reprStr expected}, got error {reprStr failure}"]

def expectStreamPiece (label : String) (expected : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some (.piece (.data bytes))) =>
      if bytes == expected.toUTF8 then []
      else [s!"{label}: expected piece {reprStr expected}, got {describeBytes bytes}"]
  | .ok other =>
      [s!"{label}: expected piece {reprStr expected}, got {describeStreamEventOption other}"]
  | .error failure =>
      [s!"{label}: expected piece {reprStr expected}, got error {reprStr failure}"]

/-! ## Row CF24 - h2 stream pull fast path, fragmentation, interleaving and fallbacks -/

def runCF24 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let multiGate ← Gate.new
  let splitHeaderGate ← Gate.new
  let splitPayloadGate ← Gate.new
  let multiQueued ← Signal.new
  let multiFirstUpdates ← Signal.new
  let multiAllUpdates ← Signal.new
  let splitHeaderFirst ← Signal.new
  let splitPayloadFirst ← Signal.new
  let interSent ← Signal.new
  let multiIdRef ← IO.mkRef (none : Option UInt32)
  let multiStreamSumRef ← IO.mkRef (0 : Nat)
  let multiConnSumRef ← IO.mkRef (0 : Nat)
  let interAIdRef ← IO.mkRef (none : Option UInt32)
  let pendingUploadsRef ← IO.mkRef ([] : List CF19Upload)
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/multi" => do
          ioAsync (multiIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "multi")] false "200"
          let _ ← ctx.sendData frame.streamId "a1".toUTF8 false
          let _ ← ctx.sendData frame.streamId "a2".toUTF8 false
          let _ ← ctx.sendData frame.streamId "a3".toUTF8 false
          let _ ← ctx.sendData frame.streamId "a4".toUTF8 false
          ioAsync (Signal.resolve multiQueued clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await multiGate)
          let _ ← ctx.sendData frame.streamId "a5".toUTF8 false
          let _ ← ctx.sendData frame.streamId "a6".toUTF8 false
          let _ ← ctx.sendData frame.streamId ByteArray.empty true
          pure true
      | "HEADERS", some "/split-header" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "split-header")] false "200"
          let between : LeanIn.Task.EAsync IO.Error Unit := do
            ioAsync (Signal.resolve splitHeaderFirst clientPush)
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await splitHeaderGate)
            pure ()
          let _ ← ctx.sendSplitDataFrame frame.streamId "HEADSPLIT".toUTF8 false 4 between
          let _ ← ctx.sendData frame.streamId "TAIL".toUTF8 false
          let _ ← ctx.sendData frame.streamId ByteArray.empty true
          pure true
      | "HEADERS", some "/split-payload" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "split-payload")] false "200"
          let between : LeanIn.Task.EAsync IO.Error Unit := do
            ioAsync (Signal.resolve splitPayloadFirst clientPush)
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await splitPayloadGate)
            pure ()
          let _ ← ctx.sendSplitDataFrame frame.streamId "PAYLOAD".toUTF8 false 10 between
          let _ ← ctx.sendData frame.streamId "TAIL2".toUTF8 false
          let _ ← ctx.sendData frame.streamId ByteArray.empty true
          pure true
      | "HEADERS", some "/inter-a" => do
          ioAsync (interAIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "inter-a")] false "200"
          pure true
      | "HEADERS", some "/inter-b" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "inter-b")] false "200"
          let aId? ← ioAsync interAIdRef.get
          match aId? with
          | some aId => do
              let bId := frame.streamId
              let _ ← ctx.sendData aId "a1".toUTF8 false
              let _ ← ctx.sendData bId "b1".toUTF8 false
              let _ ← ctx.sendData aId "a2".toUTF8 false
              let _ ← ctx.sendData bId "b2".toUTF8 false
              let _ ← ctx.sendData aId "a3".toUTF8 true
              let _ ← ctx.sendData bId "b3".toUTF8 true
              ioAsync (Signal.resolve interSent clientPush)
              pure true
          | none => pure true
      | "HEADERS", some "/await-only" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "await")] false "200"
          let _ ← ctx.sendData frame.streamId "await-only-body".toUTF8 true
          pure true
      | "HEADERS", some "/buffered-run" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "buffered")] false "200"
          let _ ← ctx.sendData frame.streamId "buffered-run".toUTF8 true
          pure true
      | "HEADERS", some "/body-upload" => do
          let entries ← ioAsync pendingUploadsRef.get
          ioAsync (pendingUploadsRef.set
            (entries ++ [{ connId := ctx.connId, streamId := frame.streamId, path := "/body-upload" }]))
          pure true
      | "HEADERS", some "/client-multi" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "client-multi")] false "200"
          let _ ← ctx.sendData frame.streamId "cm1".toUTF8 false
          let _ ← ctx.sendData frame.streamId "cm2".toUTF8 false
          let _ ← ctx.sendData frame.streamId "cm3".toUTF8 false
          let _ ← ctx.sendData frame.streamId ByteArray.empty true
          pure true
      | "HEADERS", some "/client-run" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "client-run")] false "200"
          let _ ← ctx.sendData frame.streamId "client-run".toUTF8 true
          pure true
      | "HEADERS", some "/client-upload" => do
          let entries ← ioAsync pendingUploadsRef.get
          ioAsync (pendingUploadsRef.set
            (entries ++ [{ connId := ctx.connId, streamId := frame.streamId, path := "/client-upload" }]))
          pure true
      | "DATA", _ => do
          let entries ← ioAsync pendingUploadsRef.get
          match entries.find? (fun entry =>
              entry.connId == ctx.connId && entry.streamId == frame.streamId) with
          | some entry =>
              if record.endStream then
                if entry.path == "/body-upload" then do
                  let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "upload")] false "200"
                  let _ ← ctx.sendData frame.streamId "uploaded".toUTF8 true
                  pure true
                else do
                  let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "client-upload")] false "200"
                  let _ ← ctx.sendData frame.streamId "client-uploaded".toUTF8 true
                  pure true
              else pure true
          | none => pure true
      | "WINDOW_UPDATE", _ => do
          let mid? ← ioAsync multiIdRef.get
          match mid? with
          | some mid =>
              if frame.streamId == mid then
                let cur ← ioAsync multiStreamSumRef.get
                ioAsync (multiStreamSumRef.set (cur + (record.increment?.getD 0)))
              if frame.streamId == 0 then
                let cur ← ioAsync multiConnSumRef.get
                ioAsync (multiConnSumRef.set (cur + (record.increment?.getD 0)))
              let ss ← ioAsync multiStreamSumRef.get
              let cs ← ioAsync multiConnSumRef.get
              if ss >= 4 && cs >= 4 then
                ioAsync (Signal.resolve multiFirstUpdates clientPush)
              if ss >= 12 && cs >= 12 then
                ioAsync (Signal.resolve multiAllUpdates clientPush)
              pure true
          | none => pure true
      | "HEADERS", some _ => do
          let _ ← ctx.sendResponse frame.streamId "unexpected".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF24" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfgStandalone ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16))
      match ← TransportLeanin.Client.Standalone.new e cfgStandalone controls with
      | .error err =>
          noteFailures failRef [s!"CF24 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          -- (a) /multi: buffered frames, compaction after partial consumption, gated updates.
          let openMulti ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/multi") .subscription
          match openMulti with
          | .error failure =>
              noteFailures failRef [s!"CF24 /multi open failed: {reprStr failure}"]
          | .ok multiHandle => do
              let _ ← Signal.await multiQueued
              let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let mid? := headerStreamIdForPath? framesBefore "/multi"
              let _ ← noteFailures failRef
                (match mid? with
                 | some mid =>
                     let streamUpdates := (framesBefore.toList.filter fun frame =>
                       frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                         && frame.streamId == mid).length
                     let connUpdates := (framesBefore.toList.filter fun frame =>
                       frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
                         && frame.streamId == 0).length
                     (if streamUpdates == 0 then []
                      else [s!"CF24 multi saw {streamUpdates} stream WINDOW_UPDATEs before pulls"])
                     ++ (if connUpdates == 0 then []
                         else [s!"CF24 multi saw {connUpdates} connection WINDOW_UPDATEs before pulls"])
                 | none => ["CF24 peer did not record HEADERS /multi"])
              let m1 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next1" "a1" m1)
              let m2 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next2" "a2" m2)
              LeanIn.Task.Async.ofIO (peer.release multiGate)
              let _ ← Signal.await multiFirstUpdates
              let m3 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next3" "a3" m3)
              let m4 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next4" "a4" m4)
              let m5 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next5" "a5" m5)
              let m6 ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef (expectStreamMessage "CF24 multi next6" "a6" m6)
              let mEnd ← TransportLeanin.Client.StreamHandle.next? multiHandle
              let _ ← noteFailures failRef
                (expectStreamNextNone "CF24 multi empty END_STREAM next?" mEnd)
              let multiAwait ← TransportLeanin.Client.StreamHandle.await multiHandle
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF24 multi await" 200 "a1a2a3a4a5a6"
                  [("x-peer", "multi")] multiAwait)
              let _ ← Signal.await multiAllUpdates
              let msFinal ← LeanIn.Task.Async.ofIO multiStreamSumRef.get
              let mcFinal ← LeanIn.Task.Async.ofIO multiConnSumRef.get
              let _ ← noteFailures failRef
                ((if msFinal == 12 then []
                  else [s!"CF24 multi stream WINDOW_UPDATE total {msFinal}, expected 12"])
                 ++ (if mcFinal == 12 then []
                     else [s!"CF24 multi connection WINDOW_UPDATE total {mcFinal}, expected 12"]))
          -- (b) /split-header: frame split inside 9-octet header.
          let openSplitH ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/split-header") .duplex
          match openSplitH with
          | .error failure =>
              noteFailures failRef [s!"CF24 /split-header open failed: {reprStr failure}"]
          | .ok hSplitH => do
              let startedH ← LeanIn.Task.Async.ofIO Signal.new
              let doneH ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
              let nextH ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedH clientPush)
                let res ← TransportLeanin.Client.StreamHandle.next? hSplitH
                LeanIn.Task.Async.ofIO (doneH.set true)
                pure res)
              let _ ← Signal.await startedH
              let _ ← Signal.await splitHeaderFirst
              yieldRounds 32
              let doneEarlyH ← LeanIn.Task.Async.ofIO doneH.get
              let _ ← noteFailures failRef
                (if !doneEarlyH then []
                 else ["CF24 split-header produced an event before the frame completed"])
              LeanIn.Task.Async.ofIO (peer.release splitHeaderGate)
              let outH1 ← LeanIn.Task.Async.await nextH
              let _ ← noteFailures failRef
                (expectStreamPiece "CF24 split-header piece" "HEADSPLIT" outH1)
              let outH2 ← TransportLeanin.Client.StreamHandle.next? hSplitH
              let _ ← noteFailures failRef
                (expectStreamPiece "CF24 split-header tail piece" "TAIL" outH2)
              let outHEnd ← TransportLeanin.Client.StreamHandle.next? hSplitH
              let _ ← noteFailures failRef
                (expectStreamNextNone "CF24 split-header end" outHEnd)
              let awaitH ← TransportLeanin.Client.StreamHandle.await hSplitH
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF24 split-header await" 200 "HEADSPLITTAIL"
                  [("x-peer", "split-header")] awaitH)
          -- (c) /split-payload: frame split inside payload.
          let openSplitP ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/split-payload") .duplex
          match openSplitP with
          | .error failure =>
              noteFailures failRef [s!"CF24 /split-payload open failed: {reprStr failure}"]
          | .ok hSplitP => do
              let startedP ← LeanIn.Task.Async.ofIO Signal.new
              let doneP ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
              let nextP ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedP clientPush)
                let res ← TransportLeanin.Client.StreamHandle.next? hSplitP
                LeanIn.Task.Async.ofIO (doneP.set true)
                pure res)
              let _ ← Signal.await startedP
              let _ ← Signal.await splitPayloadFirst
              yieldRounds 32
              let doneEarlyP ← LeanIn.Task.Async.ofIO doneP.get
              let _ ← noteFailures failRef
                (if !doneEarlyP then []
                 else ["CF24 split-payload produced an event before the frame completed"])
              LeanIn.Task.Async.ofIO (peer.release splitPayloadGate)
              let outP1 ← LeanIn.Task.Async.await nextP
              let _ ← noteFailures failRef
                (expectStreamPiece "CF24 split-payload piece" "PAYLOAD" outP1)
              let outP2 ← TransportLeanin.Client.StreamHandle.next? hSplitP
              let _ ← noteFailures failRef
                (expectStreamPiece "CF24 split-payload tail piece" "TAIL2" outP2)
              let outPEnd ← TransportLeanin.Client.StreamHandle.next? hSplitP
              let _ ← noteFailures failRef
                (expectStreamNextNone "CF24 split-payload end" outPEnd)
              let awaitP ← TransportLeanin.Client.StreamHandle.await hSplitP
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF24 split-payload await" 200 "PAYLOADTAIL2"
                  [("x-peer", "split-payload")] awaitP)
          -- (d) two concurrent interleaved streams on the same connection.
          let openA ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/inter-a") .duplex
          match openA with
          | .error failure =>
              noteFailures failRef [s!"CF24 /inter-a open failed: {reprStr failure}"]
          | .ok hA => do
              let openB ← TransportLeanin.Client.Standalone.openStream s
                (getRequest port "/inter-b") .duplex
              match openB with
              | .error failure =>
                  noteFailures failRef [s!"CF24 /inter-b open failed: {reprStr failure}"]
              | .ok hB => do
                  let _ ← Signal.await interSent
                  let a1 ← TransportLeanin.Client.StreamHandle.next? hA
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave A1" "a1" a1)
                  let b1 ← TransportLeanin.Client.StreamHandle.next? hB
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave B1" "b1" b1)
                  let a2 ← TransportLeanin.Client.StreamHandle.next? hA
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave A2" "a2" a2)
                  let b2 ← TransportLeanin.Client.StreamHandle.next? hB
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave B2" "b2" b2)
                  let a3 ← TransportLeanin.Client.StreamHandle.next? hA
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave A3" "a3" a3)
                  let b3 ← TransportLeanin.Client.StreamHandle.next? hB
                  let _ ← noteFailures failRef
                    (expectStreamPiece "CF24 interleave B3" "b3" b3)
                  let aEnd ← TransportLeanin.Client.StreamHandle.next? hA
                  let _ ← noteFailures failRef
                    (expectStreamNextNone "CF24 interleave A end" aEnd)
                  let bEnd ← TransportLeanin.Client.StreamHandle.next? hB
                  let _ ← noteFailures failRef
                    (expectStreamNextNone "CF24 interleave B end" bEnd)
                  let awaitA ← TransportLeanin.Client.StreamHandle.await hA
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CF24 interleave await A" 200 "a1a2a3"
                      [("x-peer", "inter-a")] awaitA)
                  let awaitB ← TransportLeanin.Client.StreamHandle.await hB
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CF24 interleave await B" 200 "b1b2b3"
                      [("x-peer", "inter-b")] awaitB)
                  let framesInter ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let idA ← TransportLeanin.Client.StreamHandle.streamId? hA
                  let idB ← TransportLeanin.Client.StreamHandle.streamId? hB
                  let _ ← noteFailures failRef
                    ((match idA with
                      | .ok (some id) =>
                          if headerStreamIdForPath? framesInter "/inter-a" == some id then []
                          else [s!"CF24 inter-a streamId? {id} does not match peer HEADERS id"]
                      | .ok none => ["CF24 inter-a streamId? returned none"]
                      | .error failure => [s!"CF24 inter-a streamId? failed: {reprStr failure}"])
                     ++ (match idB with
                      | .ok (some id) =>
                          if headerStreamIdForPath? framesInter "/inter-b" == some id then []
                          else [s!"CF24 inter-b streamId? {id} does not match peer HEADERS id"]
                      | .ok none => ["CF24 inter-b streamId? returned none"]
                      | .error failure => [s!"CF24 inter-b streamId? failed: {reprStr failure}"]))
          -- (e) await-only control.
          let openAwait ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/await-only") .awaitOnly
          match openAwait with
          | .error failure =>
              noteFailures failRef [s!"CF24 /await-only open failed: {reprStr failure}"]
          | .ok hAwait => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamId? hAwait
              let nextOut ← TransportLeanin.Client.StreamHandle.next? hAwait
              let awaitOut ← TransportLeanin.Client.StreamHandle.await hAwait
              let framesAwait ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                ((expectStreamNextNone "CF24 await-only next?" nextOut)
                 ++ (expectH2StreamResponse "CF24 await-only await" 200 "await-only-body"
                      [("x-peer", "await")] awaitOut)
                 ++ (match idOut with
                      | .ok (some id) =>
                          if headerStreamIdForPath? framesAwait "/await-only" == some id then []
                          else [s!"CF24 await-only streamId? {id} does not match peer HEADERS id"]
                      | .ok none => ["CF24 await-only streamId? returned none"]
                      | .error failure => [s!"CF24 await-only streamId? failed: {reprStr failure}"]))
          -- (f) buffered run control.
          let bufferedOut ← TransportLeanin.Client.Standalone.run s
            (getRequest port "/buffered-run")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF24 buffered run" 200 "buffered-run"
              [("x-peer", "buffered")] bufferedOut)
          -- (g) body-source fallback upload.
          let (uploadSource, uploadOpensRef, uploadPullsRef) ← LeanIn.Task.Async.ofIO
            (countingBodySource #["abc".toUTF8, "def".toUTF8])
          let uploadOut ← TransportLeanin.Client.Standalone.run s
            (makeRequest .post port "/body-upload" #[] ByteArray.empty (some uploadSource))
          let _ ← noteFailures failRef
            (expectH2Outcome "CF24 standalone body upload" 200 "uploaded"
              [("x-peer", "upload")] uploadOut)
          let uploadOpens ← LeanIn.Task.Async.ofIO uploadOpensRef.get
          let uploadPulls ← LeanIn.Task.Async.ofIO uploadPullsRef.get
          let _ ← noteFailures failRef
            ((if uploadOpens == 1 then []
              else [s!"CF24 standalone upload opens {uploadOpens}, expected 1"])
             ++ (if uploadPulls == 3 then []
                 else [s!"CF24 standalone upload pulls {uploadPulls}, expected 3"]))
          let closeS ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeS with
             | .ok none => []
             | .ok (some err) => [s!"CF24 standalone close some error {reprStr err}"]
             | .error err => [s!"CF24 standalone close failed: {reprStr err}"])
          -- (h) Client path controls.
          let cfgClient := makeClientConfig (.http2) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfgClient controls) with
          | .error err =>
              noteFailures failRef [s!"CF24 Client.new failed: {reprStr err}"]
          | .ok client => do
              let openC ← TransportLeanin.Client.Client.openStream client
                (getRequest port "/client-multi") .subscription
              match openC with
              | .error failure =>
                  noteFailures failRef [s!"CF24 /client-multi open failed: {reprStr failure}"]
              | .ok cHandle => do
                  let c1 ← TransportLeanin.Client.StreamHandle.next? cHandle
                  let _ ← noteFailures failRef
                    (expectStreamMessage "CF24 client multi next1" "cm1" c1)
                  let c2 ← TransportLeanin.Client.StreamHandle.next? cHandle
                  let _ ← noteFailures failRef
                    (expectStreamMessage "CF24 client multi next2" "cm2" c2)
                  let c3 ← TransportLeanin.Client.StreamHandle.next? cHandle
                  let _ ← noteFailures failRef
                    (expectStreamMessage "CF24 client multi next3" "cm3" c3)
                  let cEnd ← TransportLeanin.Client.StreamHandle.next? cHandle
                  let _ ← noteFailures failRef
                    (expectStreamNextNone "CF24 client multi end" cEnd)
                  let cAwait ← TransportLeanin.Client.StreamHandle.await cHandle
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CF24 client multi await" 200 "cm1cm2cm3"
                      [("x-peer", "client-multi")] cAwait)
              let cRun ← TransportLeanin.Client.Client.run client
                (getRequest port "/client-run")
              let _ ← noteFailures failRef
                (expectH2Outcome "CF24 client buffered run" 200 "client-run"
                  [("x-peer", "client-run")] cRun)
              let (cSource, cOpensRef, cPullsRef) ← LeanIn.Task.Async.ofIO
                (countingBodySource #["cli".toUTF8])
              let cUpload ← TransportLeanin.Client.Client.run client
                (makeRequest .post port "/client-upload" #[] ByteArray.empty (some cSource))
              let _ ← noteFailures failRef
                (expectH2Outcome "CF24 client body upload" 200 "client-uploaded"
                  [("x-peer", "client-upload")] cUpload)
              let cOpens ← LeanIn.Task.Async.ofIO cOpensRef.get
              let cPulls ← LeanIn.Task.Async.ofIO cPullsRef.get
              let _ ← noteFailures failRef
                ((if cOpens == 1 then []
                  else [s!"CF24 client upload opens {cOpens}, expected 1"])
                 ++ (if cPulls == 2 then []
                     else [s!"CF24 client upload pulls {cPulls}, expected 2"]))
              let closeClient ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                (match closeClient with
                 | none => []
                 | some err => [s!"CF24 client close returned {reprStr err}"])
              let _ ← peer.awaitCloses 2
    let driverResult? ←
      try
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        pure (some (← failRef.atomically do pure (← get)))
      catch error => pure (some [s!"CF24 driver threw: {error}"])
    let driverFailures := driverResult?.getD []
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let headers0 := headersForConn frames 0
    let headers1 := headersForConn frames 1
    let expected0 := ["/multi", "/split-header", "/split-payload", "/inter-a",
      "/inter-b", "/await-only", "/buffered-run", "/body-upload"]
    let expected1 := ["/client-multi", "/client-run", "/client-upload"]
    let wireBodyless :=
      (expected0.filter (fun path => path != "/body-upload")).flatMap fun path =>
        h2BodylessRequestsWireFailures s!"CF24 {path}" frames 0 path "GET" 1
      ++ (expected1.filter (fun path => path != "/client-upload")).flatMap fun path =>
        h2BodylessRequestsWireFailures s!"CF24 {path}" frames 1 path "GET" 1
    let wireUploads :=
      h2BodyRequestWireFailures "CF24 standalone upload" frames 0 "/body-upload"
        "6" "POST" "abcdef"
      ++ h2BodyRequestWireFailures "CF24 client upload" frames 1 "/client-upload"
        "3" "POST" "cli"
    let checks :=
      (if accepts == 2 then []
       else [s!"CF24 expected 2 accepted connections, got {accepts}"])
      ++ (if closes.contains 0 && closes.contains 1 then []
          else [s!"CF24 expected closes of connections 0 and 1, got {reprStr closes.toList}"])
      ++ (if headers0.map (·.path?) == expected0.map some then []
          else [s!"CF24 conn0 HEADERS order expected {reprStr expected0}, got {reprStr (headers0.map h2RecordText)}"])
      ++ (if headers0.map (·.streamId) == [1, 3, 5, 7, 9, 11, 13, 15] then []
          else [s!"CF24 conn0 stream ids expected 1..15 odd, got {reprStr (headers0.map (·.streamId))}"])
      ++ (if headers1.map (·.path?) == expected1.map some then []
          else [s!"CF24 conn1 HEADERS order expected {reprStr expected1}, got {reprStr (headers1.map h2RecordText)}"])
      ++ (if headers1.map (·.streamId) == [1, 3, 5] then []
          else [s!"CF24 conn1 stream ids expected 1,3,5, got {reprStr (headers1.map (·.streamId))}"])
      ++ wireBodyless ++ wireUploads
    pure (driverFailures ++ checks)

/-! ## Row CF25 - h2 stream failure, buffered-frame, queueing and cancellation controls -/

def runCF25 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let goPendingReady ← Signal.new
  let goPendingGate ← Gate.new
  let goBufferedReady ← Signal.new
  let goBufferedGate ← Gate.new
  let goBufferedIdRef ← IO.mkRef (none : Option UInt32)
  let goPendingIdRef ← IO.mkRef (none : Option UInt32)
  let rstIdRef ← IO.mkRef (none : Option UInt32)
  let lossIdRef ← IO.mkRef (none : Option UInt32)
  let failUploadsRef ← IO.mkRef ([] : List CF19Upload)
  let failBehavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/go-buffered" => do
          ioAsync (goBufferedIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "go-buffered")] false "200"
          let _ ← ctx.sendData frame.streamId "b1".toUTF8 false
          let _ ← ctx.sendData frame.streamId "b2".toUTF8 false
          ioAsync (Signal.resolve goBufferedReady clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await goBufferedGate)
          let _ ← ctx.sendPing "gobuf001".toUTF8
          pure true
      | "HEADERS", some "/go-pending" => do
          ioAsync (goPendingIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "go-pending")] false "200"
          ioAsync (Signal.resolve goPendingReady clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await goPendingGate)
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/rst-buffered" => do
          ioAsync (rstIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "rst-buffered")] false "200"
          let _ ← ctx.sendData frame.streamId "r1".toUTF8 false
          let _ ← ctx.sendData frame.streamId "r2".toUTF8 false
          let _ ← ctx.sendPing "rstfail1".toUTF8
          pure true
      | "HEADERS", some "/loss-buffered" => do
          ioAsync (lossIdRef.set (some frame.streamId))
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "loss-buffered")] false "200"
          let _ ← ctx.sendData frame.streamId "l1".toUTF8 false
          let _ ← ctx.sendData frame.streamId "l2".toUTF8 false
          let _ ← ctx.sendPing "lossfal1".toUTF8
          pure true
      | "HEADERS", some "/after-rst" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "after-rst")] false "200"
          let _ ← ctx.sendData frame.streamId "after-rst-body".toUTF8 true
          pure true
      | "HEADERS", some "/after-loss" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "after-loss")] false "200"
          let _ ← ctx.sendData frame.streamId "after-loss-body".toUTF8 true
          pure true
      | "HEADERS", some "/fresh-await" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "fresh-await")] false "200"
          let _ ← ctx.sendData frame.streamId "fresh-await-body".toUTF8 true
          pure true
      | "HEADERS", some "/fresh-run" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "fresh-run")] false "200"
          let _ ← ctx.sendData frame.streamId "fresh-run-body".toUTF8 true
          pure true
      | "HEADERS", some "/fresh-upload" => do
          let entries ← ioAsync failUploadsRef.get
          ioAsync (failUploadsRef.set
            (entries ++ [{ connId := ctx.connId, streamId := frame.streamId, path := "/fresh-upload" }]))
          pure true
      | "DATA", _ => do
          let entries ← ioAsync failUploadsRef.get
          match entries.find? (fun entry =>
              entry.connId == ctx.connId && entry.streamId == frame.streamId) with
          | some entry =>
              if record.endStream && entry.path == "/fresh-upload" then do
                let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "fresh-upload")] false "200"
                let _ ← ctx.sendData frame.streamId "fresh-upload-body".toUTF8 true
                pure true
              else pure true
          | none => pure true
      | "PING_ACK", _ => do
          if record.payload == "gobuf001".toUTF8 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else if record.payload == "rstfail1".toUTF8 then do
            let id? ← ioAsync rstIdRef.get
            match id? with
            | some id => do
                let _ ← ctx.sendRstStream id 8
                pure true
            | none => pure true
          else if record.payload == "lossfal1".toUTF8 then
            pure false
          else pure true
      | "HEADERS", some _ => do
          let _ ← ctx.sendResponse frame.streamId "unexpected".toUTF8
          pure true
      | _, _ => pure true }
  let qGate ← Gate.new
  let qFirstSeen ← Signal.new
  let qFirstSent ← Signal.new
  let queueBehavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/q-first" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "q-first")] false "200"
          let _ ← ctx.sendData frame.streamId "q1".toUTF8 false
          ioAsync (Signal.resolve qFirstSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await qGate)
          let _ ← ctx.sendData frame.streamId "q1b".toUTF8 true
          ioAsync (Signal.resolve qFirstSent clientPush)
          pure true
      | "HEADERS", some "/q-second" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "q-second")] false "200"
          let _ ← ctx.sendData frame.streamId "q2".toUTF8 true
          pure true
      | "HEADERS", some _ => do
          let _ ← ctx.sendResponse frame.streamId "unexpected".toUTF8
          pure true
      | _, _ => pure true }
  match ← startH2PeerList clientPush [failBehavior, queueBehavior] with
  | .error detail =>
      finishRow "CF25-fastpath-h2-stream-failures"
        [s!"CF25 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerFail, peerQueue] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            let cfgFail ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerFail.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            let openS (label : String) :
                LeanIn.Task.Async (Option TransportLeanin.Client.Standalone) := do
              match ← TransportLeanin.Client.Standalone.new e cfgFail controls with
              | .error err => do
                  noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
                  pure none
              | .ok s => pure (some s)
            let closeS (label : String) (s : TransportLeanin.Client.Standalone) :
                LeanIn.Task.Async Unit := do
              let out ← TransportLeanin.Client.Standalone.close s
              noteFailures failRef
                (match out with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} close some error {reprStr err}"]
                 | .error err => [s!"{label} close failed: {reprStr err}"])
            -- (a) buffered unconsumed frames then GOAWAY last_stream_id 0.
            match ← openS "CF25 go-buffered" with
            | none => pure ()
            | some sGoBuffered => do
                match ← TransportLeanin.Client.Standalone.openStream sGoBuffered
                    (getRequest peerFail.port "/go-buffered") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF25 go-buffered open failed: {reprStr failure}"]
                | .ok hGoBuffered => do
                    let _ ← Signal.await goBufferedReady
                    let await1Started ← LeanIn.Task.Async.ofIO Signal.new
                    let await1Done ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
                    let await1Task ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve await1Started clientPush)
                      let res ← TransportLeanin.Client.StreamHandle.await hGoBuffered
                      LeanIn.Task.Async.ofIO (await1Done.set true)
                      pure res)
                    let await2Started ← LeanIn.Task.Async.ofIO Signal.new
                    let await2Done ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
                    let await2Task ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve await2Started clientPush)
                      let res ← TransportLeanin.Client.StreamHandle.await hGoBuffered
                      LeanIn.Task.Async.ofIO (await2Done.set true)
                      pure res)
                    let _ ← Signal.await await1Started
                    let _ ← Signal.await await2Started
                    yieldRounds 32
                    let d1 ← LeanIn.Task.Async.ofIO await1Done.get
                    let d2 ← LeanIn.Task.Async.ofIO await2Done.get
                    let _ ← noteFailures failRef
                      (if !d1 && !d2 then []
                       else [s!"CF25 go-buffered awaiters settled before peer failure: d1={d1} d2={d2}"])
                    LeanIn.Task.Async.ofIO (peerFail.release goBufferedGate)
                    let awaitOut1 ← LeanIn.Task.Async.await await1Task
                    let awaitOut2 ← LeanIn.Task.Async.await await2Task
                    let _ ← noteFailures failRef
                      ((expectStreamFailure "CF25 go-buffered await1" (isGoAwayUnprocessedStream 0)
                          ".stream (.transport (.goAwayUnprocessed 0))" awaitOut1)
                       ++ (expectStreamFailure "CF25 go-buffered await2" (isGoAwayUnprocessedStream 0)
                          ".stream (.transport (.goAwayUnprocessed 0))" awaitOut2))
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? hGoBuffered
                    let _ ← noteFailures failRef
                      (expectStreamNextNone "CF25 go-buffered post-failure next?" nextOut)
                    let awaitAgain ← TransportLeanin.Client.StreamHandle.await hGoBuffered
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF25 go-buffered repeated await" (isGoAwayUnprocessedStream 0)
                        ".stream (.transport (.goAwayUnprocessed 0))" awaitAgain)
                closeS "CF25 go-buffered" sGoBuffered
            -- (b) pending pull waiters and awaiters before GOAWAY.
            match ← openS "CF25 go-pending" with
            | none => pure ()
            | some sGoPending => do
                match ← TransportLeanin.Client.Standalone.openStream sGoPending
                    (getRequest peerFail.port "/go-pending") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF25 go-pending open failed: {reprStr failure}"]
                | .ok hGoPending => do
                    let _ ← Signal.await goPendingReady
                    let nextStarted ← LeanIn.Task.Async.ofIO Signal.new
                    let nextDone ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
                    let nextTask ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve nextStarted clientPush)
                      let res ← TransportLeanin.Client.StreamHandle.next? hGoPending
                      LeanIn.Task.Async.ofIO (nextDone.set true)
                      pure res)
                    let _ ← Signal.await nextStarted
                    yieldRounds 32
                    let nd ← LeanIn.Task.Async.ofIO nextDone.get
                    let _ ← noteFailures failRef
                      (if !nd then []
                       else ["CF25 go-pending pending pull waiter settled before peer failure"])
                    LeanIn.Task.Async.ofIO (peerFail.release goPendingGate)
                    let nextOut ← LeanIn.Task.Async.await nextTask
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await hGoPending
                    let _ ← noteFailures failRef
                      ((expectStreamNextNone "CF25 go-pending pending next?" nextOut)
                       ++ (expectStreamFailure "CF25 go-pending await after failure"
                            (isGoAwayUnprocessedStream 0)
                            ".stream (.transport (.goAwayUnprocessed 0))" awaitOut))
                    let nextAgain ← TransportLeanin.Client.StreamHandle.next? hGoPending
                    let _ ← noteFailures failRef
                      (expectStreamNextNone "CF25 go-pending repeated next?" nextAgain)
                closeS "CF25 go-pending" sGoPending
            -- (c) buffered frames then RST_STREAM code 8 on one stream; connection stays healthy.
            match ← openS "CF25 rst-buffered" with
            | none => pure ()
            | some sRst => do
                match ← TransportLeanin.Client.Standalone.openStream sRst
                    (getRequest peerFail.port "/rst-buffered") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF25 rst-buffered open failed: {reprStr failure}"]
                | .ok hRst => do
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await hRst
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF25 rst-buffered await" (isResetStream 8)
                        ".stream (.transport (.streamProtocol (.reset 8)))" awaitOut)
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? hRst
                    let _ ← noteFailures failRef
                      (expectStreamNextNone "CF25 rst-buffered post-failure next?" nextOut)
                match ← TransportLeanin.Client.Standalone.openStream sRst
                    (getRequest peerFail.port "/after-rst") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF25 after-rst open failed: {reprStr failure}"]
                | .ok hAfterRst => do
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? hAfterRst
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await hAfterRst
                    let _ ← noteFailures failRef
                      ((expectStreamNextNone "CF25 after-rst next?" nextOut)
                       ++ (expectH2StreamResponse "CF25 after-rst await" 200 "after-rst-body"
                            [("x-peer", "after-rst")] awaitOut))
                closeS "CF25 rst-buffered" sRst
            -- (d) buffered frames then peer connection close/loss; replacement on same standalone.
            match ← openS "CF25 loss-buffered" with
            | none => pure ()
            | some sLoss => do
                match ← TransportLeanin.Client.Standalone.openStream sLoss
                    (getRequest peerFail.port "/loss-buffered") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF25 loss-buffered open failed: {reprStr failure}"]
                | .ok hLoss => do
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await hLoss
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF25 loss-buffered await" isConnectionLostStream
                        ".stream (.transport (.connectionLost _))" awaitOut)
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? hLoss
                    let _ ← noteFailures failRef
                      (expectStreamNextNone "CF25 loss-buffered post-failure next?" nextOut)
                let afterLossOut ← TransportLeanin.Client.Standalone.run sLoss
                  (getRequest peerFail.port "/after-loss")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF25 after-loss replacement" 200 "after-loss-body"
                    [("x-peer", "after-loss")] afterLossOut)
                closeS "CF25 loss-buffered" sLoss
            -- (e) healthy fresh connection controls.
            match ← openS "CF25 fresh" with
            | none => pure ()
            | some sFresh => do
                match ← TransportLeanin.Client.Standalone.openStream sFresh
                    (getRequest peerFail.port "/fresh-await") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF25 fresh-await open failed: {reprStr failure}"]
                | .ok hFreshAwait => do
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? hFreshAwait
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await hFreshAwait
                    let _ ← noteFailures failRef
                      ((expectStreamNextNone "CF25 fresh-await next?" nextOut)
                       ++ (expectH2StreamResponse "CF25 fresh-await await" 200 "fresh-await-body"
                            [("x-peer", "fresh-await")] awaitOut))
                let freshRun ← TransportLeanin.Client.Standalone.run sFresh
                  (getRequest peerFail.port "/fresh-run")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF25 fresh-run" 200 "fresh-run-body"
                    [("x-peer", "fresh-run")] freshRun)
                let (freshSource, freshOpensRef, freshPullsRef) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["ab".toUTF8, "cd".toUTF8])
                let freshUpload ← TransportLeanin.Client.Standalone.run sFresh
                  (makeRequest .post peerFail.port "/fresh-upload" #[] ByteArray.empty
                    (some freshSource))
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF25 fresh-upload" 200 "fresh-upload-body"
                    [("x-peer", "fresh-upload")] freshUpload)
                let freshOpens ← LeanIn.Task.Async.ofIO freshOpensRef.get
                let freshPulls ← LeanIn.Task.Async.ofIO freshPullsRef.get
                let _ ← noteFailures failRef
                  ((if freshOpens == 1 then []
                    else [s!"CF25 fresh upload opens {freshOpens}, expected 1"])
                   ++ (if freshPulls == 3 then []
                       else [s!"CF25 fresh upload pulls {freshPulls}, expected 3"]))
                closeS "CF25 fresh" sFresh
            let _ ← peerFail.awaitCloses 6
            -- (f) MAX_CONCURRENT_STREAMS=1 queueing with a pending pull waiter.
            let cfgQueue ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerQueue.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgQueue controls with
            | .error err =>
                noteFailures failRef [s!"CF25 queue Standalone.new failed: {reprStr err}"]
            | .ok sQueue => do
                match ← TransportLeanin.Client.Standalone.openStream sQueue
                    (getRequest peerQueue.port "/q-first") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF25 /q-first open failed: {reprStr failure}"]
                | .ok qFirst => do
                    let _ ← Signal.await qFirstSeen
                    let q1 ← TransportLeanin.Client.StreamHandle.next? qFirst
                    let _ ← noteFailures failRef
                      (expectStreamPiece "CF25 q-first first piece" "q1" q1)
                    match ← TransportLeanin.Client.Standalone.openStream sQueue
                        (getRequest peerQueue.port "/q-second") .duplex with
                    | .error failure =>
                        noteFailures failRef [s!"CF25 /q-second open failed: {reprStr failure}"]
                    | .ok qSecond => do
                        let framesQueued ← LeanIn.Task.Async.ofIO (peerQueue.framesSnapshot)
                        let _ ← noteFailures failRef
                          (if headerPathsOf framesQueued == ["/q-first"] then []
                           else [s!"CF25 queue expected only /q-first HEADERS before release, got {reprStr (headerPathsOf framesQueued)}"])
                        let q2Started ← LeanIn.Task.Async.ofIO Signal.new
                        let q2Done ← LeanIn.Task.Async.ofIO (IO.mkRef (false : Bool))
                        let q2Task ← LeanIn.Task.Async.spawn (do
                          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve q2Started clientPush)
                          let res ← TransportLeanin.Client.StreamHandle.next? qSecond
                          LeanIn.Task.Async.ofIO (q2Done.set true)
                          pure res)
                        let _ ← Signal.await q2Started
                        yieldRounds 32
                        let q2Early ← LeanIn.Task.Async.ofIO q2Done.get
                        let _ ← noteFailures failRef
                          (if !q2Early then []
                           else ["CF25 queued stream pending next? settled before admission"])
                        LeanIn.Task.Async.ofIO (peerQueue.release qGate)
                        let _ ← Signal.await qFirstSent
                        let q1b ← TransportLeanin.Client.StreamHandle.next? qFirst
                        let _ ← noteFailures failRef
                          (expectStreamPiece "CF25 q-first second piece" "q1b" q1b)
                        let q1End ← TransportLeanin.Client.StreamHandle.next? qFirst
                        let _ ← noteFailures failRef
                          (expectStreamNextNone "CF25 q-first end" q1End)
                        let q1Await ← TransportLeanin.Client.StreamHandle.await qFirst
                        let _ ← noteFailures failRef
                          (expectH2StreamResponse "CF25 q-first await" 200 "q1q1b"
                            [("x-peer", "q-first")] q1Await)
                        let q2Out ← LeanIn.Task.Async.await q2Task
                        let _ ← noteFailures failRef
                          (expectStreamPiece "CF25 q-second queued pending piece" "q2" q2Out)
                        let q2End ← TransportLeanin.Client.StreamHandle.next? qSecond
                        let _ ← noteFailures failRef
                          (expectStreamNextNone "CF25 q-second end" q2End)
                        let q2Await ← TransportLeanin.Client.StreamHandle.await qSecond
                        let _ ← noteFailures failRef
                          (expectH2StreamResponse "CF25 q-second await" 200 "q2"
                            [("x-peer", "q-second")] q2Await)
                let closeQueue ← TransportLeanin.Client.Standalone.close sQueue
                let _ ← noteFailures failRef
                  (match closeQueue with
                   | .ok none => []
                   | .ok (some err) => [s!"CF25 queue close some error {reprStr err}"]
                   | .error err => [s!"CF25 queue close failed: {reprStr err}"])
                let _ ← peerQueue.awaitCloses 1
          let driverResult? ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF25 driver threw: {error}"])
          let driverFailures := driverResult?.getD []
          let framesFail ← peerFail.framesSnapshot
          let eventsFail ← peerFail.eventsSnapshot
          let acceptsFail ← peerFail.acceptsCount
          let closesFail ← peerFail.closesSnapshot
          let framesQueue ← peerQueue.framesSnapshot
          let acceptsQueue ← peerQueue.acceptsCount
          let closesQueue ← peerQueue.closesSnapshot
          let connPaths (connId : Nat) : List (Option String) :=
            (headersForConn framesFail connId).map (·.path?)
          let expectedConn0 : List (Option String) := [some "/go-buffered"]
          let expectedConn1 : List (Option String) := [some "/go-pending"]
          let expectedConn2 : List (Option String) := [some "/rst-buffered", some "/after-rst"]
          let expectedConn3 : List (Option String) := [some "/loss-buffered"]
          let expectedConn4 : List (Option String) := [some "/after-loss"]
          let expectedConn5 : List (Option String) :=
            [some "/fresh-await", some "/fresh-run", some "/fresh-upload"]
          let wireBodyless :=
            h2BodylessRequestsWireFailures "CF25 go-buffered" framesFail 0 "/go-buffered" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 go-pending" framesFail 1 "/go-pending" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 rst-buffered" framesFail 2 "/rst-buffered" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 after-rst" framesFail 2 "/after-rst" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 loss-buffered" framesFail 3 "/loss-buffered" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 after-loss" framesFail 4 "/after-loss" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 fresh-await" framesFail 5 "/fresh-await" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 fresh-run" framesFail 5 "/fresh-run" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 q-first" framesQueue 0 "/q-first" "GET" 1
            ++ h2BodylessRequestsWireFailures "CF25 q-second" framesQueue 0 "/q-second" "GET" 1
          let wireUpload :=
            h2BodyRequestWireFailures "CF25 fresh-upload" framesFail 5 "/fresh-upload"
              "4" "POST" "abcd"
          let failFailure? ← peerFail.failureText?
          let queueFailure? ← peerQueue.failureText?
          let stopFailures ← stopH2PeerList peers
          let checks :=
            (if acceptsFail == 6 then []
             else [s!"CF25 peerFail expected 6 accepts, got {acceptsFail}"])
            ++ (if closesFail.contains 0 && closesFail.contains 1 && closesFail.contains 2
                  && closesFail.contains 3 && closesFail.contains 4 && closesFail.contains 5 then []
                else [s!"CF25 peerFail expected closes 0..5, got {reprStr closesFail.toList}"])
            ++ (if h2CloseEventsOk eventsFail 3 4 then []
                else [s!"CF25 loss replacement expected close 3 before accept 4, events {reprStr eventsFail.toList}"])
            ++ (if connPaths 0 == expectedConn0 then []
                else [s!"CF25 conn0 HEADERS expected {expectedConn0}, got {reprStr (connPaths 0)}"])
            ++ (if connPaths 1 == expectedConn1 then []
                else [s!"CF25 conn1 HEADERS expected {expectedConn1}, got {reprStr (connPaths 1)}"])
            ++ (if connPaths 2 == expectedConn2 then []
                else [s!"CF25 conn2 HEADERS expected {expectedConn2}, got {reprStr (connPaths 2)}"])
            ++ (if connPaths 3 == expectedConn3 then []
                else [s!"CF25 conn3 HEADERS expected {expectedConn3}, got {reprStr (connPaths 3)}"])
            ++ (if connPaths 4 == expectedConn4 then []
                else [s!"CF25 conn4 HEADERS expected {expectedConn4}, got {reprStr (connPaths 4)}"])
            ++ (if connPaths 5 == expectedConn5 then []
                else [s!"CF25 conn5 HEADERS expected {expectedConn5}, got {reprStr (connPaths 5)}"])
            ++ (if acceptsQueue == 1 then []
                else [s!"CF25 peerQueue expected 1 accept, got {acceptsQueue}"])
            ++ (if closesQueue.contains 0 then []
                else [s!"CF25 peerQueue expected close 0, got {reprStr closesQueue.toList}"])
            ++ (if headerPathsOf framesQueue == ["/q-first", "/q-second"] then []
                else [s!"CF25 queue HEADERS expected [/q-first,/q-second], got {reprStr (headerPathsOf framesQueue)}"])
            ++ (if (headersForConn framesQueue 0).map (·.streamId) == [1, 3] then []
                else [s!"CF25 queue stream ids expected [1,3], got {reprStr ((headersForConn framesQueue 0).map (·.streamId))}"])
            ++ wireBodyless ++ wireUpload
          finishRow "CF25-fastpath-h2-stream-failures"
            (driverFailures ++ checks
             ++ stopFailures.map (fun detail => s!"CF25 peer teardown failed: {detail}")
             ++ (match failFailure? with
                 | some detail => [s!"CF25 peerFail failure: {detail}"]
                 | none => [])
             ++ (match queueFailure? with
                 | some detail => [s!"CF25 peerQueue failure: {detail}"]
                 | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF25-fastpath-h2-stream-failures"
            (["CF25 expected two h2 peers"] ++ stopFailures)

/-! ## Process observation and lifecycle resource helpers -/

structure ProcSample where
  ticks : Nat
  rssKb : Nat

def readProcCpuTicks : IO Nat := do
  let text ← IO.FS.readFile "/proc/self/stat"
  let tail :=
    match (text.splitOn ")").reverse with
    | last :: _ => last
    | [] => ""
  let tokens := (tail.splitOn " ").filter fun token => !token.isEmpty
  let utime := (tokens[11]?).bind String.toNat? |>.getD 0
  let stime := (tokens[12]?).bind String.toNat? |>.getD 0
  pure (utime + stime)

def readProcRssKb : IO Nat := do
  let text ← IO.FS.readFile "/proc/self/status"
  match (text.splitOn "\n").find? (fun line => line.startsWith "VmRSS:") with
  | some line =>
      match line.splitOn ":" with
      | _ :: value :: _ =>
          match (value.trimAscii.toString.splitOn " ").filter
              (fun token => !token.isEmpty) with
          | token :: _ => pure (token.toNat?.getD 0)
          | [] => pure 0
      | _ => pure 0
  | none => pure 0

def sampleProcAsync : LeanIn.Task.Async ProcSample := do
  let ticks ← LeanIn.Task.Async.ofIO readProcCpuTicks
  let rssKb ← LeanIn.Task.Async.ofIO readProcRssKb
  pure { ticks := ticks, rssKb := rssKb }

partial def repeatCyclesFrom (i count : Nat)
    (step : Nat → LeanIn.Task.Async Unit) : LeanIn.Task.Async Unit := do
  if i < count then do
    step i
    repeatCyclesFrom (i + 1) count step

structure SegmentSample where
  count : Nat
  ticks : Nat
  rssAfterKb : Nat

def SegmentSample.render (segment : SegmentSample) : String :=
  s!"n={segment.count},ticks={segment.ticks},rssKiB={segment.rssAfterKb}"

def measureSegmentAsync (count : Nat)
    (step : Nat → LeanIn.Task.Async Unit) : LeanIn.Task.Async SegmentSample := do
  let before ← sampleProcAsync
  repeatCyclesFrom 0 count step
  let after ← sampleProcAsync
  pure { count := count, ticks := after.ticks - before.ticks, rssAfterKb := after.rssKb }

def lastOf? {α : Type} : List α → Option α
  | [] => none
  | [only] => some only
  | _ :: rest => lastOf? rest

def pushSegment (ref : IO.Ref (List SegmentSample))
    (segment : SegmentSample) : IO Unit := do
  let current ← ref.get
  ref.set (current ++ [segment])

def c1CpuRatioNum : Nat := 3
def c1CpuRatioDen : Nat := 2
def c1RssDeltaKiB : Nat := 8192

def cpuRatioFailures (label : String) (firstCount lastCount firstTicks lastTicks : Nat) :
    List String :=
  if firstTicks == 0 then
    [s!"{label}: first segment measured 0 CPU ticks; observation is too coarse"]
  else if lastTicks * firstCount * c1CpuRatioDen <= c1CpuRatioNum * firstTicks * lastCount then []
  else
    [s!"{label}: last segment CPU {lastTicks} ticks/{lastCount} exceeds {c1CpuRatioNum}/{c1CpuRatioDen} of first {firstTicks} ticks/{firstCount}"]

def rssDeltaFailures (label : String) (firstRssKb lastRssKb : Nat) : List String :=
  if lastRssKb <= firstRssKb + c1RssDeltaKiB then []
  else
    [s!"{label}: last segment VmRSS {lastRssKb} KiB exceeds first {firstRssKb} KiB by more than {c1RssDeltaKiB} KiB"]

def segmentFailures (label : String) (segments : List SegmentSample) : List String :=
  match segments, lastOf? segments with
  | first :: _, some last =>
      cpuRatioFailures label first.count last.count first.ticks last.ticks
        ++ rssDeltaFailures label first.rssAfterKb last.rssAfterKb
  | _, _ => [s!"{label}: no measured segments were recorded"]

def renderSegments (label : String) (segments : List SegmentSample) : String :=
  s!"EVIDENCE {label} " ++
    String.intercalate " " (segments.map SegmentSample.render) ++
    s!" cpuRatioBound={c1CpuRatioNum}/{c1CpuRatioDen} rssDeltaKiBBound={c1RssDeltaKiB}"

def sameResponse (first second : Response) : Bool :=
  first.status.code == second.status.code && first.version == second.version
    && first.headers == second.headers && first.body == second.body

/-! ## Row CF26 - bounded h2 handle reuse and stale-token isolation -/

def runCF26 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let mixFirstRef ← IO.mkRef (none : Option (Nat × UInt32))
  let subIdRef ← IO.mkRef (none : Option UInt32)
  let afterMixSeen ← Signal.new
  let recordFramesRef ← IO.mkRef (true : Bool)
  let behavior : H2Behavior := {
    recordFramesRef := some recordFramesRef
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path =>
          if path == "/cf26/mix/first" then do
            ioAsync (mixFirstRef.set (some (ctx.connId, frame.streamId)))
            pure true
          else if path == "/cf26/mix/second" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            match ← ioAsync mixFirstRef.get with
            | some (connId, streamId) =>
                if connId == ctx.connId then do
                  let firstPath := "/cf26/mix/first"
                  let _ ← ctx.sendHeaders streamId #[("x-peer", firstPath)] false "200"
                  let _ ← ctx.sendData streamId firstPath.toUTF8 true
                  pure true
                else pure true
            | none => pure true
          else if path == "/cf26/live-cancel" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            pure true
          else if path == "/cf26/duplex" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "alpha".toUTF8 false
            let _ ← ctx.sendData frame.streamId "beta".toUTF8 true
            pure true
          else if path.startsWith "/cf26/c/duplex/" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "d1".toUTF8 false
            let _ ← ctx.sendData frame.streamId "d2".toUTF8 true
            pure true
          else if path == "/cf26/sub" then do
            ioAsync (subIdRef.set (some frame.streamId))
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "m1".toUTF8 false
            pure true
          else if path == "/cf26/after-mix" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            ioAsync (Signal.resolve afterMixSeen clientPush)
            pure true
          else do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
      | "DATA", _ => do
          match ← ioAsync subIdRef.get with
          | some subId =>
              if frame.streamId == subId && record.endStream then do
                ioAsync (subIdRef.set none)
                let _ ← ctx.sendData subId "m2".toUTF8 true
                pure true
              else pure true
          | none => pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF26-h2-handle-reuse" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let segmentsRef ← IO.mkRef ([] : List SegmentSample)
    let driver : LeanIn.Task.Async Unit := do
      let config ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16)
          (retry := { maxAttempts := 1 }))
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err => noteFailures failRef [s!"CF26 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          let bufA ← TransportLeanin.Client.Standalone.run s
            (getRequest port "/cf26/buf/a")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF26 buffered a" 200 "/cf26/buf/a"
              [("x-peer", "/cf26/buf/a")] bufA)
          let bufB ← TransportLeanin.Client.Standalone.run s
            (getRequest port "/cf26/buf/b")
          let _ ← noteFailures failRef
            (expectH2Outcome "CF26 buffered b" 200 "/cf26/buf/b"
              [("x-peer", "/cf26/buf/b")] bufB)
          let framesBuf ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let acceptsBuf ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            ((if acceptsBuf == 1 then []
              else [s!"CF26 expected one reused connection for buffered requests, got {acceptsBuf}"])
             ++ (if headerPathsOf framesBuf == ["/cf26/buf/a", "/cf26/buf/b"] then []
                 else [s!"CF26 buffered HEADERS mismatch: {reprStr (headerPathsOf framesBuf)}"]))
          -- Await-only handle: own response, cached repeated await, terminal operations.
          match ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cf26/await/a") .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CF26 await open failed: {reprStr failure}"]
          | .ok hAwait => do
              let next0 ← TransportLeanin.Client.StreamHandle.next? hAwait
              let _ ← noteFailures failRef
                (expectStreamNextNone "CF26 await next?" next0)
              let firstAwait ← TransportLeanin.Client.StreamHandle.await hAwait
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF26 await response" 200 "/cf26/await/a"
                  [("x-peer", "/cf26/await/a")] firstAwait)
              let secondAwait ← TransportLeanin.Client.StreamHandle.await hAwait
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF26 repeated await" 200 "/cf26/await/a"
                  [("x-peer", "/cf26/await/a")] secondAwait)
              let _ ← noteFailures failRef
                (match firstAwait, secondAwait with
                 | .ok first, .ok second =>
                     if sameResponse first second then []
                     else ["CF26 repeated await did not return the cached terminal response"]
                 | _, _ => [])
              let idOut ← TransportLeanin.Client.StreamHandle.streamId? hAwait
              let framesAwait ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match idOut with
                 | .ok (some id) =>
                     if headerStreamIdForPath? framesAwait "/cf26/await/a" == some id then []
                     else [s!"CF26 await streamId? {id} does not match peer HEADERS id"]
                 | .ok none => ["CF26 await streamId? returned none"]
                 | .error failure => [s!"CF26 await streamId? failed: {reprStr failure}"])
              let nextEnd ← TransportLeanin.Client.StreamHandle.next? hAwait
              let completeOut ← TransportLeanin.Client.StreamHandle.complete hAwait
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancel hAwait
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline hAwait
              let _ ← noteFailures failRef
                ((expectStreamNextNone "CF26 terminal next?" nextEnd)
                 ++ (expectStreamOkUnit "CF26 terminal complete" completeOut)
                 ++ (expectStreamOkUnit "CF26 terminal cancel" cancelOut)
                 ++ (expectStreamOkUnit "CF26 terminal deadline" deadlineOut))
          -- Mixed completion order and stale-token isolation across a reused slot.
          match ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cf26/mix/first") .awaitOnly,
            ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cf26/mix/second") .awaitOnly with
          | .ok mixFirst, .ok mixSecond => do
              let mixSecondAwait ← TransportLeanin.Client.StreamHandle.await mixSecond
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF26 mixed second await" 200 "/cf26/mix/second"
                  [("x-peer", "/cf26/mix/second")] mixSecondAwait)
              let mixFirstAwait ← TransportLeanin.Client.StreamHandle.await mixFirst
              let _ ← noteFailures failRef
                (expectH2StreamResponse "CF26 mixed first await" 200 "/cf26/mix/first"
                  [("x-peer", "/cf26/mix/first")] mixFirstAwait)
              let idFirst ← TransportLeanin.Client.StreamHandle.streamId? mixFirst
              let idSecond ← TransportLeanin.Client.StreamHandle.streamId? mixSecond
              let framesMix ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let firstId? := headerStreamIdForPath? framesMix "/cf26/mix/first"
              let secondId? := headerStreamIdForPath? framesMix "/cf26/mix/second"
              let _ ← noteFailures failRef
                ((match idFirst, firstId? with
                  | .ok (some id), some expected =>
                      if id == expected then [] else [s!"CF26 mixed first streamId? {id} != {expected}"]
                  | .ok none, _ => ["CF26 mixed first streamId? returned none"]
                  | .error failure, _ => [s!"CF26 mixed first streamId? failed: {reprStr failure}"]
                  | _, none => ["CF26 mixed first missing peer HEADERS id"])
                 ++ (match idSecond, secondId? with
                     | .ok (some id), some expected =>
                         if id == expected then [] else [s!"CF26 mixed second streamId? {id} != {expected}"]
                     | .ok none, _ => ["CF26 mixed second streamId? returned none"]
                     | .error failure, _ => [s!"CF26 mixed second streamId? failed: {reprStr failure}"]
                     | _, none => ["CF26 mixed second missing peer HEADERS id"]))
              match ← TransportLeanin.Client.Standalone.openStream s
                  (getRequest port "/cf26/after-mix") .awaitOnly with
              | .error failure =>
                  noteFailures failRef [s!"CF26 after-mix open failed: {reprStr failure}"]
              | .ok newHandle => do
                  let _ ← Signal.await afterMixSeen
                  let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let oldFirstCancel ← TransportLeanin.Client.StreamHandle.cancel mixFirst
                  let oldFirstComplete ← TransportLeanin.Client.StreamHandle.complete mixFirst
                  let oldFirstDeadline ← TransportLeanin.Client.StreamHandle.deadline mixFirst
                  let oldSecondCancel ← TransportLeanin.Client.StreamHandle.cancel mixSecond
                  let oldSecondComplete ← TransportLeanin.Client.StreamHandle.complete mixSecond
                  let oldSecondDeadline ← TransportLeanin.Client.StreamHandle.deadline mixSecond
                  let _ ← noteFailures failRef
                    ((expectStreamOkUnit "CF26 old first cancel" oldFirstCancel)
                     ++ (expectStreamOkUnit "CF26 old first complete" oldFirstComplete)
                     ++ (expectStreamOkUnit "CF26 old first deadline" oldFirstDeadline)
                     ++ (expectStreamOkUnit "CF26 old second cancel" oldSecondCancel)
                     ++ (expectStreamOkUnit "CF26 old second complete" oldSecondComplete)
                     ++ (expectStreamOkUnit "CF26 old second deadline" oldSecondDeadline))
                  let mixBarrier ← TransportLeanin.Client.Standalone.run s
                    (getRequest port "/cf26/mix-barrier")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CF26 mix barrier" 200 "/cf26/mix-barrier"
                      [("x-peer", "/cf26/mix-barrier")] mixBarrier)
                  let framesAfter ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let newId? := headerStreamIdForPath? framesAfter "/cf26/after-mix"
                  let barrierId? := headerStreamIdForPath? framesAfter "/cf26/mix-barrier"
                  let oldIds := [firstId?, secondId?].filterMap id
                  let newFrames := (framesAfter.toList.drop framesBefore.size).filter fun frame =>
                    match barrierId? with
                    | some bid => frame.streamId != bid
                    | none => true
                  let staleFrames := newFrames.filter fun frame =>
                    frame.direction == "client"
                      && (oldIds.contains frame.streamId
                        || (match newId? with | some id => frame.streamId == id | none => false))
                  let newAwait ← TransportLeanin.Client.StreamHandle.await newHandle
                  let _ ← noteFailures failRef
                    ((if newFrames.isEmpty then []
                      else [s!"CF26 old terminal handle ops emitted frames: {reprStr (newFrames.map h2RecordText)}"])
                     ++ (if staleFrames.isEmpty then []
                         else [s!"CF26 old terminal handle ops touched reused stream: {reprStr (staleFrames.map h2RecordText)}"])
                     ++ (expectH2StreamResponse "CF26 after-mix await" 200 "/cf26/after-mix"
                           [("x-peer", "/cf26/after-mix")] newAwait))
          | _, _ => noteFailures failRef ["CF26 mixed openStream failed"]
          -- Duplex handle.
          match ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cf26/duplex") .duplex with
          | .error failure =>
              noteFailures failRef [s!"CF26 duplex open failed: {reprStr failure}"]
          | .ok hDuplex => do
              let nd1 ← TransportLeanin.Client.StreamHandle.next? hDuplex
              let nd2 ← TransportLeanin.Client.StreamHandle.next? hDuplex
              let nd3 ← TransportLeanin.Client.StreamHandle.next? hDuplex
              let da1 ← TransportLeanin.Client.StreamHandle.await hDuplex
              let da2 ← TransportLeanin.Client.StreamHandle.await hDuplex
              let dupId ← TransportLeanin.Client.StreamHandle.streamId? hDuplex
              let framesDup ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                ((match nd1 with
                  | .ok (some (.piece (.data bytes))) =>
                      if bytes == "alpha".toUTF8 then [] else [s!"CF26 duplex first piece {describeBytes bytes}"]
                  | _ => ["CF26 duplex first next? was not piece alpha"])
                 ++ (match nd2 with
                     | .ok (some (.piece (.data bytes))) =>
                         if bytes == "beta".toUTF8 then [] else [s!"CF26 duplex second piece {describeBytes bytes}"]
                     | _ => ["CF26 duplex second next? was not piece beta"])
                 ++ (expectStreamNextNone "CF26 duplex end" nd3)
                 ++ (expectH2StreamResponse "CF26 duplex await" 200 "alphabeta"
                       [("x-peer", "/cf26/duplex")] da1)
                 ++ (match da1, da2 with
                     | .ok first, .ok second =>
                         if sameResponse first second then [] else ["CF26 duplex repeated await differed"]
                     | _, _ => [])
                 ++ (match dupId with
                     | .ok (some id) =>
                         if headerStreamIdForPath? framesDup "/cf26/duplex" == some id then []
                         else [s!"CF26 duplex streamId? {id} != peer HEADERS id"]
                     | .ok none => ["CF26 duplex streamId? returned none"]
                     | .error failure => [s!"CF26 duplex streamId? failed: {reprStr failure}"]))
          -- Subscription handle.
          let subSourceGate ← LeanIn.Task.Async.ofIO SourceGate.new
          let subRequest : Request := {
            method := .post
            url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/cf26/sub" }
            bodySource := some (gatedBodySource subSourceGate) }
          match ← TransportLeanin.Client.Standalone.openStream s
              subRequest .subscription with
          | .error failure =>
              noteFailures failRef [s!"CF26 subscription open failed: {reprStr failure}"]
          | .ok hSub => do
              let ns1 ← TransportLeanin.Client.StreamHandle.next? hSub
              let sc ← TransportLeanin.Client.StreamHandle.complete hSub
              LeanIn.Task.Async.ofIO subSourceGate.release
              let ns2 ← TransportLeanin.Client.StreamHandle.next? hSub
              let ns3 ← TransportLeanin.Client.StreamHandle.next? hSub
              let sa1 ← TransportLeanin.Client.StreamHandle.await hSub
              let sa2 ← TransportLeanin.Client.StreamHandle.await hSub
              let subId ← TransportLeanin.Client.StreamHandle.streamId? hSub
              let subCompleteEnd ← TransportLeanin.Client.StreamHandle.complete hSub
              let subCancelEnd ← TransportLeanin.Client.StreamHandle.cancel hSub
              let subDeadlineEnd ← TransportLeanin.Client.StreamHandle.deadline hSub
              let framesSub ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                ((match ns1 with
                  | .ok (some (.message bytes)) =>
                      if bytes == "m1".toUTF8 then [] else [s!"CF26 subscription first message {describeBytes bytes}"]
                  | _ => ["CF26 subscription first next? was not message m1"])
                 ++ (expectStreamOkUnit "CF26 subscription complete" sc)
                 ++ (match ns2 with
                     | .ok (some (.message bytes)) =>
                         if bytes == "m2".toUTF8 then [] else [s!"CF26 subscription second message {describeBytes bytes}"]
                     | _ => ["CF26 subscription second next? was not message m2"])
                 ++ (expectStreamNextNone "CF26 subscription end" ns3)
                 ++ (expectH2StreamResponse "CF26 subscription await" 200 "m1m2"
                       [("x-peer", "/cf26/sub")] sa1)
                 ++ (match sa1, sa2 with
                     | .ok first, .ok second =>
                         if sameResponse first second then [] else ["CF26 subscription repeated await differed"]
                     | _, _ => [])
                 ++ (match subId with
                     | .ok (some id) =>
                         (if headerStreamIdForPath? framesSub "/cf26/sub" == some id then []
                          else [s!"CF26 subscription streamId? {id} != peer HEADERS id"])
                         ++ (let endData := framesSub.toList.filter fun frame =>
                               frame.direction == "client" && frame.kind == "DATA"
                                 && frame.streamId == id && frame.endStream
                             if !endData.isEmpty then [] else ["CF26 subscription complete sent no DATA END_STREAM"])
                     | .ok none => ["CF26 subscription streamId? returned none"]
                     | .error failure => [s!"CF26 subscription streamId? failed: {reprStr failure}"])
                 ++ (expectStreamOkUnit "CF26 terminal subscription complete" subCompleteEnd)
                 ++ (expectStreamOkUnit "CF26 terminal subscription cancel" subCancelEnd)
                 ++ (expectStreamOkUnit "CF26 terminal subscription deadline" subDeadlineEnd))
          -- Live cancel positive control on the same frame detector.
          match ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/cf26/live-cancel") .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CF26 live-cancel open failed: {reprStr failure}"]
          | .ok hLive => do
              let cancelRes ← TransportLeanin.Client.StreamHandle.cancel hLive
              let awaitLive ← TransportLeanin.Client.StreamHandle.await hLive
              let _ ← noteFailures failRef
                ((expectStreamOkUnit "CF26 live cancel" cancelRes)
                 ++ (expectStreamFailure "CF26 live cancelled await" isStreamCancelled
                       ".stream .cancelled" awaitLive))
              let barrierOut ← TransportLeanin.Client.Standalone.run s
                (getRequest port "/cf26/barrier")
              let _ ← noteFailures failRef
                (expectH2Outcome "CF26 live-cancel barrier" 200 "/cf26/barrier"
                  [("x-peer", "/cf26/barrier")] barrierOut)
              let framesRst ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let liveId? := headerStreamIdForPath? framesRst "/cf26/live-cancel"
              let rstFrames := framesRst.toList.filter fun frame =>
                frame.direction == "client" && frame.kind == "RST_STREAM"
              let _ ← noteFailures failRef
                (match liveId? with
                 | some id =>
                     let targeted := rstFrames.filter (fun frame => frame.streamId == id)
                     if targeted.length == 1 && singleErrorCode? targeted == some 8 then []
                     else [s!"CF26 live cancel expected one RST_STREAM code 8 for stream {id}, got {reprStr (targeted.map h2RecordText)}"]
                 | none => ["CF26 peer did not record live-cancel HEADERS"])
          let closeSOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeSOut with
             | .ok none => []
             | .ok (some err) => [s!"CF26 first standalone close some error {reprStr err}"]
             | .error err => [s!"CF26 first standalone close failed: {reprStr err}"])
          -- Same-connection reclamation cycles over buffered, await-only and duplex handles.
          LeanIn.Task.Async.ofIO (recordFramesRef.set false)
          LeanIn.Task.Async.ofIO (peer.clearFrameRecords)
          match ← TransportLeanin.Client.Standalone.new e config controls with
          | .error err => noteFailures failRef [s!"CF26 cycle Standalone.new failed: {reprStr err}"]
          | .ok sCycle => do
              let cycleStep (i : Nat) : LeanIn.Task.Async Unit := do
                let bufPath := s!"/cf26/c/buf/{i}"
                let bufOut ← TransportLeanin.Client.Standalone.run sCycle
                  (getRequest port bufPath)
                noteFailures failRef
                  (expectH2Outcome s!"CF26 cycle buf {i}" 200 bufPath
                    [("x-peer", bufPath)] bufOut)
                let openPath := s!"/cf26/c/open/{i}"
                match ← TransportLeanin.Client.Standalone.openStream sCycle
                    (getRequest port openPath) .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF26 cycle open {i} failed: {reprStr failure}"]
                | .ok h => do
                    let n0 ← TransportLeanin.Client.StreamHandle.next? h
                    let a1 ← TransportLeanin.Client.StreamHandle.await h
                    let a2 ← TransportLeanin.Client.StreamHandle.await h
                    let c0 ← TransportLeanin.Client.StreamHandle.complete h
                    let c1 ← TransportLeanin.Client.StreamHandle.cancel h
                    let c2 ← TransportLeanin.Client.StreamHandle.deadline h
                    noteFailures failRef
                      ((expectStreamNextNone s!"CF26 cycle open next {i}" n0)
                       ++ (expectH2StreamResponse s!"CF26 cycle open await {i}" 200 openPath
                             [("x-peer", openPath)] a1)
                       ++ (match a1, a2 with
                           | .ok first, .ok second =>
                               if sameResponse first second then [] else [s!"CF26 cycle open cached await {i} differed"]
                           | _, _ => [])
                       ++ (expectStreamOkUnit s!"CF26 cycle complete {i}" c0)
                       ++ (expectStreamOkUnit s!"CF26 cycle cancel {i}" c1)
                       ++ (expectStreamOkUnit s!"CF26 cycle deadline {i}" c2))
                let dupPath := s!"/cf26/c/duplex/{i}"
                match ← TransportLeanin.Client.Standalone.openStream sCycle
                    (getRequest port dupPath) .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF26 cycle duplex {i} failed: {reprStr failure}"]
                | .ok h => do
                    let n1 ← TransportLeanin.Client.StreamHandle.next? h
                    let n2 ← TransportLeanin.Client.StreamHandle.next? h
                    let n3 ← TransportLeanin.Client.StreamHandle.next? h
                    let a ← TransportLeanin.Client.StreamHandle.await h
                    noteFailures failRef
                      ((match n1 with
                        | .ok (some (.piece (.data bytes))) =>
                            if bytes == "d1".toUTF8 then [] else [s!"CF26 cycle duplex n1 {i} {describeBytes bytes}"]
                        | _ => [s!"CF26 cycle duplex n1 {i} not piece d1"])
                       ++ (match n2 with
                           | .ok (some (.piece (.data bytes))) =>
                               if bytes == "d2".toUTF8 then [] else [s!"CF26 cycle duplex n2 {i} {describeBytes bytes}"]
                           | _ => [s!"CF26 cycle duplex n2 {i} not piece d2"])
                       ++ (expectStreamNextNone s!"CF26 cycle duplex end {i}" n3)
                       ++ (expectH2StreamResponse s!"CF26 cycle duplex await {i}" 200 "d1d2"
                             [("x-peer", dupPath)] a))
              let warmup := 150
              let segmentCount := 1400
              let segmentTotal := 3
              repeatCyclesFrom 0 warmup (fun i => do
                let _ ← TransportLeanin.Client.Standalone.run sCycle
                  (getRequest port s!"/cf26/c/buf/w{i}")
                pure ())
              repeatCyclesFrom 0 segmentTotal fun segIndex => do
                let segment ← measureSegmentAsync segmentCount
                  (fun j => cycleStep (warmup + segIndex * segmentCount + j))
                LeanIn.Task.Async.ofIO (pushSegment segmentsRef segment)
              let closeCycle ← TransportLeanin.Client.Standalone.close sCycle
              noteFailures failRef
                (match closeCycle with
                 | .ok none => []
                 | .ok (some err) => [s!"CF26 cycle close some error {reprStr err}"]
                 | .error err => [s!"CF26 cycle close failed: {reprStr err}"])
              let _ ← peer.awaitCloses 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let segments ← segmentsRef.get
    let _ ← IO.println (renderSegments "CF26-h2-handle-reuse" segments)
    let failures :=
      driverFailures ++ segmentFailures "CF26-h2-handle-reuse" segments
    pure failures

/-! ## Row CF27 - cancel/deadline, GOAWAY, connection loss and close lifecycle -/

def runCF27 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let lossPing := "loss2701"
  let drainPing := "drain270"
  let recordFramesRef ← IO.mkRef (true : Bool)
  let behavior : H2Behavior := {
    recordFramesRef := some recordFramesRef
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path =>
          if path == "/cf27/cancel-live" || path == "/cf27/deadline-live"
              || path.startsWith "/cf27/c/" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            pure true
          else if path == "/cf27/go-above" then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else if path == "/cf27/go-below" then do
            let _ ← ctx.sendGoAway frame.streamId 0
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
          else if path == "/cf27/loss-live" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendPing lossPing.toUTF8
            pure true
          else do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
      | "PING_ACK", _ =>
          if record.payload == lossPing.toUTF8 then pure false else pure true
      | _, _ => pure true }
  let closeActiveSeen ← Signal.new
  let closeActiveGate ← Gate.new
  let drainAck ← Signal.new
  let closeBehavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    recordFrames := false
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/cf27/close-active" => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "/cf27/close-active")] false "200"
          ioAsync (Signal.resolve closeActiveSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await closeActiveGate)
          let _ ← ctx.sendData frame.streamId "/cf27/close-active".toUTF8 true
          pure true
      | "HEADERS", some "/cf27/close-queued" => do
          let _ ← ctx.sendResponse frame.streamId "/cf27/close-queued".toUTF8
          pure true
      | "HEADERS", some "/cf27/close-drain" => do
          let _ ← ctx.sendGoAway 1 0
          let _ ← ctx.sendPing drainPing.toUTF8
          pure true
      | "PING_ACK", _ =>
          if record.payload == drainPing.toUTF8 then do
            ioAsync (Signal.resolve drainAck clientPush)
            pure true
          else pure true
      | _, _ => pure true }
  match ← startH2PeerList clientPush [behavior, closeBehavior] with
  | .error detail =>
      finishRow "CF27-h2-cancel-goaway-close"
        [s!"CF27 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peer, peerClose] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let segmentsRef ← IO.mkRef ([] : List SegmentSample)
          let driver : LeanIn.Task.Async Unit := do
            let cfgNoRetry ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peer.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            -- Live cancel/deadline beside a sibling.
            match ← TransportLeanin.Client.Standalone.new e cfgNoRetry controls with
            | .error err => noteFailures failRef [s!"CF27 cancel Standalone.new failed: {reprStr err}"]
            | .ok sCancel => do
                let cancelOut ← TransportLeanin.Client.Standalone.openStream sCancel
                  (getRequest peer.port "/cf27/cancel-live") .awaitOnly
                let deadlineOut ← TransportLeanin.Client.Standalone.openStream sCancel
                  (getRequest peer.port "/cf27/deadline-live") .awaitOnly
                let siblingOut ← TransportLeanin.Client.Standalone.openStream sCancel
                  (getRequest peer.port "/cf27/sibling") .awaitOnly
                match cancelOut, deadlineOut, siblingOut with
                | .ok hCancel, .ok hDeadline, .ok hSibling => do
                    let cRes ← TransportLeanin.Client.StreamHandle.cancel hCancel
                    let dRes ← TransportLeanin.Client.StreamHandle.deadline hDeadline
                    let sAwait ← TransportLeanin.Client.StreamHandle.await hSibling
                    let cAwait ← TransportLeanin.Client.StreamHandle.await hCancel
                    let cAwait2 ← TransportLeanin.Client.StreamHandle.await hCancel
                    let dAwait ← TransportLeanin.Client.StreamHandle.await hDeadline
                    let dAwait2 ← TransportLeanin.Client.StreamHandle.await hDeadline
                    let cNext ← TransportLeanin.Client.StreamHandle.next? hCancel
                    let _ ← noteFailures failRef
                      ((expectStreamOkUnit "CF27 cancel" cRes)
                       ++ (expectStreamOkUnit "CF27 deadline" dRes)
                       ++ (expectH2StreamResponse "CF27 sibling await" 200 "/cf27/sibling"
                             [("x-peer", "/cf27/sibling")] sAwait)
                       ++ (expectStreamFailure "CF27 cancelled await" isStreamCancelled
                             ".stream .cancelled" cAwait)
                       ++ (expectStreamFailure "CF27 repeated cancelled await" isStreamCancelled
                             ".stream .cancelled" cAwait2)
                       ++ (expectStreamFailure "CF27 deadline await" isStreamDeadline
                             ".stream .deadline" dAwait)
                       ++ (expectStreamFailure "CF27 repeated deadline await" isStreamDeadline
                             ".stream .deadline" dAwait2)
                       ++ (expectStreamNextNone "CF27 cancelled next?" cNext))
                    let barrierOut ← TransportLeanin.Client.Standalone.run sCancel
                      (getRequest peer.port "/cf27/barrier")
                    let _ ← noteFailures failRef
                      (expectH2Outcome "CF27 cancel barrier" 200 "/cf27/barrier"
                        [("x-peer", "/cf27/barrier")] barrierOut)
                    let frames ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                    let cancelId? := headerStreamIdForPath? frames "/cf27/cancel-live"
                    let deadlineId? := headerStreamIdForPath? frames "/cf27/deadline-live"
                    let siblingId? := headerStreamIdForPath? frames "/cf27/sibling"
                    let rstFrames := frames.toList.filter fun frame =>
                      frame.direction == "client" && frame.kind == "RST_STREAM"
                    let _ ← noteFailures failRef
                      (match cancelId?, deadlineId?, siblingId? with
                       | some cId, some dId, some sId =>
                           let cRst := rstFrames.filter (fun frame => frame.streamId == cId)
                           let dRst := rstFrames.filter (fun frame => frame.streamId == dId)
                           let sRst := rstFrames.filter (fun frame => frame.streamId == sId)
                           (if cRst.length == 1 && singleErrorCode? cRst == some 8 then []
                            else [s!"CF27 cancel expected one RST_STREAM code 8, got {reprStr (cRst.map h2RecordText)}"])
                           ++ (if dRst.length == 1 && singleErrorCode? dRst == some 8 then []
                               else [s!"CF27 deadline expected one RST_STREAM code 8, got {reprStr (dRst.map h2RecordText)}"])
                           ++ (if sRst.isEmpty then []
                               else [s!"CF27 sibling received unexpected RST_STREAM: {reprStr (sRst.map h2RecordText)}"])
                       | _, _, _ => ["CF27 missing cancel/deadline/sibling HEADERS"])
                | _, _, _ => noteFailures failRef ["CF27 cancel/deadline/sibling open failed"]
                let closeS ← TransportLeanin.Client.Standalone.close sCancel
                let _ ← noteFailures failRef
                  (match closeS with
                   | .ok none => []
                   | .ok (some err) => [s!"CF27 cancel standalone close some error {reprStr err}"]
                   | .error err => [s!"CF27 cancel standalone close failed: {reprStr err}"])
            -- GOAWAY above lastStreamId.
            match ← TransportLeanin.Client.Standalone.new e cfgNoRetry controls with
            | .error err => noteFailures failRef [s!"CF27 go-above new failed: {reprStr err}"]
            | .ok sGoAbove => do
                match ← TransportLeanin.Client.Standalone.openStream sGoAbove
                    (getRequest peer.port "/cf27/go-above") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF27 go-above open failed: {reprStr failure}"]
                | .ok h => do
                    let awaited ← TransportLeanin.Client.StreamHandle.await h
                    let awaited2 ← TransportLeanin.Client.StreamHandle.await h
                    let _ ← noteFailures failRef
                      ((expectStreamFailure "CF27 GOAWAY above await"
                          (isGoAwayUnprocessedStream 0)
                          ".stream (.transport (.goAwayUnprocessed 0))" awaited)
                       ++ (expectStreamFailure "CF27 GOAWAY above repeated await"
                          (isGoAwayUnprocessedStream 0)
                          ".stream (.transport (.goAwayUnprocessed 0))" awaited2))
                let closeGo ← TransportLeanin.Client.Standalone.close sGoAbove
                let _ ← noteFailures failRef
                  (match closeGo with
                   | .ok none => []
                   | .ok (some err) => [s!"CF27 go-above close some error {reprStr err}"]
                   | .error err => [s!"CF27 go-above close failed: {reprStr err}"])
            -- GOAWAY at/below lastStreamId drains its exact response.
            match ← TransportLeanin.Client.Standalone.new e cfgNoRetry controls with
            | .error err => noteFailures failRef [s!"CF27 go-below new failed: {reprStr err}"]
            | .ok sGoBelow => do
                let acceptsBefore ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                match ← TransportLeanin.Client.Standalone.openStream sGoBelow
                    (getRequest peer.port "/cf27/go-below") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF27 go-below open failed: {reprStr failure}"]
                | .ok h => do
                    let awaited ← TransportLeanin.Client.StreamHandle.await h
                    let _ ← noteFailures failRef
                      (expectH2StreamResponse "CF27 GOAWAY at/below await" 200 "/cf27/go-below"
                        [("x-peer", "/cf27/go-below")] awaited)
                let framesBelow ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let acceptsAfter ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                let belowHeads := framesBelow.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                    && frame.path? == some "/cf27/go-below"
                let _ ← noteFailures failRef
                  ((if belowHeads.length == 1 then []
                    else [s!"CF27 go-below expected one client HEADERS, got {reprStr (belowHeads.map h2RecordText)}"])
                   ++ (match belowHeads with
                       | [head] =>
                           let serverGoAways := framesBelow.toList.filter fun frame =>
                             frame.direction == "server" && frame.kind == "GOAWAY"
                               && frame.connId == head.connId
                           let lastOk := match serverGoAways with
                             | [goAway] =>
                                 match goAway.lastStreamId? with
                                 | some last => decide (last.toNat >= head.streamId.toNat)
                                 | none => false
                             | _ => false
                           if lastOk then []
                           else [s!"CF27 go-below expected one server GOAWAY at/above stream {head.streamId} on conn {head.connId}, got {reprStr (serverGoAways.map h2RecordText)}"]
                       | _ => [])
                   ++ (if acceptsAfter == acceptsBefore + 1 then []
                       else [s!"CF27 go-below expected exactly its initial connection and no replacement: accepts {acceptsBefore}->{acceptsAfter}"]))
                let closeGo ← TransportLeanin.Client.Standalone.close sGoBelow
                let _ ← noteFailures failRef
                  (match closeGo with
                   | .ok none => []
                   | .ok (some err) => [s!"CF27 go-below close some error {reprStr err}"]
                   | .error err => [s!"CF27 go-below close failed: {reprStr err}"])
            -- Connection loss and replacement connection, no silent replay.
            match ← TransportLeanin.Client.Standalone.new e cfgNoRetry controls with
            | .error err => noteFailures failRef [s!"CF27 loss new failed: {reprStr err}"]
            | .ok sLoss => do
                match ← TransportLeanin.Client.Standalone.openStream sLoss
                    (getRequest peer.port "/cf27/loss-live") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF27 loss-live open failed: {reprStr failure}"]
                | .ok h => do
                    let awaited ← TransportLeanin.Client.StreamHandle.await h
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF27 loss await" isConnectionLostStream
                        ".stream (.transport (.connectionLost _))" awaited)
                let afterOut ← TransportLeanin.Client.Standalone.run sLoss
                  (getRequest peer.port "/cf27/after-loss")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF27 after-loss replacement" 200 "/cf27/after-loss"
                    [("x-peer", "/cf27/after-loss")] afterOut)
                let framesLoss ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let lossHeads := framesLoss.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                    && frame.path? == some "/cf27/loss-live"
                let _ ← noteFailures failRef
                  (if lossHeads.length == 1 then []
                   else [s!"CF27 loss-live expected one HEADERS, got {reprStr (lossHeads.map h2RecordText)}"])
                let closeLoss <- TransportLeanin.Client.Standalone.close sLoss
                let _ ← noteFailures failRef
                  (match closeLoss with
                   | .ok none => []
                   | .ok (some err) => [s!"CF27 loss close some error {reprStr err}"]
                   | .error err => [s!"CF27 loss close failed: {reprStr err}"])
            -- Close with a held active stream and queued request.
            let cfgClose ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerClose.port (.http2) (pendingLimit := 2)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgClose controls with
            | .error err => noteFailures failRef [s!"CF27 close new failed: {reprStr err}"]
            | .ok sClose => do
                match ← TransportLeanin.Client.Standalone.openStream sClose
                    (getRequest peerClose.port "/cf27/close-active") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF27 close-active open failed: {reprStr failure}"]
                | .ok hActive => do
                    let _ ← Signal.await closeActiveSeen
                    let startedQueued ← Signal.new
                    let queuedTask ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedQueued clientPush)
                      TransportLeanin.Client.Standalone.run sClose
                        (getRequest peerClose.port "/cf27/close-queued"))
                    let _ ← Signal.await startedQueued
                    let closeStarted ← Signal.new
                    let closeTask ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve closeStarted clientPush)
                      TransportLeanin.Client.Standalone.close sClose)
                    let _ ← Signal.await closeStarted
                    let queuedOutcome ← LeanIn.Task.Async.await queuedTask
                    let _ ← noteFailures failRef
                      (expectRunFailure "CF27 queued close" isClosingFailure
                        "Failure.transport (.closing)" queuedOutcome)
                    LeanIn.Task.Async.ofIO (peerClose.release closeActiveGate)
                    let activeAwait ← TransportLeanin.Client.StreamHandle.await hActive
                    let _ ← noteFailures failRef
                      (expectH2StreamResponse "CF27 close active await" 200 "/cf27/close-active"
                        [("x-peer", "/cf27/close-active")] activeAwait)
                    let closeOutcome ← LeanIn.Task.Async.await closeTask
                    let _ ← noteFailures failRef
                      (match closeOutcome with
                       | .ok none => []
                       | .ok (some err) => [s!"CF27 close some error {reprStr err}"]
                       | .error err => [s!"CF27 close failed: {reprStr err}"])
                    let _ ← peerClose.awaitCloses 1
                    let secondClose ← TransportLeanin.Client.Standalone.close sClose
                    let _ ← noteFailures failRef
                      (match secondClose with
                       | .ok none => []
                       | .ok (some err) => [s!"CF27 second close some error {reprStr err}"]
                       | .error err => [s!"CF27 second close failed: {reprStr err}"])
                    let postRun ← TransportLeanin.Client.Standalone.run sClose
                      (getRequest peerClose.port "/cf27/close-queued")
                    let _ ← noteFailures failRef
                      (expectRunFailure "CF27 post-close run" isClosedFailure
                        "Failure.transport (Error.closed)" postRun)
                    let postOpen ← TransportLeanin.Client.Standalone.openStream sClose
                      (getRequest peerClose.port "/cf27/close-queued") .awaitOnly
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF27 post-close openStream" isStreamClosed
                        ".stream (.transport .closed)" postOpen)
            -- Harness-clock drain deadline under close.
            let cfgDrain ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerClose.port (.http2) (pendingLimit := 4)
                (drainDeadlineMs := 30) (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgDrain controls with
            | .error err => noteFailures failRef [s!"CF27 drain new failed: {reprStr err}"]
            | .ok sDrain => do
                match ← TransportLeanin.Client.Standalone.openStream sDrain
                    (getRequest peerClose.port "/cf27/close-drain") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF27 close-drain open failed: {reprStr failure}"]
                | .ok hDrain => do
                    let _ ← Signal.await drainAck
                    awaitHarnessPending hc 1000
                    let closeStarted ← Signal.new
                    let closeTask ← LeanIn.Task.Async.spawn (do
                      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve closeStarted clientPush)
                      TransportLeanin.Client.Standalone.close sDrain)
                    let _ ← Signal.await closeStarted
                    advanceHarnessPending hc 8 32
                    let drainAwait ← TransportLeanin.Client.StreamHandle.await hDrain
                    let _ ← noteFailures failRef
                      (expectStreamFailure "CF27 drain deadline await" isDrainDeadlineStream
                        ".stream (.transport .drainDeadline)" drainAwait)
                    let closeOutcome ← LeanIn.Task.Async.await closeTask
                    let _ ← noteFailures failRef
                      (match closeOutcome with
                       | .ok none => []
                       | .ok (some err) => [s!"CF27 drain close some error {reprStr err}"]
                       | .error err => [s!"CF27 drain close failed: {reprStr err}"])
                    let _ ← peerClose.awaitCloses 2
                    let secondClose ← TransportLeanin.Client.Standalone.close sDrain
                    let _ ← noteFailures failRef
                      (match secondClose with
                       | .ok none => []
                       | .ok (some err) => [s!"CF27 drain second close some error {reprStr err}"]
                       | .error err => [s!"CF27 drain second close failed: {reprStr err}"])
                    let postRun ← TransportLeanin.Client.Standalone.run sDrain
                      (getRequest peerClose.port "/cf27/close-drained")
                    let _ ← noteFailures failRef
                      (expectRunFailure "CF27 drain post-close run" isClosedFailure
                        "Failure.transport (Error.closed)" postRun)
            -- Same-connection cancel/deadline reclamation cycles.
            LeanIn.Task.Async.ofIO (recordFramesRef.set false)
            LeanIn.Task.Async.ofIO (peer.clearFrameRecords)
            match ← TransportLeanin.Client.Standalone.new e cfgNoRetry controls with
            | .error err => noteFailures failRef [s!"CF27 cycle new failed: {reprStr err}"]
            | .ok sCycle => do
                let cycleStep (i : Nat) : LeanIn.Task.Async Unit := do
                  let cancelPath := s!"/cf27/c/cancel/{i}"
                  match ← TransportLeanin.Client.Standalone.openStream sCycle
                      (getRequest peer.port cancelPath) .awaitOnly with
                  | .error failure =>
                      noteFailures failRef [s!"CF27 cycle cancel open {i} failed: {reprStr failure}"]
                  | .ok h => do
                      let c0 ← TransportLeanin.Client.StreamHandle.cancel h
                      let a1 ← TransportLeanin.Client.StreamHandle.await h
                      let a2 ← TransportLeanin.Client.StreamHandle.await h
                      let n0 ← TransportLeanin.Client.StreamHandle.next? h
                      let c1 ← TransportLeanin.Client.StreamHandle.complete h
                      noteFailures failRef
                        ((expectStreamOkUnit s!"CF27 cycle cancel {i}" c0)
                         ++ (expectStreamFailure s!"CF27 cycle cancelled await {i}"
                               isStreamCancelled ".stream .cancelled" a1)
                         ++ (expectStreamFailure s!"CF27 cycle repeated cancelled await {i}"
                               isStreamCancelled ".stream .cancelled" a2)
                         ++ (expectStreamNextNone s!"CF27 cycle cancel next {i}" n0)
                         ++ (expectStreamOkUnit s!"CF27 cycle cancel complete {i}" c1))
                  let deadlinePath := s!"/cf27/c/deadline/{i}"
                  match ← TransportLeanin.Client.Standalone.openStream sCycle
                      (getRequest peer.port deadlinePath) .awaitOnly with
                  | .error failure =>
                      noteFailures failRef [s!"CF27 cycle deadline open {i} failed: {reprStr failure}"]
                  | .ok h => do
                      let d0 ← TransportLeanin.Client.StreamHandle.deadline h
                      let a1 ← TransportLeanin.Client.StreamHandle.await h
                      let a2 ← TransportLeanin.Client.StreamHandle.await h
                      let n0 ← TransportLeanin.Client.StreamHandle.next? h
                      let c1 ← TransportLeanin.Client.StreamHandle.cancel h
                      noteFailures failRef
                        ((expectStreamOkUnit s!"CF27 cycle deadline {i}" d0)
                         ++ (expectStreamFailure s!"CF27 cycle deadline await {i}"
                               isStreamDeadline ".stream .deadline" a1)
                         ++ (expectStreamFailure s!"CF27 cycle repeated deadline await {i}"
                               isStreamDeadline ".stream .deadline" a2)
                         ++ (expectStreamNextNone s!"CF27 cycle deadline next {i}" n0)
                         ++ (expectStreamOkUnit s!"CF27 cycle deadline cancel {i}" c1))
                let warmup := 200
                let segmentCount := 1800
                let segmentTotal := 3
                repeatCyclesFrom 0 warmup (fun i => do
                  match ← TransportLeanin.Client.Standalone.openStream sCycle
                      (getRequest peer.port s!"/cf27/c/warm/{i}") .awaitOnly with
                  | .ok h => do
                      let _ ← TransportLeanin.Client.StreamHandle.cancel h
                      let _ ← TransportLeanin.Client.StreamHandle.await h
                      pure ()
                  | .error _ => pure ())
                repeatCyclesFrom 0 segmentTotal fun segIndex => do
                  let segment ← measureSegmentAsync segmentCount
                    (fun j => cycleStep (warmup + segIndex * segmentCount + j))
                  LeanIn.Task.Async.ofIO (pushSegment segmentsRef segment)
                let closeCycle ← TransportLeanin.Client.Standalone.close sCycle
                let _ ← noteFailures failRef
                  (match closeCycle with
                   | .ok none => []
                   | .ok (some err) => [s!"CF27 cycle close some error {reprStr err}"]
                   | .error err => [s!"CF27 cycle close failed: {reprStr err}"])
          let _ ← LeanIn.Runtime.runCarriers e 1 driver
          let driverFailures ← failRef.atomically do pure (← get)
          let segments ← segmentsRef.get
          let _ ← IO.println (renderSegments "CF27-h2-cancel-goaway-close" segments)
          let failMain? ← peer.failureText?
          let failClose? ← peerClose.failureText?
          let stopFailures ← stopH2PeerList peers
          finishRow "CF27-h2-cancel-goaway-close"
            (driverFailures
             ++ segmentFailures "CF27-h2-cancel-goaway-close" segments
             ++ stopFailures.map (fun detail => s!"CF27 peer teardown failed: {detail}")
             ++ (match failMain? with | some detail => [s!"CF27 peer failure: {detail}"] | none => [])
             ++ (match failClose? with | some detail => [s!"CF27 close peer failure: {detail}"] | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF27-h2-cancel-goaway-close"
            (["CF27 expected two h2 peers"] ++ stopFailures)

/-! ## Row CF28 - handle release across open failure, policy retry/redirect and stream paths -/

def runCF28 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let uploadCurrentRef ← IO.mkRef
    (none : Option (Nat × UInt32 × String × ByteArray))
  let uploadDoneRef ← IO.mkRef ([] : List (String × ByteArray × Bool))
  let statusSeenRef ← IO.mkRef ([] : List String)
  let retryGoAwaySeenRef ← IO.mkRef (false : Bool)
  let retryLossSeenRef ← IO.mkRef (false : Bool)
  let subIdRef ← IO.mkRef (none : Option UInt32)
  let gateDup ← Gate.new
  let subSourceGate ← SourceGate.new
  let mainFramesRef ← IO.mkRef (true : Bool)
  let handleUpload (ctx : H2ConnCtx) (frame : Http.H2.Codec.Frame)
      (record : H2FrameRecord) : LeanIn.Task.EAsync IO.Error Bool := do
    match ← ioAsync uploadCurrentRef.get with
    | some (connId, streamId, path, accumulated) =>
        if connId == ctx.connId && frame.streamId == streamId then do
          let nextAcc := accumulated ++ record.payload
          if record.endStream then do
            ioAsync (uploadCurrentRef.set none)
            if path == "/cf28/upload" then do
              let done ← ioAsync uploadDoneRef.get
              ioAsync (uploadDoneRef.set (done ++ [(path, nextAcc, true)]))
            else pure ()
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
          else do
            ioAsync (uploadCurrentRef.set (some (connId, streamId, path, nextAcc)))
            pure true
        else pure true
    | none => pure true
  let behavior : H2Behavior := {
    recordFramesRef := some mainFramesRef
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path =>
          if path == "/cf28/upload" || path.startsWith "/cf28/c/upload/" then do
            ioAsync (uploadCurrentRef.set
              (some (ctx.connId, frame.streamId, path, ByteArray.empty)))
            pure true
          else if path == "/cf28/duplex" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "d1".toUTF8 false
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateDup)
            let _ ← ctx.sendData frame.streamId "d2".toUTF8 true
            pure true
          else if path == "/cf28/sub" then do
            ioAsync (subIdRef.set (some frame.streamId))
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "m1".toUTF8 false
            pure true
          else if path.startsWith "/cf28/c/duplex/" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId "d1".toUTF8 false
            let _ ← ctx.sendData frame.streamId "d2".toUTF8 true
            pure true
          else if path.startsWith "/cf28/c/sub/" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
          else if path == "/cf28/live-cancel" then do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            pure true
          else if path == "/cf28/redir-start" then do
            let _ ← ctx.sendHeaders frame.streamId
              #[("location", "/cf28/redir-target")] true "302"
            pure true
          else if path == "/cf28/redir-307-start" then do
            let _ ← ctx.sendHeaders frame.streamId
              #[("location", "/cf28/redir-307-target")] true "307"
            pure true
          else if path.startsWith "/cf28/c/redir/" then do
            let _ ← ctx.sendHeaders frame.streamId
              #[("location", "/cf28/c/redir-target")] true "302"
            pure true
          else if path == "/cf28/retry-goaway" then do
            let seen ← ioAsync retryGoAwaySeenRef.get
            if seen then do
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
              let _ ← ctx.sendData frame.streamId path.toUTF8 true
              pure true
            else do
              ioAsync (retryGoAwaySeenRef.set true)
              let _ ← ctx.sendGoAway 0 11
              pure true
          else if path == "/cf28/retry-loss" then do
            let seen ← ioAsync retryLossSeenRef.get
            if seen then do
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
              let _ ← ctx.sendData frame.streamId path.toUTF8 true
              pure true
            else do
              ioAsync (retryLossSeenRef.set true)
              pure false
          else if path.startsWith "/cf28/c/status/" then do
            let seen ← ioAsync statusSeenRef.get
            if seen.contains path then do
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
              let _ ← ctx.sendData frame.streamId path.toUTF8 true
              pure true
            else do
              ioAsync (statusSeenRef.set (seen ++ [path]))
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "503"
              let _ ← ctx.sendData frame.streamId "retry".toUTF8 true
              pure true
          else do
            let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
            let _ ← ctx.sendData frame.streamId path.toUTF8 true
            pure true
      | "DATA", _ => do
          match ← ioAsync subIdRef.get with
          | some subId =>
              if frame.streamId == subId && record.endStream then do
                ioAsync (subIdRef.set none)
                let _ ← ctx.sendData subId "m2".toUTF8 true
                pure true
              else handleUpload ctx frame record
          | none => handleUpload ctx frame record
      | _, _ => pure true }
  let failOpenBehavior : H2Behavior := {
    recordFramesRef := some mainFramesRef
    closeBeforeSettingsOn := some fun connId => pure (connId == 0)
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
          let _ ← ctx.sendData frame.streamId path.toUTF8 true
          pure true
      | _, _ => pure true }
  match ← startH2PeerList clientPush [behavior, failOpenBehavior] with
  | .error detail =>
      finishRow "CF28-h2-handle-release"
        [s!"CF28 failed to start h2 peers: {detail}"]
  | .ok peers =>
      match peers with
      | [peerMain, peerOpenFail] => do
          let failRef ← Std.Mutex.new ([] : List String)
          let segmentsRef ← IO.mkRef ([] : List SegmentSample)
          let driver : LeanIn.Task.Async Unit := do
            -- Open failure before SETTINGS, then a clean-slot open.
            let cfgOpenFail ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerOpenFail.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgOpenFail controls with
            | .error err => noteFailures failRef [s!"CF28 open-fail new failed: {reprStr err}"]
            | .ok sFail => do
                let failOpenOut ← TransportLeanin.Client.Standalone.openStream sFail
                  (getRequest peerOpenFail.port "/cf28/open-fail") .awaitOnly
                let _ ← noteFailures failRef
                  (expectStreamFailure "CF28 open failure" isConnectionLostStream
                    ".stream (.transport (.connectionLost _))" failOpenOut)
                match ← TransportLeanin.Client.Standalone.openStream sFail
                    (getRequest peerOpenFail.port "/cf28/after-open-fail") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF28 clean-slot open failed: {reprStr failure}"]
                | .ok h => do
                    let awaited ← TransportLeanin.Client.StreamHandle.await h
                    let nextOut ← TransportLeanin.Client.StreamHandle.next? h
                    let completeOut ← TransportLeanin.Client.StreamHandle.complete h
                    let cancelOut ← TransportLeanin.Client.StreamHandle.cancel h
                    let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline h
                    let idOut ← TransportLeanin.Client.StreamHandle.streamId? h
                    let framesClean ← LeanIn.Task.Async.ofIO (peerOpenFail.framesSnapshot)
                    let _ ← noteFailures failRef
                      ((expectH2StreamResponse "CF28 clean-slot await" 200 "/cf28/after-open-fail"
                          [("x-peer", "/cf28/after-open-fail")] awaited)
                       ++ (expectStreamNextNone "CF28 clean-slot terminal next?" nextOut)
                       ++ (expectStreamOkUnit "CF28 clean-slot terminal complete" completeOut)
                       ++ (expectStreamOkUnit "CF28 clean-slot terminal cancel" cancelOut)
                       ++ (expectStreamOkUnit "CF28 clean-slot terminal deadline" deadlineOut)
                       ++ (match idOut with
                           | .ok (some id) =>
                               if headerStreamIdForPath? framesClean "/cf28/after-open-fail" == some id then []
                               else [s!"CF28 clean-slot streamId? {id} != peer HEADERS id"]
                           | .ok none => ["CF28 clean-slot streamId? returned none"]
                           | .error failure => [s!"CF28 clean-slot streamId? failed: {reprStr failure}"])
                       ++ (let rstFrames := framesClean.toList.filter fun frame =>
                             frame.direction == "client" && frame.kind == "RST_STREAM"
                           if rstFrames.isEmpty then []
                           else [s!"CF28 open-failure leaked client RST_STREAM: {reprStr (rstFrames.map h2RecordText)}"])
                       ++ (let paths := headerPathsOf framesClean
                           if paths == ["/cf28/after-open-fail"] then []
                           else [s!"CF28 open-failure peer HEADERS mismatch: {reprStr paths}"]))
                let closeFail ← TransportLeanin.Client.Standalone.close sFail
                let _ ← noteFailures failRef
                  (match closeFail with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 open-fail close some error {reprStr err}"]
                   | .error err => [s!"CF28 open-fail close failed: {reprStr err}"])
            -- Policy GOAWAY retry.
            let cfgRetry ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerMain.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 2 }))
            match ← TransportLeanin.Client.Standalone.new e cfgRetry controls with
            | .error err => noteFailures failRef [s!"CF28 retry-goaway new failed: {reprStr err}"]
            | .ok sRetryGo => do
                let out ← TransportLeanin.Client.Standalone.run sRetryGo
                  (getRequest peerMain.port "/cf28/retry-goaway")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF28 GOAWAY retry" 200 "/cf28/retry-goaway"
                    [("x-peer", "/cf28/retry-goaway")] out)
                let framesGoAway ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                let goAwayHeads := framesGoAway.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                    && frame.path? == some "/cf28/retry-goaway"
                let goAwayDistinct := match goAwayHeads with
                  | [first, second] => first.connId != second.connId
                  | _ => false
                let _ ← noteFailures failRef
                  ((if goAwayHeads.length == 2 then []
                    else [s!"CF28 retry-goaway expected 2 client HEADERS (one per attempt), got {goAwayHeads.length}"])
                   ++ (if goAwayDistinct then []
                       else [s!"CF28 retry-goaway expected replacement connection across attempts, got {reprStr (goAwayHeads.map h2RecordText)}"]))
                let closeGo ← TransportLeanin.Client.Standalone.close sRetryGo
                let _ ← noteFailures failRef
                  (match closeGo with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 retry-goaway close some error {reprStr err}"]
                   | .error err => [s!"CF28 retry-goaway close failed: {reprStr err}"])
            -- Policy loss retry.
            match ← TransportLeanin.Client.Standalone.new e cfgRetry controls with
            | .error err => noteFailures failRef [s!"CF28 retry-loss new failed: {reprStr err}"]
            | .ok sRetryLoss => do
                let out ← TransportLeanin.Client.Standalone.run sRetryLoss
                  (getRequest peerMain.port "/cf28/retry-loss")
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF28 loss retry" 200 "/cf28/retry-loss"
                    [("x-peer", "/cf28/retry-loss")] out)
                let framesLossRetry ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                let lossRetryHeads := framesLossRetry.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "HEADERS"
                    && frame.path? == some "/cf28/retry-loss"
                let lossRetryDistinct := match lossRetryHeads with
                  | [first, second] => first.connId != second.connId
                  | _ => false
                let _ ← noteFailures failRef
                  ((if lossRetryHeads.length == 2 then []
                    else [s!"CF28 retry-loss expected 2 client HEADERS (one per attempt), got {lossRetryHeads.length}"])
                   ++ (if lossRetryDistinct then []
                       else [s!"CF28 retry-loss expected replacement connection across attempts, got {reprStr (lossRetryHeads.map h2RecordText)}"]))
                let closeLoss ← TransportLeanin.Client.Standalone.close sRetryLoss
                let _ ← noteFailures failRef
                  (match closeLoss with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 retry-loss close some error {reprStr err}"]
                   | .error err => [s!"CF28 retry-loss close failed: {reprStr err}"])
            -- Policy 302 and 307 redirect supersession on public stream handles.
            let cfgRedir ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerMain.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgRedir controls with
            | .error err => noteFailures failRef [s!"CF28 redirect new failed: {reprStr err}"]
            | .ok sRedir => do
                match ← TransportLeanin.Client.Standalone.openStream sRedir
                    (getRequest peerMain.port "/cf28/redir-start") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF28 redirect open failed: {reprStr failure}"]
                | .ok h => do
                    let a1 ← TransportLeanin.Client.StreamHandle.await h
                    let a2 ← TransportLeanin.Client.StreamHandle.await h
                    let _ ← noteFailures failRef
                      ((expectH2StreamResponse "CF28 302 redirect await" 200 "/cf28/redir-target"
                          [("x-peer", "/cf28/redir-target")] a1)
                       ++ (match a1, a2 with
                           | .ok first, .ok second =>
                               if sameResponse first second then [] else ["CF28 redirect repeated await differed"]
                           | _, _ => []))
                match ← TransportLeanin.Client.Standalone.openStream sRedir
                    (getRequest peerMain.port "/cf28/redir-307-start") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF28 307 redirect open failed: {reprStr failure}"]
                | .ok h => do
                    let a1 ← TransportLeanin.Client.StreamHandle.await h
                    let _ ← noteFailures failRef
                      (expectH2StreamResponse "CF28 307 redirect await" 200 "/cf28/redir-307-target"
                          [("x-peer", "/cf28/redir-307-target")] a1)
                let closeRedir ← TransportLeanin.Client.Standalone.close sRedir
                let _ ← noteFailures failRef
                  (match closeRedir with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 redirect close some error {reprStr err}"]
                   | .error err => [s!"CF28 redirect close failed: {reprStr err}"])
                let framesRedir ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                let countPath (path : String) : Nat :=
                  (framesRedir.toList.filter fun frame =>
                    frame.direction == "client" && frame.kind == "HEADERS"
                      && frame.path? == some path).length
                let _ ← noteFailures failRef
                  (let checks := [("/cf28/redir-start", 1), ("/cf28/redir-target", 1),
                      ("/cf28/redir-307-start", 1), ("/cf28/redir-307-target", 1)]
                   checks.flatMap fun (path, wanted) =>
                      if countPath path == wanted then []
                      else [s!"CF28 redirect HEADERS {path} count {countPath path}, expected {wanted}"])
            -- Upload body-source path.
            let cfgUpload ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerMain.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 1 }))
            match ← TransportLeanin.Client.Standalone.new e cfgUpload controls with
            | .error err => noteFailures failRef [s!"CF28 upload new failed: {reprStr err}"]
            | .ok sUpload => do
                let (source, opensRef, pullsRef) ← LeanIn.Task.Async.ofIO
                  (countingBodySource #["ab".toUTF8, "cd".toUTF8])
                let out ← TransportLeanin.Client.Standalone.run sUpload
                  (makeRequest .post peerMain.port "/cf28/upload" #[] ByteArray.empty
                    (some source))
                let _ ← noteFailures failRef
                  (expectH2Outcome "CF28 upload" 200 "/cf28/upload"
                    [("x-peer", "/cf28/upload")] out)
                let opens ← LeanIn.Task.Async.ofIO opensRef.get
                let pulls ← LeanIn.Task.Async.ofIO pullsRef.get
                let doneUploads ← LeanIn.Task.Async.ofIO uploadDoneRef.get
                let framesUpload ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                let uploadId? := headerStreamIdForPath? framesUpload "/cf28/upload"
                let received := framesUpload.toList.filter fun frame =>
                  frame.direction == "client" && frame.kind == "DATA"
                    && (match uploadId? with | some id => frame.streamId == id | none => false)
                let concatenated := received.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty
                let _ ← noteFailures failRef
                  ((if opens == 1 then [] else [s!"CF28 upload source opens {opens}, expected 1"])
                   ++ (if pulls == 3 then [] else [s!"CF28 upload source pulls {pulls}, expected 3"])
                   ++ (let done := doneUploads.any fun (path, bytes, ended) =>
                         path == "/cf28/upload" && bytes == "abcd".toUTF8 && ended
                       if done then [] else [s!"CF28 upload peer did not observe exact abcd END_STREAM"])
                   ++ (if concatenated == "abcd".toUTF8 then []
                       else [s!"CF28 upload client DATA {describeBytes concatenated}, expected abcd"])
                   ++ (if received.any (fun frame => frame.endStream) then []
                       else ["CF28 upload client DATA carried no END_STREAM"]))
                let closeUpload ← TransportLeanin.Client.Standalone.close sUpload
                let _ ← noteFailures failRef
                  (match closeUpload with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 upload close some error {reprStr err}"]
                   | .error err => [s!"CF28 upload close failed: {reprStr err}"])
            -- Duplex, subscription and live-cancel controls.
            match ← TransportLeanin.Client.Standalone.new e cfgUpload controls with
            | .error err => noteFailures failRef [s!"CF28 streams new failed: {reprStr err}"]
            | .ok sStreams => do
                match ← TransportLeanin.Client.Standalone.openStream sStreams
                    (getRequest peerMain.port "/cf28/duplex") .duplex with
                | .error failure =>
                    noteFailures failRef [s!"CF28 duplex open failed: {reprStr failure}"]
                | .ok hDuplex => do
                    let n1 ← TransportLeanin.Client.StreamHandle.next? hDuplex
                    let _ ← noteFailures failRef
                      (match n1 with
                       | .ok (some (.piece (.data bytes))) =>
                           if bytes == "d1".toUTF8 then [] else [s!"CF28 duplex first piece {describeBytes bytes}"]
                       | _ => ["CF28 duplex first next? was not piece d1"])
                    LeanIn.Task.Async.ofIO (peerMain.release gateDup)
                    let n2 ← TransportLeanin.Client.StreamHandle.next? hDuplex
                    let n3 ← TransportLeanin.Client.StreamHandle.next? hDuplex
                    let a1 ← TransportLeanin.Client.StreamHandle.await hDuplex
                    let a2 ← TransportLeanin.Client.StreamHandle.await hDuplex
                    let idOut ← TransportLeanin.Client.StreamHandle.streamId? hDuplex
                    let framesDup ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                    let beforeOps ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                    let termComplete ← TransportLeanin.Client.StreamHandle.complete hDuplex
                    let termCancel ← TransportLeanin.Client.StreamHandle.cancel hDuplex
                    let termDeadline ← TransportLeanin.Client.StreamHandle.deadline hDuplex
                    let dupBarrier ← TransportLeanin.Client.Standalone.run sStreams
                      (getRequest peerMain.port "/cf28/dup-barrier")
                    let _ ← noteFailures failRef
                      (expectH2Outcome "CF28 duplex barrier" 200 "/cf28/dup-barrier"
                        [("x-peer", "/cf28/dup-barrier")] dupBarrier)
                    let afterOps ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                    let _ ← noteFailures failRef
                      ((match n2 with
                        | .ok (some (.piece (.data bytes))) =>
                            if bytes == "d2".toUTF8 then [] else [s!"CF28 duplex second piece {describeBytes bytes}"]
                        | _ => ["CF28 duplex second next? was not piece d2"])
                       ++ (expectStreamNextNone "CF28 duplex end" n3)
                       ++ (expectH2StreamResponse "CF28 duplex await" 200 "d1d2"
                             [("x-peer", "/cf28/duplex")] a1)
                       ++ (match a1, a2 with
                           | .ok first, .ok second =>
                               if sameResponse first second then [] else ["CF28 duplex repeated await differed"]
                           | _, _ => [])
                       ++ (match idOut with
                           | .ok (some id) =>
                               if headerStreamIdForPath? framesDup "/cf28/duplex" == some id then []
                               else [s!"CF28 duplex streamId? {id} != peer HEADERS id"]
                           | .ok none => ["CF28 duplex streamId? returned none"]
                           | .error failure => [s!"CF28 duplex streamId? failed: {reprStr failure}"])
                       ++ (expectStreamOkUnit "CF28 terminal duplex complete" termComplete)
                       ++ (expectStreamOkUnit "CF28 terminal duplex cancel" termCancel)
                       ++ (expectStreamOkUnit "CF28 terminal duplex deadline" termDeadline)
                       ++ (let barrierId? := headerStreamIdForPath? afterOps "/cf28/dup-barrier"
                           let emitted := (afterOps.toList.drop beforeOps.size).filter fun frame =>
                             match barrierId? with
                             | some bid => frame.streamId != bid
                             | none => true
                           let leaked := emitted.filter fun frame =>
                             frame.direction == "client" && frame.kind != "WINDOW_UPDATE"
                           if leaked.isEmpty then []
                           else [s!"CF28 terminal duplex ops emitted frames: {reprStr (leaked.map h2RecordText)}"]))
                let subRequest : Request := {
                  method := .post
                  url := { scheme := "http", host := "127.0.0.1",
                           port := some peerMain.port, path := "/cf28/sub" }
                  bodySource := some (gatedBodySource subSourceGate) }
                match ← TransportLeanin.Client.Standalone.openStream sStreams
                    subRequest .subscription with
                | .error failure =>
                    noteFailures failRef [s!"CF28 subscription open failed: {reprStr failure}"]
                | .ok hSub => do
                    let n1 ← TransportLeanin.Client.StreamHandle.next? hSub
                    let comp ← TransportLeanin.Client.StreamHandle.complete hSub
                    LeanIn.Task.Async.ofIO subSourceGate.release
                    let n2 ← TransportLeanin.Client.StreamHandle.next? hSub
                    let n3 ← TransportLeanin.Client.StreamHandle.next? hSub
                    let a1 ← TransportLeanin.Client.StreamHandle.await hSub
                    let a2 ← TransportLeanin.Client.StreamHandle.await hSub
                    let idOut ← TransportLeanin.Client.StreamHandle.streamId? hSub
                    let tc ← TransportLeanin.Client.StreamHandle.complete hSub
                    let tx ← TransportLeanin.Client.StreamHandle.cancel hSub
                    let td ← TransportLeanin.Client.StreamHandle.deadline hSub
                    let framesSub ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                    let _ ← noteFailures failRef
                      ((match n1 with
                        | .ok (some (.message bytes)) =>
                            if bytes == "m1".toUTF8 then [] else [s!"CF28 subscription first {describeBytes bytes}"]
                        | _ => ["CF28 subscription first next? was not message m1"])
                       ++ (expectStreamOkUnit "CF28 subscription complete" comp)
                       ++ (match n2 with
                           | .ok (some (.message bytes)) =>
                               if bytes == "m2".toUTF8 then [] else [s!"CF28 subscription second {describeBytes bytes}"]
                           | _ => ["CF28 subscription second next? was not message m2"])
                       ++ (expectStreamNextNone "CF28 subscription end" n3)
                       ++ (expectH2StreamResponse "CF28 subscription await" 200 "m1m2"
                             [("x-peer", "/cf28/sub")] a1)
                       ++ (match a1, a2 with
                           | .ok first, .ok second =>
                               if sameResponse first second then [] else ["CF28 subscription repeated await differed"]
                           | _, _ => [])
                       ++ (match idOut with
                           | .ok (some id) =>
                               (if headerStreamIdForPath? framesSub "/cf28/sub" == some id then []
                                else [s!"CF28 subscription streamId? {id} != peer HEADERS id"])
                               ++ (let endData := framesSub.toList.filter fun frame =>
                                     frame.direction == "client" && frame.kind == "DATA"
                                       && frame.streamId == id && frame.endStream
                                   if !endData.isEmpty then [] else ["CF28 subscription complete sent no DATA END_STREAM"])
                           | .ok none => ["CF28 subscription streamId? returned none"]
                           | .error failure => [s!"CF28 subscription streamId? failed: {reprStr failure}"])
                       ++ (expectStreamOkUnit "CF28 terminal sub complete" tc)
                       ++ (expectStreamOkUnit "CF28 terminal sub cancel" tx)
                       ++ (expectStreamOkUnit "CF28 terminal sub deadline" td))
                match ← TransportLeanin.Client.Standalone.openStream sStreams
                    (getRequest peerMain.port "/cf28/live-cancel") .awaitOnly with
                | .error failure =>
                    noteFailures failRef [s!"CF28 live-cancel open failed: {reprStr failure}"]
                | .ok hLive => do
                    let cancelRes ← TransportLeanin.Client.StreamHandle.cancel hLive
                    let awaited ← TransportLeanin.Client.StreamHandle.await hLive
                    let a2 ← TransportLeanin.Client.StreamHandle.await hLive
                    let _ ← noteFailures failRef
                      ((expectStreamOkUnit "CF28 live cancel" cancelRes)
                       ++ (expectStreamFailure "CF28 live cancelled await" isStreamCancelled
                             ".stream .cancelled" awaited)
                       ++ (expectStreamFailure "CF28 live cancelled repeated await" isStreamCancelled
                             ".stream .cancelled" a2))
                    let barrierOut ← TransportLeanin.Client.Standalone.run sStreams
                      (getRequest peerMain.port "/cf28/barrier")
                    let _ ← noteFailures failRef
                      (expectH2Outcome "CF28 live-cancel barrier" 200 "/cf28/barrier"
                        [("x-peer", "/cf28/barrier")] barrierOut)
                    let framesLive ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                    let liveId? := headerStreamIdForPath? framesLive "/cf28/live-cancel"
                    let rstFrames := framesLive.toList.filter fun frame =>
                      frame.direction == "client" && frame.kind == "RST_STREAM"
                    let _ ← noteFailures failRef
                      (match liveId? with
                       | some id =>
                           let targeted := rstFrames.filter (fun frame => frame.streamId == id)
                           if targeted.length == 1 && singleErrorCode? targeted == some 8 then []
                           else [s!"CF28 live cancel expected one RST_STREAM code 8 for {id}, got {reprStr (targeted.map h2RecordText)}"]
                       | none => ["CF28 peer did not record live-cancel HEADERS"])
                let closeStreams ← TransportLeanin.Client.Standalone.close sStreams
                let _ ← noteFailures failRef
                  (match closeStreams with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 streams close some error {reprStr err}"]
                   | .error err => [s!"CF28 streams close failed: {reprStr err}"])
            -- Mixed-path reclamation cycles on one policy connection.
            LeanIn.Task.Async.ofIO (mainFramesRef.set false)
            LeanIn.Task.Async.ofIO (peerMain.clearFrameRecords)
            let cfgCycle ← LeanIn.Task.Async.ofIO
              (makeStandalonePolicyConfig peerMain.port (.http2) (pendingLimit := 16)
                (retry := { maxAttempts := 2, retryableCodes := [503] }))
            match ← TransportLeanin.Client.Standalone.new e cfgCycle controls with
            | .error err => noteFailures failRef [s!"CF28 cycle new failed: {reprStr err}"]
            | .ok sCycle => do
                let cycleStep (i : Nat) : LeanIn.Task.Async Unit := do
                  let kind := i % 7
                  if kind == 0 then do
                    let path := s!"/cf28/c/buf/{i}"
                    let out ← TransportLeanin.Client.Standalone.run sCycle
                      (getRequest peerMain.port path)
                    noteFailures failRef
                      (expectH2Outcome s!"CF28 cycle buf {i}" 200 path
                        [("x-peer", path)] out)
                  else if kind == 1 then do
                    let path := s!"/cf28/c/await/{i}"
                    match ← TransportLeanin.Client.Standalone.openStream sCycle
                        (getRequest peerMain.port path) .awaitOnly with
                    | .error failure =>
                        noteFailures failRef [s!"CF28 cycle await open {i} failed: {reprStr failure}"]
                    | .ok h => do
                        let n0 ← TransportLeanin.Client.StreamHandle.next? h
                        let a1 ← TransportLeanin.Client.StreamHandle.await h
                        let c0 ← TransportLeanin.Client.StreamHandle.complete h
                        noteFailures failRef
                          ((expectStreamNextNone s!"CF28 cycle await next {i}" n0)
                           ++ (expectH2StreamResponse s!"CF28 cycle await {i}" 200 path
                                 [("x-peer", path)] a1)
                           ++ (expectStreamOkUnit s!"CF28 cycle await complete {i}" c0))
                  else if kind == 2 then do
                    let path := s!"/cf28/c/duplex/{i}"
                    match ← TransportLeanin.Client.Standalone.openStream sCycle
                        (getRequest peerMain.port path) .duplex with
                    | .error failure =>
                        noteFailures failRef [s!"CF28 cycle duplex open {i} failed: {reprStr failure}"]
                    | .ok h => do
                        let n1 ← TransportLeanin.Client.StreamHandle.next? h
                        let n2 ← TransportLeanin.Client.StreamHandle.next? h
                        let n3 ← TransportLeanin.Client.StreamHandle.next? h
                        let a ← TransportLeanin.Client.StreamHandle.await h
                        noteFailures failRef
                          ((match n1 with
                            | .ok (some (.piece (.data bytes))) =>
                                if bytes == "d1".toUTF8 then [] else [s!"CF28 cycle duplex n1 {i} {describeBytes bytes}"]
                            | _ => [s!"CF28 cycle duplex n1 {i} not piece d1"])
                           ++ (match n2 with
                               | .ok (some (.piece (.data bytes))) =>
                                   if bytes == "d2".toUTF8 then [] else [s!"CF28 cycle duplex n2 {i} {describeBytes bytes}"]
                               | _ => [s!"CF28 cycle duplex n2 {i} not piece d2"])
                           ++ (expectStreamNextNone s!"CF28 cycle duplex end {i}" n3)
                           ++ (expectH2StreamResponse s!"CF28 cycle duplex {i}" 200 "d1d2"
                                 [("x-peer", path)] a))
                  else if kind == 3 then do
                    let path := s!"/cf28/c/sub/{i}"
                    match ← TransportLeanin.Client.Standalone.openStream sCycle
                        (getRequest peerMain.port path) .subscription with
                    | .error failure =>
                        noteFailures failRef [s!"CF28 cycle sub open {i} failed: {reprStr failure}"]
                    | .ok h => do
                        let n1 ← TransportLeanin.Client.StreamHandle.next? h
                        let n2 ← TransportLeanin.Client.StreamHandle.next? h
                        let a ← TransportLeanin.Client.StreamHandle.await h
                        let c0 ← TransportLeanin.Client.StreamHandle.complete h
                        noteFailures failRef
                          ((match n1 with
                            | .ok (some (.message bytes)) =>
                                if bytes == path.toUTF8 then [] else [s!"CF28 cycle sub n1 {i} {describeBytes bytes}"]
                            | _ => [s!"CF28 cycle sub n1 {i} not message"])
                           ++ (expectStreamNextNone s!"CF28 cycle sub end {i}" n2)
                           ++ (expectH2StreamResponse s!"CF28 cycle sub {i}" 200 path
                                 [("x-peer", path)] a)
                           ++ (expectStreamOkUnit s!"CF28 cycle sub complete {i}" c0))
                  else if kind == 4 then do
                    let path := s!"/cf28/c/upload/{i}"
                    let (source, opensRef, pullsRef) ← LeanIn.Task.Async.ofIO
                      (countingBodySource #["u1".toUTF8, "u2".toUTF8])
                    let out ← TransportLeanin.Client.Standalone.run sCycle
                      (makeRequest .post peerMain.port path #[] ByteArray.empty (some source))
                    let opens ← LeanIn.Task.Async.ofIO opensRef.get
                    let pulls ← LeanIn.Task.Async.ofIO pullsRef.get
                    noteFailures failRef
                      ((expectH2Outcome s!"CF28 cycle upload {i}" 200 path
                          [("x-peer", path)] out)
                       ++ (if opens == 1 then [] else [s!"CF28 cycle upload opens {i}: {opens}"])
                       ++ (if pulls == 3 then [] else [s!"CF28 cycle upload pulls {i}: {pulls}"]))
                  else if kind == 5 then do
                    let path := s!"/cf28/c/redir/{i}"
                    match ← TransportLeanin.Client.Standalone.openStream sCycle
                        (getRequest peerMain.port path) .awaitOnly with
                    | .error failure =>
                        noteFailures failRef [s!"CF28 cycle redir open {i} failed: {reprStr failure}"]
                    | .ok h => do
                        let a1 ← TransportLeanin.Client.StreamHandle.await h
                        let a2 ← TransportLeanin.Client.StreamHandle.await h
                        let c0 ← TransportLeanin.Client.StreamHandle.complete h
                        noteFailures failRef
                          ((expectH2StreamResponse s!"CF28 cycle redir {i}" 200 "/cf28/c/redir-target"
                               [("x-peer", "/cf28/c/redir-target")] a1)
                           ++ (match a1, a2 with
                               | .ok first, .ok second =>
                                   if sameResponse first second then [] else [s!"CF28 cycle redir cached await {i} differed"]
                               | _, _ => [])
                           ++ (expectStreamOkUnit s!"CF28 cycle redir complete {i}" c0))
                  else do
                    let path := s!"/cf28/c/status/{i}"
                    let out ← TransportLeanin.Client.Standalone.run sCycle
                      (getRequest peerMain.port path)
                    noteFailures failRef
                      (expectH2Outcome s!"CF28 cycle status retry {i}" 200 path
                        [("x-peer", path)] out)
                let warmup := 200
                let segmentCount := 3600
                let segmentTotal := 3
                repeatCyclesFrom 0 warmup (fun i => do
                  let path := s!"/cf28/c/warm/{i}"
                  let _ ← TransportLeanin.Client.Standalone.run sCycle
                    (getRequest peerMain.port path)
                  pure ())
                repeatCyclesFrom 0 segmentTotal fun segIndex => do
                  let segment ← measureSegmentAsync segmentCount
                    (fun j => cycleStep (warmup + segIndex * segmentCount + j))
                  LeanIn.Task.Async.ofIO (pushSegment segmentsRef segment)
                let closeCycle ← TransportLeanin.Client.Standalone.close sCycle
                let _ ← noteFailures failRef
                  (match closeCycle with
                   | .ok none => []
                   | .ok (some err) => [s!"CF28 cycle close some error {reprStr err}"]
                   | .error err => [s!"CF28 cycle close failed: {reprStr err}"])
          let _ ← LeanIn.Runtime.runCarriers e 1 driver
          let driverFailures ← failRef.atomically do pure (← get)
          let segments ← segmentsRef.get
          let _ ← IO.println (renderSegments "CF28-h2-handle-release" segments)
          let failMain? ← peerMain.failureText?
          let failOpen? ← peerOpenFail.failureText?
          let stopFailures ← stopH2PeerList peers
          finishRow "CF28-h2-handle-release"
            (driverFailures
             ++ segmentFailures "CF28-h2-handle-release" segments
             ++ stopFailures.map (fun detail => s!"CF28 peer teardown failed: {detail}")
             ++ (match failMain? with | some detail => [s!"CF28 main peer failure: {detail}"] | none => [])
             ++ (match failOpen? with | some detail => [s!"CF28 open-fail peer failure: {detail}"] | none => []))
      | _ =>
          let stopFailures ← stopH2PeerList peers
          finishRow "CF28-h2-handle-release"
            (["CF28 expected two h2 peers"] ++ stopFailures)

/-! ## Row CF29 - fixed-count segmented long-run steady state -/

def runCF29 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let behavior : H2Behavior := {
    recordFrames := false
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendHeaders frame.streamId #[("x-peer", path)] false "200"
          let _ ← ctx.sendData frame.streamId path.toUTF8 true
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF29-h2-long-run" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let runSegmentsRef ← IO.mkRef ([] : List SegmentSample)
    let openSegmentsRef ← IO.mkRef ([] : List SegmentSample)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandalonePolicyConfig port (.http2) (pendingLimit := 16)
          (retry := { maxAttempts := 1 }))
      let warmup := 500
      let segmentCount := 3200
      let segmentTotal := 4
      let checkResponse (label path : String)
          (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
          LeanIn.Task.Async Unit := do
        match outcome with
        | .ok response =>
            if response.version.major == 2 && response.status.code == 200
                && response.body == path.toUTF8
                && headerOf? response.headers "x-peer" == some path then
              pure ()
            else
              noteFailures failRef
                [s!"{label}: response did not bind to {path}: {describeResponse response}"]
        | .error failure =>
            noteFailures failRef [s!"{label}: run failed for {path}: {reprStr failure}"]
      -- Buffered run path.
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err => noteFailures failRef [s!"CF29 buffered Standalone.new failed: {reprStr err}"]
      | .ok sRun => do
          repeatCyclesFrom 0 warmup (fun i => do
            let _ ← TransportLeanin.Client.Standalone.run sRun
              (getRequest port s!"/cf29/run/warm/{i}")
            pure ())
          repeatCyclesFrom 0 segmentTotal fun segIndex => do
            let segment ← measureSegmentAsync segmentCount fun j => do
              let path := s!"/cf29/run/{segIndex}/{j}"
              let outcome ← TransportLeanin.Client.Standalone.run sRun
                (getRequest port path)
              checkResponse "CF29 buffered" path outcome
            LeanIn.Task.Async.ofIO (pushSegment runSegmentsRef segment)
          let closeRun ← TransportLeanin.Client.Standalone.close sRun
          let _ ← noteFailures failRef
            (match closeRun with
             | .ok none => []
             | .ok (some err) => [s!"CF29 buffered close some error {reprStr err}"]
             | .error err => [s!"CF29 buffered close failed: {reprStr err}"])
      -- openStream await-only path.
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err => noteFailures failRef [s!"CF29 openStream Standalone.new failed: {reprStr err}"]
      | .ok sOpen => do
          repeatCyclesFrom 0 warmup (fun i => do
            match ← TransportLeanin.Client.Standalone.openStream sOpen
                (getRequest port s!"/cf29/open/warm/{i}") .awaitOnly with
            | .ok h => do
                let _ ← TransportLeanin.Client.StreamHandle.await h
                pure ()
            | .error _ => pure ())
          repeatCyclesFrom 0 segmentTotal fun segIndex => do
            let segment ← measureSegmentAsync segmentCount fun j => do
              let path := s!"/cf29/open/{segIndex}/{j}"
              let label := s!"CF29 openStream {segIndex}/{j}"
              match ← TransportLeanin.Client.Standalone.openStream sOpen
                  (getRequest port path) .awaitOnly with
              | .error failure =>
                  noteFailures failRef [s!"{label}: open failed: {reprStr failure}"]
              | .ok h => do
                  match ← TransportLeanin.Client.StreamHandle.await h with
                  | .ok response =>
                      if response.version.major == 2 && response.status.code == 200
                          && response.body == path.toUTF8
                          && headerOf? response.headers "x-peer" == some path then
                        pure ()
                      else
                        noteFailures failRef
                          [s!"{label}: response did not bind to {path}: {describeResponse response}"]
                  | .error failure =>
                      noteFailures failRef [s!"{label}: await failed: {reprStr failure}"]
            LeanIn.Task.Async.ofIO (pushSegment openSegmentsRef segment)
          let closeOpen ← TransportLeanin.Client.Standalone.close sOpen
          let _ ← noteFailures failRef
            (match closeOpen with
             | .ok none => []
             | .ok (some err) => [s!"CF29 openStream close some error {reprStr err}"]
             | .error err => [s!"CF29 openStream close failed: {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let runSegments ← runSegmentsRef.get
    let openSegments ← openSegmentsRef.get
    let _ ← IO.println (renderSegments "CF29-h2-long-run/buffered" runSegments)
    let _ ← IO.println (renderSegments "CF29-h2-long-run/openStream" openSegments)
    let failures :=
      driverFailures
        ++ segmentFailures "CF29-h2-long-run buffered" runSegments
        ++ segmentFailures "CF29-h2-long-run openStream" openSegments
    pure failures

/-! ## Entry point -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← runCF1) && ok
  ok := (← runCF2) && ok
  ok := (← runCF3) && ok
  ok := (← runCF4) && ok
  ok := (← runCF5) && ok
  ok := (← runCF6) && ok
  ok := (← runCF7) && ok
  ok := (← runCF8) && ok
  ok := (← runCF9) && ok
  ok := (← runCF10) && ok
  ok := (← runCF11) && ok
  ok := (← runCF11Client) && ok
  ok := (← runCF12) && ok
  ok := (← runCF13) && ok
  ok := (← runCF13H2) && ok
  ok := (← runCF14) && ok
  ok := (← runCF14Client) && ok
  ok := (← runCF14H2) && ok
  ok := (← runCF15Profile) && ok
  ok := (← runCF15Signer) && ok
  ok := (← runCF15Retry) && ok
  ok := (← runCF15RetryBuffered) && ok
  ok := (← runCF16) && ok
  ok := (← runCF17) && ok
  ok := (← runCF18) && ok
  ok := (← runCF19) && ok
  ok := (← runCF20) && ok
  ok := (← runCF21) && ok
  ok := (← runCF22) && ok
  ok := (← runCF23) && ok
  ok := (← runCF24) && ok
  ok := (← runCF25) && ok
  ok := (← runCF26) && ok
  ok := (← runCF27) && ok
  ok := (← runCF28) && ok
  ok := (← runCF29) && ok
  pure (if ok then 0 else 1)

end ClientFacadeContract

def main : IO UInt32 := ClientFacadeContract.run
