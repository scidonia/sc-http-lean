/-
  Loopback verification contract for the `TransportLeanin.Client` facade.

  Actor: Lean caller computations running as worker tasks on check-owned
  `LeanIn.Runtime.Executor`s with carriers, invoking the public
  `TransportLeanin.Client`/`Standalone`/`OriginPool`/`StreamHandle`/config entry points and
  observing typed outcomes, beside check-owned in-process loopback HTTP/1.1 and h2c peers on
  `127.0.0.1` ephemeral ports (accept/close counts, request heads, headers, paths and bodies,
  HTTP/2 frames and stream ids, source pull counters).

  Boundary: public facade calls and typed outcomes (`Client.new`/`run`/`openStream`/`close`,
  `Standalone.new`/`run`/`openStream`/`close`, `OriginPool.new`/`close`,
  `ConnectionConfig.poolKey`, `StreamHandle.streamId?`/`next?`/`await`/`complete`/`cancel`/
  `deadline`, `Negotiation.plan`, `Http.Protocol.decide`, `Config` policy fields) plus
  peer-observed socket accepts/closes, request bytes and HTTP/2 frames. No private adapter state
  is named.

  Rows (each prints one `PASS <id>`, `FAIL <id>: detail` or `GAP <id>: detail` line; the
  executable exits nonzero on any FAIL and a GAP never counts as PASS):

  * CV1 connection counts and lazy single-flight open: construction opens no socket; two
    concurrent first requests launched before any peer-established signal race the initial lazy
    open and share one accepted h2 connection; a second worker and a second origin each get
    their own per-worker connection; idle retention with no background reconnect; h1 default
    (maxConnections omitted) accepts one connection under concurrent requests; maxConnections :=
    2 grows lazily to two only under concurrent demand, a third request queues with no third
    accept, and a later request reuses; Standalone concurrent h2 requests use one connection and
    two standalones open independent connections.
  * CV2 OriginPool refcount and compatibility key: pure `ConnectionConfig.poolKey` equality and
    inequality across origin, protocol, TLS/mTLS/verification, limits, recvChunkSize and
    connectTimeout with equality for path/query and differing resolver; shared pooled clients
    accept one connection, closing one leaves it and closing the last closes it; a differing
    protocol preference entry opens a separate connection on a dual h1/h2c peer; two configs
    differing only in resolver share the opening owner's resolver; `OriginPool.close` refuses
    new/use typed `closed`, is idempotent and releases refs; foreign-executor pool refused
    typed; a standalone of the same origin is not pooled.
  * CV3 owner/wrong-worker refusals and owner-pinned stream handles: handles opened on worker 0
    (Client and Standalone, h1 await-only and h2 await/duplex/subscription) refuse all six
    operations from worker 1, unbound and foreign-executor contexts with typed refusals before
    peer frames/closes; owner operations return the handle's own id/pieces/body; a sibling
    stream on the same connection is unaffected.
  * CV4 bounded queue/typed busy and flow-control backpressure: h1 pending queue bound with
    held first exchange, no queued request bytes, typed busy overflow, FIFO admission, and
    cancelling a queued waiter removes its slot so a following request is admitted FIFO with no
    peer bytes for the cancelled path; h2 MAX_CONCURRENT_STREAMS=1 pending queue busy/FIFO; h2 zero
    window upload sends HEADERS only, pulls one source piece, continues control frames and
    sends credit-bounded DATA in source order/END_STREAM after WINDOW_UPDATE; response DATA
    consumer-gated WINDOW_UPDATE.
  * CV5 GOAWAY no-overlap drain, lastStreamID retry and drain deadline: stream 1 drains while
    stream 3 retries on a replacement accepted only after close 0; POST above lastStreamId
    returns typed `goAwayUnprocessed 1` with no replay; maxAttempts := 1 control (signer replay
    gates are exercised in CV10); draining pending overflow typed busy; repeated lower
    lastStreamId GOAWAY observed
    with drain/no-overlap invariants checked; HarnessClock-advanced drainDeadlineMs cancels
    leftovers typed `drainDeadline` and a deferred request lazily opens a replacement.
  * CV6 transport loss vs clean close: abrupt h1/h2 loss fails active work typed transport
    failure (h2 `connectionLost`, h1 typed adapter transport failure) without silent replay;
    started sources are not reopened/replayed; retry occurs only when allowed on a replacement
    after the failed connection; queued work follows
    replacement; clean h1 `Connection: close` and h2 end/close preserve the response outcome
    and a later request opens a fresh connection.
  * CV7 `Client.close` and worker stop: two-worker client closing/queued refusals, active drain,
    worker-lane busy close, idempotence, post-close closed, stopped executor mapping to typed
    refusals, drainDeadline expiry, and worker stop settling active/queued work held across it
    typed `laneStopped` with no hang.
  * CV8 per-worker protocol negotiation: pure `Negotiation.plan` and `Http.Protocol.decide`
    ALPN/h2c/h1/http3 evidence; cleartext live h2c and h1 peers on one origin; Standalone
    socketless https `.http2` construction, Client first-run/openStream connectionLost under an
    empty resolver for explicit `.http2` over https, and `.http3` refusals before any socket
    with same-peer `.http1` control; cross-worker divergence with separate
    standalone/client instances on different lanes; independent per-worker Client connections;
    replacement connection re-negotiation.
  * CV9 defaults merge and cross-origin redirect stripping: profile defaults/auth/overrides and
    case-insensitive overrides on Client and Standalone; same-origin redirect keeps credentials
    and an any-destination signer observes them; cross-origin redirect strips
    Authorization/Cookie/Proxy-Authorization including defaults, retains non-credential
    defaults, and the same any-destination signer observes the stripped header state; a
    bound-origin signer and foreign standalone refusal happen before foreign connect/write; hop
    cap and unsupported Location.
  * CV10 signer per attempt/hop, destination binding and streaming digest: destination-bound
    refusal before source open or sign callback (the streaming fold would show in source
    open/pull counts and a sign-hook call would surface as its refusal marker); an
    any-destination signer observes credential state after stripping with a same-origin positive
    control; per attempt/hop fresh SignerContext with no header accumulation; profile signer
    ordering and failure before any request byte; precomputed digest, streaming fold
    left-to-right with end and source read error, wholeBytes streaming refusal before source
    open, wholeOrDigest without digest refusal; hook refusal; allowRetry/profile-only/no-signer
    replay gates over GOAWAY.
  * CV11 honest gaps and limitations: h2 `.awaitOnly` (non-streaming kind) maxBodyBytes typed
    outcome observed at await while retaining HTTP/2 `.streaming` enforces incrementally at DATA
    arrival (covered by `transport-leanin-client-h2-retaining-body-bound-contract`);
    repeated lower-lastStreamId GOAWAY observed (recorded in CV5); h1 cancel/deadline terminal
    await synthetic head response (known h1 stream-policy limitation); H2 ConnectionConfig
    `limits` application (not applied), and `recvChunkSize` on the cleartext HTTP/2 route, are
    inspection limitations (known HTTP/2 config limitations; the verified-TLS HTTP/2 route
    applies `recvChunkSize` as its TLS plaintext read bound and refuses zero before connect);
    idle retention/no reconnection observed in CV1.
  * CV12 preservation/no production changes: compile-time public export/type bindings for
    `TransportLeanin.Client` and existing `TransportLeanin` Pool/H2 surfaces; the public module
    headers state no `Subclient` declaration (inspection note, not a CV12 compile-time
    assertion); root Http import closure and existing contracts are checked separately.

  Known limitations and gaps (honest, not masked):
  * Live TLS ALPN handshake is not re-run here: `lake env lean --run` loads LeanIn dynlibs
    but does not link sc_tls's `extern_lib openssl`, and this suite owns no lake_exe/lakefile
    target. CV8 verifies pure `Negotiation.plan`/`Http.Protocol.decide` evidence and cleartext
    h1/h2c loopback peers; live TLS ALPN selection/refusal remains covered by existing
    `transport-leanin-check` tls-alpn rows.
  * Retaining HTTP/2 `.streaming` enforces `maxBodyBytes` incrementally at DATA arrival (covered
    by `transport-leanin-client-h2-retaining-body-bound-contract`); non-streaming kinds such as
    `.awaitOnly` still observe the typed `bodyTooLarge` outcome at await as CV11 verifies (`4`
    observed).
  * Repeated GOAWAY with a lower lastStreamId while draining: CV5 observes that after the first
    GOAWAY the draining connection ignores a repeated lower lastStreamId GOAWAY (both streams
    complete on the old connection and no replacement is accepted); drain/no-overlap invariants
    hold and the observation is recorded as a known HTTP/2 GOAWAY-drain limitation.
  * h1 cancel/deadline terminal await returns a synthetic head response instead of a typed
    terminal failure; CV11 checks the observed `ok status 200 body ""` shape for both cancel
    and deadline and reports `GAP CV11` for the known h1 stream-policy limitation (no
    production fix).
  * H2 ConnectionConfig `limits` application (not applied), and `recvChunkSize` on the
    cleartext HTTP/2 route, are inspection limitations (known HTTP/2 config limitations; the
    verified-TLS HTTP/2 route applies `recvChunkSize` as its TLS plaintext read bound and
    refuses zero before connect); CV2 verifies only that they are part of `PoolKey`.
  * No h2 idle TTL, eviction, or background reconnect exists by design; CV1 observes idle
    retention and no background reconnect with peer accept counts.
  * Client has no `openExchange` method; CV8 uses `Client.run` and `Client.openStream` for the
    before-socket negotiation refusals.
  * The public `TransportLeanin.Client` module header and facade header name no `Subclient`; that
    absence is recorded as an inspection note rather than compiled by CV12.

  No external process, fixture file, public network, wall-clock sleep, elapsed-time assertion,
  TLS peer or model is used. Drain deadlines use `LeanIn.Runtime.HarnessClock`; ordering uses
  in-process gates, join cells and signals.

  Focused command (from the repository root):
    nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
-/
import TransportLeanin
import TransportLeanin.Pool
import TransportLeanin.Client
import TransportLeanin.H2.Carrier
import TransportLeanin.H2.Pool
import TransportLeanin.H2.Outbound
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Signer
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

namespace ClientVerificationContract

/-! ## Shared check-owned scaffolding and loopback peers -/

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
  teardown : Std.Mutex Bool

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

def PeerShared.requestTeardown (shared : PeerShared) : IO Unit :=
  shared.teardown.atomically do set true

def PeerShared.teardownRequested (shared : PeerShared) : IO Bool :=
  shared.teardown.atomically do pure (← get)

inductive PeerIoOp where
  | recv
  | send
  | shutdown
  | accept
  | close

def PeerIoOp.label : PeerIoOp → String
  | .recv => "recv"
  | .send => "send"
  | .shutdown => "shutdown"
  | .accept => "accept"
  | .close => "close"

def PeerIoOp.libuvWhat? : PeerIoOp → Option String
  | .recv => some "a socket read failed"
  | .send => some "a socket write failed"
  | .shutdown => some "shutting a socket's write side down failed"
  | .accept => some "an accept dispatch failed"
  | .close => none

/-! Exact runtime and libuv forms that mean the connection closed, reset, or broke its pipe. Only
these enumerated names and status codes are expected-close conditions; any other thrown error is a peer
I/O failure that must be recorded and surfaced through the row. -/
def peerLibuvCloseSuffixes : List String :=
  [ "ECONNRESET (-104)"
  , "ECONNABORTED (-103)"
  , "EPIPE (-32)"
  , "ECANCELED (-125)"
  , "ENOTCONN (-107)" ]

/-! Runtime teardown forms accepted only after teardown/stop was requested, never as a blanket
teardown exemption. -/
def peerTeardownCloseMessages : List String :=
  [ LeanIn.Runtime.Io.loopGoneMessage
  , LeanIn.Runtime.Io.listenerLoopGoneMessage
  , LeanIn.Runtime.Io.stoppedLoopMessage
  , "Io: the loop was stopped while a raw operation was outstanding"
  , "Io: the loop aborted an operation that was parked"
  , "Io: the connection was closed while a read was parked"
  , "Io: the listener's accept loop was stopped"
  , "Io: the libuv loop was stopped before the accept registered"
  , "Io: the loop was stopped before the accept registered"
  , "Io: the carrier loop is shutting down and has no table"
  , "Io: the carrier loop is stopping; a read cannot be admitted"
  , "Io: the carrier loop refused a read submission"
  , "Io.Conn.recv: the loop refused a read submission"
  , "Io.Conn.send: the loop refused a write submission"
  , "Io.Conn.shutdown: the loop refused a shutdown submission"
  , "Io.close: the shim refused to close the connection" ]

def isPeerLibuvCloseForm (op : PeerIoOp) (message : String) : Bool :=
  match op.libuvWhat? with
  | none => false
  | some what => peerLibuvCloseSuffixes.any (fun suffix => message == s!"{what}: {suffix}")

def isExpectedPeerIoClose (op : PeerIoOp) (teardownRequested : Bool)
    (error : IO.Error) : Bool :=
  match error, op with
  | .userError message, .accept =>
      teardownRequested &&
        (isPeerLibuvCloseForm op message || peerTeardownCloseMessages.contains message)
  | .userError message, _ =>
      isPeerLibuvCloseForm op message ||
        (teardownRequested && peerTeardownCloseMessages.contains message)
  | _, _ => false

def peerIoFailureMessage (peerKind : String) (connId? : Option Nat)
    (op : PeerIoOp) (error : IO.Error) : String :=
  let target := match connId? with
    | some connId => s!"{peerKind} peer connection {connId}"
    | none => s!"{peerKind} peer"
  s!"{target}: unexpected {op.label} error: {error}"

def PeerShared.noteUnexpectedIo (shared : PeerShared) (connId? : Option Nat)
    (op : PeerIoOp) (error : IO.Error) : IO Unit :=
  shared.recordFailure (peerIoFailureMessage "h1" connId? op error)

def PeerShared.handleIoError (shared : PeerShared) (connId : Nat)
    (op : PeerIoOp) (error : IO.Error) : IO Unit := do
  let teardown ← shared.teardownRequested
  if !(isExpectedPeerIoClose op teardown error) then
    shared.noteUnexpectedIo (some connId) op error
  shared.recordClose connId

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

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

partial def readRequestHead (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error (Option (ByteArray × ByteArray))) := do
  match findHeadEnd buf with
  | some endPos => pure (.ok (some (buf.extract 0 endPos, buf.extract endPos buf.size)))
  | none =>
      let outcome : Except IO.Error (Option ByteArray) ←
        try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (.ok got?)
        catch error => pure (.error error)
      match outcome with
      | .ok none => pure (.ok none)
      | .ok (some chunk) =>
          if chunk.isEmpty then
            readRequestHead shared connId conn hooks buf
          else
            readRequestHead shared connId conn hooks (buf ++ chunk)
      | .error error => do
          let teardown ← ioAsync (shared.teardownRequested)
          if isExpectedPeerIoClose .recv teardown error then
            pure (.ok none)
          else do
            ioAsync (shared.noteUnexpectedIo (some connId) .recv error)
            pure (.error error)

partial def readRequestBody (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (needed : Nat) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error (ByteArray × ByteArray)) := do
  if buf.size >= needed then
    pure (.ok (buf.extract 0 needed, buf.extract needed buf.size))
  else
    let outcome : Except IO.Error (Option ByteArray) ←
      try
        let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
        pure (.ok got?)
      catch error => pure (.error error)
    match outcome with
    | .ok none => pure (.ok (buf, ByteArray.empty))
    | .ok (some chunk) =>
        if chunk.isEmpty then
          readRequestBody shared connId conn hooks buf needed
        else
          readRequestBody shared connId conn hooks (buf ++ chunk) needed
    | .error error => do
        let teardown ← ioAsync (shared.teardownRequested)
        if isExpectedPeerIoClose .recv teardown error then
          pure (.ok (buf, ByteArray.empty))
        else do
          ioAsync (shared.noteUnexpectedIo (some connId) .recv error)
          pure (.error error)

def sendBytesSafe (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (bytes : ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
  if bytes.isEmpty then
    pure true
  else
    let outcome : Except IO.Error Unit ←
      try
        LeanIn.Runtime.Conn.send conn hooks bytes
        pure (.ok ())
      catch error => pure (.error error)
    match outcome with
    | .ok () => pure true
    | .error error => do
        ioAsync (shared.handleIoError connId .send error)
        pure false

def shutdownConnSafe (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error Unit ←
    try
      let _ ← LeanIn.Runtime.Conn.shutdown conn hooks
      pure (.ok ())
    catch error => pure (.error error)
  match outcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .shutdown teardown error) then
        ioAsync (shared.noteUnexpectedIo (some connId) .shutdown error)
      pure ()

def closeConnSafe (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) : LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error Unit ← ioAsync do
    try
      LeanIn.Runtime.Io.close conn
      pure (.ok ())
    catch error => pure (.error error)
  match outcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .close teardown error) then
        ioAsync (shared.noteUnexpectedIo (some connId) .close error)
      pure ()

partial def serveConnection (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readRequestHead shared connId conn hooks buf with
  | .ok none =>
      ioAsync (shared.recordClose connId)
  | .error _ =>
      ioAsync (shared.recordClose connId)
  | .ok (some (head, rest)) =>
      match parseRequestHead head with
      | none =>
          ioAsync (shared.recordFailure s!"connection {connId}: the peer could not parse a request head")
          closeConnSafe shared connId conn
          ioAsync (shared.recordClose connId)
      | some parsed =>
          match ← readRequestBody shared connId conn hooks rest parsed.contentLength with
          | .error _ =>
              ioAsync (shared.recordClose connId)
          | .ok (bodyBytes, extra) =>
              let request : PeerRequest :=
                { connId := connId, method := parsed.method, path := parsed.path,
                  head := head, body := bodyBytes }
              ioAsync (shared.recordRequest request)
              let reply ← ioAsync (shared.handler request)
              if reply.closeBeforeReply then
                shutdownConnSafe shared connId conn hooks
                ioAsync (shared.recordClose connId)
              else
                match reply.gateBeforeHead with
                | some gate =>
                    let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
                    pure ()
                | none => pure ()
                let headSent ← sendBytesSafe shared connId conn hooks reply.head
                if !headSent then
                  pure ()
                else
                  match reply.gateBeforeBody with
                  | some gate =>
                      let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
                      pure ()
                  | none => pure ()
                  let bodySent ← sendBytesSafe shared connId conn hooks reply.body
                  if !bodySent then
                    pure ()
                  else if reply.closeAfter then
                    shutdownConnSafe shared connId conn hooks
                    ioAsync (shared.recordClose connId)
                  else
                    serveConnection shared connId conn hooks extra

partial def acceptLoop (shared : PeerShared) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Except IO.Error LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (.ok conn)
    catch error => pure (.error error)
  match accepted with
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .accept teardown error) then
        ioAsync (shared.noteUnexpectedIo none .accept error)
      pure ()
  | .ok conn => do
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
  let closeOutcome : Except IO.Error Unit ← ioAsync do
    try
      LeanIn.Runtime.Listener.close listener
      pure (.ok ())
    catch error => pure (.error error)
  match closeOutcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .close teardown error) then
        ioAsync (shared.noteUnexpectedIo none .close error)
      pure ()
  let awaitOutcome : Except IO.Error Unit ←
    try
      let _ ← LeanIn.Task.MonadAwait.await acceptHandle
      pure (.ok ())
    catch error => pure (.error error)
  match awaitOutcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .accept teardown error) then
        ioAsync (shared.noteUnexpectedIo none .accept error)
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
  let teardown ← Std.Mutex.new (false : Bool)
  let shared : PeerShared :=
    { handler := handler
      clientPush := clientPush
      accepts := accepts
      requests := requests
      closeState := closeState
      failure := failure
      ready := ready
      pushRef := pushRef
      teardown := teardown }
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
    if already then pure false
    else do
      set true
      pure true
  if first then
    peer.shared.requestTeardown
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


def runStreamOpOnWorker {α : Type} (e : CheckExecutor) (worker : Nat)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async (Except String α) :=
  callOnWorker e worker (pinnedAsync action)

def isUnboundError : TransportLeanin.Client.Error → Bool
  | .unboundContext => true
  | _ => false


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
  frames : Std.Mutex (Array H2FrameRecord)
  events : Std.Mutex (Array String)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))
  teardown : Std.Mutex Bool

structure H2ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  shared : H2PeerShared
  buf : IO.Ref ByteArray

structure H2Behavior where
  settings : Array Http.H2.Codec.Settings.Setting := #[]
  closeBeforeSettings : Bool := false
  closeBeforeSettingsOn : Option (Nat → IO Bool) := none
  preSettingsGate : Option Gate := none
  h1ResponseBody : Option ByteArray := none
  onAccept : Option (H2PeerShared → Nat → IO Unit) := none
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
  ctx.shared.frames.atomically do
    let frames ← get
    set (frames.push record)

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

def H2PeerShared.requestTeardown (shared : H2PeerShared) : IO Unit :=
  shared.teardown.atomically do set true

def H2PeerShared.teardownRequested (shared : H2PeerShared) : IO Bool :=
  shared.teardown.atomically do pure (← get)

def H2PeerShared.noteUnexpectedIo (shared : H2PeerShared) (connId? : Option Nat)
    (op : PeerIoOp) (error : IO.Error) : IO Unit :=
  shared.recordFailure (peerIoFailureMessage "h2" connId? op error)

def H2PeerShared.handleIoError (shared : H2PeerShared) (connId : Nat)
    (op : PeerIoOp) (error : IO.Error) : IO Unit := do
  let teardown ← shared.teardownRequested
  if !(isExpectedPeerIoClose op teardown error) then
    shared.noteUnexpectedIo (some connId) op error
  shared.recordClose connId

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

def h2CloseConnSafe (shared : H2PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) : LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error Unit ← ioAsync do
    try
      LeanIn.Runtime.Io.close conn
      pure (.ok ())
    catch error => pure (.error error)
  match outcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .close teardown error) then
        ioAsync (shared.noteUnexpectedIo (some connId) .close error)
      pure ()

partial def h2RecvMore (ctx : H2ConnCtx) : LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Except IO.Error (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv ctx.conn ctx.hooks 65536
      pure (.ok got?)
    catch error => pure (.error error)
  match outcome with
  | .ok none => pure false
  | .ok (some bytes) =>
      if bytes.isEmpty then
        h2RecvMore ctx
      else do
        ioAsync (ctx.appendBytes bytes)
        pure true
  | .error error => do
      let teardown ← ioAsync (ctx.shared.teardownRequested)
      if isExpectedPeerIoClose .recv teardown error then
        pure false
      else do
        ioAsync (ctx.shared.noteUnexpectedIo (some ctx.connId) .recv error)
        pure false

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

def H2ConnCtx.handleSendError (ctx : H2ConnCtx) (error : IO.Error) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let teardown ← ioAsync (ctx.shared.teardownRequested)
  if isExpectedPeerIoClose .send teardown error then
    ioAsync (ctx.shared.recordClose ctx.connId)
  else do
    ioAsync (ctx.shared.noteUnexpectedIo (some ctx.connId) .send error)
    ioAsync (ctx.shared.recordClose ctx.connId)
    throw error

def H2ConnCtx.sendBytes (ctx : H2ConnCtx) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error Unit ←
    try
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      pure (.ok ())
    catch error => pure (.error error)
  match outcome with
  | .ok () => pure ()
  | .error error => ctx.handleSendError error

def H2ConnCtx.sendFrame (ctx : H2ConnCtx) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (IO.userError s!"h2 peer encode failed: {reprStr error}")
  | .ok bytes => do
      let outcome : Except IO.Error Unit ←
        try
          let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
          pure (.ok ())
        catch error => pure (.error error)
      match outcome with
      | .ok () => ioAsync (ctx.recordFrame "server" frame)
      | .error error => ctx.handleSendError error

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
        h2CloseConnSafe ctx.shared ctx.connId ctx.conn
        ioAsync (ctx.shared.recordClose ctx.connId)

partial def h2ConnectionMain (shared : H2PeerShared) (behavior : H2Behavior)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let ctx : H2ConnCtx := { connId := connId, conn := conn, hooks := hooks, shared := shared, buf := buf }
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
      h2CloseConnSafe shared connId conn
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
            h2CloseConnSafe shared connId conn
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
                h2CloseConnSafe shared connId conn
                ioAsync (shared.recordClose connId)
            | some settingsFrame =>
                ioAsync (ctx.recordFrame "client" settingsFrame)
                if settingsFrame.frameType != .settings
                    || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
                  ioAsync (shared.recordFailure
                    s!"h2 peer connection {connId}: first client frame was not SETTINGS")
                  h2CloseConnSafe shared connId conn
                  ioAsync (shared.recordClose connId)
                else do
                  match Http.H2.Codec.Settings.frame behavior.settings with
                  | .error error =>
                      ioAsync (shared.recordFailure
                        s!"h2 peer connection {connId}: invalid server settings: {reprStr error}")
                      h2CloseConnSafe shared connId conn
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
              h2CloseConnSafe shared connId conn
              ioAsync (shared.recordClose connId)
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 peer connection {connId} failed: {error}")
    h2CloseConnSafe shared connId conn
    ioAsync (shared.recordClose connId)

partial def h2AcceptLoop (shared : H2PeerShared) (behavior : H2Behavior)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Except IO.Error LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (.ok conn)
    catch error => pure (.error error)
  match accepted with
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .accept teardown error) then
        ioAsync (shared.noteUnexpectedIo none .accept error)
      pure ()
  | .ok conn => do
      let connId ← ioAsync (shared.nextConnId)
      ioAsync (shared.appendEvent s!"accept {connId}")
      match behavior.onAccept with
      | some hook => ioAsync (hook shared connId)
      | none => pure ()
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
  let closeOutcome : Except IO.Error Unit ← ioAsync do
    try
      LeanIn.Runtime.Listener.close listener
      pure (.ok ())
    catch error => pure (.error error)
  match closeOutcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .close teardown error) then
        ioAsync (shared.noteUnexpectedIo none .close error)
      pure ()
  let awaitOutcome : Except IO.Error Unit ←
    try
      let _ ← LeanIn.Task.MonadAwait.await acceptHandle
      pure (.ok ())
    catch error => pure (.error error)
  match awaitOutcome with
  | .ok () => pure ()
  | .error error => do
      let teardown ← ioAsync (shared.teardownRequested)
      if !(isExpectedPeerIoClose .accept teardown error) then
        ioAsync (shared.noteUnexpectedIo none .accept error)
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
  let frames ← Std.Mutex.new (#[] : Array H2FrameRecord)
  let events ← Std.Mutex.new (#[] : Array String)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let teardown ← Std.Mutex.new (false : Bool)
  let shared : H2PeerShared := {
    clientPush := clientPush
    accepts := accepts
    frames := frames
    events := events
    closeState := closeState
    failure := failure
    ready := ready
    pushRef := pushRef
    teardown := teardown }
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
  peer.shared.frames.atomically do pure (← get)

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
    peer.shared.requestTeardown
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

def gatedPairFrameFailures (frames : Array H2FrameRecord) (connId : Nat)
    (paths : List String) (label : String) : List String :=
  let headers := headersForConn frames connId
  let pathsSeen := headers.filterMap (·.path?)
  let headerFailures :=
    if paths.all (fun path => pathsSeen.contains path)
        && pathsSeen.length == paths.length then []
    else [s!"{label}: expected HEADERS {reprStr paths} on connection {connId}, got {reprStr pathsSeen}"]
  let sidFor (path : String) : Option UInt32 :=
    headers.findSome? fun frame =>
      if frame.path? == some path then some frame.streamId else none
  let sids := paths.filterMap sidFor
  let distinctFailures :=
    if sids.length == paths.length
        && sids.all (fun sid => (sids.filter (fun other => other == sid)).length == 1) then []
    else [s!"{label}: expected distinct stream ids for {reprStr paths} on connection {connId}, got {reprStr sids}"]
  let bindingFailures :=
    paths.foldl (fun acc path =>
      match sidFor path with
      | none => acc ++ [s!"{label}: no client HEADERS stream id for {path} on connection {connId}"]
      | some sid =>
          let responses := frames.toList.filter fun frame =>
            frame.direction == "server" && frame.connId == connId
              && frame.streamId == sid
          let hasHeaders := responses.any (fun frame => frame.kind == "HEADERS")
          let hasData := responses.any (fun frame =>
            frame.kind == "DATA" && frame.endStream)
          if hasHeaders && hasData then acc
          else acc ++ [s!"{label}: stream {sid} for {path} on connection {connId} missing server HEADERS/DATA response"]) []
  let orderFailures :=
    let list := frames.toList
    let firstServerResponse? := list.findIdx? fun frame =>
      frame.direction == "server" && frame.connId == connId
        && frame.kind == "HEADERS" && sids.contains frame.streamId
    paths.foldl (fun acc path =>
      match list.findIdx? (fun frame =>
              frame.direction == "client" && frame.kind == "HEADERS"
                && frame.connId == connId && frame.path? == some path),
            firstServerResponse? with
      | some clientIdx, some serverIdx =>
          if clientIdx < serverIdx then acc
          else acc ++ [s!"{label}: client HEADERS {path} at {clientIdx} not before server response at {serverIdx}"]
      | none, _ => acc ++ [s!"{label}: missing client HEADERS for {path} on connection {connId}"]
      | _, none => acc ++ [s!"{label}: no server response HEADERS on connection {connId}"]) []
  headerFailures ++ distinctFailures ++ bindingFailures ++ orderFailures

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

def signingCredentialState (headers : Array Header) : String :=
  if headers.any fun header =>
      header.nameEq "Authorization" || header.nameEq "Cookie"
        || header.nameEq "Proxy-Authorization"
    then "credentials" else "stripped"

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



def originOfPort? (port : Nat) : Option Http.Client.Origin :=
  Http.Client.Origin.ofUrl?
    { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }

def isProtocolRefusedTransportFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.protocolRefused _) => true
  | _ => false

def isTypedTransportFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.connectionLost _) => true
  | .transport (.transport _) => true
  | _ => false

def isProtocolRefusedStreamFailure :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.protocolRefused _)) => true
  | _ => false

def expectProtocolRefusedError {α : Type} (label : String)
    (outcome : Except TransportLeanin.Client.Error α) : List String :=
  match outcome with
  | .error (.protocolRefused _) => []
  | .error err => [s!"{label}: expected .error (.protocolRefused _), got {reprStr err}"]
  | .ok _ => [s!"{label}: expected .error (.protocolRefused _), got .ok"]

def noteFailures' (ref : Std.Mutex (List String)) (failures : List String) : IO Unit := do
  if !failures.isEmpty then
    ref.atomically do
      let current ← get
      set (current ++ failures)

structure H2PairPending where
  connId : Nat
  path : String
  streamId : UInt32

structure H2PairGateState where
  pending : List H2PairPending := []
  bothSeen : Bool := false
  abort : Bool := false

structure H2PairGate where
  paths : List String
  gate : Gate
  state : Std.Mutex H2PairGateState
  expected : Std.Mutex (Option Nat)

def H2PairGate.new (paths : List String) : IO H2PairGate := do
  let gate ← Gate.new
  let state ← Std.Mutex.new ({} : H2PairGateState)
  let expected ← Std.Mutex.new (none : Option Nat)
  pure { paths := paths, gate := gate, state := state, expected := expected }

def H2PairGate.arm (pair : H2PairGate) (expectedConnId : Nat) : IO Unit :=
  pair.expected.atomically do
    set (some expectedConnId)

def H2PairGate.disarm (pair : H2PairGate) : IO Unit :=
  pair.expected.atomically do
    set (none : Option Nat)

def H2PairGate.abortIfExtra (pair : H2PairGate) (shared : H2PeerShared)
    (connId : Nat) : IO Unit := do
  let extra : Bool ← pair.expected.atomically do
    match ← get with
    | some expected => pure (connId > expected)
    | none => pure false
  if extra then do
    pair.state.atomically do
      let state ← get
      set { state with abort := true }
    let push ← shared.push
    Gate.resolve pair.gate push

def H2PairGate.snapshot (pair : H2PairGate) : IO H2PairGateState :=
  pair.state.atomically do pure (← get)

def H2PairGate.onHeaders (pair : H2PairGate) (ctx : H2ConnCtx)
    (path : String) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let decision ← ioAsync (pair.state.atomically do
    let state ← get
    if state.abort then
      pure (some (#[] : Array (String × UInt32)))
    else
      let pending := state.pending ++
        [{ connId := ctx.connId, path := path, streamId := streamId }]
      let onThisConn := pending.filter fun entry => entry.connId == ctx.connId
      let pathsHere := onThisConn.map fun entry => entry.path
      if pair.paths.all (fun expected => pathsHere.contains expected) then
        set { state with pending := pending, bothSeen := true }
        pure (some (onThisConn.toArray.map fun entry => (entry.path, entry.streamId)))
      else do
        set { state with pending := pending }
        pure none)
  match decision with
  | some entries => do
      let push ← ioAsync ctx.shared.push
      let _ ← ioAsync (Gate.resolve pair.gate push)
      if entries.isEmpty then do
        let _ ← ctx.sendResponse streamId path.toUTF8
        pure ()
      else do
        for (entryPath, entryStreamId) in entries do
          let _ ← ctx.sendResponse entryStreamId entryPath.toUTF8
          pure ()
  | none => do
      let _ ← LeanIn.Task.MonadAsync.spawn (do
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await pair.gate)
        let aborted ← ioAsync (pair.state.atomically do
          let state ← get
          pure state.abort)
        if aborted then do
          let _ ← ctx.sendResponse streamId path.toUTF8
          pure ()
        else pure ())
      pure ()

/-! ## Row CV1 - connection counts and lazy single-flight open -/

def runCV1 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let gateH1A ← Gate.new
  let seenH1A ← Signal.new
  let gateG1 ← Gate.new
  let seenG1 ← Signal.new
  let gateG2 ← Gate.new
  let seenG2 ← Signal.new
  let racePair ← H2PairGate.new ["/race1", "/race2"]
  let standPair ← H2PairGate.new ["/s1", "/s2"]
  let standConnRef ← IO.mkRef (none : Option Nat)
  let behaviorA : H2Behavior := {
    onAccept := some fun shared connId => do
      racePair.abortIfExtra shared connId
      standPair.abortIfExtra shared connId
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path =>
          if racePair.paths.contains path then do
            let _ ← racePair.onHeaders ctx path frame.streamId
            pure true
          else if standPair.paths.contains path then do
            let _ ← standPair.onHeaders ctx path frame.streamId
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId path.toUTF8
            pure true
      | _, _ => pure true }
  let behaviorB : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _ => pure true }
  let h1Handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/h1a" => do
        Signal.resolve seenH1A driverPush
        pure (mkReply "200 OK" [] "h1a".toUTF8 (gateBeforeHead := some gateH1A))
    | "/g1" => do
        Signal.resolve seenG1 driverPush
        pure (mkReply "200 OK" [] "g1".toUTF8 (gateBeforeHead := some gateG1))
    | "/g2" => do
        Signal.resolve seenG2 driverPush
        pure (mkReply "200 OK" [] "g2".toUTF8 (gateBeforeHead := some gateG2))
    | path => pure (mkReply "200 OK" [] path.toUTF8)
  let cfgClient := makeClientConfig (.negotiate) (pendingLimit := 16)
  let peersH2? ← startH2PeerList driverPush [behaviorA, behaviorB]
  match peersH2? with
  | .error detail => finishRow "CV1" [s!"CV1 failed to start h2 peers: {detail}"]
  | .ok h2Peers =>
    match h2Peers with
    | [peerA, peerB] =>
      match ← startH1PeerList driverPush [h1Handler] with
      | .error detail =>
          let _ ← stopH2PeerList h2Peers
          finishRow "CV1" [s!"CV1 failed to start h1 peer: {detail}"]
      | .ok h1Peers =>
        match h1Peers with
        | [peerH1] => do
            let portA := peerA.port
            let portB := peerB.port
            let portH1 := peerH1.port
            let failRef ← Std.Mutex.new ([] : List String)
            match ← TransportLeanin.Client.Client.new e cfgClient controls with
            | .error err => do
                let s1 ← stopH1PeerList h1Peers
                let s2 ← stopH2PeerList h2Peers
                finishRow "CV1" ([s!"CV1 Client.new failed: {reprStr err}"] ++ s1 ++ s2)
            | .ok client => do
                let acceptsStartA ← peerA.acceptsCount
                let acceptsStartB ← peerB.acceptsCount
                let acceptsStartH1 ← peerH1.acceptsCount
                let _ ← noteFailures' failRef
                  ((if acceptsStartA == 0 && acceptsStartB == 0 && acceptsStartH1 == 0 then []
                    else [s!"CV1 construction opened sockets: A={acceptsStartA} B={acceptsStartB} H1={acceptsStartH1}"]))
                let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
                let driver : LeanIn.Task.Async Unit := do
                  -- (a) both first requests are spawned behind a barrier before either is
                  -- awaited; the peer holds both responses until both distinct HEADERS arrive
                  -- on the one accepted connection.
                  let raceReady1 ← Signal.new
                  let raceReady2 ← Signal.new
                  let raceGo ← Gate.new
                  LeanIn.Task.Async.ofIO (racePair.arm acceptsStartA)
                  let t1 ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve raceReady1 driverPush)
                    let _ ← Gate.await raceGo
                    callOnWorker e 0 (pinnedAsync
                      (TransportLeanin.Client.Client.run client (getRequest portA "/race1"))))
                  let t2 ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve raceReady2 driverPush)
                    let _ ← Gate.await raceGo
                    callOnWorker e 0 (pinnedAsync
                      (TransportLeanin.Client.Client.run client (getRequest portA "/race2"))))
                  let _ ← Signal.await raceReady1
                  let _ ← Signal.await raceReady2
                  LeanIn.Task.Async.ofIO (Gate.resolve raceGo driverPush)
                  let r1 ← LeanIn.Task.Async.await t1
                  let _ ← checkCall failRef "CV1 first race request" r1
                    (fun o => expectH2Outcome "CV1 /race1" 200 "/race1" [] o)
                  let r2 ← LeanIn.Task.Async.await t2
                  let _ ← checkCall failRef "CV1 second race request" r2
                    (fun o => expectH2Outcome "CV1 /race2" 200 "/race2" [] o)
                  let acceptsRace ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsRace == 1 then []
                     else [s!"CV1 concurrent first requests expected one connection, got {acceptsRace}"])
                  LeanIn.Task.Async.ofIO (racePair.disarm)
                  -- (b) second worker opens its own connection.
                  let w1 ← callOnWorker e 1 (pinnedAsync
                    (TransportLeanin.Client.Client.run client (getRequest portA "/w1")))
                  let _ ← checkCall failRef "CV1 worker-1 run" w1
                    (fun o => expectH2Outcome "CV1 /w1" 200 "/w1" [] o)
                  let acceptsA2 ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsA2 == 2 then []
                     else [s!"CV1 second worker expected two per-worker connections, got {acceptsA2}"])
                  -- (c) second origin opens distinct connection.
                  let b1 ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.run client (getRequest portB "/other-origin")))
                  let _ ← checkCall failRef "CV1 second origin" b1
                    (fun o => expectH2Outcome "CV1 /other-origin" 200 "/other-origin" [] o)
                  let acceptsB1 ← LeanIn.Task.Async.ofIO (peerB.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsB1 == 1 then []
                     else [s!"CV1 second origin expected one connection, got {acceptsB1}"])
                  -- (d) idle retention: no background reconnect or close.
                  let headersBeforeIdle ← LeanIn.Task.Async.ofIO (peerA.framesSnapshot)
                  for _ in [0:4] do
                    yieldOneRound
                  let acceptsIdle ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                  let closesIdle ← LeanIn.Task.Async.ofIO (peerA.closesSnapshot)
                  let headersAfterIdle ← LeanIn.Task.Async.ofIO (peerA.framesSnapshot)
                  let _ ← noteFailures failRef
                    ((if acceptsIdle == 2 then []
                      else [s!"CV1 idle client opened another connection: accepts {acceptsIdle}"])
                     ++ (if closesIdle.isEmpty then []
                         else [s!"CV1 idle client closed connection: {closesIdle.toList}"])
                     ++ (if headersBeforeIdle.size == headersAfterIdle.size then []
                         else ["CV1 idle client sent frames without a request"]))
                  -- (e) Standalone h2 concurrent requests use one connection.
                  let sCfg ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portA (.negotiate) (pendingLimit := 16))
                  match ← callOnWorker e 0
                      (pinnedAsync (TransportLeanin.Client.Standalone.new e sCfg controls)) with
                  | .error msg => noteFailures failRef [s!"CV1 standalone new: {msg}"]
                  | .ok (.error err) => noteFailures failRef [s!"CV1 standalone new error {reprStr err}"]
                  | .ok (.ok s1) => do
                      let acceptsBeforeS ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                      LeanIn.Task.Async.ofIO (standConnRef.set (some acceptsBeforeS))
                      LeanIn.Task.Async.ofIO (standPair.arm acceptsBeforeS)
                      let standReady1 ← Signal.new
                      let standReady2 ← Signal.new
                      let standGo ← Gate.new
                      let st1 ← LeanIn.Task.Async.spawn (do
                        let _ ← LeanIn.Task.Async.ofIO (Signal.resolve standReady1 driverPush)
                        let _ ← Gate.await standGo
                        callOnWorker e 0 (pinnedAsync
                          (TransportLeanin.Client.Standalone.run s1 (getRequest portA "/s1"))))
                      let st2 ← LeanIn.Task.Async.spawn (do
                        let _ ← LeanIn.Task.Async.ofIO (Signal.resolve standReady2 driverPush)
                        let _ ← Gate.await standGo
                        callOnWorker e 0 (pinnedAsync
                          (TransportLeanin.Client.Standalone.run s1 (getRequest portA "/s2"))))
                      let _ ← Signal.await standReady1
                      let _ ← Signal.await standReady2
                      LeanIn.Task.Async.ofIO (Gate.resolve standGo driverPush)
                      let sr1 ← LeanIn.Task.Async.await st1
                      let sr2 ← LeanIn.Task.Async.await st2
                      let _ ← checkCall failRef "CV1 standalone s1" sr1
                        (fun o => expectH2Outcome "CV1 /s1" 200 "/s1" [] o)
                      let _ ← checkCall failRef "CV1 standalone s2" sr2
                        (fun o => expectH2Outcome "CV1 /s2" 200 "/s2" [] o)
                      let acceptsAfterS ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                      let _ ← noteFailures failRef
                        (if acceptsAfterS == acceptsBeforeS + 1 then []
                         else [s!"CV1 standalone concurrent h2 expected one new connection, delta {acceptsAfterS - acceptsBeforeS}"])
                      LeanIn.Task.Async.ofIO (standPair.disarm)
                      -- two standalones on the same worker/origin are independent (no registry)
                      match ← callOnWorker e 0
                          (pinnedAsync (TransportLeanin.Client.Standalone.new e sCfg controls)) with
                      | .error msg => noteFailures failRef [s!"CV1 second standalone new: {msg}"]
                      | .ok (.error err) => noteFailures failRef [s!"CV1 second standalone error {reprStr err}"]
                      | .ok (.ok s2) => do
                          let sr3 ← callOnWorker e 0 (pinnedAsync
                            (TransportLeanin.Client.Standalone.run s2 (getRequest portA "/s3")))
                          let _ ← checkCall failRef "CV1 second standalone s3" sr3
                            (fun o => expectH2Outcome "CV1 /s3" 200 "/s3" [] o)
                          let acceptsAfterS2 ← LeanIn.Task.Async.ofIO (peerA.acceptsCount)
                          let _ ← noteFailures failRef
                            (if acceptsAfterS2 == acceptsAfterS + 1 then []
                             else [s!"CV1 two standalones expected independent connections, delta {acceptsAfterS2 - acceptsAfterS}"])
                          let c2 ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close s2))
                          let _ ← checkCall failRef "CV1 s2 close" c2
                            (fun o => match o with | .ok none => [] | .ok (some e) => [s!"CV1 s2 close some {reprStr e}"] | .error e => [s!"CV1 s2 close err {reprStr e}"])
                      let c1 ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close s1))
                      let _ ← checkCall failRef "CV1 s1 close" c1
                        (fun o => match o with | .ok none => [] | .ok (some e) => [s!"CV1 s1 close some {reprStr e}"] | .error e => [s!"CV1 s1 close err {reprStr e}"])
                  -- (f) h1 default (maxConnections omitted) accepts one connection.
                  match originOfPort? portH1 with
                  | none => noteFailures failRef ["CV1 h1 origin could not be formed"]
                  | some h1Origin => do
                      let cfgDefault : TransportLeanin.Client.Standalone.Config := {
                        destination := { origin := h1Origin, protocol := .http1 } }
                      match ← callOnWorker e 0
                          (pinnedAsync (TransportLeanin.Client.Standalone.new e cfgDefault controls)) with
                      | .error msg => noteFailures failRef [s!"CV1 h1 default new: {msg}"]
                      | .ok (.error err) => noteFailures failRef [s!"CV1 h1 default new error {reprStr err}"]
                      | .ok (.ok sDef) => do
                          let tA ← LeanIn.Task.Async.spawn
                            (callOnWorker e 0 (pinnedAsync
                              (TransportLeanin.Client.Standalone.run sDef (getRequest portH1 "/h1a"))))
                          let _ ← Signal.await seenH1A
                          let startedB ← Signal.new
                          let tB ← LeanIn.Task.Async.spawn (callOnWorker e 0 (pinnedAsync do
                            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedB driverPush)
                            TransportLeanin.Client.Standalone.run sDef (getRequest portH1 "/h1b")))
                          let _ ← Signal.await startedB
                          yieldOneRound
                          let reqsHeld ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                          let accHeld ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let _ ← noteFailures failRef
                            ((if accHeld == 1 then [] else [s!"CV1 h1 default expected one accept, got {accHeld}"])
                             ++ (if pathsOf reqsHeld == ["/h1a"] then []
                                 else [s!"CV1 h1 default queued request wrote bytes: {pathsOf reqsHeld}"]))
                          LeanIn.Task.Async.ofIO (peerH1.release gateH1A)
                          let ra ← LeanIn.Task.Async.await tA
                          let rb ← LeanIn.Task.Async.await tB
                          let _ ← checkCall failRef "CV1 h1 default a" ra
                            (fun o => expectOkOutcome "CV1 /h1a" 200 "h1a" [] o)
                          let _ ← checkCall failRef "CV1 h1 default b" rb
                            (fun o => expectOkOutcome "CV1 /h1b" 200 "/h1b" [] o)
                          let cDef ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close sDef))
                          let _ ← checkCall failRef "CV1 h1 default close" cDef
                            (fun o => match o with | .ok none => [] | .ok (some e) => [s!"CV1 h1 default close some {reprStr e}"] | .error e => [s!"CV1 h1 default close err {reprStr e}"])
                      -- (g) h1 maxConnections := 2 lazy growth, queue, bound, reuse.
                      let cfgGrow ← LeanIn.Task.Async.ofIO
                        (makeStandaloneConfigFor "http" portH1 (.http1)
                          (maxConnections := 2) (pendingLimit := 4))
                      match ← callOnWorker e 0
                          (pinnedAsync (TransportLeanin.Client.Standalone.new e cfgGrow controls)) with
                      | .error msg => noteFailures failRef [s!"CV1 h1 grow new: {msg}"]
                      | .ok (.error err) => noteFailures failRef [s!"CV1 h1 grow new error {reprStr err}"]
                      | .ok (.ok sGrow) => do
                          let accNew ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let g1 ← LeanIn.Task.Async.spawn
                            (callOnWorker e 0 (pinnedAsync
                              (TransportLeanin.Client.Standalone.run sGrow (getRequest portH1 "/g1"))))
                          let _ ← Signal.await seenG1
                          let acc1 ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let g2 ← LeanIn.Task.Async.spawn
                            (callOnWorker e 0 (pinnedAsync
                              (TransportLeanin.Client.Standalone.run sGrow (getRequest portH1 "/g2"))))
                          let _ ← Signal.await seenG2
                          let acc2 ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let g3Started ← Signal.new
                          let g3 ← LeanIn.Task.Async.spawn (callOnWorker e 0 (pinnedAsync do
                            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve g3Started driverPush)
                            TransportLeanin.Client.Standalone.run sGrow (getRequest portH1 "/g3")))
                          let _ ← Signal.await g3Started
                          yieldOneRound
                          let reqsG ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                          let acc3 ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let _ ← noteFailures failRef
                            ((if accNew == acc2 - 2 || acc2 == accNew + 2 then []
                              else [s!"CV1 h1 grow expected two new accepts, before {accNew} after {acc2}"])
                             ++ (if acc1 == accNew + 1 then []
                                 else [s!"CV1 h1 grow first request expected one accept, got {acc1}"])
                             ++ (if acc3 == acc2 then []
                                 else [s!"CV1 h1 grow third request exceeded bound: accepts {acc3} vs {acc2}"])
                             ++ (if pathsOf reqsG == ["/h1a", "/h1b", "/g1", "/g2"] then []
                                 else [s!"CV1 h1 grow third request wrote bytes while both held: {pathsOf reqsG}"]))
                          LeanIn.Task.Async.ofIO (peerH1.release gateG1)
                          LeanIn.Task.Async.ofIO (peerH1.release gateG2)
                          let rg1 ← LeanIn.Task.Async.await g1
                          let rg2 ← LeanIn.Task.Async.await g2
                          let rg3 ← LeanIn.Task.Async.await g3
                          let _ ← checkCall failRef "CV1 grow g1" rg1
                            (fun o => expectOkOutcome "CV1 /g1" 200 "g1" [] o)
                          let _ ← checkCall failRef "CV1 grow g2" rg2
                            (fun o => expectOkOutcome "CV1 /g2" 200 "g2" [] o)
                          let _ ← checkCall failRef "CV1 grow g3" rg3
                            (fun o => expectOkOutcome "CV1 /g3" 200 "/g3" [] o)
                          let accIdle ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let rg4 ← callOnWorker e 0 (pinnedAsync
                            (TransportLeanin.Client.Standalone.run sGrow (getRequest portH1 "/g4")))
                          let _ ← checkCall failRef "CV1 grow g4" rg4
                            (fun o => expectOkOutcome "CV1 /g4" 200 "/g4" [] o)
                          let accAfter4 ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                          let _ ← noteFailures failRef
                            ((if accIdle == acc2 then []
                              else [s!"CV1 h1 grow idle accepts {accIdle} != {acc2}"])
                             ++ (if accAfter4 == acc2 then []
                                 else [s!"CV1 h1 grow later request opened new connection: {accAfter4} vs {acc2}"]))
                          let cGrow ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close sGrow))
                          let _ ← checkCall failRef "CV1 h1 grow close" cGrow
                            (fun o => match o with | .ok none => [] | .ok (some e) => [s!"CV1 h1 grow close some {reprStr e}"] | .error e => [s!"CV1 h1 grow close err {reprStr e}"])
                  let closeClient ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close client)
                  let _ ← noteFailures failRef
                    (match closeClient with | none => [] | some err => [s!"CV1 Client.close returned {reprStr err}"])
                  peerA.awaitCloses 2
                  peerB.awaitCloses 1
                let failures ← do
                  try
                    LeanIn.Runtime.runFresh e driver
                    failRef.atomically do pure (← get)
                  finally
                    finishCarriers worker1Carriers
                let framesA ← peerA.framesSnapshot
                let framesB ← peerB.framesSnapshot
                let acceptsA ← peerA.acceptsCount
                let acceptsB ← peerB.acceptsCount
                let acceptsH1 ← peerH1.acceptsCount
                let closesH1 ← peerH1.closesSnapshot
                let reqsH1 ← peerH1.requestsSnapshot
                let headersA0 := (headersForConn framesA 0).filterMap (·.path?)
                let headersA1 := (headersForConn framesA 1).filterMap (·.path?)
                let h1Paths := pathsOf reqsH1
                let raceState ← racePair.snapshot
                let standState ← standPair.snapshot
                let standConn? ← standConnRef.get
                let racePairFailures :=
                  gatedPairFrameFailures framesA 0 ["/race1", "/race2"] "CV1 race"
                let standPairFailures :=
                  match standConn? with
                  | none => ["CV1 standalone expected new connection was not recorded"]
                  | some expectedConn =>
                      gatedPairFrameFailures framesA expectedConn ["/s1", "/s2"] "CV1 standalone"
                let allFailures := failures
                  ++ (if acceptsA == 4 then []
                      else [s!"CV1 peerA expected 4 accepts (client w0, w1, standalone s1, s2), got {acceptsA}"])
                  ++ (if acceptsB == 1 then []
                      else [s!"CV1 peerB expected 1 accept, got {acceptsB}"])
                  ++ (if acceptsH1 == 3 then []
                      else [s!"CV1 h1 peer expected 3 accepts (default 1 + grow 2), got {acceptsH1}"])
                  ++ (if ["/race1", "/race2"].all (fun p => headersA0.contains p)
                        && headersA0.length == 2 then []
                      else [s!"CV1 worker0 race HEADERS mismatch: {reprStr headersA0}"])
                  ++ racePairFailures
                  ++ (if raceState.bothSeen && !raceState.abort then []
                      else [s!"CV1 race gate state mismatch: bothSeen={raceState.bothSeen} abort={raceState.abort}"])
                  ++ standPairFailures
                  ++ (if standState.bothSeen && !standState.abort then []
                      else [s!"CV1 standalone gate state mismatch: bothSeen={standState.bothSeen} abort={standState.abort}"])
                  ++ (if headersA1.contains "/w1" then []
                      else [s!"CV1 worker1 HEADERS missing /w1: {reprStr headersA1}"])
                  ++ (if singleHeaderPath? framesB 0 == some "/other-origin" then []
                      else [s!"CV1 origin B HEADERS mismatch"])
                  ++ (if h1Paths == ["/h1a", "/h1b", "/g1", "/g2", "/g3", "/g4"] then []
                      else [s!"CV1 h1 paths mismatch: {reprStr h1Paths}"])
                  ++ (if closesH1.size >= 3 then []
                      else [s!"CV1 h1 expected closes of 3 connections, got {closesH1.toList}"])
                let pA ← peerA.failureText?
                let pB ← peerB.failureText?
                let pH1 ← peerH1.failureText?
                let s1 ← stopH1PeerList h1Peers
                let s2 ← stopH2PeerList h2Peers
                finishRow "CV1" (allFailures
                  ++ s1.map (fun d => s!"CV1 h1 peer teardown failed: {d}")
                  ++ s2.map (fun d => s!"CV1 h2 peer teardown failed: {d}")
                  ++ (match pA with | some d => [s!"CV1 peerA failure: {d}"] | none => [])
                  ++ (match pB with | some d => [s!"CV1 peerB failure: {d}"] | none => [])
                  ++ (match pH1 with | some d => [s!"CV1 peerH1 failure: {d}"] | none => []))
        | _ => do
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV1" (["CV1 expected one h1 peer"] ++ s1 ++ s2)
    | _ =>
        let _ ← stopH2PeerList h2Peers
        finishRow "CV1" ["CV1 expected two h2 peers"]

/-! ## Row CV2 - OriginPool refcount and compatibility key -/

def runCV2 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let eOther ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let behavior : H2Behavior := {
    h1ResponseBody := some "h1-ok".toUTF8
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _ => pure true }
  let pool1 ← TransportLeanin.Client.OriginPool.new e controls
  let countA ← IO.mkRef (0 : Nat)
  let countB ← IO.mkRef (0 : Nat)
  let resolverA : LeanIn.Net.Resolver := {
    source := .custom
    resolve := fun host port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let n ← countA.get
        countA.set (n + 1))
      LeanIn.Net.Resolver.default.resolve host port }
  let resolverB : LeanIn.Net.Resolver := {
    source := .custom
    resolve := fun host port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let n ← countB.get
        countB.set (n + 1))
      LeanIn.Net.Resolver.default.resolve host port }
  let baseCfg := makeClientConfig (.negotiate) (pool := some pool1) (pendingLimit := 16)
  let cfgA := { baseCfg with connection := { baseCfg.connection with resolver := resolverA } }
  let cfgB := { baseCfg with connection := { baseCfg.connection with resolver := resolverB } }
  let cfgKey := makeClientConfig (.negotiate) (pool := some pool1) (pendingLimit := 16)
    (recvChunkSize := 32768)
  match ← TransportLeanin.Client.Client.new e cfgA controls,
        ← TransportLeanin.Client.Client.new e cfgB controls,
        ← TransportLeanin.Client.Client.new e cfgKey controls with
  | .error err, _, _ => finishRow "CV2" [s!"CV2 client A new failed: {reprStr err}"]
  | _, .error err, _ => finishRow "CV2" [s!"CV2 client B new failed: {reprStr err}"]
  | _, _, .error err => finishRow "CV2" [s!"CV2 client key new failed: {reprStr err}"]
  | .ok cA, .ok cB, .ok cKey => do
      let failRef ← Std.Mutex.new ([] : List String)
      -- Pure public poolKey equality/inequality checks.
      match originOfPort? 1, originOfPort? 2 with
      | some o1, some o2 =>
          let cfg : TransportLeanin.Client.ConnectionConfig := {}
          let keyO1 := cfg.poolKey o1
          let keyO2 := cfg.poolKey o2
          let oAlt := Http.Client.Origin.ofUrl?
            { scheme := "http", host := "127.0.0.1", port := some 1, path := "/other" }
          let pathKeyEqual := match oAlt with
            | some oAltVal => o1 == oAltVal && cfg.poolKey oAltVal == keyO1
            | none => false
          let keyOf (c : TransportLeanin.Client.ConnectionConfig) : TransportLeanin.Client.PoolKey :=
            c.poolKey o1
          let cfgProtocol : TransportLeanin.Client.ConnectionConfig :=
            { cfg with protocol := .http1 }
          let protocolKey := keyOf cfgProtocol
          let cfgCa : TransportLeanin.Client.ConnectionConfig :=
            { cfg with tls := { cfg.tls with verification := { caFile := some "ca.pem" } } }
          let caKey := keyOf cfgCa
          let idVal : Http.Client.ClientIdentity :=
            { certFile := "cert.pem", keyFile := "key.pem" }
          let tlsId : Http.Client.TlsConfig :=
            { cfg.tls with clientIdentity := some idVal }
          let cfgId : TransportLeanin.Client.ConnectionConfig :=
            { cfg with tls := tlsId }
          let idKey := keyOf cfgId
          let cfgPha : TransportLeanin.Client.ConnectionConfig :=
            { cfg with tls := { cfg.tls with postHandshakeAuth := true } }
          let phaKey := keyOf cfgPha
          let cfgLimitsHead : TransportLeanin.Client.ConnectionConfig :=
            { cfg with limits := { cfg.limits with maxHeadBytes := 64 } }
          let limitsHeadKey := keyOf cfgLimitsHead
          let cfgLimitsFields : TransportLeanin.Client.ConnectionConfig :=
            { cfg with limits := { cfg.limits with maxHeaderFields := 8 } }
          let limitsFieldsKey := keyOf cfgLimitsFields
          let cfgLimitsBody : TransportLeanin.Client.ConnectionConfig :=
            { cfg with limits := { cfg.limits with maxBodyBytes := 128 } }
          let limitsBodyKey := keyOf cfgLimitsBody
          let cfgChunk : TransportLeanin.Client.ConnectionConfig :=
            { cfg with recvChunkSize := 123 }
          let chunkKey := keyOf cfgChunk
          let cfgTimeout : TransportLeanin.Client.ConnectionConfig :=
            { cfg with connectTimeout := Std.Time.Millisecond.Offset.ofNat 5000 }
          let timeoutKey := keyOf cfgTimeout
          let cfgResA : TransportLeanin.Client.ConnectionConfig :=
            { cfg with resolver := resolverA }
          let resolverKeyA := keyOf cfgResA
          let cfgResB : TransportLeanin.Client.ConnectionConfig :=
            { cfg with resolver := resolverB }
          let resolverKeyB := keyOf cfgResB
          let pureFailures : List String :=
            (if keyO1 != keyO2 then [] else ["CV2 poolKey origin inequality failed"])
            ++ (if pathKeyEqual then [] else ["CV2 poolKey path/query exclusion equality failed"])
            ++ (if protocolKey != keyO1 then [] else ["CV2 poolKey protocol inequality failed"])
            ++ (if caKey != keyO1 then [] else ["CV2 poolKey tls verification inequality failed"])
            ++ (if idKey != keyO1 then [] else ["CV2 poolKey mTLS clientIdentity inequality failed"])
            ++ (if phaKey != keyO1 then [] else ["CV2 poolKey postHandshakeAuth inequality failed"])
            ++ (if limitsHeadKey != keyO1 then [] else ["CV2 poolKey limits.maxHeadBytes inequality failed"])
            ++ (if limitsFieldsKey != keyO1 then [] else ["CV2 poolKey limits.maxHeaderFields inequality failed"])
            ++ (if limitsBodyKey != keyO1 then [] else ["CV2 poolKey limits.maxBodyBytes inequality failed"])
            ++ (if chunkKey != keyO1 then [] else ["CV2 poolKey recvChunkSize inequality failed"])
            ++ (if timeoutKey != keyO1 then [] else ["CV2 poolKey connectTimeout inequality failed"])
            ++ (if resolverKeyA == resolverKeyB then [] else ["CV2 poolKey resolver exclusion equality failed"])
          noteFailures' failRef pureFailures
      | _, _ => noteFailures' failRef ["CV2 could not form pure origins"]
      withH2Peer clientPush behavior "CV2" fun peer => do
        let port := peer.port
        let driver : LeanIn.Task.Async Unit := do
          let accepts0 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if accepts0 == 0 then [] else [s!"CV2 construction opened {accepts0} sockets"])
          -- Shared pool entry along with resolver-exclusion sharing.
          let aOut ← TransportLeanin.Client.Client.run cA (getRequest port "/share1")
          let _ ← noteFailures failRef (expectH2Outcome "CV2 /share1" 200 "/share1" [] aOut)
          let bOut ← TransportLeanin.Client.Client.run cB (getRequest port "/share2")
          let _ ← noteFailures failRef (expectH2Outcome "CV2 /share2" 200 "/share2" [] bOut)
          let acceptsShare ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let framesShare ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let cAUsed ← LeanIn.Task.Async.ofIO countA.get
          let cBUsed ← LeanIn.Task.Async.ofIO countB.get
          let _ ← noteFailures failRef
            ((if acceptsShare == 1 then [] else [s!"CV2 shared pooled clients expected one accept, got {acceptsShare}"])
             ++ (if headerPathsOf framesShare == ["/share1", "/share2"] then []
                 else [s!"CV2 shared pool HEADERS mismatch: {reprStr (headerPathsOf framesShare)}"])
             ++ (if cAUsed == 1 && cBUsed == 0 then []
                 else [s!"CV2 resolver exclusion expected opening owner resolver used once (A={cAUsed}, B={cBUsed})"]))
          -- Closing one leaves the shared connection; closing? cB still holds it.
          let closeA ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close cA)
          let _ ← noteFailures failRef
            (match closeA with | none => [] | some err => [s!"CV2 close cA returned {reprStr err}"])
          let closesAfterA ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closesAfterA.isEmpty then [] else [s!"CV2 closing cA closed shared connection: {closesAfterA.toList}"])
          let stillOut ← TransportLeanin.Client.Client.run cB (getRequest port "/still")
          let _ ← noteFailures failRef (expectH2Outcome "CV2 /still after cA close" 200 "/still" [] stillOut)
          let acceptsStill ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsStill == 1 then [] else [s!"CV2 /still reused shared entry expected 1 accept, got {acceptsStill}"])
          -- Differing recvChunkSize creates a separate entry.
          let keyOut ← TransportLeanin.Client.Client.run cKey (getRequest port "/key")
          let _ ← noteFailures failRef (expectH2Outcome "CV2 /key" 200 "/key" [] keyOut)
          let acceptsKey ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let framesKey ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let _ ← noteFailures failRef
            ((if acceptsKey == 2 then [] else [s!"CV2 differing recvChunkSize expected 2 accepts, got {acceptsKey}"])
             ++ (if singleHeaderPath? framesKey 1 == some "/key" then []
                 else [s!"CV2 differing key expected /key on conn1"]))
          -- Closing cB (last ref of first entry) closes connection 0 observably.
          let closeB ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close cB)
          let _ ← noteFailures failRef
            (match closeB with | none => [] | some err => [s!"CV2 close cB returned {reprStr err}"])
          peer.awaitCloses 1
          let closesB ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closesB.contains 0 then [] else [s!"CV2 closing last ref did not close conn0: {closesB.toList}"])
          let closeKey ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close cKey)
          let _ ← noteFailures failRef
            (match closeKey with | none => [] | some err => [s!"CV2 close cKey returned {reprStr err}"])
          peer.awaitCloses 2
          -- Protocol-different entry on the dual h1/h2c peer opens a separate connection.
          let cfgH1 := makeClientConfig (.http1) (pool := some pool1) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgH1 controls) with
          | .error err => noteFailures failRef [s!"CV2 protocol-diff client new failed: {reprStr err}"]
          | .ok cH1 => do
              let h1Out ← TransportLeanin.Client.Client.run cH1 (getRequest port "/h1proto")
              let _ ← noteFailures failRef
                (match h1Out with
                 | .ok response => if response.status.code == 200 && response.body == "h1-ok".toUTF8 then []
                     else [s!"CV2 protocol-diff response mismatch: {describeResponse response}"]
                 | .error failure => [s!"CV2 protocol-diff error: {reprStr failure}"])
              let acceptsH1 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let framesH1 ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let connH1 := (framesH1.toList.filter fun f =>
                f.direction == "client" && f.connId == 2 && f.kind == "H1_REQUEST").length
              let _ ← noteFailures failRef
                ((if acceptsH1 == 3 then [] else [s!"CV2 protocol-diff expected 3 accepts, got {acceptsH1}"])
                 ++ (if connH1 == 1 then [] else [s!"CV2 protocol-diff expected one H1_REQUEST on conn2, got {connH1}"]))
              let closeH1 ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close cH1)
              let _ ← noteFailures failRef
                (match closeH1 with | none => [] | some err => [s!"CV2 close cH1 returned {reprStr err}"])
              peer.awaitCloses 3
          -- OriginPool.close refuses new/use, existing refs release on client close.
          match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgA controls) with
          | .error err => noteFailures failRef [s!"CV2 pool-close client D new failed: {reprStr err}"]
          | .ok cD => do
              let dRun ← TransportLeanin.Client.Client.run cD (getRequest port "/pool-d")
              let _ ← noteFailures failRef (expectH2Outcome "CV2 /pool-d" 200 "/pool-d" [] dRun)
              let acceptsD ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsD == 4 then [] else [s!"CV2 /pool-d expected 4 accepts, got {acceptsD}"])
              let _ ← runUnpinnedIO clientPush (TransportLeanin.Client.OriginPool.close pool1)
              let _ ← runUnpinnedIO clientPush (TransportLeanin.Client.OriginPool.close pool1)
              match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgA controls) with
              | .error .closed => pure ()
              | .error err => noteFailures failRef [s!"CV2 new on closed pool expected .closed, got {reprStr err}"]
              | .ok _ => noteFailures failRef ["CV2 new on closed pool succeeded"]
              let closedRun ← TransportLeanin.Client.Client.run cD (getRequest port "/closed-d")
              let _ ← noteFailures failRef (expectRunFailure "CV2 existing pooled client after pool.close"
                isClosedFailure "Failure.transport .closed" closedRun)
              let closesBeforeDClose ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (if !(closesBeforeDClose.contains 3) then []
                 else [s!"CV2 OriginPool.close closed referenced entry early, closes {closesBeforeDClose.toList}"])
              let closeD ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close cD)
              let _ ← noteFailures failRef
                (match closeD with | none => [] | some err => [s!"CV2 close cD returned {reprStr err}"])
              peer.awaitCloses 4
              let closesD ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (if closesD.contains 3 then [] else [s!"CV2 closing existing client did not close conn3: {closesD.toList}"])
          -- Foreign-executor pool refused typed.
          let poolOther ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new eOther controls)
          let otherCfg := makeClientConfig (.negotiate) (pool := some poolOther) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e otherCfg controls) with
          | .error .wrongExecutor => pure ()
          | .error err => noteFailures failRef [s!"CV2 foreign pool expected wrongExecutor, got {reprStr err}"]
          | .ok _ => noteFailures failRef ["CV2 foreign pool was accepted"]
          let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close poolOther)
          -- Standalone of same origin is not pooled.
          let sCfg ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig port (.negotiate) (pendingLimit := 16))
          match ← TransportLeanin.Client.Standalone.new e sCfg controls with
          | .error err => noteFailures failRef [s!"CV2 standalone new failed: {reprStr err}"]
          | .ok s => do
              let sOut ← TransportLeanin.Client.Standalone.run s (getRequest port "/standalone")
              let _ ← noteFailures failRef (expectH2Outcome "CV2 /standalone" 200 "/standalone" [] sOut)
              let acceptsS ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsS == 5 then [] else [s!"CV2 standalone expected independent connection (5 accepts), got {acceptsS}"])
              let sClose ← TransportLeanin.Client.Standalone.close s
              let _ ← noteFailures failRef
                (match sClose with | .ok none => [] | _ => ["CV2 standalone close failed"])
              peer.awaitCloses 5
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        failRef.atomically do pure (← get)

def withH2PeerQuiet (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (behavior : H2Behavior) (body : H2Peer → IO (List String)) :
    IO (List String) := do
  let peer? ←
    try
      pure (some (← startH2Peer clientPush behavior))
    catch error => pure none
  match peer? with
  | none => pure ["starting the check-owned h2c peer failed"]
  | some peer => do
      let failures ←
        try body peer
        catch error => pure [s!"the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      pure (failures
        ++ (match stopOutcome with
            | .error error => [s!"h2 peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"h2 peer recorded a failure: {detail}"]
            | none => []))

def checkHandleRefusals (failRef : Std.Mutex (List String)) (label : String)
    (e : CheckExecutor) (e2 : CheckExecutor)
    (driverPush : LeanIn.Task.Item → BaseIO Unit)
    (handle : TransportLeanin.Client.StreamHandle) : LeanIn.Task.Async Unit := do
  checkStreamOpOnWorker failRef (label ++ " worker-1 streamId?") e 1
    (StreamHandle.streamId? handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpOnWorker failRef (label ++ " worker-1 next?") e 1
    (StreamHandle.next? handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpOnWorker failRef (label ++ " worker-1 await") e 1
    (StreamHandle.await handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpOnWorker failRef (label ++ " worker-1 complete") e 1
    (StreamHandle.complete handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpOnWorker failRef (label ++ " worker-1 cancel") e 1
    (StreamHandle.cancel handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpOnWorker failRef (label ++ " worker-1 deadline") e 1
    (StreamHandle.deadline handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpUnbound failRef (label ++ " unbound streamId?") e
    (StreamHandle.streamId? handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpUnbound failRef (label ++ " unbound next?") e
    (StreamHandle.next? handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpUnbound failRef (label ++ " unbound await") e
    (StreamHandle.await handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpUnbound failRef (label ++ " unbound complete") e
    (StreamHandle.complete handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpUnbound failRef (label ++ " unbound cancel") e
    (StreamHandle.cancel handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpUnbound failRef (label ++ " unbound deadline") e
    (StreamHandle.deadline handle) isStreamUnbound ".refusal .unboundContext"
  checkStreamOpForeign failRef (label ++ " foreign streamId?") e2 driverPush
    (StreamHandle.streamId? handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpForeign failRef (label ++ " foreign next?") e2 driverPush
    (StreamHandle.next? handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpForeign failRef (label ++ " foreign await") e2 driverPush
    (StreamHandle.await handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpForeign failRef (label ++ " foreign complete") e2 driverPush
    (StreamHandle.complete handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpForeign failRef (label ++ " foreign cancel") e2 driverPush
    (StreamHandle.cancel handle) isStreamWrongWorker ".refusal .wrongWorker"
  checkStreamOpForeign failRef (label ++ " foreign deadline") e2 driverPush
    (StreamHandle.deadline handle) isStreamWrongWorker ".refusal .wrongWorker"

/-! ## Row CV3 - owner/wrong-worker refusals and owner-pinned stream handles -/

def runCV3 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let gateH1Body ← Gate.new
  let seenH1Live ← Signal.new
  let gateH1ClientBody ← Gate.new
  let seenH1Client ← Signal.new
  let h1Handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/h1-live" => do
        Signal.resolve seenH1Live driverPush
        pure (mkReply "200 OK" [("x-peer", "h1-live")] "h1-live-body".toUTF8
          (gateBeforeBody := some gateH1Body))
    | "/h1-client" => do
        Signal.resolve seenH1Client driverPush
        pure (mkReply "200 OK" [("x-peer", "h1-client")] "h1-client-body".toUTF8
          (gateBeforeBody := some gateH1ClientBody))
    | path => pure (mkReply "200 OK" [] path.toUTF8)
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
          | some "/sibling" => do
              let _ ← ctx.sendResponse frame.streamId "sibling".toUTF8
              pure true
          | some "/client-await" => do
              let _ ← ctx.sendResponse frame.streamId "client-await-body".toUTF8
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
  match ← startH1PeerList driverPush [h1Handler] with
  | .error detail => finishRow "CV3" [s!"CV3 failed to start h1 peer: {detail}"]
  | .ok h1Peers =>
    match h1Peers with
    | [peerH1] =>
      withH2PeerQuiet driverPush behavior (fun peerH2 => do
        let portH1 := peerH1.port
        let portH2 := peerH2.port
        let failRef ← Std.Mutex.new ([] : List String)
        let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
        let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
        let cfgClientH2 := makeClientConfig (.negotiate) (pendingLimit := 16)
        let cfgClientH1 := makeClientConfig (.http1) (pendingLimit := 16)
        match ← TransportLeanin.Client.Client.new e cfgClientH2 controls,
              ← TransportLeanin.Client.Client.new e cfgClientH1 controls with
        | .error err, _ =>
            noteFailures' failRef [s!"CV3 client h2 new failed: {reprStr err}"]
            pure []
        | _, .error err =>
            noteFailures' failRef [s!"CV3 client h1 new failed: {reprStr err}"]
            pure []
        | .ok clientH2, .ok clientH1 => do
            let driver : LeanIn.Task.Async Unit := do
              -- (a) Standalone h1 await-only handle.
              let sHCfg ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH1 (.http1) (pendingLimit := 16))
              match ← callOnWorker e 0
                  (pinnedAsync (TransportLeanin.Client.Standalone.new e sHCfg controls)) with
              | .error msg => noteFailures failRef [s!"CV3 standalone h1 new: {msg}"]
              | .ok (.error err) => noteFailures failRef [s!"CV3 standalone h1 new error {reprStr err}"]
              | .ok (.ok sH1) => do
                  let liveOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH1
                      (getRequest portH1 "/h1-live") .awaitOnly))
                  match liveOut with
                  | .ok (.ok handle) => do
                      let _ ← Signal.await seenH1Live
                      checkHandleRefusals failRef "CV3 h1 standalone" e e2 driverPush handle
                      let reqsRefused ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                      let closesRefused ← LeanIn.Task.Async.ofIO (peerH1.closesSnapshot)
                      let _ ← noteFailures failRef
                        ((if pathsOf reqsRefused == ["/h1-live"] then []
                          else [s!"CV3 h1 refusals wrote requests: {pathsOf reqsRefused}"])
                         ++ (if closesRefused.isEmpty then []
                             else [s!"CV3 h1 refusals closed connection: {closesRefused.toList}"]))
                      let idO ← runStreamOpOnWorker e 0 (StreamHandle.streamId? handle)
                      let _ ← noteFailures failRef
                        (match idO with | .ok o => expectStreamIdNone "CV3 h1 owner streamId?" o | .error m => [s!"CV3 h1 streamId? lane: {m}"])
                      let nextO ← runStreamOpOnWorker e 0 (StreamHandle.next? handle)
                      let _ ← noteFailures failRef
                        (match nextO with | .ok o => expectStreamNextNone "CV3 h1 owner next?" o | .error m => [s!"CV3 h1 next? lane: {m}"])
                      let compO ← runStreamOpOnWorker e 0 (StreamHandle.complete handle)
                      let _ ← noteFailures failRef
                        (match compO with | .ok o => expectStreamOkUnit "CV3 h1 owner complete" o | .error m => [s!"CV3 h1 complete lane: {m}"])
                      LeanIn.Task.Async.ofIO (peerH1.release gateH1Body)
                      let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await handle)
                      let _ ← noteFailures failRef
                        (match awaitO with
                         | .ok o => expectStreamOkResponse "CV3 h1 owner await" 200 "h1-live-body"
                             [("x-peer", "h1-live")] o
                         | .error m => [s!"CV3 h1 await lane: {m}"])
                      let await2 ← runStreamOpOnWorker e 0 (StreamHandle.await handle)
                      let _ ← noteFailures failRef
                        (match await2 with
                         | .ok o => expectStreamOkResponse "CV3 h1 second await" 200 "h1-live-body"
                             [("x-peer", "h1-live")] o
                         | .error m => [s!"CV3 h1 second await lane: {m}"])
                  | _ => noteFailures failRef ["CV3 h1 standalone openStream failed"]
                  let cO ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close sH1))
                  let _ ← checkCall failRef "CV3 h1 standalone close" cO
                    (fun o => match o with | .ok none => [] | _ => ["CV3 h1 standalone close failed"])
              -- (b) Client h1 await-only handle.
              let chOut ← callOnWorker e 0 (pinnedAsync
                (TransportLeanin.Client.Client.openStream clientH1
                  (getRequest portH1 "/h1-client") .awaitOnly))
              match chOut with
              | .ok (.ok handle) => do
                  let _ ← Signal.await seenH1Client
                  checkHandleRefusals failRef "CV3 h1 client" e e2 driverPush handle
                  let idO ← runStreamOpOnWorker e 0 (StreamHandle.streamId? handle)
                  let _ ← noteFailures failRef
                    (match idO with | .ok o => expectStreamIdNone "CV3 h1 client streamId?" o | .error m => [s!"CV3 h1 client streamId? lane: {m}"])
                  LeanIn.Task.Async.ofIO (peerH1.release gateH1ClientBody)
                  let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await handle)
                  let _ ← noteFailures failRef
                    (match awaitO with
                     | .ok o => expectStreamOkResponse "CV3 h1 client await" 200 "h1-client-body"
                         [("x-peer", "h1-client")] o
                     | .error m => [s!"CV3 h1 client await lane: {m}"])
              | _ => noteFailures failRef ["CV3 h1 client openStream failed"]
              -- (c) Standalone h2 handles: await-only, duplex, subscription.
              let sH2Cfg ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH2 (.negotiate) (pendingLimit := 16))
              match ← callOnWorker e 0
                  (pinnedAsync (TransportLeanin.Client.Standalone.new e sH2Cfg controls)) with
              | .error msg => noteFailures failRef [s!"CV3 standalone h2 new: {msg}"]
              | .ok (.error err) => noteFailures failRef [s!"CV3 standalone h2 new error {reprStr err}"]
              | .ok (.ok sH2) => do
                  -- await-only handle
                  let aOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH2
                      (getRequest portH2 "/await") .awaitOnly))
                  match aOut with
                  | .ok (.ok hAwait) => do
                      checkHandleRefusals failRef "CV3 h2 await" e e2 driverPush hAwait
                      let idO ← runStreamOpOnWorker e 0 (StreamHandle.streamId? hAwait)
                      let framesNow ← LeanIn.Task.Async.ofIO (peerH2.framesSnapshot)
                      let _ ← noteFailures failRef
                        (match idO with
                         | .ok (.ok (some id)) =>
                             if headerStreamIdForPath? framesNow "/await" == some id then []
                             else [s!"CV3 h2 await streamId? mismatch"]
                         | _ => ["CV3 h2 await streamId? not some id"])
                      let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await hAwait)
                      let _ ← noteFailures failRef
                        (match awaitO with
                         | .ok o => expectH2StreamResponse "CV3 h2 await" 200 "await-body" [] o
                         | .error m => [s!"CV3 h2 await lane: {m}"])
                  | _ => noteFailures failRef ["CV3 h2 await openStream failed"]
                  -- duplex handle
                  let dOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH2
                      (getRequest portH2 "/duplex") .duplex))
                  match dOut with
                  | .ok (.ok hDup) => do
                      checkHandleRefusals failRef "CV3 h2 duplex" e e2 driverPush hDup
                      let idO ← runStreamOpOnWorker e 0 (StreamHandle.streamId? hDup)
                      let framesNow ← LeanIn.Task.Async.ofIO (peerH2.framesSnapshot)
                      let _ ← noteFailures failRef
                        (match idO with
                         | .ok (.ok (some id)) =>
                             if headerStreamIdForPath? framesNow "/duplex" == some id then []
                             else [s!"CV3 h2 duplex streamId? mismatch"]
                         | _ => ["CV3 h2 duplex streamId? not some id"])
                      let n1 ← runStreamOpOnWorker e 0 (StreamHandle.next? hDup)
                      let _ ← noteFailures failRef
                        (match n1 with
                         | .ok (.ok (some (.piece (.data bytes)))) =>
                             if bytes == "alpha".toUTF8 then [] else [s!"CV3 duplex next1 {describeBytes bytes}"]
                         | .ok other => [s!"CV3 duplex next1 unexpected {describeStreamEventOption (match other with | .ok e => e | .error _ => none)}"]
                         | .error m => [s!"CV3 duplex next1 lane: {m}"])
                      let n2 ← runStreamOpOnWorker e 0 (StreamHandle.next? hDup)
                      let _ ← noteFailures failRef
                        (match n2 with
                         | .ok (.ok (some (.piece (.data bytes)))) =>
                             if bytes == "beta".toUTF8 then [] else [s!"CV3 duplex next2 {describeBytes bytes}"]
                         | .ok other => [s!"CV3 duplex next2 unexpected {describeStreamEventOption (match other with | .ok e => e | .error _ => none)}"]
                         | .error m => [s!"CV3 duplex next2 lane: {m}"])
                      let n3 ← runStreamOpOnWorker e 0 (StreamHandle.next? hDup)
                      let _ ← noteFailures failRef
                        (match n3 with | .ok o => expectStreamNextNone "CV3 duplex next3" o | .error m => [s!"CV3 duplex next3 lane: {m}"])
                      let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await hDup)
                      let _ ← noteFailures failRef
                        (match awaitO with
                         | .ok o => expectH2StreamResponse "CV3 duplex await" 200 "alphabeta" [] o
                         | .error m => [s!"CV3 duplex await lane: {m}"])
                  | _ => noteFailures failRef ["CV3 h2 duplex openStream failed"]
                  -- subscription handle
                  let sourceGate ← LeanIn.Task.Async.ofIO SourceGate.new
                  let subReq : Request := {
                    method := .post
                    url := { scheme := "http", host := "127.0.0.1", port := some portH2, path := "/sub" }
                    bodySource := some (gatedBodySource sourceGate) }
                  let sOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH2 subReq .subscription))
                  match sOut with
                  | .ok (.ok hSub) => do
                      checkHandleRefusals failRef "CV3 h2 subscription" e e2 driverPush hSub
                      let n1 ← runStreamOpOnWorker e 0 (StreamHandle.next? hSub)
                      let _ ← noteFailures failRef
                        (match n1 with
                         | .ok (.ok (some (.message bytes))) =>
                             if bytes == "m1".toUTF8 then [] else [s!"CV3 sub next1 {describeBytes bytes}"]
                         | .ok other => [s!"CV3 sub next1 unexpected {describeStreamEventOption (match other with | .ok e => e | .error _ => none)}"]
                         | .error m => [s!"CV3 sub next1 lane: {m}"])
                      let compO ← runStreamOpOnWorker e 0 (StreamHandle.complete hSub)
                      let _ ← noteFailures failRef
                        (match compO with | .ok o => expectStreamOkUnit "CV3 sub complete" o | .error m => [s!"CV3 sub complete lane: {m}"])
                      LeanIn.Task.Async.ofIO sourceGate.release
                      let n2 ← runStreamOpOnWorker e 0 (StreamHandle.next? hSub)
                      let _ ← noteFailures failRef
                        (match n2 with
                         | .ok (.ok (some (.message bytes))) =>
                             if bytes == "m2".toUTF8 then [] else [s!"CV3 sub next2 {describeBytes bytes}"]
                         | .ok other => [s!"CV3 sub next2 unexpected {describeStreamEventOption (match other with | .ok e => e | .error _ => none)}"]
                         | .error m => [s!"CV3 sub next2 lane: {m}"])
                      let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await hSub)
                      let _ ← noteFailures failRef
                        (match awaitO with
                         | .ok o => expectH2StreamResponse "CV3 sub await" 200 "m1m2" [] o
                         | .error m => [s!"CV3 sub await lane: {m}"])
                      let framesSub ← LeanIn.Task.Async.ofIO (peerH2.framesSnapshot)
                      let _ ← noteFailures failRef
                        (match headerStreamIdForPath? framesSub "/sub" with
                         | some subId =>
                             if (framesSub.toList.filter fun f =>
                                 f.direction == "client" && f.kind == "DATA"
                                   && f.streamId == subId && f.endStream).isEmpty then
                                 ["CV3 sub complete did not send END_STREAM"]
                             else []
                         | none => ["CV3 peer did not record /sub HEADERS"])
                  | _ => noteFailures failRef ["CV3 h2 subscription openStream failed"]
                  -- sibling unaffected by cancel on same h2 connection
                  let cancelOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH2
                      (getRequest portH2 "/cancel-live") .awaitOnly))
                  let sibOut ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Standalone.openStream sH2
                      (getRequest portH2 "/sibling") .awaitOnly))
                  match cancelOut, sibOut with
                  | .ok (.ok hCancel), .ok (.ok hSib) => do
                      let cancelRes ← runStreamOpOnWorker e 0 (StreamHandle.cancel hCancel)
                      let _ ← noteFailures failRef
                        (match cancelRes with | .ok o => expectStreamOkUnit "CV3 cancel live" o | .error m => [s!"CV3 cancel lane: {m}"])
                      let sibAwait ← runStreamOpOnWorker e 0 (StreamHandle.await hSib)
                      let _ ← noteFailures failRef
                        (match sibAwait with
                         | .ok o => expectH2StreamResponse "CV3 sibling await" 200 "sibling" [] o
                         | .error m => [s!"CV3 sibling await lane: {m}"])
                      let framesRst ← LeanIn.Task.Async.ofIO (peerH2.framesSnapshot)
                      let _ ← noteFailures failRef
                        (let rst := framesRst.toList.filter fun f =>
                           f.direction == "client" && f.kind == "RST_STREAM"
                         match headerStreamIdForPath? framesRst "/cancel-live",
                               headerStreamIdForPath? framesRst "/sibling" with
                         | some cid, some sid =>
                             let rstOk := match rst with
                               | [only] => singleErrorCode? rst == some 8 && only.streamId == cid
                               | _ => false
                             (if rstOk then []
                              else [s!"CV3 cancel expected one RST_STREAM code8 for {cid}, got {reprStr (rst.map h2RecordText)}"])
                             ++ (if rst.any (fun f => f.streamId == sid) then ["CV3 sibling received RST_STREAM"] else [])
                         | _, _ => ["CV3 peer did not record cancel/sibling HEADERS"])
                  | _, _ => noteFailures failRef ["CV3 cancel/sibling openStream failed"]
                  -- Client h2 await-only handle
                  let c2Out ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.openStream clientH2
                      (getRequest portH2 "/client-await") .awaitOnly))
                  match c2Out with
                  | .ok (.ok hC2) => do
                      checkHandleRefusals failRef "CV3 h2 client" e e2 driverPush hC2
                      let awaitO ← runStreamOpOnWorker e 0 (StreamHandle.await hC2)
                      let _ ← noteFailures failRef
                        (match awaitO with
                         | .ok o => expectH2StreamResponse "CV3 h2 client await" 200 "client-await-body" [] o
                         | .error m => [s!"CV3 h2 client await lane: {m}"])
                  | _ => noteFailures failRef ["CV3 h2 client openStream failed"]
                  let cO ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close sH2))
                  let _ ← checkCall failRef "CV3 h2 standalone close" cO
                    (fun o => match o with | .ok none => [] | _ => ["CV3 h2 standalone close failed"])
            let driverFailures ← do
              try
                LeanIn.Runtime.runFresh e driver
                failRef.atomically do pure (← get)
              finally
                finishCarriers worker1Carriers
                finishCarriers e2Carriers
            let reqsH1 ← peerH1.requestsSnapshot
            let closesH1 ← peerH1.closesSnapshot
            let framesH2 ← peerH2.framesSnapshot
            let acceptsH2 ← peerH2.acceptsCount
            let closesH2 ← peerH2.closesSnapshot
            let fH2 ← peerH2.failureText?
            let fH1 ← peerH1.failureText?
            let failures := driverFailures
              ++ (if pathsOf reqsH1 == ["/h1-live", "/h1-client"] then []
                  else [s!"CV3 h1 paths mismatch: {pathsOf reqsH1}"])
              ++ (if closesH1.size == 2 then []
                  else [s!"CV3 h1 expected two closes, got {closesH1.toList}"])
              ++ (if headerPathsOf framesH2 == ["/await", "/duplex", "/sub", "/cancel-live", "/sibling", "/client-await"] then []
                  else [s!"CV3 h2 paths mismatch: {reprStr (headerPathsOf framesH2)}"])
              ++ (if closesH2.contains 0 then [] else [s!"CV3 h2 close not observed"])
              ++ (match fH2 with | some d => [s!"CV3 h2 peer failure: {d}"] | none => [])
              ++ (match fH1 with | some d => [s!"CV3 h1 peer failure: {d}"] | none => [])
            let c2Close ← TransportLeanin.Client.Client.close clientH2
            let c1Close ← TransportLeanin.Client.Client.close clientH1
            pure (failures
              ++ (match c2Close with | none => [] | some e => [s!"CV3 client h2 close {reprStr e}"])
              ++ (match c1Close with | none => [] | some e => [s!"CV3 client h1 close {reprStr e}"]))
      ) >>= fun failures => do
        let s ← stopH1PeerList h1Peers
        finishRow "CV3" (failures ++ s)
    | _ => do
        let s ← stopH1PeerList h1Peers
        finishRow "CV3" (["CV3 expected one h1 peer"] ++ s)

/-! ## Row CV4 - bounded queue/busy and flow-control backpressure -/

def runCV4 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateH1One ← Gate.new
  let seenH1One ← Signal.new
  let h1Handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/one" => do
        Signal.resolve seenH1One clientPush
        pure (mkReply "200 OK" [] "one".toUTF8 (gateBeforeHead := some gateH1One))
    | path => pure (mkReply "200 OK" [] path.toUTF8)
  let gateQOne ← Gate.new
  let seenQOne ← Signal.new
  let qBehavior : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/one" => do
          ioAsync (Signal.resolve seenQOne clientPush)
          let streamId := frame.streamId
          let _ ← LeanIn.Task.MonadAsync.spawn (do
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateQOne)
            let _ ← ctx.sendResponse streamId "one".toUTF8
            pure ())
          pure true
      | "HEADERS", some "/two" => do
          let _ ← ctx.sendResponse frame.streamId "two".toUTF8
          pure true
      | "HEADERS", some "/three" => do
          let _ ← ctx.sendResponse frame.streamId "three".toUTF8
          pure true
      | _, _ => pure true }
  let creditGate ← Gate.new
  let uploadHeadersSeen ← Signal.new
  let pingAckSeen ← Signal.new
  let responseDataSent ← Signal.new
  let responseUpdateSeen ← Signal.new
  let uploadStreamRef ← IO.mkRef (none : Option UInt32)
  let uploadBytesRef ← IO.mkRef (ByteArray.empty : ByteArray)
  let uploadStageRef ← IO.mkRef (0 : Nat)
  let responseStreamRef ← IO.mkRef (none : Option UInt32)
  let responseStreamUpdateRef ← IO.mkRef (false : Bool)
  let responseConnUpdateRef ← IO.mkRef (false : Bool)
  let responseSentRef ← IO.mkRef (false : Bool)
  let flowBehavior : H2Behavior := {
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
          | some "/response" => do
              ioAsync (responseStreamRef.set (some frame.streamId))
              let _ ← ctx.sendHeaders frame.streamId #[("x-peer", "response")]
              let _ ← ctx.sendData frame.streamId "hello".toUTF8 false
              ioAsync (Signal.resolve responseDataSent clientPush)
              pure true
          | _ => pure true
      | "PING_ACK" => do
          ioAsync (Signal.resolve pingAckSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await creditGate)
          let streamId ← ioAsync (do
            match ← uploadStreamRef.get with
            | some id => pure id
            | none => pure 1)
          let _ ← ctx.sendWindowUpdate streamId 4
          let _ ← ctx.sendWindowUpdate 0 4
          ioAsync (uploadStageRef.set 1)
          pure true
      | "DATA" => do
          let upload? ← ioAsync uploadStreamRef.get
          match upload? with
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
          | none => pure true
      | "WINDOW_UPDATE" => do
          let resp? ← ioAsync responseStreamRef.get
          match resp? with
          | none => pure true
          | some respId => do
              if frame.streamId == respId then
                ioAsync (responseStreamUpdateRef.set true)
              else pure ()
              if frame.streamId == 0 && record.increment? == some 5 then
                ioAsync (responseConnUpdateRef.set true)
              else pure ()
              let sSeen ← ioAsync responseStreamUpdateRef.get
              let cSeen ← ioAsync responseConnUpdateRef.get
              let sent ← ioAsync responseSentRef.get
              if sSeen && cSeen && !sent then do
                ioAsync (responseSentRef.set true)
                let _ ← ctx.sendData respId "world".toUTF8 true
                ioAsync (Signal.resolve responseUpdateSeen clientPush)
                pure true
              else pure true
      | _ => pure true }
  match ← startH1PeerList clientPush [h1Handler] with
  | .error detail => finishRow "CV4" [s!"CV4 failed to start h1 peer: {detail}"]
  | .ok h1Peers =>
    match h1Peers with
    | [peerH1] =>
      match ← startH2PeerList clientPush [qBehavior, flowBehavior] with
      | .error detail =>
          let s ← stopH1PeerList h1Peers
          finishRow "CV4" ([s!"CV4 failed to start h2 peers: {detail}"] ++ s)
      | .ok h2Peers =>
        match h2Peers with
        | [peerQ, peerFlow] => do
            let portH1 := peerH1.port
            let portQ := peerQ.port
            let portFlow := peerFlow.port
            let failRef ← Std.Mutex.new ([] : List String)
            let driver : LeanIn.Task.Async Unit := do
              -- (a) h1 pending queue bound, busy, cancel waiter and FIFO.
              let cfgH1 ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH1 (.http1)
                  (maxConnections := 1) (pendingLimit := 2))
              match ← TransportLeanin.Client.Standalone.new e cfgH1 controls with
              | .error err => noteFailures failRef [s!"CV4 h1 new failed: {reprStr err}"]
              | .ok sH1 => do
                  let tOne ← LeanIn.Task.Async.spawn
                    (TransportLeanin.Client.Standalone.run sH1 (getRequest portH1 "/one"))
                  let _ ← Signal.await seenH1One
                  let startTwo ← Signal.new
                  let tTwo ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startTwo clientPush)
                    TransportLeanin.Client.Standalone.run sH1 (getRequest portH1 "/two"))
                  let _ ← Signal.await startTwo
                  let startCancel ← Signal.new
                  let tCancel ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startCancel clientPush)
                    TransportLeanin.Client.Standalone.run sH1 (getRequest portH1 "/cancel"))
                  let _ ← Signal.await startCancel
                  -- /two and /cancel fill the pendingLimit 2 queue; /four is refused busy.
                  let reqsHeld ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                  let accHeld ← LeanIn.Task.Async.ofIO (peerH1.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if pathsOf reqsHeld == ["/one"] then []
                      else [s!"CV4 h1 held queue expected only /one, got {pathsOf reqsHeld}"])
                     ++ (if accHeld == 1 then [] else [s!"CV4 h1 held queue accepts {accHeld}"]))
                  let fourth ← TransportLeanin.Client.Standalone.run sH1 (getRequest portH1 "/four")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CV4 h1 fourth" isBusyFailure "Failure.transport (.busy _)" fourth)
                  let sentinel : Except (Http.Session.Failure TransportLeanin.Client.Error) Response :=
                    .error (.transport (.busy "cancelled-by-check-sentinel"))
                  let isSentinel
                      (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
                      Bool :=
                    match outcome with
                    | .error (.transport (.busy "cancelled-by-check-sentinel")) => true
                    | _ => false
                  let _ ← LeanIn.Task.Async.ofIO
                    (LeanIn.Task.Task.cancel tCancel clientPush sentinel)
                  let cancelled ← LeanIn.Task.Async.await tCancel
                  let _ ← noteFailures failRef
                    ((if isSentinel cancelled then []
                      else [s!"CV4 h1 cancelled queued waiter did not settle with injected sentinel: {describeRunOutcome cancelled}"])
                     ++ (if isSentinel fourth then
                           ["CV4 h1 probe refusal matched cancellation sentinel"]
                         else []))
                  -- The cancelled waiter's slot is removed: /after is admitted to the queue.
                  let startAfter ← Signal.new
                  let tAfter ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startAfter clientPush)
                    TransportLeanin.Client.Standalone.run sH1 (getRequest portH1 "/after"))
                  let _ ← Signal.await startAfter
                  let reqsBefore ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                  let _ ← noteFailures failRef
                    (if pathsOf reqsBefore == ["/one"] then []
                     else [s!"CV4 h1 pre-release paths mismatch: {pathsOf reqsBefore}"])
                  LeanIn.Task.Async.ofIO (peerH1.release gateH1One)
                  let oOne ← LeanIn.Task.Async.await tOne
                  let oTwo ← LeanIn.Task.Async.await tTwo
                  let oAfter ← LeanIn.Task.Async.await tAfter
                  let _ ← noteFailures failRef
                    ((expectOkOutcome "CV4 h1 one" 200 "one" [] oOne)
                     ++ (expectOkOutcome "CV4 h1 two" 200 "/two" [] oTwo)
                     ++ (expectOkOutcome "CV4 h1 after" 200 "/after" [] oAfter))
                  let reqsAfter ← LeanIn.Task.Async.ofIO (peerH1.requestsSnapshot)
                  let _ ← noteFailures failRef
                    ((if pathsOf reqsAfter == ["/one", "/two", "/after"] then []
                      else [s!"CV4 h1 FIFO/cancel paths mismatch: {pathsOf reqsAfter}"])
                     ++ (if (pathsOf reqsAfter).contains "/cancel" then
                           ["CV4 h1 cancelled path wrote peer bytes"]
                         else []))
                  let closeH1 ← TransportLeanin.Client.Standalone.close sH1
                  let _ ← noteFailures failRef
                    (match closeH1 with | .ok none => [] | _ => ["CV4 h1 close failed"])
                  -- (b) h2 MAX_CONCURRENT_STREAMS=1 pending queue busy/FIFO.
                  let cfgQ ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portQ (.negotiate)
                      (pendingLimit := 2))
                  match ← TransportLeanin.Client.Standalone.new e cfgQ controls with
                  | .error err => noteFailures failRef [s!"CV4 h2 queue new failed: {reprStr err}"]
                  | .ok sQ => do
                      let h1Out ← TransportLeanin.Client.Standalone.openStream sQ
                        (getRequest portQ "/one") .awaitOnly
                      let _ ← Signal.await seenQOne
                      let h2Out ← TransportLeanin.Client.Standalone.openStream sQ
                        (getRequest portQ "/two") .awaitOnly
                      let h3Out ← TransportLeanin.Client.Standalone.openStream sQ
                        (getRequest portQ "/three") .awaitOnly
                      let fourOut ← TransportLeanin.Client.Standalone.run sQ
                        (getRequest portQ "/four")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV4 h2 fourth" isBusyFailure
                          "Failure.transport (.busy _)" fourOut)
                      let framesHeld ← LeanIn.Task.Async.ofIO (peerQ.framesSnapshot)
                      let accQHeld ← LeanIn.Task.Async.ofIO (peerQ.acceptsCount)
                      let _ ← noteFailures failRef
                        ((if headerPathsOf framesHeld == ["/one"] then []
                          else [s!"CV4 h2 queued streams wrote HEADERS: {headerPathsOf framesHeld}"])
                         ++ (if accQHeld == 1 then []
                             else [s!"CV4 h2 queue expected 1 accept while held, got {accQHeld}"]))
                      let _ ← LeanIn.Task.Async.ofIO (peerQ.release gateQOne)
                      match h1Out, h2Out, h3Out with
                      | .ok h1, .ok h2, .ok h3 => do
                          let r1 ← TransportLeanin.Client.StreamHandle.await h1
                          let _ ← noteFailures failRef (expectH2StreamResponse "CV4 h2 one" 200 "one" [] r1)
                          let r2 ← TransportLeanin.Client.StreamHandle.await h2
                          let _ ← noteFailures failRef (expectH2StreamResponse "CV4 h2 two" 200 "two" [] r2)
                          let r3 ← TransportLeanin.Client.StreamHandle.await h3
                          let _ ← noteFailures failRef (expectH2StreamResponse "CV4 h2 three" 200 "three" [] r3)
                      | _, _, _ => noteFailures failRef ["CV4 h2 queued openStream failed"]
                      let framesAfter ← LeanIn.Task.Async.ofIO (peerQ.framesSnapshot)
                      let headers := framesAfter.toList.filter fun f =>
                        f.direction == "client" && f.kind == "HEADERS"
                      let info := headers.map fun f => (f.path?.getD "", f.streamId)
                      let _ ← noteFailures failRef
                        (if info == [("/one", 1), ("/two", 3), ("/three", 5)] then []
                         else [s!"CV4 h2 FIFO HEADERS mismatch: {reprStr info}"])
                      let closeQ ← TransportLeanin.Client.Standalone.close sQ
                      let _ ← noteFailures failRef
                        (match closeQ with | .ok none => [] | _ => ["CV4 h2 queue close failed"])
                  -- (c) h2 flow-control upload and consumer-gated WINDOW_UPDATE.
                  let cfgF ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portFlow (.negotiate)
                      (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e cfgF controls with
                  | .error err => noteFailures failRef [s!"CV4 flow new failed: {reprStr err}"]
                  | .ok sF => do
                      let uploadSource ← LeanIn.Task.Async.ofIO
                        (uploadSourceNew #["abc".toUTF8, "def".toUTF8] clientPush)
                      let uploadReq : Request := {
                        method := .post
                        url := { scheme := "http", host := "127.0.0.1", port := some portFlow, path := "/upload" }
                        bodySource := some uploadSource.source }
                      let uploadOut ← TransportLeanin.Client.Standalone.openStream sF
                        uploadReq .awaitOnly
                      match uploadOut with
                      | .error failure => noteFailures failRef [s!"CV4 upload open failed: {reprStr failure}"]
                      | .ok uploadHandle => do
                          let _ ← Signal.await uploadHeadersSeen
                          let _ ← Signal.await uploadSource.firstPull
                          let _ ← Signal.await pingAckSeen
                          let framesBefore ← LeanIn.Task.Async.ofIO (peerFlow.framesSnapshot)
                          let uploadId? ← LeanIn.Task.Async.ofIO uploadStreamRef.get
                          let pullCount ← LeanIn.Task.Async.ofIO (uploadSource.pullCount)
                          let _ ← noteFailures failRef
                            (let uploadId := uploadId?.getD 1
                             let dataBefore := (framesBefore.toList.filter fun f =>
                               f.direction == "client" && f.kind == "DATA"
                                 && f.streamId == uploadId).length
                             let kinds := (framesBefore.toList.filter fun f =>
                               f.direction == "client").map (·.kind)
                             (if pullCount == 1 then [] else [s!"CV4 zero-credit upload pulled source {pullCount} times"])
                             ++ (if dataBefore == 0 then [] else [s!"CV4 zero-credit upload sent {dataBefore} DATA"])
                             ++ (if kinds.contains "PING_ACK" && kinds.contains "SETTINGS_ACK" then []
                                 else [s!"CV4 zero-credit upload missing control ACKs: {reprStr kinds}"]))
                          LeanIn.Task.Async.ofIO (peerFlow.release creditGate)
                          let uploadAwait ← TransportLeanin.Client.StreamHandle.await uploadHandle
                          let _ ← noteFailures failRef
                            (expectH2StreamResponse "CV4 upload await" 200 "uploaded-body" [] uploadAwait)
                          let framesAfterUp ← LeanIn.Task.Async.ofIO (peerFlow.framesSnapshot)
                          let _ ← noteFailures failRef
                            (let uploadId := uploadId?.getD 1
                             let dataFrames := framesAfterUp.toList.filter fun f =>
                               f.direction == "client" && f.kind == "DATA" && f.streamId == uploadId
                             let bytes := dataFrames.foldl (fun acc f => acc ++ f.payload) ByteArray.empty
                             (if bytes == "abcdef".toUTF8 then []
                              else [s!"CV4 upload DATA order mismatch: {describeBytes bytes}"])
                             ++ (if dataFrames.any (·.endStream) then []
                                 else ["CV4 upload never sent END_STREAM"]))
                      let respOut ← TransportLeanin.Client.Standalone.openStream sF
                        (getRequest portFlow "/response") .duplex
                      match respOut with
                      | .error failure => noteFailures failRef [s!"CV4 response open failed: {reprStr failure}"]
                      | .ok respHandle => do
                          let _ ← Signal.await responseDataSent
                          let framesBeforeNext ← LeanIn.Task.Async.ofIO (peerFlow.framesSnapshot)
                          let respId? := headerStreamIdForPath? framesBeforeNext "/response"
                          let _ ← noteFailures failRef
                            (match respId? with
                             | some respId =>
                                 let updatesBefore := (framesBeforeNext.toList.filter fun f =>
                                   f.direction == "client" && f.kind == "WINDOW_UPDATE"
                                     && f.streamId == respId).length
                                 let connBefore := (framesBeforeNext.toList.filter fun f =>
                                   f.direction == "client" && f.kind == "WINDOW_UPDATE"
                                     && f.streamId == 0 && f.increment? == some 5).length
                                 (if updatesBefore == 0 then []
                                  else [s!"CV4 consumer saw stream WINDOW_UPDATE before next?: {updatesBefore}"])
                                 ++ (if connBefore == 0 then []
                                     else [s!"CV4 consumer saw connection WINDOW_UPDATE for 5 before next?"])
                             | none => ["CV4 peer did not record /response HEADERS"])
                          let n1 ← TransportLeanin.Client.StreamHandle.next? respHandle
                          let _ ← noteFailures failRef
                            (match n1 with
                             | .ok (some (.piece (.data bytes))) =>
                                 if bytes == "hello".toUTF8 then [] else [s!"CV4 response next1 {describeBytes bytes}"]
                             | .ok other => [s!"CV4 response next1 unexpected {describeStreamEventOption other}"]
                             | .error failure => [s!"CV4 response next1 failed: {reprStr failure}"])
                          let _ ← Signal.await responseUpdateSeen
                          let n2 ← TransportLeanin.Client.StreamHandle.next? respHandle
                          let _ ← noteFailures failRef
                            (match n2 with
                             | .ok (some (.piece (.data bytes))) =>
                                 if bytes == "world".toUTF8 then [] else [s!"CV4 response next2 {describeBytes bytes}"]
                             | .ok other => [s!"CV4 response next2 unexpected {describeStreamEventOption other}"]
                             | .error failure => [s!"CV4 response next2 failed: {reprStr failure}"])
                          let n3 ← TransportLeanin.Client.StreamHandle.next? respHandle
                          let _ ← noteFailures failRef (expectStreamNextNone "CV4 response next3" n3)
                          let respAwait ← TransportLeanin.Client.StreamHandle.await respHandle
                          let _ ← noteFailures failRef
                            (expectH2StreamResponse "CV4 response await" 200 "helloworld" [] respAwait)
                          let framesResp ← LeanIn.Task.Async.ofIO (peerFlow.framesSnapshot)
                          let _ ← noteFailures failRef
                            (match respId? with
                             | some respId =>
                                 let updates := framesResp.toList.filter fun f =>
                                   f.direction == "client" && f.kind == "WINDOW_UPDATE"
                                 let streamUpdate := updates.any fun f =>
                                   f.streamId == respId && f.increment? == some 5
                                 let connUpdate := updates.any fun f =>
                                   f.streamId == 0 && f.increment? == some 5
                                 (if streamUpdate then [] else ["CV4 response stream WINDOW_UPDATE increment 5 missing"])
                                 ++ (if connUpdate then [] else ["CV4 response connection WINDOW_UPDATE increment 5 missing"])
                             | none => [])
                      let closeF ← TransportLeanin.Client.Standalone.close sF
                      let _ ← noteFailures failRef
                        (match closeF with | .ok none => [] | _ => ["CV4 flow close failed"])
            let driverFailures ← do
              try
                let _ ← LeanIn.Runtime.runCarriers e 1 driver
                failRef.atomically do pure (← get)
              catch error => pure [s!"CV4 driver threw: {error}"]
            let acceptsH1 ← peerH1.acceptsCount
            let reqsH1 ← peerH1.requestsSnapshot
            let closesH1 ← peerH1.closesSnapshot
            let acceptsQ ← peerQ.acceptsCount
            let closesQ ← peerQ.closesSnapshot
            let framesFlow ← peerFlow.framesSnapshot
            let acceptsF ← peerFlow.acceptsCount
            let closesF ← peerFlow.closesSnapshot
            let uploadId? := (framesFlow.toList.findSome? fun f =>
              if f.direction == "client" && f.kind == "HEADERS"
                  && f.path? == some "/upload" then some f.streamId else none)
            let creditCheck :=
              match uploadId? with
              | none => ["CV4 peer did not record HEADERS /upload"]
              | some uploadId =>
                  Id.run do
                    let mut granted : Nat := 0
                    let mut received : Nat := 0
                    let mut violation : Option String := none
                    for frame in framesFlow.toList do
                      if frame.direction == "server" && frame.kind == "WINDOW_UPDATE"
                          && frame.streamId == uploadId then
                        granted := granted + (frame.increment?.getD 0)
                      if frame.direction == "client" && frame.kind == "DATA"
                          && frame.streamId == uploadId then
                        received := received + frame.payload.size
                        if received > granted && violation.isNone then
                          violation := some s!"CV4 client DATA {received} exceeded granted stream credit {granted}"
                    pure (match violation with
                      | some detail => [detail]
                      | none => [])
            let f1 ← peerH1.failureText?
            let f2 ← peerQ.failureText?
            let f3 ← peerFlow.failureText?
            let failures := driverFailures
              ++ (if acceptsH1 == 1 then [] else [s!"CV4 h1 expected 1 accept, got {acceptsH1}"])
              ++ (if pathsOf reqsH1 == ["/one", "/two", "/after"] then []
                  else [s!"CV4 h1 paths mismatch: {pathsOf reqsH1}"])
              ++ (if closesH1.contains 0 then [] else ["CV4 h1 close not observed"])
              ++ (if acceptsQ == 1 then [] else [s!"CV4 h2 queue expected 1 accept, got {acceptsQ}"])
              ++ (if closesQ.contains 0 then [] else ["CV4 h2 queue close not observed"])
              ++ (if acceptsF == 1 then [] else [s!"CV4 flow expected 1 accept, got {acceptsF}"])
              ++ (if closesF.contains 0 then [] else ["CV4 flow close not observed"])
              ++ creditCheck
              ++ (match f1 with | some d => [s!"CV4 h1 peer failure: {d}"] | none => [])
              ++ (match f2 with | some d => [s!"CV4 queue peer failure: {d}"] | none => [])
              ++ (match f3 with | some d => [s!"CV4 flow peer failure: {d}"] | none => [])
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV4" (failures ++ s1 ++ s2)
        | _ => do
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV4" (["CV4 expected two h2 peers"] ++ s1 ++ s2)
    | _ =>
        let s ← stopH1PeerList h1Peers
        finishRow "CV4" (["CV4 expected one h1 peer"] ++ s)

/-! ## Row CV5 - GOAWAY no-overlap drain, lastStreamID retry and drain deadline -/

def runCV5 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← controlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let stream1Ref ← IO.mkRef (none : Option UInt32)
  let overflowStreamRef ← IO.mkRef (none : Option UInt32)
  let goAwaySent ← Signal.new
  let overflowGoAwaySeen ← Signal.new
  let gateReleaseOne ← Gate.new
  let gateReleaseOverflow ← Gate.new
  let behaviorMain : H2Behavior := {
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
      | "HEADERS", some "/pre-post", 2 => do
          let _ ← ctx.sendResponse frame.streamId "pre-post".toUTF8
          pure true
      | "HEADERS", some "/post-three", 2 => do
          let _ ← ctx.sendGoAway 1 11
          pure true
      | "HEADERS", some "/pre-once", 3 => do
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
  let drainPingSeen ← Signal.new
  let behaviorDrain : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/held" => do
          let _ ← ctx.sendGoAway 1 0
          let _ ← ctx.sendPing "drainpng".toUTF8
          pure true
      | "PING_ACK", _ => do
          ioAsync (Signal.resolve drainPingSeen clientPush)
          pure true
      | "HEADERS", some "/deferred" => do
          let _ ← ctx.sendResponse frame.streamId "deferred".toUTF8
          pure true
      | _, _ => pure true }
  let repId1Ref ← IO.mkRef (none : Option UInt32)
  let repId3Ref ← IO.mkRef (none : Option UInt32)
  let repSignal ← Signal.new
  let gateRepRelease ← Gate.new
  let behaviorRepeat : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/rep-one", 0 => do
          ioAsync (repId1Ref.set (some frame.streamId))
          pure true
      | "HEADERS", some "/rep-three", 0 => do
          ioAsync (repId3Ref.set (some frame.streamId))
          let _ ← ctx.sendGoAway 3 11
          let _ ← ctx.sendGoAway 1 11
          let _ ← ctx.sendPing "reppng01".toUTF8
          pure true
      | "PING_ACK", _, 0 => do
          ioAsync (Signal.resolve repSignal clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateRepRelease)
          match ← ioAsync repId1Ref.get with
          | some id => do
              let _ ← ctx.sendResponse id "one".toUTF8
              match ← ioAsync repId3Ref.get with
              | some id3 => do
                  let _ ← ctx.sendResponse id3 "three".toUTF8
                  pure true
              | none => pure true
          | none => pure false
      | "HEADERS", some "/rep-three", 1 => do
          let _ ← ctx.sendResponse frame.streamId "three".toUTF8
          pure true
      | _, _, _ => pure true }
  match ← startH2PeerList clientPush [behaviorMain, behaviorDrain, behaviorRepeat] with
  | .error detail => finishRow "CV5" [s!"CV5 failed to start h2 peers: {detail}"]
  | .ok peers =>
    match peers with
    | [peerMain, peerDrain, peerRepeat] => do
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          -- Main GOAWAY lastStreamID phase.
          let cfgMain ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig peerMain.port (.negotiate) (pendingLimit := 4))
          match ← TransportLeanin.Client.Standalone.new e cfgMain controls with
          | .error err => noteFailures failRef [s!"CV5 main new failed: {reprStr err}"]
          | .ok sMain => do
              let h1Out ← TransportLeanin.Client.Standalone.openStream sMain
                (getRequest peerMain.port "/one") .awaitOnly
              let h3Out ← TransportLeanin.Client.Standalone.openStream sMain
                (getRequest peerMain.port "/three") .awaitOnly
              match h1Out, h3Out with
              | .ok h1, .ok h3 => do
                  let h3Task ← LeanIn.Task.Async.spawn
                    (TransportLeanin.Client.StreamHandle.await h3)
                  let _ ← Signal.await goAwaySent
                  let deferredStarted ← Signal.new
                  let deferredTask ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve deferredStarted clientPush)
                    TransportLeanin.Client.Standalone.run sMain
                      (getRequest peerMain.port "/deferred"))
                  let _ ← Signal.await deferredStarted
                  let framesHeld ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                  let acceptsHeld ← LeanIn.Task.Async.ofIO (peerMain.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if acceptsHeld == 1 then []
                      else [s!"CV5 main expected 1 accept while held, got {acceptsHeld}"])
                     ++ (if headerPathsOf framesHeld == ["/one", "/three"] then []
                         else [s!"CV5 main conn0 HEADERS mismatch: {headerPathsOf framesHeld}"])
                     ++ (if headersForConn framesHeld 1 |>.isEmpty then []
                         else ["CV5 main opened replacement before close0"])
                     ++ (let goAway? := framesHeld.toList.findSome? fun f =>
                           if f.direction == "server" && f.kind == "GOAWAY" && f.connId == 0 then some f else none
                         match goAway? with
                         | some f =>
                             if f.lastStreamId? == some 1 && f.errorCode? == some 11 then []
                             else [s!"CV5 main GOAWAY mismatch: {h2RecordText f}"]
                         | none => ["CV5 main peer did not record GOAWAY"]))
                  LeanIn.Task.Async.ofIO (peerMain.release gateReleaseOne)
                  let oneAwait ← TransportLeanin.Client.StreamHandle.await h1
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CV5 held /one" 200 "one" [] oneAwait)
                  let h3Outcome ← LeanIn.Task.Async.await h3Task
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CV5 retried /three" 200 "three" [] h3Outcome)
                  let deferredOutcome ← LeanIn.Task.Async.await deferredTask
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV5 deferred" 200 "deferred" [] deferredOutcome)
                  let framesMain ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                  let eventsMain ← LeanIn.Task.Async.ofIO (peerMain.eventsSnapshot)
                  let acceptsMain ← LeanIn.Task.Async.ofIO (peerMain.acceptsCount)
                  let h0 := (headersForConn framesMain 0).map (·.path?)
                  let h1c := headersForConn framesMain 1
                  let _ ← noteFailures failRef
                    ((if acceptsMain == 2 then [] else [s!"CV5 main expected 2 accepts, got {acceptsMain}"])
                     ++ (if h2CloseEventsOk eventsMain 0 1 then []
                         else [s!"CV5 main expected close0 before accept1, events {reprStr eventsMain.toList}"])
                     ++ (if h0 == [some "/one", some "/three"] then []
                         else [s!"CV5 main conn0 paths mismatch: {reprStr h0}"])
                     ++ (if ((headersForConn framesMain 0).filter (fun f => f.path? == some "/three")).length == 1 then []
                         else ["CV5 main /three sent more than once on conn0"])
                     ++ (if h1c.length == 2
                           && h1c.any (fun f => f.path? == some "/three")
                           && h1c.any (fun f => f.path? == some "/deferred")
                           && (match h1c.map (·.streamId) with | [a, b] => a != b | _ => false) then []
                         else [s!"CV5 main replacement HEADERS mismatch: {reprStr (h1c.map h2RecordText)}"]))
                  let closeM ← TransportLeanin.Client.Standalone.close sMain
                  let _ ← noteFailures failRef (match closeM with | .ok none => [] | _ => ["CV5 main close failed"])
                  peerMain.awaitCloses 2
              | _, _ => noteFailures failRef ["CV5 main openStream failed"]
          -- Non-idempotent POST control.
          let cfgPost ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig peerMain.port (.negotiate) (pendingLimit := 4))
          match ← TransportLeanin.Client.Standalone.new e cfgPost controls with
          | .error err => noteFailures failRef [s!"CV5 POST new failed: {reprStr err}"]
          | .ok sPost => do
              let pre ← TransportLeanin.Client.Standalone.run sPost
                (getRequest peerMain.port "/pre-post")
              let _ ← noteFailures failRef (expectH2Outcome "CV5 /pre-post" 200 "pre-post" [] pre)
              let post ← TransportLeanin.Client.Standalone.run sPost
                (makeRequest .post peerMain.port "/post-three")
              let _ ← noteFailures failRef
                (expectRunFailure "CV5 POST /post-three" (isGoAwayUnprocessedFailure 1)
                  "Failure.transport (.goAwayUnprocessed 1)" post)
              let closeP ← TransportLeanin.Client.Standalone.close sPost
              let _ ← noteFailures failRef (match closeP with | .ok none => [] | _ => ["CV5 POST close failed"])
              peerMain.awaitCloses 3
          -- maxAttempts := 1 control.
          let cfgOnce ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig peerMain.port (.negotiate) (pendingLimit := 4)
              (retry := { maxAttempts := 1 }))
          match ← TransportLeanin.Client.Standalone.new e cfgOnce controls with
          | .error err => noteFailures failRef [s!"CV5 once new failed: {reprStr err}"]
          | .ok sOnce => do
              let pre ← TransportLeanin.Client.Standalone.run sOnce
                (getRequest peerMain.port "/pre-once")
              let _ ← noteFailures failRef (expectH2Outcome "CV5 /pre-once" 200 "pre-once" [] pre)
              let once ← TransportLeanin.Client.Standalone.run sOnce
                (getRequest peerMain.port "/three-once")
              let _ ← noteFailures failRef
                (expectRunFailure "CV5 maxAttempts1 /three-once" (isGoAwayUnprocessedFailure 1)
                  "Failure.transport (.goAwayUnprocessed 1)" once)
              let closeO ← TransportLeanin.Client.Standalone.close sOnce
              let _ ← noteFailures failRef (match closeO with | .ok none => [] | _ => ["CV5 once close failed"])
              peerMain.awaitCloses 4
          -- Draining pendingLimit overflow control.
          let cfgOver ← LeanIn.Task.Async.ofIO
            (makeStandalonePolicyConfig peerMain.port (.negotiate) (pendingLimit := 1))
          match ← TransportLeanin.Client.Standalone.new e cfgOver controls with
          | .error err => noteFailures failRef [s!"CV5 overflow new failed: {reprStr err}"]
          | .ok sOver => do
              let holdOut ← TransportLeanin.Client.Standalone.openStream sOver
                (getRequest peerMain.port "/hold-overflow") .awaitOnly
              match holdOut with
              | .ok hHold => do
                  let _ ← Signal.await overflowGoAwaySeen
                  let acceptsBefore ← LeanIn.Task.Async.ofIO (peerMain.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsBefore == 5 then [] else [s!"CV5 overflow expected 5 accepts before release, got {acceptsBefore}"])
                  let defStarted ← Signal.new
                  let defTask ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve defStarted clientPush)
                    TransportLeanin.Client.Standalone.run sOver
                      (getRequest peerMain.port "/deferred-overflow"))
                  let _ ← Signal.await defStarted
                  let busyOut ← TransportLeanin.Client.Standalone.run sOver
                    (makeRequest .post peerMain.port "/overflow-post")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CV5 overflow POST" isBusyFailure
                      "Failure.transport (.busy _)" busyOut)
                  let framesHeldO ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                  let accHeldO ← LeanIn.Task.Async.ofIO (peerMain.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if accHeldO == 5 then [] else [s!"CV5 overflow opened replacement early: {accHeldO}"])
                     ++ (if ((headersForConn framesHeldO 4).map (·.path?)) == [some "/hold-overflow"] then []
                         else [s!"CV5 overflow conn4 HEADERS mismatch: {reprStr ((headersForConn framesHeldO 4).map h2RecordText)}"])
                     ++ (if frameCount framesHeldO (fun f => f.direction == "client" && f.kind == "HEADERS"
                           && (f.path? == some "/deferred-overflow" || f.path? == some "/overflow-post")) == 0 then []
                         else ["CV5 overflow deferred/busy wrote HEADERS before release"]))
                  LeanIn.Task.Async.ofIO (peerMain.release gateReleaseOverflow)
                  let holdAwait ← TransportLeanin.Client.StreamHandle.await hHold
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CV5 overflow /hold-overflow" 200 "hold" [] holdAwait)
                  let defOut ← LeanIn.Task.Async.await defTask
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV5 overflow deferred" 200 "deferred-overflow" [] defOut)
                  let framesO ← LeanIn.Task.Async.ofIO (peerMain.framesSnapshot)
                  let eventsO ← LeanIn.Task.Async.ofIO (peerMain.eventsSnapshot)
                  let _ ← noteFailures failRef
                    ((if singleHeaderPath? framesO 5 == some "/deferred-overflow" then []
                      else [s!"CV5 overflow replacement conn5 mismatch: {reprStr ((headersForConn framesO 5).map h2RecordText)}"])
                     ++ (if frameCount framesO (fun f => f.direction == "client" && f.kind == "HEADERS"
                           && f.path? == some "/overflow-post") == 0 then []
                         else ["CV5 overflow busy POST written after replacement"])
                     ++ (if h2CloseEventsOk eventsO 4 5 then []
                         else [s!"CV5 overflow expected close4 before accept5, events {reprStr eventsO.toList}"]))
                  let closeO ← TransportLeanin.Client.Standalone.close sOver
                  let _ ← noteFailures failRef (match closeO with | .ok none => [] | _ => ["CV5 overflow close failed"])
                  peerMain.awaitCloses 6
              | .error failure => noteFailures failRef [s!"CV5 overflow open failed: {reprStr failure}"]
          -- Drain deadline with HarnessClock.
          let cfgDrain ← LeanIn.Task.Async.ofIO
            (makeStandaloneConfigFor "http" peerDrain.port (.negotiate)
              (pendingLimit := 4) (drainDeadlineMs := 30))
          match ← TransportLeanin.Client.Standalone.new e cfgDrain controls with
          | .error err => noteFailures failRef [s!"CV5 drain new failed: {reprStr err}"]
          | .ok sDrain => do
              let heldOut ← TransportLeanin.Client.Standalone.openStream sDrain
                (getRequest peerDrain.port "/held") .awaitOnly
              match heldOut with
              | .ok hHeld => do
                  let _ ← Signal.await drainPingSeen
                  let defStarted ← Signal.new
                  let defTask ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve defStarted clientPush)
                    TransportLeanin.Client.Standalone.run sDrain
                      (getRequest peerDrain.port "/deferred"))
                  let _ ← Signal.await defStarted
                  awaitHarnessPending hc 1000
                  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
                  let heldAwait ← TransportLeanin.Client.StreamHandle.await hHeld
                  let _ ← noteFailures failRef
                    (expectStreamFailure "CV5 held drain await" isDrainDeadlineStream
                      ".stream (.transport .drainDeadline)" heldAwait)
                  let defOut ← LeanIn.Task.Async.await defTask
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV5 deferred replacement" 200 "deferred" [] defOut)
              | .error failure => noteFailures failRef [s!"CV5 drain open failed: {reprStr failure}"]
              let closeD ← TransportLeanin.Client.Standalone.close sDrain
              let _ ← noteFailures failRef (match closeD with | .ok none => [] | _ => ["CV5 drain close failed"])
              peerDrain.awaitCloses 2
          -- Repeated lower lastStreamId GOAWAY while draining: observe and check invariants.
          let cfgRep ← LeanIn.Task.Async.ofIO
            (makeStandaloneConfigFor "http" peerRepeat.port (.negotiate)
              (pendingLimit := 4))
          match ← TransportLeanin.Client.Standalone.new e cfgRep controls with
          | .error err => noteFailures failRef [s!"CV5 repeat new failed: {reprStr err}"]
          | .ok sRep => do
              let r1Out ← TransportLeanin.Client.Standalone.openStream sRep
                (getRequest peerRepeat.port "/rep-one") .awaitOnly
              let r3Out ← TransportLeanin.Client.Standalone.openStream sRep
                (getRequest peerRepeat.port "/rep-three") .awaitOnly
              match r1Out, r3Out with
              | .ok r1, .ok r3 => do
                  let _ ← Signal.await repSignal
                  LeanIn.Task.Async.ofIO (peerRepeat.release gateRepRelease)
                  let r1Res ← TransportLeanin.Client.StreamHandle.await r1
                  let _ ← noteFailures failRef
                    (expectH2StreamResponse "CV5 repeat held /rep-one" 200 "one" [] r1Res)
                  let r3Res ← TransportLeanin.Client.StreamHandle.await r3
                  let framesRep ← LeanIn.Task.Async.ofIO (peerRepeat.framesSnapshot)
                  let eventsRep ← LeanIn.Task.Async.ofIO (peerRepeat.eventsSnapshot)
                  let acceptsRep ← LeanIn.Task.Async.ofIO (peerRepeat.acceptsCount)
                  let closesRep ← LeanIn.Task.Async.ofIO (peerRepeat.closesSnapshot)
                  let goAways := framesRep.toList.filter fun f =>
                    f.direction == "server" && f.kind == "GOAWAY"
                  let _ ← noteFailures failRef
                    ((if goAways.length >= 2
                        && goAways.any (fun f => f.lastStreamId? == some 3)
                        && goAways.any (fun f => f.lastStreamId? == some 1) then []
                      else [s!"CV5 repeat expected observed GOAWAY 3 then 1, got {reprStr (goAways.map h2RecordText)}"])
                     ++ (match r3Res with
                         | .ok response =>
                             if response.status.code == 200 && response.body == "three".toUTF8 then
                               (if acceptsRep == 1 && (headersForConn framesRep 1).isEmpty then []
                                else if acceptsRep == 2 && h2CloseEventsOk eventsRep 0 1
                                  && singleHeaderPath? framesRep 1 == some "/rep-three" then []
                                else [s!"CV5 repeat invariant failed: accepts {acceptsRep}, closes {closesRep.toList}, events {reprStr eventsRep.toList}, conn1 {reprStr (headersForConn framesRep 1 |>.map h2RecordText)}"])
                             else [s!"CV5 repeat /rep-three response mismatch {describeResponse response}"]
                         | .error failure =>
                             if isGoAwayUnprocessedStream 1 failure && acceptsRep == 1 then []
                             else [s!"CV5 repeat /rep-three expected completion or typed failure, got {reprStr failure}, accepts {acceptsRep}"]))
              | _, _ => noteFailures failRef ["CV5 repeat openStream failed"]
              let closeR ← TransportLeanin.Client.Standalone.close sRep
              let _ ← noteFailures failRef (match closeR with | .ok none => [] | _ => ["CV5 repeat close failed"])
              let _ ← peerRepeat.awaitCloses 1
              let closesRep2 ← LeanIn.Task.Async.ofIO (peerRepeat.closesSnapshot)
              let _ ← noteFailures failRef
                (if closesRep2.contains 0 then [] else [s!"CV5 repeat old connection not closed, got {closesRep2.toList}"])
        let driverFailures ← do
          try
            let _ ← LeanIn.Runtime.runCarriers e 1 driver
            failRef.atomically do pure (← get)
          catch error => pure [s!"CV5 driver threw: {error}"]
        let framesM ← peerMain.framesSnapshot
        let acceptsM ← peerMain.acceptsCount
        let closesM ← peerMain.closesSnapshot
        let framesD ← peerDrain.framesSnapshot
        let eventsD ← peerDrain.eventsSnapshot
        let acceptsD ← peerDrain.acceptsCount
        let closesD ← peerDrain.closesSnapshot
        let headersM := framesM.toList.filter fun f =>
          f.direction == "client" && f.kind == "HEADERS"
        let countOn (connId : Nat) (path : String) :=
          headersM.filter (fun f => f.connId == connId && f.path? == some path) |>.length
        let countPath (path : String) :=
          headersM.filter (fun f => f.path? == some path) |>.length
        let goAwayOn (connId : Nat) :=
          framesM.toList.any fun f =>
            f.direction == "server" && f.kind == "GOAWAY"
              && f.connId == connId && f.lastStreamId? == some 1 && f.errorCode? == some 11
        let failures := driverFailures
          ++ (if acceptsM == 6 then [] else [s!"CV5 main peer expected 6 accepts, got {acceptsM}"])
          ++ (if countOn 0 "/one" == 1 && countOn 0 "/three" == 1 then []
              else [s!"CV5 conn0 HEADERS mismatch: {reprStr (headersForConn framesM 0 |>.map h2RecordText)}"])
          ++ (if countOn 1 "/three" == 1 && countOn 1 "/deferred" == 1 then []
              else [s!"CV5 conn1 HEADERS mismatch: {reprStr (headersForConn framesM 1 |>.map h2RecordText)}"])
          ++ (if countOn 2 "/pre-post" == 1 && countOn 2 "/post-three" == 1
                && countPath "/post-three" == 1 then []
              else ["CV5 POST control HEADERS mismatch"])
          ++ (if countOn 3 "/pre-once" == 1 && countOn 3 "/three-once" == 1
                && countPath "/three-once" == 1 then []
              else ["CV5 maxAttempts1 HEADERS mismatch"])
          ++ (if countOn 4 "/hold-overflow" == 1 && countOn 5 "/deferred-overflow" == 1
                && countPath "/overflow-post" == 0 then []
              else ["CV5 overflow HEADERS mismatch"])
          ++ (if goAwayOn 0 && goAwayOn 2 && goAwayOn 3 && goAwayOn 4 then []
              else ["CV5 expected GOAWAY last1 code11 on conns 0,2,3,4"])
          ++ (if closesM.contains 0 && closesM.contains 1 && closesM.contains 2
                && closesM.contains 3 && closesM.contains 4 && closesM.contains 5 then []
              else [s!"CV5 main peer expected closes 0-5, got {closesM.toList}"])
          ++ (if acceptsD == 2 then [] else [s!"CV5 drain peer expected 2 accepts, got {acceptsD}"])
          ++ (if h2CloseEventsOk eventsD 0 1 then []
              else [s!"CV5 drain expected close0 before accept1, events {reprStr eventsD.toList}"])
          ++ (if headerPathsOf framesD == ["/held", "/deferred"] then []
              else [s!"CV5 drain paths mismatch: {reprStr (headerPathsOf framesD)}"])
          ++ (if closesD.contains 0 && closesD.contains 1 then []
              else [s!"CV5 drain expected closes 0,1, got {closesD.toList}"])
        let f1 ← peerMain.failureText?
        let f2 ← peerDrain.failureText?
        let f3 ← peerRepeat.failureText?
        let stopFailures ← stopH2PeerList peers
        finishRow "CV5" (failures ++ stopFailures
          ++ (match f1 with | some d => [s!"CV5 main peer failure: {d}"] | none => [])
          ++ (match f2 with | some d => [s!"CV5 drain peer failure: {d}"] | none => [])
          ++ (match f3 with | some d => [s!"CV5 repeat peer failure: {d}"] | none => []))
    | _ => do
        let s ← stopH2PeerList peers
        finishRow "CV5" (["CV5 expected three h2 peers"] ++ s)

/-! ## Row CV6 - transport loss vs clean close -/

def runCV6 : IO Bool := do
  let eH2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let eH1 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controlsH2 ← freshControlsIO eH2
  let controlsH1 ← freshControlsIO eH1
  let pushH2 := LeanIn.Runtime.sharedPush eH2
  let pushH1 := LeanIn.Runtime.sharedPush eH1
  let headersSeen ← Signal.new
  let gateCloseLoss ← Gate.new
  let postHeadersSeen ← Signal.new
  let gatePostClose ← Gate.new
  let bodyDataSeen ← Signal.new
  let behaviorH2 : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/lost", 0 => do
          ioAsync (Signal.resolve headersSeen pushH2)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateCloseLoss)
          pure false
      | "HEADERS", some "/lost", 1 => do
          let _ ← ctx.sendResponse frame.streamId "lost-retry".toUTF8
          pure true
      | "HEADERS", some "/queued", 1 => do
          let _ ← ctx.sendResponse frame.streamId "queued-retry".toUTF8
          pure true
      | "HEADERS", some "/post-loss", 2 => do
          ioAsync (Signal.resolve postHeadersSeen pushH2)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gatePostClose)
          pure false
      | "DATA", _, 3 => do
          if !record.payload.isEmpty then do
            ioAsync (Signal.resolve bodyDataSeen pushH2)
            pure false
          else pure true
      | "HEADERS", some "/body-loss", 3 => pure true
      | "HEADERS", some "/clean", 4 => do
          let _ ← ctx.sendResponse frame.streamId "clean".toUTF8
          pure false
      | "HEADERS", some "/after-clean", 5 => do
          let _ ← ctx.sendResponse frame.streamId "after-clean".toUTF8
          pure true
      | _, _, _ => pure true }
  let h1Counts ← IO.mkRef ([] : List (String × Nat))
  let bumpH1 (path : String) : IO Nat := do
    let counts ← h1Counts.get
    let n := match counts.lookup path with | some k => k | none => 0
    h1Counts.set (counts ++ [(path, n + 1)])
    pure n
  let closeNow : ReplySpec := { head := ByteArray.empty, body := ByteArray.empty, closeBeforeReply := true }
  let cleanReply (body : String) : ReplySpec :=
    let head := ("HTTP/1.1 200 OK\r\nContent-Length: " ++ toString body.toUTF8.size
      ++ "\r\nConnection: close\r\n\r\n").toUTF8
    { head := head, body := body.toUTF8, closeAfter := true }
  let h1Handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/h1-post-loss" => do
        let _ ← bumpH1 req.path
        pure closeNow
    | "/h1-get-loss" => do
        let n ← bumpH1 req.path
        if n == 0 then pure closeNow
        else pure (mkReply "200 OK" [] "h1-retry".toUTF8)
    | "/h1-clean" => do
        let _ ← bumpH1 req.path
        pure (cleanReply "h1-clean")
    | "/h1-after" => do
        let _ ← bumpH1 req.path
        pure (mkReply "200 OK" [] "h1-after".toUTF8)
    | path => pure (mkReply "200 OK" [] path.toUTF8)
  match ← startH2PeerList pushH2 [behaviorH2] with
  | .error detail => finishRow "CV6" [s!"CV6 failed to start h2 peer: {detail}"]
  | .ok h2Peers =>
    match h2Peers with
    | [peerH2] =>
      match ← startH1PeerList pushH1 [h1Handler] with
      | .error detail =>
          let s ← stopH2PeerList h2Peers
          finishRow "CV6" ([s!"CV6 failed to start h1 peer: {detail}"] ++ s)
      | .ok h1Peers =>
        match h1Peers with
        | [peerH1] => do
            let portH2 := peerH2.port
            let portH1 := peerH1.port
            let failRef ← Std.Mutex.new ([] : List String)
            let driverH2 : LeanIn.Task.Async Unit := do
              -- Phase 1: idempotent active+queued retry after transport loss.
              let cfgLoss ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig portH2 (.negotiate) (pendingLimit := 4))
              match ← TransportLeanin.Client.Standalone.new eH2 cfgLoss controlsH2 with
              | .error err => noteFailures failRef [s!"CV6 h2 loss new failed: {reprStr err}"]
              | .ok sLoss => do
                  let activeTask ← LeanIn.Task.Async.spawn
                    (TransportLeanin.Client.Standalone.run sLoss (getRequest portH2 "/lost"))
                  let _ ← Signal.await headersSeen
                  let qStarted ← Signal.new
                  let queuedTask ← LeanIn.Task.Async.spawn (do
                    let _ ← LeanIn.Task.Async.ofIO (Signal.resolve qStarted pushH2)
                    TransportLeanin.Client.Standalone.run sLoss (getRequest portH2 "/queued"))
                  let _ ← Signal.await qStarted
                  LeanIn.Task.Async.ofIO (peerH2.release gateCloseLoss)
                  let activeOut ← LeanIn.Task.Async.await activeTask
                  let queuedOut ← LeanIn.Task.Async.await queuedTask
                  let _ ← noteFailures failRef
                    ((expectH2Outcome "CV6 retried /lost" 200 "lost-retry" [] activeOut)
                     ++ (expectH2Outcome "CV6 retried /queued" 200 "queued-retry" [] queuedOut))
                  let framesAfter ← LeanIn.Task.Async.ofIO (peerH2.framesSnapshot)
                  let eventsAfter ← LeanIn.Task.Async.ofIO (peerH2.eventsSnapshot)
                  let headers := framesAfter.toList.filter fun f =>
                    f.direction == "client" && f.kind == "HEADERS"
                  let countLoss (connId : Nat) (path : String) :=
                    headers.filter (fun f => f.connId == connId && f.path? == some path) |>.length
                  let _ ← noteFailures failRef
                    ((if countLoss 0 "/lost" == 1 && countLoss 1 "/lost" == 1
                        && countLoss 1 "/queued" == 1
                        && (headers.filter (fun f => f.path? == some "/lost")).length == 2
                        && (headers.filter (fun f => f.path? == some "/queued")).length == 1 then []
                      else [s!"CV6 loss retry HEADERS mismatch: {reprStr (headers.map h2RecordText)}"])
                     ++ (if h2CloseEventsOk eventsAfter 0 1 then []
                         else [s!"CV6 loss expected close0 before accept1, events {reprStr eventsAfter.toList}"]))
                  let closeL ← TransportLeanin.Client.Standalone.close sLoss
                  let _ ← noteFailures failRef (match closeL with | .ok none => [] | _ => ["CV6 loss close failed"])
              -- Phase 2: non-idempotent POST fails typed without replay.
              let cfgPost ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig portH2 (.negotiate) (pendingLimit := 4))
              match ← TransportLeanin.Client.Standalone.new eH2 cfgPost controlsH2 with
              | .error err => noteFailures failRef [s!"CV6 post new failed: {reprStr err}"]
              | .ok sPost => do
                  let postTask ← LeanIn.Task.Async.spawn
                    (TransportLeanin.Client.Standalone.run sPost
                      (makeRequest .post portH2 "/post-loss"))
                  let _ ← Signal.await postHeadersSeen
                  LeanIn.Task.Async.ofIO (peerH2.release gatePostClose)
                  let postOut ← LeanIn.Task.Async.await postTask
                  let _ ← noteFailures failRef
                    (expectRunFailure "CV6 POST loss" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" postOut)
                  let acceptsPost ← LeanIn.Task.Async.ofIO (peerH2.acceptsCount)
                  let _ ← noteFailures failRef
                    (if acceptsPost == 3 then [] else [s!"CV6 POST loss opened replacement: accepts {acceptsPost}"])
                  let closeP ← TransportLeanin.Client.Standalone.close sPost
                  let _ ← noteFailures failRef (match closeP with | .ok none => [] | _ => ["CV6 post close failed"])
              -- Phase 3: started body source is not replayed or reopened.
              let (source, opens, pulls) ← LeanIn.Task.Async.ofIO
                (countingBodySource #["abc".toUTF8, "def".toUTF8])
              let cfgBody ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig portH2 (.negotiate) (pendingLimit := 4)
                  (retry := { maxAttempts := 3 }))
              match ← TransportLeanin.Client.Standalone.new eH2 cfgBody controlsH2 with
              | .error err => noteFailures failRef [s!"CV6 body new failed: {reprStr err}"]
              | .ok sBody => do
                  let bodyTask ← LeanIn.Task.Async.spawn
                    (TransportLeanin.Client.Standalone.run sBody
                      (makeRequest .put portH2 "/body-loss" #[] ByteArray.empty (some source)))
                  let _ ← Signal.await bodyDataSeen
                  let bodyOut ← LeanIn.Task.Async.await bodyTask
                  let _ ← noteFailures failRef
                    (expectRunFailure "CV6 started body loss" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" bodyOut)
                  let opensN ← LeanIn.Task.Async.ofIO opens.get
                  let pullsN ← LeanIn.Task.Async.ofIO pulls.get
                  let acceptsBody ← LeanIn.Task.Async.ofIO (peerH2.acceptsCount)
                  let _ ← noteFailures failRef
                    ((if opensN == 1 then [] else [s!"CV6 body source opened {opensN} times, expected 1"])
                     ++ (if pullsN >= 1 then [] else ["CV6 body source was never pulled"])
                     ++ (if acceptsBody == 4 then [] else [s!"CV6 body loss replayed on replacement: accepts {acceptsBody}"]))
                  let closeB ← TransportLeanin.Client.Standalone.close sBody
                  let _ ← noteFailures failRef (match closeB with | .ok none => [] | _ => ["CV6 body close failed"])
              -- Phase 4: clean completion with peer close preserves response; later opens fresh.
              let cfgClean ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig portH2 (.negotiate) (pendingLimit := 4))
              match ← TransportLeanin.Client.Standalone.new eH2 cfgClean controlsH2 with
              | .error err => noteFailures failRef [s!"CV6 clean new failed: {reprStr err}"]
              | .ok sClean => do
                  let cleanOut ← TransportLeanin.Client.Standalone.run sClean
                    (getRequest portH2 "/clean")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV6 h2 clean close" 200 "clean" [] cleanOut)
                  let afterOut ← TransportLeanin.Client.Standalone.run sClean
                    (getRequest portH2 "/after-clean")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV6 h2 after clean close" 200 "after-clean" [] afterOut)
                  let closeC ← TransportLeanin.Client.Standalone.close sClean
                  let _ ← noteFailures failRef (match closeC with | .ok none => [] | _ => ["CV6 clean close failed"])
            let driverH1 : LeanIn.Task.Async Unit := do
              -- h1 transport loss non-idempotent POST, retry GET, clean close + fresh.
              let cfgH1 ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH1 (.http1)
                  (maxConnections := 1) (pendingLimit := 4))
              match ← TransportLeanin.Client.Standalone.new eH1 cfgH1 controlsH1 with
              | .error err => noteFailures failRef [s!"CV6 h1 new failed: {reprStr err}"]
              | .ok sH1 => do
                  let postOut ← TransportLeanin.Client.Standalone.run sH1
                    (makeRequest .post portH1 "/h1-post-loss")
                  let _ ← noteFailures failRef
                    (expectRunFailure "CV6 h1 POST loss" isTypedTransportFailure
                      "Failure.transport (.connectionLost _ or .transport _)" postOut)
                  let getOut ← TransportLeanin.Client.Standalone.run sH1
                    (getRequest portH1 "/h1-get-loss")
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV6 h1 GET retry" 200 "h1-retry" [] getOut)
                  let cleanOut ← TransportLeanin.Client.Standalone.run sH1
                    (getRequest portH1 "/h1-clean")
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV6 h1 clean close" 200 "h1-clean" [] cleanOut)
                  let afterOut ← TransportLeanin.Client.Standalone.run sH1
                    (getRequest portH1 "/h1-after")
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV6 h1 after clean close" 200 "h1-after" [] afterOut)
                  let closeH1 ← TransportLeanin.Client.Standalone.close sH1
                  let _ ← noteFailures failRef
                    (match closeH1 with | .ok none => [] | _ => ["CV6 h1 close failed"])
            let failures ← do
              try
                let _ ← LeanIn.Runtime.runCarriers eH2 1 driverH2
                let _ ← LeanIn.Runtime.runCarriers eH1 1 driverH1
                failRef.atomically do pure (← get)
              catch error => pure [s!"CV6 driver threw: {error}"]
            let framesH2 ← peerH2.framesSnapshot
            let acceptsH2 ← peerH2.acceptsCount
            let eventsH2 ← peerH2.eventsSnapshot
            let reqsH1 ← peerH1.requestsSnapshot
            let closesH1 ← peerH1.closesSnapshot
            let h1Paths := pathsOf reqsH1
            let allFailures := failures
              ++ (if acceptsH2 == 6 then []
                  else [s!"CV6 h2 expected 6 accepts (0/1 retry, 2 POST, 3 body, 4 clean, 5 after), got {acceptsH2}"])
              ++ (if h2CloseEventsOk eventsH2 0 1 && h2CloseEventsOk eventsH2 1 2
                    && h2CloseEventsOk eventsH2 2 3 && h2CloseEventsOk eventsH2 3 4
                    && h2CloseEventsOk eventsH2 4 5 then []
                  else [s!"CV6 h2 expected no-overlap close-before-accept sequence, events {reprStr eventsH2.toList}"])
              ++ (if headerPathsOf framesH2 == ["/lost", "/lost", "/queued", "/post-loss",
                    "/body-loss", "/clean", "/after-clean"] then []
                  else [s!"CV6 h2 HEADERS sequence mismatch: {reprStr (headerPathsOf framesH2)}"])
              ++ (if h1Paths == ["/h1-post-loss", "/h1-get-loss", "/h1-get-loss",
                    "/h1-clean", "/h1-after"] then []
                  else [s!"CV6 h1 paths mismatch: {reprStr h1Paths}"])
              ++ (if closesH1.contains 0 && closesH1.size >= 3 then []
                  else [s!"CV6 h1 expected closes, got {closesH1.toList}"])
            let f2 ← peerH2.failureText?
            let f1 ← peerH1.failureText?
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV6" (allFailures ++ s1 ++ s2
              ++ (match f2 with | some d => [s!"CV6 h2 peer failure: {d}"] | none => [])
              ++ (match f1 with | some d => [s!"CV6 h1 peer failure: {d}"] | none => []))
        | _ => do
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV6" (["CV6 expected one h1 peer"] ++ s1 ++ s2)
    | _ =>
        let s ← stopH2PeerList h2Peers
        finishRow "CV6" (["CV6 expected one h2 peer"] ++ s)

/-! ## Row CV7 - Client.close and worker stop -/

def runCV7 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let (controls, hc) ← controlsWithClock e
  let driverPush := pinnedPushTo e 0
  let active0Seen ← Signal.new
  let active1Seen ← Signal.new
  let gateActive0 ← Gate.new
  let gateActive1 ← Gate.new
  let drainSeen ← Signal.new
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
          ioAsync (Signal.resolve drainSeen driverPush)
          pure true
      | "HEADERS", some path, _ => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _, _ => pure true }
  withH2PeerQuiet driverPush behavior (fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let cfg1 := makeClientConfig (.negotiate) (pendingLimit := 16)
    let cfg2 := makeClientConfig (.negotiate) (pendingLimit := 16)
      (drainDeadlineMs := 30)
    match ← TransportLeanin.Client.Client.new e cfg1 controls,
          ← TransportLeanin.Client.Client.new e cfg2 controls with
    | .error err, _ => pure [s!"CV7 client1 new failed: {reprStr err}"]
    | _, .error err => pure [s!"CV7 client2 new failed: {reprStr err}"]
    | .ok client1, .ok client2 => do
        let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
        let driver : LeanIn.Task.Async Unit := do
          -- Worker-lane close returns some (.busy _) without changing state.
          let busyOut ← callOnWorker e 0 (pinnedAsync
            (LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.close client1)))
          let _ ← noteFailures failRef
            (match busyOut with
             | .error msg => [s!"CV7 busy close call failed: {msg}"]
             | .ok (some err) =>
                 if isBusyError err then [] else [s!"CV7 worker-lane close expected busy, got {reprStr err}"]
             | .ok none => ["CV7 worker-lane close returned none instead of busy"])
          let usable ← callOnWorker e 0 (pinnedAsync
            (TransportLeanin.Client.Client.run client1 (getRequest port "/usable")))
          let _ ← checkCall failRef "CV7 usable after busy close" usable
            (fun o => expectH2Outcome "CV7 /usable" 200 "/usable" [] o)
          -- Active and queued work on both workers.
          let active0Body := pinnedAsync
            (TransportLeanin.Client.Client.run client1 (getRequest port "/w0-active"))
          let active1Body := pinnedAsync
            (TransportLeanin.Client.Client.run client1 (getRequest port "/w1-active"))
          match ← LeanIn.Runtime.Pinned.startOn e 0 active0Body,
                ← LeanIn.Runtime.Pinned.startOn e 1 active1Body with
          | .ok active0Entry, .ok active1Entry => do
              let _ ← Signal.await active0Seen
              let _ ← Signal.await active1Seen
              let q0Started ← Signal.new
              let q1Started ← Signal.new
              let q0Body := pinnedAsync (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve q0Started driverPush)
                TransportLeanin.Client.Client.run client1 (getRequest port "/w0-queued"))
              let q1Body := pinnedAsync (do
                let _ ← LeanIn.Task.Async.ofIO (Signal.resolve q1Started driverPush)
                TransportLeanin.Client.Client.run client1 (getRequest port "/w1-queued"))
              match ← LeanIn.Runtime.Pinned.startOn e 0 q0Body,
                    ← LeanIn.Runtime.Pinned.startOn e 1 q1Body with
              | .ok q0Entry, .ok q1Entry => do
                  let _ ← Signal.await q0Started
                  let _ ← Signal.await q1Started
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
                         else [s!"CV7 closing probe expected stream closing, got {reprStr failure}"]
                     | some (.ok (.ok _)) => ["CV7 closing probe opened handle"]
                     | some (.error msg) => [s!"CV7 closing probe call failed: {msg}"]
                     | none => ["CV7 did not observe closing state"])
                  let newRun ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.run client1 (getRequest port "/w0-new")))
                  let _ ← checkCall failRef "CV7 new run while closing" newRun
                    (fun o => expectRunFailure "CV7 new run while closing" isClosingFailure
                      "Failure.transport .closing" o)
                  let newOpen ← callOnWorker e 1 (pinnedAsync
                    (TransportLeanin.Client.Client.openStream client1
                      (getRequest port "/w1-new") .awaitOnly))
                  let _ ← checkCall failRef "CV7 new open while closing" newOpen
                    (fun o => expectStreamFailure "CV7 new open while closing" isStreamClosing
                      ".stream (.transport .closing)" o)
                  let framesClosing ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                  let _ ← noteFailures failRef
                    (if headerPathsOf framesClosing == ["/usable", "/w0-active", "/w1-active"] then []
                     else [s!"CV7 queued/new calls wrote HEADERS: {reprStr (headerPathsOf framesClosing)}"])
                  let q0Settle ← LeanIn.Runtime.PinnedEntry.await q0Entry
                  let q1Settle ← LeanIn.Runtime.PinnedEntry.await q1Entry
                  let _ ← noteFailures failRef
                    ((match q0Settle with
                      | .completed outcome => expectRunFailure "CV7 queued worker0" isClosingFailure
                          "Failure.transport .closing" outcome
                      | _ => ["CV7 queued worker0 entry incomplete"])
                     ++ (match q1Settle with
                      | .completed outcome => expectRunFailure "CV7 queued worker1" isClosingFailure
                          "Failure.transport .closing" outcome
                      | _ => ["CV7 queued worker1 entry incomplete"]))
                  LeanIn.Task.Async.ofIO (peer.release gateActive0)
                  LeanIn.Task.Async.ofIO (peer.release gateActive1)
                  let a0Settle ← LeanIn.Runtime.PinnedEntry.await active0Entry
                  let a1Settle ← LeanIn.Runtime.PinnedEntry.await active1Entry
                  let _ ← noteFailures failRef
                    ((match a0Settle with
                      | .completed outcome => expectH2Outcome "CV7 active worker0" 200 "w0-active-ok" [] outcome
                      | _ => ["CV7 active worker0 entry incomplete"])
                     ++ (match a1Settle with
                      | .completed outcome => expectH2Outcome "CV7 active worker1" 200 "w1-active-ok" [] outcome
                      | _ => ["CV7 active worker1 entry incomplete"]))
                  let closeOutcome ← awaitJoinCell closeCell
                  let _ ← noteFailures failRef
                    (match closeOutcome with | none => [] | some err => [s!"CV7 close returned {reprStr err}"])
                  peer.awaitCloses 2
                  let secondClose ← runUnpinnedIO driverPush (TransportLeanin.Client.Client.close client1)
                  let _ ← noteFailures failRef
                    (match secondClose with | none => [] | some err => [s!"CV7 second close returned {reprStr err}"])
                  let postRun ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.run client1 (getRequest port "/post-close")))
                  let _ ← checkCall failRef "CV7 post-close run" postRun
                    (fun o => expectRunFailure "CV7 post-close run" isClosedFailure
                      "Failure.transport .closed" o)
                  let postOpen ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.openStream client1
                      (getRequest port "/post-close") .awaitOnly))
                  let _ ← checkCall failRef "CV7 post-close open" postOpen
                    (fun o => expectStreamFailure "CV7 post-close open" isStreamClosed
                      ".stream (.transport .closed)" o)
                  -- Drain deadline phase.
                  let drainBody := pinnedAsync do
                    match ← TransportLeanin.Client.Client.openStream client2
                        (getRequest port "/drain-active") .awaitOnly with
                    | .error failure => pure (.error failure)
                    | .ok handle => TransportLeanin.Client.StreamHandle.await handle
                  match ← LeanIn.Runtime.Pinned.startOn e 0 drainBody with
                  | .ok drainEntry => do
                      let _ ← Signal.await drainSeen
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
                         | .completed outcome => expectStreamFailure "CV7 drain active"
                             isDrainDeadlineStream ".stream (.transport .drainDeadline)" outcome
                         | _ => ["CV7 drain active entry incomplete"])
                      let close2Outcome ← awaitJoinCell closeCell2
                      let _ ← noteFailures failRef
                        (match close2Outcome with | none => [] | some err => [s!"CV7 drain close returned {reprStr err}"])
                      peer.awaitCloses 3
                      let second2 ← runUnpinnedIO driverPush
                        (TransportLeanin.Client.Client.close client2)
                      let _ ← noteFailures failRef
                        (match second2 with | none => [] | some err => [s!"CV7 second drain close returned {reprStr err}"])
                  | .error refusal => noteFailures failRef [s!"CV7 drain start refused: {reprStr refusal}"]
              | _, _ => noteFailures failRef ["CV7 queued Pinned.startOn refused"]
          | _, _ => noteFailures failRef ["CV7 active Pinned.startOn refused"]
        let driverFailures ← do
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
        let peerFailures := driverFailures
          ++ (if accepts == 3 then [] else [s!"CV7 expected 3 accepts, got {accepts}"])
          ++ (if headers0 == ["/usable", "/w0-active"] then [] else [s!"CV7 conn0 HEADERS: {reprStr headers0}"])
          ++ (if headers1 == ["/w1-active"] then [] else [s!"CV7 conn1 HEADERS: {reprStr headers1}"])
          ++ (if headers2 == ["/drain-active"] then [] else [s!"CV7 conn2 HEADERS: {reprStr headers2}"])
          ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2 then []
              else [s!"CV7 expected closes 0,1,2, got {closes.toList}"])
        pure peerFailures)
    >>= fun rowFailures => do
      -- Stopped-executor mapping (worker stop): close none and operations typed closed.
      let eStop ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controlsStop ← freshControlsIO eStop
      let cfgStopClient := makeClientConfig (.negotiate) (pendingLimit := 4)
      let cfgStopStandalone ← makeStandalonePolicyConfig 1 (.negotiate) (pendingLimit := 4)
      let (_, standaloneOut) ← LeanIn.Runtime.runCarriers eStop 1
        (TransportLeanin.Client.Standalone.new eStop cfgStopStandalone controlsStop)
      let stopFailures ← match ← TransportLeanin.Client.Client.new eStop cfgStopClient controlsStop with
        | .error err => pure [s!"CV7 stopped Client.new failed: {reprStr err}"]
        | .ok clientStop =>
            match standaloneOut with
            | .error err => pure [s!"CV7 stopped Standalone.new before stop failed: {reprStr err}"]
            | .ok standaloneStop => do
                let mut failures : List String := []
                match ← TransportLeanin.Client.Client.close clientStop with
                | none => pure ()
                | some err => failures := failures ++ [s!"CV7 stopped Client.close returned {reprStr err}"]
                let runStop ← LeanIn.Runtime.runFresh eStop
                  (TransportLeanin.Client.Client.run clientStop (makeRequest .get 1 "/stopped"))
                failures := failures ++ expectRunFailure "CV7 stopped Client.run" isClosedFailure
                  "Failure.transport .closed" runStop
                let openStop ← LeanIn.Runtime.runFresh eStop
                  (TransportLeanin.Client.Client.openStream clientStop
                    (makeRequest .get 1 "/stopped") .awaitOnly)
                failures := failures ++ expectStreamFailure "CV7 stopped Client.openStream"
                  isStreamClosed ".stream (.transport .closed)" openStop
                let sRunStop ← LeanIn.Runtime.runFresh eStop
                  (TransportLeanin.Client.Standalone.run standaloneStop (makeRequest .get 1 "/stopped"))
                failures := failures ++ expectRunFailure "CV7 stopped Standalone.run" isClosedFailure
                  "Failure.transport .closed" sRunStop
                let sOpenStop ← LeanIn.Runtime.runFresh eStop
                  (TransportLeanin.Client.Standalone.openStream standaloneStop
                    (makeRequest .get 1 "/stopped") .awaitOnly)
                failures := failures ++ expectStreamFailure "CV7 stopped Standalone.openStream"
                  isStreamClosed ".stream (.transport .closed)" sOpenStop
                let sNewStop ← LeanIn.Runtime.runFresh eStop
                  (TransportLeanin.Client.Standalone.new eStop cfgStopStandalone controlsStop)
                failures := failures ++ (match sNewStop with
                  | .error .closed => []
                  | .error err => [s!"CV7 stopped Standalone.new expected .closed, got {reprStr err}"]
                  | .ok _ => ["CV7 stopped Standalone.new succeeded"])
                pure failures
      -- Active and queued work held across a worker stop: both pinned entries settle
      -- typed `laneStopped` without a hang, and neither queued request writes peer bytes.
      let eHold ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let holdPush := pinnedPushTo eHold 0
      let holdActiveSeen ← Signal.new
      let holdGate ← Gate.new
      let holdBehavior : H2Behavior := {
        settings := #[{ id := .maxConcurrentStreams, value := 1 }]
        onFrame := fun ctx frame record => do
          match record.kind, record.path? with
          | "HEADERS", some "/hold-active" => do
              ioAsync (Signal.resolve holdActiveSeen holdPush)
              let streamId := frame.streamId
              let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await holdGate)
              try
                let _ ← ctx.sendResponse streamId "hold-active-ok".toUTF8
                pure false
              catch _ => pure false
          | "HEADERS", some "/hold-queued" => do
              let _ ← ctx.sendResponse frame.streamId "hold-queued-ok".toUTF8
              pure true
          | _, _ => pure true }
      let holdPeer? ←
        try pure (some (← startH2Peer holdPush holdBehavior))
        catch _ => pure (none : Option H2Peer)
      let holdFailures ← match holdPeer? with
        | none => pure ["CV7 worker-stop hold peer failed to start"]
        | some holdPeer => do
            let controlsHold ← freshControlsIO eHold
            let holdDriver : LeanIn.Task.Async (List String) := do
              let failRef ← LeanIn.Task.Async.ofIO (Std.Mutex.new ([] : List String))
              let cfgHold ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" holdPeer.port (.negotiate)
                  (pendingLimit := 1))
              match ← TransportLeanin.Client.Standalone.new eHold cfgHold controlsHold with
              | .error err => pure [s!"CV7 worker-stop hold standalone new: {reprStr err}"]
              | .ok sHold => do
                  match ← LeanIn.Runtime.Pinned.startOn eHold 0
                      (pinnedAsync (TransportLeanin.Client.Standalone.run sHold
                        (getRequest holdPeer.port "/hold-active"))) with
                  | .error refusal =>
                      pure [s!"CV7 worker-stop hold active start refused: {reprStr refusal}"]
                  | .ok activeEntry => do
                      let _ ← Signal.await holdActiveSeen
                      match ← LeanIn.Runtime.Pinned.startOn eHold 0
                          (pinnedAsync (TransportLeanin.Client.Standalone.run sHold
                            (getRequest holdPeer.port "/hold-queued"))) with
                      | .error refusal =>
                          pure [s!"CV7 worker-stop hold queued start refused: {reprStr refusal}"]
                      | .ok queuedEntry => do
                          yieldOneRound
                          yieldOneRound
                          let overflow ← TransportLeanin.Client.Standalone.run sHold
                            (getRequest holdPeer.port "/hold-overflow")
                          let _ ← noteFailures failRef
                            (expectRunFailure "CV7 worker-stop hold overflow" isBusyFailure
                              "Failure.transport (.busy _)" overflow)
                          let framesHeld ← LeanIn.Task.Async.ofIO (holdPeer.framesSnapshot)
                          let _ ← noteFailures failRef
                            (if headerPathsOf framesHeld == ["/hold-active"] then []
                             else [s!"CV7 worker-stop hold HEADERS before stop: {reprStr (headerPathsOf framesHeld)}"])
                          LeanIn.Task.Async.ofIO (LeanIn.Sched.Executor.stop eHold)
                          let stopping ← LeanIn.Task.Async.ofIO
                            (LeanIn.Sched.Executor.isStopping eHold)
                          let _ ← noteFailures failRef
                            (if stopping then [] else ["CV7 worker-stop hold executor not stopping"])
                          let activeSettle ← LeanIn.Runtime.PinnedEntry.await activeEntry
                          let queuedSettle ← LeanIn.Runtime.PinnedEntry.await queuedEntry
                          let _ ← noteFailures failRef
                            ((match activeSettle with
                              | .laneStopped => []
                              | .completed _ => ["CV7 worker-stop active entry completed instead of laneStopped"]
                              | .failed cause => [s!"CV7 worker-stop active entry failed: {cause}"]
                              | .cancelled cause => [s!"CV7 worker-stop active entry cancelled: {cause}"])
                             ++ (match queuedSettle with
                              | .laneStopped => []
                              | .completed _ => ["CV7 worker-stop queued entry completed instead of laneStopped"]
                              | .failed cause => [s!"CV7 worker-stop queued entry failed: {cause}"]
                              | .cancelled cause => [s!"CV7 worker-stop queued entry cancelled: {cause}"]))
                          LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
            let holdRun ←
              try
                let (_, outcomes) ← LeanIn.Runtime.runCarriers eHold 1 holdDriver
                pure outcomes
              catch error => pure [s!"CV7 worker-stop hold driver threw: {error}"]
            holdPeer.release holdGate
            let framesHold ← holdPeer.framesSnapshot
            let acceptsHold ← holdPeer.acceptsCount
            let holdPeerFail? ← holdPeer.failureText?
            let stopHold ←
              try holdPeer.stop
              catch error => pure (.error (.userError (toString error)))
            pure (holdRun
              ++ (if headerPathsOf framesHold == ["/hold-active"] then []
                  else [s!"CV7 worker-stop hold post HEADERS mismatch: {reprStr (headerPathsOf framesHold)}"])
              ++ (if acceptsHold == 1 then []
                  else [s!"CV7 worker-stop hold expected 1 accept, got {acceptsHold}"])
              ++ (match stopHold with
                  | .error error => [s!"CV7 worker-stop hold peer teardown failed: {error}"]
                  | .ok () => [])
              ++ (match holdPeerFail? with
                  | some detail => [s!"CV7 worker-stop hold peer failure: {detail}"]
                  | none => []))
      finishRow "CV7" (rowFailures ++ stopFailures ++ holdFailures)

/-! ## Row CV8 - per-worker protocol negotiation -/

def runCV8 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let dualBehavior : H2Behavior := {
    h1ResponseBody := some "h1-ok".toUTF8
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path => do
          let _ ← ctx.sendResponse frame.streamId path.toUTF8
          pure true
      | _, _ => pure true }
  let renegBehavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/reneg", 0 => do
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/reneg", 1 => do
          let _ ← ctx.sendResponse frame.streamId "reneg-ok".toUTF8
          pure true
      | _, _, _ => pure true }
  match ← startH2PeerList driverPush [dualBehavior, renegBehavior] with
  | .error detail => finishRow "CV8" [s!"CV8 failed to start peers: {detail}"]
  | .ok peers =>
    match peers with
    | [peerDual, peerReneg] => do
        let portDual := peerDual.port
        let portReneg := peerReneg.port
        let failRef ← Std.Mutex.new ([] : List String)
        let httpsReq : Request := {
          method := .get
          url := { scheme := "https", host := "127.0.0.1", port := some 443, path := "/" } }
        let httpReq : Request := {
          method := .get
          url := { scheme := "http", host := "127.0.0.1", port := some 80, path := "/" } }
        let mkPlanCfg (pref : Http.Protocol.Preference) : TransportLeanin.Config :=
          { protocol := pref }
        let http2TlsPlan : Http.Protocol.Plan :=
          { selected := .http2, security := .tls, alpn := #["h2"] }
        let negotiateTlsPlan : Http.Protocol.Plan :=
          { selected := .http2, security := .tls, alpn := #["h2", "http/1.1"],
            fallback := some .http1 }
        let planChecks : List String :=
          (match TransportLeanin.Negotiation.plan (mkPlanCfg .negotiate) httpsReq with
           | .ok plan =>
               (if plan == negotiateTlsPlan then []
                else [s!"CV8 https negotiate plan unexpected: {reprStr plan}"])
           | .error r => [s!"CV8 https negotiate refused: {reprStr r}"])
          ++ (match TransportLeanin.Negotiation.plan (mkPlanCfg .http2) httpsReq with
              | .ok plan =>
                  (if plan == http2TlsPlan then []
                   else [s!"CV8 https http2 plan unexpected: {reprStr plan}"])
              | .error r => [s!"CV8 https http2 refused: {reprStr r}"])
          ++ (match TransportLeanin.Negotiation.plan (mkPlanCfg .negotiate) httpReq with
              | .ok plan =>
                  if plan.selected == .http2 && plan.security == .cleartext
                      && plan.cleartextH2 == some .priorKnowledge && plan.alpn == #[] then []
                  else [s!"CV8 cleartext negotiate plan unexpected: {reprStr plan}"]
              | .error r => [s!"CV8 cleartext negotiate refused: {reprStr r}"])
          ++ (match TransportLeanin.Negotiation.plan (mkPlanCfg .http1) httpReq with
              | .ok plan =>
                  if plan.selected == .http1 && plan.security == .cleartext && plan.alpn == #[] then []
                  else [s!"CV8 cleartext http1 plan unexpected: {reprStr plan}"]
              | .error r => [s!"CV8 cleartext http1 refused: {reprStr r}"])
          ++ (match TransportLeanin.Negotiation.plan (mkPlanCfg .http3) httpReq with
              | .error (.reserved .http3) => []
              | .error r => [s!"CV8 http3 expected reserved http3, got {reprStr r}"]
              | .ok plan => [s!"CV8 http3 unexpectedly planned {reprStr plan}"])
          ++ (match Http.Protocol.decide .negotiate .tls
                  { http1 := true, h2OverTls := true } with
              | .ok plan =>
                  if plan.selected == .http2 && plan.alpn == #["h2", "http/1.1"]
                      && plan.fallback == some .http1 then []
                  else [s!"CV8 decide h2+tls unexpected: {reprStr plan}"]
              | .error r => [s!"CV8 decide h2+tls refused: {reprStr r}"])
          ++ (match Http.Protocol.decide .http2 .tls TransportLeanin.Negotiation.http1Capabilities with
              | .error (.unsupported .http2 .tls) => []
              | .error r => [s!"CV8 decide http1 caps expected unsupported, got {reprStr r}"]
              | .ok plan => [s!"CV8 decide http1 caps unexpectedly planned {reprStr plan}"])
        noteFailures' failRef planChecks
        -- Refusal configs.
        let httpsUrl (port : Nat) : Url :=
          { scheme := "https", host := "127.0.0.1", port := some port, path := "/req" }
        let httpUrl (port : Nat) : Url :=
          { scheme := "http", host := "127.0.0.1", port := some port, path := "/req" }
        let mkSA (pref : Http.Protocol.Preference) (url : Url) :
            IO TransportLeanin.Client.Standalone.Config := do
          match Http.Client.Origin.ofUrl? url with
          | none => throw (IO.userError "CV8 URL has no origin")
          | some origin =>
              pure { destination := { origin := origin, protocol := pref } }
        let cfgHttp2Tls ← mkSA .http2 (httpsUrl portDual)
        let cfgHttp3 ← mkSA .http3 (httpUrl portDual)
        let cfgNeg ← makeStandaloneConfigFor "http" portDual (.negotiate)
        let cfgH1 ← makeStandaloneConfigFor "http" portDual (.http1)
        let emptyResolver : LeanIn.Net.Resolver :=
          { resolve := fun _ _ =>
              ⟨fun k ctx => k (.ok (#[] : Array LeanIn.Net.Resolved)) ctx⟩ }
        let cfgClientH2 := { makeClientConfig (.http2) (pendingLimit := 16) with
          connection := { (makeClientConfig (.http2) (pendingLimit := 16)).connection with
            protocol := .http2, resolver := emptyResolver } }
        let cfgClientH3 := { makeClientConfig (.http3) (pendingLimit := 16) with
          connection := { (makeClientConfig (.http3) (pendingLimit := 16)).connection with
            protocol := .http3 } }
        let cfgClientH1 := makeClientConfig (.http1) (pendingLimit := 16)
        let cfgClientNeg := makeClientConfig (.negotiate) (pendingLimit := 16)
        match ← TransportLeanin.Client.Client.new e cfgClientH2 controls,
              ← TransportLeanin.Client.Client.new e cfgClientH3 controls,
              ← TransportLeanin.Client.Client.new e cfgClientH1 controls,
              ← TransportLeanin.Client.Client.new e cfgClientNeg controls with
        | .error err, _, _, _ => finishRow "CV8" [s!"CV8 client H2 new failed: {reprStr err}"]
        | _, .error err, _, _ => finishRow "CV8" [s!"CV8 client H3 new failed: {reprStr err}"]
        | _, _, .error err, _ => finishRow "CV8" [s!"CV8 client H1 new failed: {reprStr err}"]
        | _, _, _, .error err => finishRow "CV8" [s!"CV8 client neg new failed: {reprStr err}"]
        | .ok clientH2, .ok clientH3, .ok clientH1, .ok clientNeg => do
            let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
            let driver : LeanIn.Task.Async Unit := do
              let accepts0 ← LeanIn.Task.Async.ofIO (peerDual.acceptsCount)
              let _ ← noteFailures failRef
                (if accepts0 == 0 then [] else [s!"CV8 construction opened {accepts0} sockets"])
              -- Standalone construction is socketless for https .http2 and http3 refusal stays typed.
              let sRefH2 ← TransportLeanin.Client.Standalone.new e cfgHttp2Tls controls
              let _ ← noteFailures failRef
                (match sRefH2 with
                 | .error err => [s!"CV8 standalone https http2 failed construction: {reprStr err}"]
                 | .ok _ => [])
              match sRefH2 with
              | .ok standalone => do
                  let closeOut ← TransportLeanin.Client.Standalone.close standalone
                  let _ ← noteFailures failRef
                    (match closeOut with
                     | .ok none => []
                     | .ok (some err) => [s!"CV8 standalone https http2 close returned {reprStr err}"]
                     | .error err => [s!"CV8 standalone https http2 close failed: {reprStr err}"])
              | .error _ => pure ()
              let sRefH3 ← TransportLeanin.Client.Standalone.new e cfgHttp3 controls
              let _ ← noteFailures failRef (expectProtocolRefusedError "CV8 standalone http3" sRefH3)
              -- Client https .http2 now reaches connection setup instead of refusing the plan:
              -- the empty resolver refuses before any socket with typed connectionLost.
              let isHttpsH2ConnectionLost (failure :
                  Http.Session.Failure TransportLeanin.Client.Error) : Bool :=
                match failure with
                | .transport (.connectionLost _) => true
                | _ => false
              let isHttpsH2StreamConnectionLost (failure :
                  Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : Bool :=
                match failure with
                | .stream (.transport (.connectionLost _)) => true
                | _ => false
              let cH2Run ← TransportLeanin.Client.Client.run clientH2
                { method := .get, url := httpsUrl portDual }
              let _ ← noteFailures failRef
                (expectRunFailure "CV8 client https http2 run" isHttpsH2ConnectionLost
                  "Failure.transport (.connectionLost _)" cH2Run)
              let cH2Open ← TransportLeanin.Client.Client.openStream clientH2
                { method := .get, url := httpsUrl portDual } .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure "CV8 client https http2 openStream"
                  isHttpsH2StreamConnectionLost
                  ".stream (.transport (.connectionLost _))" cH2Open)
              let cH3Run ← TransportLeanin.Client.Client.run clientH3
                { method := .get, url := httpUrl portDual }
              let _ ← noteFailures failRef
                (expectRunFailure "CV8 client http3 run" isProtocolRefusedTransportFailure
                  "Failure.transport (.protocolRefused _)" cH3Run)
              let cH3Open ← TransportLeanin.Client.Client.openStream clientH3
                { method := .get, url := httpUrl portDual } .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure "CV8 client http3 openStream" isProtocolRefusedStreamFailure
                  ".stream (.transport (.protocolRefused _))" cH3Open)
              let acceptsRefused ← LeanIn.Task.Async.ofIO (peerDual.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsRefused == 0 then [] else [s!"CV8 refusals opened sockets: {acceptsRefused}"])
              -- Same-peer .http1 control.
              let controlOut ← TransportLeanin.Client.Client.run clientH1 (getRequest portDual "/control")
              let _ ← noteFailures failRef
                (match controlOut with
                 | .ok response => if response.status.code == 200 && response.body == "h1-ok".toUTF8 then []
                     else [s!"CV8 http1 control response mismatch {describeResponse response}"]
                 | .error failure => [s!"CV8 http1 control failed: {reprStr failure}"])
              let acceptsControl ← LeanIn.Task.Async.ofIO (peerDual.acceptsCount)
              let _ ← noteFailures failRef
                (if acceptsControl == 1 then [] else [s!"CV8 http1 control expected 1 accept, got {acceptsControl}"])
              -- Cleartext live .negotiate h2c and .http1 on the same origin.
              match ← TransportLeanin.Client.Standalone.new e cfgNeg controls,
                    ← TransportLeanin.Client.Standalone.new e cfgH1 controls with
              | .error err, _ => noteFailures failRef [s!"CV8 neg standalone new failed: {reprStr err}"]
              | _, .error err => noteFailures failRef [s!"CV8 h1 standalone new failed: {reprStr err}"]
              | .ok sNeg, .ok sH1 => do
                  let negOut ← TransportLeanin.Client.Standalone.run sNeg (getRequest portDual "/neg")
                  let _ ← noteFailures failRef
                    (expectH2Outcome "CV8 negotiate run" 200 "/neg" [] negOut)
                  let h1Out ← TransportLeanin.Client.Standalone.run sH1 (getRequest portDual "/h1")
                  let _ ← noteFailures failRef
                    (match h1Out with
                     | .ok response => if response.status.code == 200 && response.body == "h1-ok".toUTF8 then []
                         else [s!"CV8 http1 standalone response mismatch {describeResponse response}"]
                     | .error failure => [s!"CV8 http1 standalone failed: {reprStr failure}"])
                  let _ ← TransportLeanin.Client.Standalone.close sNeg
                  let _ ← TransportLeanin.Client.Standalone.close sH1
                  peerDual.awaitCloses 2
                  -- Cross-worker divergence with separate standalones on different lanes.
                  let sW0Cfg ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portDual (.http1))
                  let sW1Cfg ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portDual (.negotiate))
                  match ← callOnWorker e 0
                      (pinnedAsync (TransportLeanin.Client.Standalone.new e sW0Cfg controls)),
                        ← callOnWorker e 1
                      (pinnedAsync (TransportLeanin.Client.Standalone.new e sW1Cfg controls)) with
                  | .ok (.ok sw0), .ok (.ok sw1) => do
                      let r0 ← callOnWorker e 0 (pinnedAsync
                        (TransportLeanin.Client.Standalone.run sw0 (getRequest portDual "/w0")))
                      let _ ← checkCall failRef "CV8 cross-worker w0" r0
                        (fun o => match o with
                          | .ok response => if response.status.code == 200 && response.body == "h1-ok".toUTF8 then []
                              else [s!"CV8 w0 response mismatch {describeResponse response}"]
                          | .error failure => [s!"CV8 w0 failed: {reprStr failure}"])
                      let r1 ← callOnWorker e 1 (pinnedAsync
                        (TransportLeanin.Client.Standalone.run sw1 (getRequest portDual "/w1")))
                      let _ ← checkCall failRef "CV8 cross-worker w1" r1
                        (fun o => expectH2Outcome "CV8 w1" 200 "/w1" [] o)
                      let _ ← callOnWorker e 0 (pinnedAsync (TransportLeanin.Client.Standalone.close sw0))
                      let _ ← callOnWorker e 1 (pinnedAsync (TransportLeanin.Client.Standalone.close sw1))
                  | _, _ => noteFailures failRef ["CV8 cross-worker standalone new failed"]
                  -- Independent per-worker connections on one Client.
                  let cw0 ← callOnWorker e 0 (pinnedAsync
                    (TransportLeanin.Client.Client.run clientNeg (getRequest portDual "/c-w0")))
                  let _ ← checkCall failRef "CV8 client worker0" cw0
                    (fun o => expectH2Outcome "CV8 /c-w0" 200 "/c-w0" [] o)
                  let cw1 ← callOnWorker e 1 (pinnedAsync
                    (TransportLeanin.Client.Client.run clientNeg (getRequest portDual "/c-w1")))
                  let _ ← checkCall failRef "CV8 client worker1" cw1
                    (fun o => expectH2Outcome "CV8 /c-w1" 200 "/c-w1" [] o)
                  let _ ← runUnpinnedIO driverPush (TransportLeanin.Client.Client.close clientNeg)
                  -- Replacement connection re-negotiates after GOAWAY.
                  let cfgReneg ← LeanIn.Task.Async.ofIO
                    (makeStandaloneConfigFor "http" portReneg (.negotiate) (pendingLimit := 4))
                  match ← TransportLeanin.Client.Standalone.new e cfgReneg controls with
                  | .error err => noteFailures failRef [s!"CV8 reneg new failed: {reprStr err}"]
                  | .ok sReneg => do
                      let renOut ← TransportLeanin.Client.Standalone.run sReneg
                        (getRequest portReneg "/reneg")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CV8 reneg retry" 200 "reneg-ok" [] renOut)
                      let _ ← TransportLeanin.Client.Standalone.close sReneg
            let driverFailures ← do
              try
                LeanIn.Runtime.runFresh e driver
                failRef.atomically do pure (← get)
              finally
                finishCarriers worker1Carriers
            let framesDual ← peerDual.framesSnapshot
            let acceptsDual ← peerDual.acceptsCount
            let closesDual ← peerDual.closesSnapshot
            let framesRen ← peerReneg.framesSnapshot
            let eventsRen ← peerReneg.eventsSnapshot
            let acceptsRen ← peerReneg.acceptsCount
            let h2NegConn := (framesDual.toList.filter fun f =>
              f.direction == "client" && f.kind == "HEADERS" && f.path? == some "/neg").map (·.connId)
            let h1Conn := (framesDual.toList.filter fun f =>
              f.direction == "client" && f.kind == "H1_REQUEST").map (·.connId)
            let h1ReqOk := (framesDual.toList.filter fun f =>
              f.direction == "client" && f.kind == "H1_REQUEST"
                && (match String.fromUTF8? f.payload with
                    | some text => text.startsWith "GET /h1 HTTP/1.1" || text.startsWith "GET /w0 HTTP/1.1"
                    | none => false)).length >= 2
            let prefacedConns := (framesDual.toList.filter fun f =>
              f.direction == "client" && f.kind == "PREFACE").foldl
              (fun acc f => if acc.contains f.connId then acc else acc ++ [f.connId]) []
            let perWorkerPrefaces := prefacedConns
            let renConn1Ok :=
              (framesRen.toList.filter fun f =>
                f.direction == "client" && f.connId == 1 && f.kind == "PREFACE").length == 1
              && (framesRen.toList.filter fun f =>
                f.direction == "client" && f.connId == 1 && f.kind == "SETTINGS").length == 1
              && (framesRen.toList.filter fun f =>
                f.direction == "client" && f.connId == 1 && f.kind == "HEADERS"
                  && f.path? == some "/reneg").length == 1
            let closesDualAll :=
              (1 : Nat) ≤ closesDual.size
            let failures := driverFailures
              ++ (if h2NegConn.length == 1 then [] else [s!"CV8 negotiate conn mismatch: {reprStr h2NegConn}"])
              ++ (if h1Conn.length >= 3 && h1ReqOk then [] else [s!"CV8 h1 conn/requests mismatch: {reprStr h1Conn}"])
              ++ (if perWorkerPrefaces.length >= 4 then []
                  else [s!"CV8 expected prefaced h2 connections (neg, w1, c-w0, c-w1), got {reprStr perWorkerPrefaces}"])
              ++ (if acceptsRen == 2 && h2CloseEventsOk eventsRen 0 1 && renConn1Ok then []
                  else [s!"CV8 replacement re-negotiation mismatch: accepts {acceptsRen}, events {reprStr eventsRen.toList}, conn1ok {renConn1Ok}"])
              ++ (if closesDualAll && closesDual.contains 0 && closesDual.contains 1 then []
                  else [s!"CV8 dual peer expected closes, got {closesDual.toList}"])
              ++ (if acceptsDual == 7 then [] else [s!"CV8 dual peer expected 7 accepts, got {acceptsDual}"])
            let c2 ← TransportLeanin.Client.Client.close clientH2
            let c3 ← TransportLeanin.Client.Client.close clientH3
            let c1 ← TransportLeanin.Client.Client.close clientH1
            let fD ← peerDual.failureText?
            let fR ← peerReneg.failureText?
            let stopFailures ← stopH2PeerList peers
            finishRow "CV8" (failures ++ stopFailures
              ++ (match c2 with | none => [] | some e => [s!"CV8 close h2 {reprStr e}"])
              ++ (match c3 with | none => [] | some e => [s!"CV8 close h3 {reprStr e}"])
              ++ (match c1 with | none => [] | some e => [s!"CV8 close h1 {reprStr e}"])
              ++ (match fD with | some d => [s!"CV8 dual peer failure: {d}"] | none => [])
              ++ (match fR with | some d => [s!"CV8 reneg peer failure: {d}"] | none => []))
    | _ =>
        let s ← stopH2PeerList peers
        finishRow "CV8" (["CV8 expected two peers"] ++ s)

/-! ## Row CV9 - defaults merge and cross-origin redirect stripping -/

def runCV9 : IO Bool := do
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
    | "/bound-start" => do
        let port2 ← port2Ref.get
        pure (mkReply "302 Found"
          [("Location", s!"http://127.0.0.1:{port2}/bound-final")] ByteArray.empty)
    | "/hop1" => pure (mkReply "302 Found" [("Location", "/hop2")] "redir1".toUTF8)
    | "/hop2" => pure (mkReply "302 Found" [("Location", "/hop3")] "redir2".toUTF8)
    | "/hop3" => pure (mkReply "200 OK" [] "unexpected".toUTF8)
    | "/badloc" => pure (mkReply "302 Found" [("Location", "http://[")] ByteArray.empty)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  let handler2 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/client-final" =>
        pure (mkReply "200 OK" [("x-peer", "client-final")] "client-final".toUTF8)
    | "/foreign-final" =>
        pure (mkReply "200 OK" [] "foreign-should-not-be-contacted".toUTF8)
    | "/bound-final" =>
        pure (mkReply "200 OK" [] "bound-should-not-be-contacted".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  match ← startH1PeerList driverPush [handler1, handler2] with
  | .error detail => finishRow "CV9" [s!"CV9 failed to start H1 peers: {detail}"]
  | .ok h1Peers =>
    match h1Peers with
    | [peer1, peer2] => do
        port2Ref.set peer2.port
        let port1 := peer1.port
        let port2 := peer2.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          match originOfPort? port1, originOfPort? port2 with
          | some origin1, some origin2 => do
              let signerAny : Http.Client.RequestSigner := {
                destination := .any
                allowRetry := true
                sign := fun _ req => do
                  let state := signingCredentialState req.headers
                  let hSaw ← headerOrError "X-Sign-Saw" state
                  let hSigned ← headerOrError "X-Signed" state
                  pure #[hSaw, hSigned] }
              let signerBound1 : Http.Client.RequestSigner := {
                destination := .bound origin1
                allowRetry := true
                sign := fun _ _ => do
                  let h ← headerOrError "X-Signed" "yes"
                  pure #[h] }
              let cfgProfile := makeClientConfig (.http1) (profile := some profile)
                (signer := some signerAny) (pendingLimit := 16)
              let cfgCross := makeClientConfig (.http1) (profile := some profile)
                (signer := some signerAny) (pendingLimit := 16)
              match ← TransportLeanin.Client.Client.new e cfgProfile controls,
                    ← TransportLeanin.Client.Client.new e cfgCross controls with
              | .error err, _ => noteFailures failRef [s!"CV9 profile client new: {reprStr err}"]
              | _, .error err => noteFailures failRef [s!"CV9 cross client new: {reprStr err}"]
              | .ok clientProfile, .ok clientCross => do
                  let c1 ← TransportLeanin.Client.Client.run clientProfile
                    (makeRequest .get port1 "/profile-start" requestHeaders)
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV9 client same-origin" 200 "profile-final"
                      [("x-peer", "profile-next")] c1)
                  let c2 ← TransportLeanin.Client.Client.run clientCross
                    (makeRequest .get port1 "/client-start" requestHeaders)
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV9 client cross-origin" 200 "client-final"
                      [("x-peer", "client-final")] c2)
                  let closeP ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientProfile)
                  let _ ← noteFailures failRef
                    (match closeP with | none => [] | some e => [s!"CV9 close profile client {reprStr e}"])
                  let closeC ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientCross)
                  let _ ← noteFailures failRef
                    (match closeC with | none => [] | some e => [s!"CV9 close cross client {reprStr e}"])
              -- Standalone same-origin profile.
              let sProfileCfg ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                  (profile := some profile) (signer := some signerAny))
              match ← TransportLeanin.Client.Standalone.new e sProfileCfg controls with
              | .error err => noteFailures failRef [s!"CV9 standalone profile new: {reprStr err}"]
              | .ok sProfile => do
                  let s1 ← TransportLeanin.Client.Standalone.run sProfile
                    (makeRequest .get port1 "/profile-start" requestHeaders)
                  let _ ← noteFailures failRef
                    (expectOkOutcome "CV9 standalone same-origin" 200 "profile-final"
                      [("x-peer", "profile-next")] s1)
                  let closeS ← TransportLeanin.Client.Standalone.close sProfile
                  let _ ← noteFailures failRef
                    (match closeS with | .ok none => [] | _ => ["CV9 standalone profile close failed"])
              -- Standalone cross-origin refusal before foreign connect/write.
              let sOutCfg ← LeanIn.Task.Async.ofIO
                (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16))
              match ← TransportLeanin.Client.Standalone.new e sOutCfg controls with
              | .error err => noteFailures failRef [s!"CV9 standalone outbound new: {reprStr err}"]
              | .ok sOut => do
                  let foreign ← TransportLeanin.Client.Standalone.run sOut
                    (getRequest port1 "/foreign-redirect")
                  let _ ← noteFailures failRef
                    (match foreign with
                     | .error (.transport (.wrongDestination _ _)) => []
                     | .error failure => [s!"CV9 standalone cross-origin expected wrongDestination, got {reprStr failure}"]
                     | .ok response => [s!"CV9 standalone cross-origin succeeded: {describeResponse response}"])
                  -- Hop cap returns last response.
                  let sHopCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (redirectLimits := { maxRedirects := 1 }))
                  match ← TransportLeanin.Client.Standalone.new e sHopCfg controls with
                  | .error err => noteFailures failRef [s!"CV9 hop new: {reprStr err}"]
                  | .ok sHop => do
                      let hopOut ← TransportLeanin.Client.Standalone.run sHop
                        (getRequest port1 "/hop1")
                      let _ ← noteFailures failRef
                        (match hopOut with
                         | .ok response => responseFailures "CV9 hop cap" 302 "redir2" [] response
                         | .error failure => [s!"CV9 hop cap expected last response, got {reprStr failure}"])
                      let closeHop ← TransportLeanin.Client.Standalone.close sHop
                      let _ ← noteFailures failRef
                        (match closeHop with | .ok none => [] | _ => ["CV9 hop close failed"])
                  -- Unsupported Location.
                  let badLoc ← TransportLeanin.Client.Standalone.run sOut
                    (getRequest port1 "/badloc")
                  let _ ← noteFailures failRef
                    (match badLoc with
                     | .error (.unsupportedLocation value) =>
                         if value == "http://[" then []
                         else [s!"CV9 unsupported Location raw {reprStr value}"]
                     | .error failure => [s!"CV9 unsupported Location expected unsupportedLocation, got {reprStr failure}"]
                     | .ok response => [s!"CV9 unsupported Location succeeded {describeResponse response}"])
                  -- Destination-bound signer refuses foreign hop before send.
                  let sBoundCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerBound1))
                  match ← TransportLeanin.Client.Standalone.new e sBoundCfg controls with
                  | .error err => noteFailures failRef [s!"CV9 bound new: {reprStr err}"]
                  | .ok sBound => do
                      let boundOut ← TransportLeanin.Client.Standalone.run sBound
                        (getRequest port1 "/bound-start")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV9 destination-bound foreign hop"
                          isSignerWrongDestinationFailure
                          "Failure.signer (.wrongDestination _ _)" boundOut)
                      let closeBound ← TransportLeanin.Client.Standalone.close sBound
                      let _ ← noteFailures failRef
                        (match closeBound with | .ok none => [] | _ => ["CV9 bound close failed"])
                  let closeOut ← TransportLeanin.Client.Standalone.close sOut
                  let _ ← noteFailures failRef
                    (match closeOut with | .ok none => [] | _ => ["CV9 outbound close failed"])
          | _, _ => noteFailures failRef ["CV9 could not form loopback origins"]
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests1 ← peer1.requestsSnapshot
        let requests2 ← peer2.requestsSnapshot
        let reqs1 := requests1.toList
        let reqs2 := requests2.toList
        let profileStarts := reqs1.filter (fun r => r.path == "/profile-start")
        let profileNexts := reqs1.filter (fun r => r.path == "/profile-next")
        let clientStarts := reqs1.filter (fun r => r.path == "/client-start")
        let boundStarts := reqs1.filter (fun r => r.path == "/bound-start")
        let hopReqs := reqs1.filter (fun r => r.path == "/hop1" || r.path == "/hop2" || r.path == "/hop3")
        let foreignRedirects := reqs1.filter (fun r => r.path == "/foreign-redirect")
        let peer2Final := reqs2.filter (fun r => r.path == "/client-final")
        let peer2Foreign := reqs2.filter (fun r => r.path == "/foreign-final" || r.path == "/bound-final")
        let checks :=
          (if profileStarts.length == 2 && profileNexts.length == 2
              && (profileStarts ++ profileNexts).all (fun r =>
                   peerHeaderSubset r headerNames == expectedFull
                     && peerHeaderValues r "x-signed" == ["credentials"]
                     && peerHeaderValues r "x-sign-saw" == ["credentials"]) then []
           else [s!"CV9 same-origin profile headers/signer observation mismatch: starts={profileStarts.length} nexts={profileNexts.length}, saw={reprStr ((profileStarts ++ profileNexts).map (fun r => (peerHeaderValues r "x-signed", peerHeaderValues r "x-sign-saw")))}"])
          ++ (if clientStarts.length == 1
                && (match clientStarts with
                    | [r] => peerHeaderSubset r headerNames == expectedFull
                        && peerHeaderValues r "x-signed" == ["credentials"]
                        && peerHeaderValues r "x-sign-saw" == ["credentials"]
                    | _ => false) then []
              else [s!"CV9 cross-origin hop0 headers/signer observation mismatch: {reprStr (clientStarts.map (fun r => (peerHeaderSubset r headerNames, peerHeaderValues r "x-signed", peerHeaderValues r "x-sign-saw")))}"])
          ++ (if peer2Final.length == 1
                && (match peer2Final with
                    | [r] => peerHeaderSubset r headerNames == expectedStripped
                        && peerHeaderValues r "x-signed" == ["stripped"]
                        && peerHeaderValues r "x-sign-saw" == ["stripped"]
                    | _ => false) then []
              else [s!"CV9 cross-origin stripped/signed headers mismatch: {reprStr (peer2Final.map (fun r => (peerHeaderSubset r headerNames, peerHeaderValues r "x-signed", peerHeaderValues r "x-sign-saw")))}"])
          ++ (if foreignRedirects.length == 1 then []
              else [s!"CV9 foreign redirect expected 1 initial request, got {foreignRedirects.length}"])
          ++ (if peer2Foreign.isEmpty then []
              else [s!"CV9 refused redirect contacted foreign peer: {reprStr (peer2Foreign.map (·.path))}"])
          ++ (if boundStarts.length == 1
                && (match boundStarts with
                    | [r] => peerHeaderValues r "x-signed" == ["yes"]
                    | _ => false) then []
              else ["CV9 destination-bound hop0 signer header missing"])
          ++ (if hopReqs.map (·.path) == ["/hop1", "/hop2"] then []
              else [s!"CV9 hop cap requests mismatch: {reprStr (hopReqs.map (·.path))}"])
        let f1 ← peer1.failureText?
        let f2 ← peer2.failureText?
        let stopFailures ← stopH1PeerList h1Peers
        finishRow "CV9" (driverFailures ++ checks ++ stopFailures
          ++ (match f1 with | some d => [s!"CV9 peer1 failure: {d}"] | none => [])
          ++ (match f2 with | some d => [s!"CV9 peer2 failure: {d}"] | none => []))
    | _ =>
        let s ← stopH1PeerList h1Peers
        finishRow "CV9" (["CV9 expected two H1 peers"] ++ s)

/-! ## Row CV10 - signer per attempt/hop, destination binding and streaming digest -/

def runCV10 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let h2Counts ← IO.mkRef ((0 : Nat), (0 : Nat), (0 : Nat), (0 : Nat))
  let behaviorH2 : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/sign-retry-blocked" => do
          let (a, b, c, d) ← ioAsync h2Counts.get
          ioAsync (h2Counts.set (a + 1, b, c, d))
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/sign-retry-ok" => do
          let (a, b, c, d) ← ioAsync h2Counts.get
          ioAsync (h2Counts.set (a, b + 1, c, d))
          if b == 0 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "retry-ok".toUTF8
            pure true
      | "HEADERS", some "/sign-profile-blocked" => do
          let (a, b, c, d) ← ioAsync h2Counts.get
          ioAsync (h2Counts.set (a, b, c + 1, d))
          let _ ← ctx.sendGoAway 0 11
          pure true
      | "HEADERS", some "/no-signer-retry" => do
          let (a, b, c, d) ← ioAsync h2Counts.get
          ioAsync (h2Counts.set (a, b, c, d + 1))
          if d == 0 then do
            let _ ← ctx.sendGoAway 0 11
            pure true
          else do
            let _ ← ctx.sendResponse frame.streamId "no-signer-ok".toUTF8
            pure true
      | _, _ => pure true }
  let port2Ref ← IO.mkRef (0 : Nat)
  let handler1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/order" => pure (mkReply "200 OK" [("x-peer", "sign")] "sign-ok".toUTF8)
    | "/redirect" =>
        pure (mkReply "302 Found" [("Location", "/hop2")] ByteArray.empty)
    | "/hop2" => pure (mkReply "200 OK" [] "hop2-ok".toUTF8)
    | "/cross-start" => do
        let port2 ← port2Ref.get
        pure (mkReply "302 Found"
          [("Location", s!"http://127.0.0.1:{port2}/cross-final")] ByteArray.empty)
    | "/same-start" =>
        pure (mkReply "302 Found" [("Location", "/same-final")] ByteArray.empty)
    | "/same-final" => pure (mkReply "200 OK" [] "same-ok".toUTF8)
    | "/body-pre" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/body-fold" => pure (mkReply "200 OK" [] "body-ok".toUTF8)
    | "/wrong-dest" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/wrong-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/wrong-profile" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/profile-fail" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/body-err" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/body-err-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/whole-refuse" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/whole-refuse-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/digest-none-refuse" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/digest-none-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/hook-refuse" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | "/hook-refuse-stream" => pure (mkReply "200 OK" [] "should-not".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  let handler2 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/cross-final" => pure (mkReply "200 OK" [] "cross-ok".toUTF8)
    | _ => pure (mkReply "200 OK" [] ByteArray.empty)
  match ← startH2PeerList driverPush [behaviorH2] with
  | .error detail => finishRow "CV10" [s!"CV10 failed to start h2 peer: {detail}"]
  | .ok h2Peers =>
    match h2Peers with
    | [peerH2] =>
      match ← startH1PeerList driverPush [handler1, handler2] with
      | .error detail =>
          let s ← stopH2PeerList h2Peers
          finishRow "CV10" ([s!"CV10 failed to start H1 peers: {detail}"] ++ s)
      | .ok h1Peers =>
        match h1Peers with
        | [peer1, peer2] => do
            port2Ref.set peer2.port
            let port1 := peer1.port
            let port2 := peer2.port
            let portH2 := peerH2.port
            let failRef ← Std.Mutex.new ([] : List String)
            let driver : LeanIn.Task.Async Unit := do
              match originOfPort? port1, originOfPort? port2, originOfPort? portH2 with
              | some origin1, some origin2, some originH2 => do
                  let nowRef ← LeanIn.Task.Async.ofIO (IO.mkRef (0 : Nat))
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
                    sign := fun context req => do
                      let hAttempt ← headerOrError "X-Attempt" (toString context.attempt)
                      let hHop ← headerOrError "X-Hop" (toString context.hop)
                      let hTs ← headerOrError "X-Ts" (toString context.timestampMs)
                      let hAny ← headerOrError "X-Any" (signingCredentialState req.headers)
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
                  let signerDigestNone : Http.Client.RequestSigner := {
                    destination := .bound origin1
                    bodyRequirement := .wholeOrDigest
                    sign := fun _ _ => pure #[] }
                  let signerRefuse : Http.Client.RequestSigner := {
                    destination := .bound origin1
                    sign := fun _ _ => .error "denied" }
                  let signerWrong : Http.Client.RequestSigner := {
                    destination := .bound origin2
                    allowRetry := true
                    precomputedDigest? := fun _ => some
                      { algorithm := "sum", value := "x".toUTF8 }
                    streamingDigest? := some streamingDigest
                    sign := fun _ _ => .error "wrong-destination-sign-called" }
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
                  let profileSignerFail : Http.Client.Signer := {
                    origin := origin1
                    sign := fun _ => .error "profile denied" }
                  let profileFail : Http.Client.Profile := {
                    defaultHeaders := #[]
                    auth := none
                    signer := some profileSignerFail
                    overrides := #[] }
                  let reqHeaderMerge ← LeanIn.Task.Async.ofIO (mkHeaderIO "x-merge" "request")
                  let reqHeaderReq ← LeanIn.Task.Async.ofIO (mkHeaderIO "x-request" "yes")
                  let reqHeaderDefault ← LeanIn.Task.Async.ofIO (mkHeaderIO "x-default" "keep")
                  -- Order, redirect and now sampling.
                  let sOrderCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profileWithSigner) (signer := some signerOrder)
                      (now := nowFn))
                  match ← TransportLeanin.Client.Standalone.new e sOrderCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 order new: {reprStr err}"]
                  | .ok sOrder => do
                      let orderOut ← TransportLeanin.Client.Standalone.run sOrder
                        (makeRequest .get port1 "/order" #[reqHeaderMerge, reqHeaderReq])
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 signer order" 200 "sign-ok" [] orderOut)
                      let nowAfterOrder ← LeanIn.Task.Async.ofIO nowRef.get
                      let _ ← noteFailures failRef
                        (if nowAfterOrder == 1 then []
                         else [s!"CV10 now sampled {nowAfterOrder} times for one signing call"])
                      let redirectOut ← TransportLeanin.Client.Standalone.run sOrder
                        (makeRequest .get port1 "/redirect" #[reqHeaderMerge, reqHeaderReq])
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 signer redirect" 200 "hop2-ok" [] redirectOut)
                      let nowAfterRedirect ← LeanIn.Task.Async.ofIO nowRef.get
                      let _ ← noteFailures failRef
                        (if nowAfterRedirect == 3 then []
                         else [s!"CV10 now sampled {nowAfterRedirect} times for two-hop redirect, expected 3"])
                      let closeO ← TransportLeanin.Client.Standalone.close sOrder
                      let _ ← noteFailures failRef (match closeO with | .ok none => [] | _ => ["CV10 order close failed"])
                  -- Cross-origin .any after stripping, per-hop re-sign.
                  let credHeaders ← LeanIn.Task.Async.ofIO (mkHeadersIO
                    [("Cookie", "sid=abc"), ("Authorization", "Bearer old")])
                  let credProfile : Http.Client.Profile := {
                    defaultHeaders := credHeaders
                    auth := none
                    signer := none
                    overrides := #[reqHeaderDefault] }
                  let cfgAny := makeClientConfig (.http1) (profile := some credProfile)
                    (signer := some signerAny) (pendingLimit := 16)
                  match ← LeanIn.Task.Async.ofIO
                      (TransportLeanin.Client.Client.new e cfgAny controls) with
                  | .error err => noteFailures failRef [s!"CV10 any client new: {reprStr err}"]
                  | .ok clientAny => do
                      let sameOut ← TransportLeanin.Client.Client.run clientAny
                        (getRequest port1 "/same-start")
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 .any same-origin" 200 "same-ok" [] sameOut)
                      let anyOut ← TransportLeanin.Client.Client.run clientAny
                        (getRequest port1 "/cross-start")
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 .any cross-origin" 200 "cross-ok" [] anyOut)
                      let closeA ← runUnpinnedIO driverPush
                        (TransportLeanin.Client.Client.close clientAny)
                      let _ ← noteFailures failRef
                        (match closeA with | none => [] | some e => [s!"CV10 any client close {reprStr e}"])
                  -- Destination-bound signer refuses foreign destination before digest/source/sign.
                  let (wrongSource, wrongOpens, wrongPulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8])
                  let sWrongCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerWrong))
                  match ← TransportLeanin.Client.Standalone.new e sWrongCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 wrong new: {reprStr err}"]
                  | .ok sWrong => do
                      let wrongOut ← TransportLeanin.Client.Standalone.run sWrong
                        (makeRequest .post port1 "/wrong-dest" #[] ByteArray.empty
                          (some wrongSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 wrong-destination buffered"
                          isSignerWrongDestinationFailure
                          "Failure.signer (.wrongDestination _ _)" wrongOut)
                      let wrongStream ← TransportLeanin.Client.Standalone.openStream sWrong
                        (makeRequest .post port1 "/wrong-stream" #[] ByteArray.empty
                          (some wrongSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CV10 wrong-destination stream"
                          (isStreamAdapterFailureStarting "signer: wrongDestination")
                          ".stream (.adapterFailure \"signer: wrongDestination ...\")" wrongStream)
                      let opensW ← LeanIn.Task.Async.ofIO wrongOpens.get
                      let pullsW ← LeanIn.Task.Async.ofIO wrongPulls.get
                      let _ ← noteFailures failRef
                        (if opensW == 0 && pullsW == 0 then []
                         else [s!"CV10 wrong-destination opened/pulled source ({opensW}/{pullsW})"])
                      let closeW ← TransportLeanin.Client.Standalone.close sWrong
                      let _ ← noteFailures failRef (match closeW with | .ok none => [] | _ => ["CV10 wrong close failed"])
                  -- Profile signer destination refusal and failure.
                  let sWrongProfCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profileWrong))
                  match ← TransportLeanin.Client.Standalone.new e sWrongProfCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 wrong profile new: {reprStr err}"]
                  | .ok sWrongProf => do
                      let wp ← TransportLeanin.Client.Standalone.run sWrongProf
                        (getRequest port1 "/wrong-profile")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 profile wrong-destination"
                          isSignerWrongDestinationFailure
                          "Failure.signer (.wrongDestination _ _)" wp)
                      let closeWP ← TransportLeanin.Client.Standalone.close sWrongProf
                      let _ ← noteFailures failRef (match closeWP with | .ok none => [] | _ => ["CV10 wrong profile close failed"])
                  let sProfFailCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (profile := some profileFail))
                  match ← TransportLeanin.Client.Standalone.new e sProfFailCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 profile fail new: {reprStr err}"]
                  | .ok sProfFail => do
                      let pf ← TransportLeanin.Client.Standalone.run sProfFail
                        (getRequest port1 "/profile-fail")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 profile signer failure"
                          isSignerRefusedFailure "Failure.signer (.refused _)" pf)
                      let closePF ← TransportLeanin.Client.Standalone.close sProfFail
                      let _ ← noteFailures failRef (match closePF with | .ok none => [] | _ => ["CV10 profile fail close failed"])
                  -- Precomputed digest.
                  let (preSource, preOpens, _) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8, "def".toUTF8])
                  let sPreCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerPre))
                  match ← TransportLeanin.Client.Standalone.new e sPreCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 pre new: {reprStr err}"]
                  | .ok sPre => do
                      let preOut ← TransportLeanin.Client.Standalone.run sPre
                        (makeRequest .post port1 "/body-pre" #[] ByteArray.empty (some preSource))
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 precomputed digest" 200 "body-ok" [] preOut)
                      let opens ← LeanIn.Task.Async.ofIO preOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 1 then [] else [s!"CV10 precomputed opens {opens}, expected 1"])
                      let closePre ← TransportLeanin.Client.Standalone.close sPre
                      let _ ← noteFailures failRef (match closePre with | .ok none => [] | _ => ["CV10 pre close failed"])
                  -- Streaming fold.
                  let (foldSource, foldOpens, _) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8, "def".toUTF8])
                  let sFoldCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerFold))
                  match ← TransportLeanin.Client.Standalone.new e sFoldCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 fold new: {reprStr err}"]
                  | .ok sFold => do
                      let foldOut ← TransportLeanin.Client.Standalone.run sFold
                        (makeRequest .post port1 "/body-fold" #[] ByteArray.empty (some foldSource))
                      let _ ← noteFailures failRef
                        (expectOkOutcome "CV10 streaming digest" 200 "body-ok" [] foldOut)
                      let opens ← LeanIn.Task.Async.ofIO foldOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 2 then [] else [s!"CV10 streaming digest opens {opens}, expected 2"])
                      let closeF ← TransportLeanin.Client.Standalone.close sFold
                      let _ ← noteFailures failRef (match closeF with | .ok none => [] | _ => ["CV10 fold close failed"])
                  -- Source read error.
                  let (errSource, errOpens, _) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8] (failAt? := some 0))
                  let sErrCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerFold))
                  match ← TransportLeanin.Client.Standalone.new e sErrCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 err new: {reprStr err}"]
                  | .ok sErr => do
                      let errOut ← TransportLeanin.Client.Standalone.run sErr
                        (makeRequest .post port1 "/body-err" #[] ByteArray.empty (some errSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 source read error"
                          isSignerSourceReadFailure "Failure.signer (.sourceReadFailed _)" errOut)
                      let opens ← LeanIn.Task.Async.ofIO errOpens.get
                      let _ ← noteFailures failRef
                        (if opens == 1 then [] else [s!"CV10 read error opens {opens}, expected 1"])
                      let streamErr ← TransportLeanin.Client.Standalone.openStream sErr
                        (makeRequest .post port1 "/body-err-stream" #[] ByteArray.empty
                          (some errSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CV10 stream source read error"
                          (isStreamAdapterFailureStarting "signer: sourceReadFailed")
                          ".stream (.adapterFailure \"signer: sourceReadFailed ...\")" streamErr)
                      let closeE ← TransportLeanin.Client.Standalone.close sErr
                      let _ ← noteFailures failRef (match closeE with | .ok none => [] | _ => ["CV10 err close failed"])
                  -- wholeBytes streaming refusal before source open.
                  let (wholeSource, wholeOpens, wholePulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8])
                  let sWholeCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerWhole))
                  match ← TransportLeanin.Client.Standalone.new e sWholeCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 whole new: {reprStr err}"]
                  | .ok sWhole => do
                      let wholeOut ← TransportLeanin.Client.Standalone.run sWhole
                        (makeRequest .post port1 "/whole-refuse" #[] ByteArray.empty (some wholeSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 wholeBytes streaming refusal"
                          isSignerUnbufferableFailure "Failure.signer .unbufferableBody" wholeOut)
                      let opens ← LeanIn.Task.Async.ofIO wholeOpens.get
                      let pulls ← LeanIn.Task.Async.ofIO wholePulls.get
                      let _ ← noteFailures failRef
                        ((if opens == 0 then [] else [s!"CV10 wholeBytes opened source {opens} times"])
                         ++ (if pulls == 0 then [] else [s!"CV10 wholeBytes pulled source {pulls} times"]))
                      let wholeStream ← TransportLeanin.Client.Standalone.openStream sWhole
                        (makeRequest .post port1 "/whole-refuse-stream" #[] ByteArray.empty
                          (some wholeSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CV10 stream wholeBytes refusal"
                          (isStreamAdapterFailureStarting "signer: unbufferableBody")
                          ".stream (.adapterFailure \"signer: unbufferableBody\")" wholeStream)
                      let closeWh ← TransportLeanin.Client.Standalone.close sWhole
                      let _ ← noteFailures failRef (match closeWh with | .ok none => [] | _ => ["CV10 whole close failed"])
                  -- wholeOrDigest without any digest refuses.
                  let (noneSource, noneOpens, nonePulls) ← LeanIn.Task.Async.ofIO
                    (countingBodySource #["abc".toUTF8])
                  let sNoneCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerDigestNone))
                  match ← TransportLeanin.Client.Standalone.new e sNoneCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 digest-none new: {reprStr err}"]
                  | .ok sNone => do
                      let noneOut ← TransportLeanin.Client.Standalone.run sNone
                        (makeRequest .post port1 "/digest-none-refuse" #[] ByteArray.empty
                          (some noneSource))
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 wholeOrDigest without digest"
                          isSignerUnbufferableFailure "Failure.signer .unbufferableBody" noneOut)
                      let opens ← LeanIn.Task.Async.ofIO noneOpens.get
                      let pulls ← LeanIn.Task.Async.ofIO nonePulls.get
                      let _ ← noteFailures failRef
                        ((if opens == 0 && pulls == 0 then []
                          else [s!"CV10 wholeOrDigest refusal opened/pulled source ({opens}/{pulls})"]))
                      let noneStream ← TransportLeanin.Client.Standalone.openStream sNone
                        (makeRequest .post port1 "/digest-none-stream" #[] ByteArray.empty
                          (some noneSource)) .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CV10 stream wholeOrDigest without digest"
                          (isStreamAdapterFailureStarting "signer: unbufferableBody")
                          ".stream (.adapterFailure \"signer: unbufferableBody\")" noneStream)
                      let closeN ← TransportLeanin.Client.Standalone.close sNone
                      let _ ← noteFailures failRef (match closeN with | .ok none => [] | _ => ["CV10 digest-none close failed"])
                  -- Hook refusal.
                  let sRefuseCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig port1 (.http1) (pendingLimit := 16)
                      (signer := some signerRefuse))
                  match ← TransportLeanin.Client.Standalone.new e sRefuseCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 refuse new: {reprStr err}"]
                  | .ok sRefuse => do
                      let refuseOut ← TransportLeanin.Client.Standalone.run sRefuse
                        (getRequest port1 "/hook-refuse")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 hook refusal"
                          isSignerRefusedFailure "Failure.signer (.refused _)" refuseOut)
                      let refuseStream ← TransportLeanin.Client.Standalone.openStream sRefuse
                        (getRequest port1 "/hook-refuse-stream") .awaitOnly
                      let _ ← noteFailures failRef
                        (expectStreamFailure "CV10 stream hook refusal"
                          (isStreamAdapterFailureStarting "signer: refused denied")
                          ".stream (.adapterFailure \"signer: refused denied\")" refuseStream)
                      let closeR ← TransportLeanin.Client.Standalone.close sRefuse
                      let _ ← noteFailures failRef (match closeR with | .ok none => [] | _ => ["CV10 refuse close failed"])
                  -- Replay gates over GOAWAY on h2.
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
                    defaultHeaders := #[], auth := none,
                    signer := some profileH2Signer, overrides := #[] }
                  let sBlockedCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (signer := some signerBlocked))
                  match ← TransportLeanin.Client.Standalone.new e sBlockedCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 blocked new: {reprStr err}"]
                  | .ok sBlocked => do
                      let bo ← TransportLeanin.Client.Standalone.run sBlocked
                        (getRequest portH2 "/sign-retry-blocked")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 allowRetry false GOAWAY"
                          (isGoAwayUnprocessedFailure 0)
                          "Failure.transport (.goAwayUnprocessed 0)" bo)
                      let _ ← TransportLeanin.Client.Standalone.close sBlocked
                      pure ()
                  let sRetryCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (signer := some signerRetry) (now := nowFn))
                  match ← TransportLeanin.Client.Standalone.new e sRetryCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 retry new: {reprStr err}"]
                  | .ok sRetry => do
                      let ro ← TransportLeanin.Client.Standalone.run sRetry
                        (getRequest portH2 "/sign-retry-ok")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CV10 allowRetry true GOAWAY" 200 "retry-ok" [] ro)
                      let _ ← TransportLeanin.Client.Standalone.close sRetry
                      pure ()
                  let sProfBlockedCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16)
                      (profile := some profileH2))
                  match ← TransportLeanin.Client.Standalone.new e sProfBlockedCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 profile blocked new: {reprStr err}"]
                  | .ok sProfBlocked => do
                      let pbo ← TransportLeanin.Client.Standalone.run sProfBlocked
                        (getRequest portH2 "/sign-profile-blocked")
                      let _ ← noteFailures failRef
                        (expectRunFailure "CV10 profile-only blocks replay"
                          (isGoAwayUnprocessedFailure 0)
                          "Failure.transport (.goAwayUnprocessed 0)" pbo)
                      let _ ← TransportLeanin.Client.Standalone.close sProfBlocked
                      pure ()
                  let sNoSignerCfg ← LeanIn.Task.Async.ofIO
                    (makeStandalonePolicyConfig portH2 (.http2) (pendingLimit := 16))
                  match ← TransportLeanin.Client.Standalone.new e sNoSignerCfg controls with
                  | .error err => noteFailures failRef [s!"CV10 nosigner new: {reprStr err}"]
                  | .ok sNoSigner => do
                      let nso ← TransportLeanin.Client.Standalone.run sNoSigner
                        (getRequest portH2 "/no-signer-retry")
                      let _ ← noteFailures failRef
                        (expectH2Outcome "CV10 no-signer preserves retry" 200 "no-signer-ok" [] nso)
                      let _ ← TransportLeanin.Client.Standalone.close sNoSigner
                      pure ()
              | _, _, _ => noteFailures failRef ["CV10 could not form loopback origins"]
            let _ ← LeanIn.Runtime.runCarriers e 1 driver
            let driverFailures ← failRef.atomically do pure (← get)
            let requests1 ← peer1.requestsSnapshot
            let requests2 ← peer2.requestsSnapshot
            let reqs1 := requests1.toList
            let byPath (p : String) := reqs1.filter (fun r => r.path == p)
            let orderReqs := byPath "/order"
            let redirectStart := byPath "/redirect"
            let redirectNext := byPath "/hop2"
            let sameStart := byPath "/same-start"
            let sameFinal := byPath "/same-final"
            let crossStart := byPath "/cross-start"
            let crossFinal := requests2.toList.filter (fun r => r.path == "/cross-final")
            let bodyPre := byPath "/body-pre"
            let bodyFold := byPath "/body-fold"
            let refusedPaths := ["/wrong-dest", "/wrong-stream", "/wrong-profile", "/profile-fail",
              "/body-err", "/body-err-stream", "/whole-refuse", "/whole-refuse-stream",
              "/digest-none-refuse", "/digest-none-stream", "/hook-refuse", "/hook-refuse-stream"]
            let refusedReqs := reqs1.filter (fun r => refusedPaths.contains r.path)
            let orderNames := ["x-attempt", "x-hop", "x-merge", "x-order", "x-profile", "x-request", "x-ts"]
            let orderExpected : List (String × String) := [
              ("x-attempt", "1"), ("x-hop", "0"), ("x-merge", "signer"),
              ("x-order", "profile-first"), ("x-profile", "yes"),
              ("x-request", "yes"), ("x-ts", "1000")]
            let reqChecks :=
              (if orderReqs.length == 1 then
                match orderReqs with
                | [req] =>
                    if peerHeaderSubset req orderNames == orderExpected then []
                    else [s!"CV10 order headers mismatch: {reprStr (peerHeaderSubset req orderNames)}"]
                | _ => []
               else [s!"CV10 expected one /order request, got {orderReqs.length}"])
              ++ (if redirectStart.length == 1 && redirectNext.length == 1
                    && (match redirectStart, redirectNext with
                        | [r0], [r1] =>
                            peerHeaderSubset r0 orderNames ==
                              [("x-attempt", "1"), ("x-hop", "0"), ("x-merge", "signer"),
                               ("x-order", "profile-first"), ("x-profile", "yes"),
                               ("x-request", "yes"), ("x-ts", "1001")]
                            && peerHeaderSubset r1 orderNames ==
                              [("x-attempt", "1"), ("x-hop", "1"), ("x-merge", "signer"),
                               ("x-order", "profile-first"), ("x-profile", "yes"),
                               ("x-request", "yes"), ("x-ts", "1002")]
                        | _, _ => false) then []
                  else [s!"CV10 redirect hop context mismatch"])
              ++ (if sameStart.length == 1 && sameFinal.length == 1
                    && (match sameStart, sameFinal with
                        | [r0], [r1] =>
                            peerHeaderValues r0 "authorization" == ["Bearer old"]
                            && peerHeaderValues r0 "cookie" == ["sid=abc"]
                            && peerHeaderValues r0 "x-default" == ["keep"]
                            && peerHeaderValues r0 "x-attempt" == ["1"]
                            && peerHeaderValues r0 "x-hop" == ["0"]
                            && peerHeaderValues r0 "x-any" == ["credentials"]
                            && peerHeaderValues r1 "authorization" == ["Bearer old"]
                            && peerHeaderValues r1 "cookie" == ["sid=abc"]
                            && peerHeaderValues r1 "x-default" == ["keep"]
                            && peerHeaderValues r1 "x-attempt" == ["1"]
                            && peerHeaderValues r1 "x-hop" == ["1"]
                            && peerHeaderValues r1 "x-any" == ["credentials"]
                        | _, _ => false) then []
                  else [s!"CV10 .any same-origin header observation mismatch"])
              ++ (if crossStart.length == 1 && crossFinal.length == 1
                    && (match crossStart, crossFinal with
                        | [r0], [r1] =>
                            peerHeaderValues r0 "authorization" == ["Bearer old"]
                            && peerHeaderValues r0 "cookie" == ["sid=abc"]
                            && peerHeaderValues r0 "x-attempt" == ["1"]
                            && peerHeaderValues r0 "x-hop" == ["0"]
                            && peerHeaderValues r0 "x-any" == ["credentials"]
                            && peerHeaderValues r1 "authorization" == []
                            && peerHeaderValues r1 "cookie" == []
                            && peerHeaderValues r1 "x-default" == ["keep"]
                            && peerHeaderValues r1 "x-attempt" == ["1"]
                            && peerHeaderValues r1 "x-hop" == ["1"]
                            && peerHeaderValues r1 "x-any" == ["stripped"]
                        | _, _ => false) then []
                  else [s!"CV10 .any cross-origin headers mismatch"])
              ++ (if bodyPre.length == 1 && (match bodyPre with
                    | [req] => req.body == "abcdef".toUTF8
                        && peerHeaderValues req "x-body-origin" == ["precomputed"]
                        && peerHeaderValues req "x-body-digest" == ["pre"]
                    | _ => false) then []
                  else [s!"CV10 precomputed request mismatch"])
              ++ (if bodyFold.length == 1 && (match bodyFold with
                    | [req] => req.body == "abcdef".toUTF8
                        && peerHeaderValues req "x-body-origin" == ["streaming"]
                        && peerHeaderValues req "x-body-digest" == ["abcdef"]
                    | _ => false) then []
                  else [s!"CV10 streaming-digest request mismatch"])
              ++ (if refusedReqs.isEmpty then []
                  else [s!"CV10 refused cases reached peer: {reprStr (refusedReqs.map (·.path))}"])
            let framesH2 ← peerH2.framesSnapshot
            let h2Headers := framesH2.toList.filter fun f =>
              f.direction == "client" && f.kind == "HEADERS"
            let h2Path (p : String) := h2Headers.filter (fun f => f.path? == some p)
            let attemptsRetry := (h2Path "/sign-retry-ok").map fun f =>
              h2HeaderValue? (h2RecordHeaderFields f) "x-attempt"
            let noneAttempts := (h2Path "/no-signer-retry").map fun f =>
              h2HeaderValue? (h2RecordHeaderFields f) "x-attempt"
            let h2Checks :=
              (if (h2Path "/sign-retry-blocked").length == 1 then []
               else [s!"CV10 allowRetry false expected 1 attempt, got {(h2Path "/sign-retry-blocked").length}"])
              ++ (if (h2Path "/sign-retry-ok").length == 2
                    && attemptsRetry == [some "1", some "2"] then []
                  else [s!"CV10 allowRetry true attempts mismatch: {reprStr attemptsRetry}"])
              ++ (if (h2Path "/sign-profile-blocked").length == 1 then []
                  else ["CV10 profile-only expected 1 attempt"])
              ++ (if (h2Path "/no-signer-retry").length == 2
                    && noneAttempts.all (fun v => v.isNone) then []
                  else [s!"CV10 no-signer attempts mismatch: {reprStr noneAttempts}"])
              ++ (if frameCount framesH2 (fun f => f.direction == "server" && f.kind == "GOAWAY") == 4 then []
                  else ["CV10 expected 4 GOAWAY frames"])
            let f1 ← peer1.failureText?
            let f2 ← peer2.failureText?
            let fH2 ← peerH2.failureText?
            let stopH1 ← stopH1PeerList h1Peers
            let stopH2 ← stopH2PeerList h2Peers
            finishRow "CV10" (driverFailures ++ reqChecks ++ h2Checks ++ stopH1 ++ stopH2
              ++ (match f1 with | some d => [s!"CV10 peer1 failure: {d}"] | none => [])
              ++ (match f2 with | some d => [s!"CV10 peer2 failure: {d}"] | none => [])
              ++ (match fH2 with | some d => [s!"CV10 h2 peer failure: {d}"] | none => []))
        | _ => do
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV10" (["CV10 expected two H1 peers"] ++ s1 ++ s2)
    | _ =>
        let s ← stopH2PeerList h2Peers
        finishRow "CV10" (["CV10 expected one H2 peer"] ++ s)

/-! ## Row CV11 - honest gaps and limitations -/

def runCV11 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driverPush := pinnedPushTo e 0
  let gateCancel ← Gate.new
  let gateDeadline ← Gate.new
  let seenCancel ← Signal.new
  let seenDeadline ← Signal.new
  let h1Handler : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/cancel" => do
        Signal.resolve seenCancel driverPush
        pure (mkReply "200 OK" [] "cancel-body".toUTF8 (gateBeforeBody := some gateCancel))
    | "/deadline" => do
        Signal.resolve seenDeadline driverPush
        pure (mkReply "200 OK" [] "deadline-body".toUTF8 (gateBeforeBody := some gateDeadline))
    | path => pure (mkReply "200 OK" [] path.toUTF8)
  let h2Behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/big" => do
          let _ ← ctx.sendResponse frame.streamId "12345".toUTF8
          pure true
      | _, _ => pure true }
  match ← startH2PeerList driverPush [h2Behavior] with
  | .error detail => finishRow "CV11" [s!"CV11 failed to start h2 peer: {detail}"]
  | .ok h2Peers =>
    match h2Peers with
    | [peerH2] =>
      match ← startH1PeerList driverPush [h1Handler] with
      | .error detail =>
          let s ← stopH2PeerList h2Peers
          finishRow "CV11" ([s!"CV11 failed to start h1 peer: {detail}"] ++ s)
      | .ok h1Peers =>
        match h1Peers with
        | [peerH1] => do
            let portH1 := peerH1.port
            let portH2 := peerH2.port
            let failRef ← Std.Mutex.new ([] : List String)
            let cancelRef ← IO.mkRef ("not-run", false)
            let deadlineRef ← IO.mkRef ("not-run", false)
            let bigRef ← IO.mkRef "not-run"
            let driver : LeanIn.Task.Async Unit := do
              -- h2 `.awaitOnly` maxBodyBytes typed outcome (non-streaming kind; retaining `.streaming` enforces incrementally).
              let sH2Cfg ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH2 (.negotiate) (pendingLimit := 16))
              match ← TransportLeanin.Client.Standalone.new e sH2Cfg controls with
              | .error err => noteFailures failRef [s!"CV11 h2 new failed: {reprStr err}"]
              | .ok sH2 => do
                  let bigOut ← TransportLeanin.Client.Standalone.openStream sH2
                    (getRequest portH2 "/big") .awaitOnly
                    (options := { maxBodyBytes := some 4 })
                  match bigOut with
                  | .error failure =>
                      noteFailures failRef [s!"CV11 h2 open failed: {reprStr failure}"]
                  | .ok bigHandle => do
                      let awaitBig ← TransportLeanin.Client.StreamHandle.await bigHandle
                      let bigDesc := match awaitBig with
                        | .ok response => s!"ok {describeResponse response}"
                        | .error failure => s!"error {reprStr failure}"
                      LeanIn.Task.Async.ofIO (bigRef.set bigDesc)
                      let _ ← noteFailures failRef
                        (match awaitBig with
                         | .error failure =>
                             if isStreamBodyTooLargeRefusal 4 failure then []
                             else [s!"CV11 h2 maxBodyBytes expected bodyTooLarge 4, got {reprStr failure}"]
                         | .ok response =>
                             [s!"CV11 h2 maxBodyBytes expected refusal, got {describeResponse response}"])
                  let closeH2 ← TransportLeanin.Client.Standalone.close sH2
                  let _ ← noteFailures failRef
                    (match closeH2 with | .ok none => [] | _ => ["CV11 h2 close failed"])
              -- h1 cancel/deadline terminal await observation.
              let sH1Cfg ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfigFor "http" portH1 (.http1) (pendingLimit := 4))
              match ← TransportLeanin.Client.Standalone.new e sH1Cfg controls with
              | .error err => noteFailures failRef [s!"CV11 h1 new failed: {reprStr err}"]
              | .ok sH1 => do
                  let cancelOut ← TransportLeanin.Client.Standalone.openStream sH1
                    (getRequest portH1 "/cancel") .awaitOnly
                  match cancelOut with
                  | .ok hCancel => do
                      let _ ← Signal.await seenCancel
                      let cancelRes ← TransportLeanin.Client.StreamHandle.cancel hCancel
                      let _ ← noteFailures failRef
                        (match cancelRes with
                         | .ok () => []
                         | .error failure => [s!"CV11 h1 cancel failed: {reprStr failure}"])
                      LeanIn.Task.Async.ofIO (peerH1.release gateCancel)
                      let term ← TransportLeanin.Client.StreamHandle.await hCancel
                      let observed := match term with
                        | .ok r =>
                            (s!"ok status {r.status.code} body {describeBytes r.body}",
                             r.status.code == 200 && r.body.isEmpty)
                        | .error f => (s!"error {reprStr f}", false)
                      LeanIn.Task.Async.ofIO (cancelRef.set observed)
                  | .error failure => noteFailures failRef [s!"CV11 h1 cancel open failed: {reprStr failure}"]
                  let deadlineOut ← TransportLeanin.Client.Standalone.openStream sH1
                    (getRequest portH1 "/deadline") .awaitOnly
                  match deadlineOut with
                  | .ok hDeadline => do
                      let _ ← Signal.await seenDeadline
                      let deadlineRes ← TransportLeanin.Client.StreamHandle.deadline hDeadline
                      let _ ← noteFailures failRef
                        (match deadlineRes with
                         | .ok () => []
                         | .error failure => [s!"CV11 h1 deadline failed: {reprStr failure}"])
                      LeanIn.Task.Async.ofIO (peerH1.release gateDeadline)
                      let term ← TransportLeanin.Client.StreamHandle.await hDeadline
                      let observed := match term with
                        | .ok r =>
                            (s!"ok status {r.status.code} body {describeBytes r.body}",
                             r.status.code == 200 && r.body.isEmpty)
                        | .error f => (s!"error {reprStr f}", false)
                      LeanIn.Task.Async.ofIO (deadlineRef.set observed)
                  | .error failure => noteFailures failRef [s!"CV11 h1 deadline open failed: {reprStr failure}"]
                  let closeH1 ← TransportLeanin.Client.Standalone.close sH1
                  let _ ← noteFailures failRef
                    (match closeH1 with | .ok none => [] | _ => ["CV11 h1 close failed"])
            let _ ← LeanIn.Runtime.runCarriers e 1 driver
            let driverFailures ← failRef.atomically do pure (← get)
            let (cancelDesc, cancelSynthetic) ← cancelRef.get
            let (deadlineDesc, deadlineSynthetic) ← deadlineRef.get
            let bigDesc ← bigRef.get
            let f1 ← peerH1.failureText?
            let f2 ← peerH2.failureText?
            let s1 ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            let allFailures := driverFailures ++ s1 ++ s2
              ++ (match f1 with | some d => [s!"CV11 h1 peer failure: {d}"] | none => [])
              ++ (match f2 with | some d => [s!"CV11 h2 peer failure: {d}"] | none => [])
            if !allFailures.isEmpty then
              finishRow "CV11" allFailures
            else if cancelSynthetic && deadlineSynthetic then do
              -- Observed synthetic-head shapes match the documented limitation; report GAP, never PASS.
              let gapDetail :=
                s!"h1 cancel/deadline terminal await returns synthetic head response (cancel={cancelDesc}, deadline={deadlineDesc}, known h1 stream-policy limitation); h2 `.awaitOnly` maxBodyBytes typed outcome observed at await ({bigDesc}, non-streaming kind; retaining HTTP/2 `.streaming` enforces incrementally per `transport-leanin-client-h2-retaining-body-bound-contract`); H2 ConnectionConfig `limits` application (not applied), and `recvChunkSize` on the cleartext HTTP/2 route, are inspection limitations (known HTTP/2 config limitations; the verified-TLS HTTP/2 route applies `recvChunkSize` as its TLS plaintext read bound and refuses zero before connect); idle retention/no background reconnect verified in CV1"
              IO.println s!"GAP CV11: {gapDetail}"
              (← IO.getStdout).flush
              pure true
            else
              finishRow "CV11"
                [s!"CV11 h1 cancel/deadline terminal await shape does not match the documented synthetic head limitation: cancel={cancelDesc} (synthetic={cancelSynthetic}), deadline={deadlineDesc} (synthetic={deadlineSynthetic})"]
        | _ => do
            let s ← stopH1PeerList h1Peers
            let s2 ← stopH2PeerList h2Peers
            finishRow "CV11" (["CV11 expected one h1 peer"] ++ s ++ s2)
    | _ =>
        let s ← stopH2PeerList h2Peers
        finishRow "CV11" (["CV11 expected one h2 peer"] ++ s)

/-! ## CV12 preservation - public export bindings -/

def cv12ClientType : Type := TransportLeanin.Client.Client
def cv12StandaloneType : Type := TransportLeanin.Client.Standalone
def cv12OriginPoolType : Type := TransportLeanin.Client.OriginPool
def cv12StreamHandleType : Type := TransportLeanin.Client.StreamHandle
def cv12ErrorType : Type := TransportLeanin.Client.Error
def cv12ConfigType : Type := TransportLeanin.Client.Config
def cv12ConnectionConfigType : Type := TransportLeanin.Client.ConnectionConfig
def cv12PoolKeyType : Type := TransportLeanin.Client.PoolKey

def cv12ClientNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : TransportLeanin.Client.Config)
    (controls : IO TransportLeanin.Controls) :
    IO (Except TransportLeanin.Client.Error TransportLeanin.Client.Client) :=
  TransportLeanin.Client.Client.new e config controls

def cv12ClientRun (client : TransportLeanin.Client.Client) (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Client.run client request

def cv12ClientOpenStream (client : TransportLeanin.Client.Client) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Client.openStream client request kind options

def cv12ClientClose (client : TransportLeanin.Client.Client) :
    IO (Option TransportLeanin.Client.Error) :=
  TransportLeanin.Client.Client.close client

def cv12StandaloneNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : TransportLeanin.Client.Standalone.Config)
    (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except TransportLeanin.Client.Error TransportLeanin.Client.Standalone) :=
  TransportLeanin.Client.Standalone.new e config controls

def cv12StandaloneRun (s : TransportLeanin.Client.Standalone) (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Standalone.run s request

def cv12StandaloneOpenStream (s : TransportLeanin.Client.Standalone) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Standalone.openStream s request kind options

def cv12StandaloneClose (s : TransportLeanin.Client.Standalone) :
    LeanIn.Task.Async
      (Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :=
  TransportLeanin.Client.Standalone.close s

def cv12OriginPoolNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) : IO TransportLeanin.Client.OriginPool :=
  TransportLeanin.Client.OriginPool.new e controls

def cv12OriginPoolClose (pool : TransportLeanin.Client.OriginPool) : IO Unit :=
  TransportLeanin.Client.OriginPool.close pool

def cv12PoolKey (config : TransportLeanin.Client.ConnectionConfig)
    (origin : Http.Client.Origin) : TransportLeanin.Client.PoolKey :=
  TransportLeanin.Client.ConnectionConfig.poolKey config origin

def cv12StreamId (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option UInt32)) :=
  TransportLeanin.Client.StreamHandle.streamId? handle

def cv12StreamNext (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option Http.Session.StreamEvent)) :=
  TransportLeanin.Client.StreamHandle.next? handle

def cv12StreamAwait (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.StreamHandle.await handle

def cv12StreamComplete (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.complete handle

def cv12StreamCancel (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.cancel handle

def cv12StreamDeadline (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.deadline handle

def cv12PooledCarrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.Connection TransportLeanin.Error :=
  @TransportLeanin.pooledCarrier

def cv12PooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.pooledPool

def cv12SharedPooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.sharedPooledPool

def cv12Connection : Type := TransportLeanin.Connection
def cv12Stream : Type := TransportLeanin.Stream
def cv12Takeover : Type := TransportLeanin.Takeover
def cv12Exchange : Type := TransportLeanin.Exchange
def cv12H2CarrierConnection : Type := TransportLeanin.H2.Connection

def cv12H2CarrierConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (request : Http.Request) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Connection) :=
  @TransportLeanin.H2.connect

def cv12H2PoolH2Carrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.H2.Connection TransportLeanin.Error :=
  @TransportLeanin.H2.h2Carrier

def cv12H2PoolH2Pool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) :=
  @TransportLeanin.H2.h2Pool

def cv12H2OutboundSession : Type := TransportLeanin.H2.Outbound.Session

def cv12H2OutboundConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (addr : Std.Net.SocketAddress) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Outbound.Session) :=
  @TransportLeanin.H2.Outbound.connect

def cv12PeerShared : IO PeerShared := do
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array PeerRequest)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let ready ← Ready.new
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let teardown ← Std.Mutex.new (false : Bool)
  pure {
    handler := fun _ => pure (mkReply "200 OK" [] ByteArray.empty),
    clientPush := fun _ => pure (),
    accepts := accepts,
    requests := requests,
    closeState := closeState,
    failure := failure,
    ready := ready,
    pushRef := pushRef,
    teardown := teardown }

def cv12H2PeerShared : IO H2PeerShared := do
  let accepts ← Std.Mutex.new (0 : Nat)
  let frames ← Std.Mutex.new (#[] : Array H2FrameRecord)
  let events ← Std.Mutex.new (#[] : Array String)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let ready ← Ready.new
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let teardown ← Std.Mutex.new (false : Bool)
  pure {
    clientPush := fun _ => pure (),
    accepts := accepts,
    frames := frames,
    events := events,
    closeState := closeState,
    failure := failure,
    ready := ready,
    pushRef := pushRef,
    teardown := teardown }

def cv12MakePeer (shared : PeerShared) : IO Peer := do
  let thread ← IO.asTask (pure () : IO Unit)
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let stopped ← Std.Mutex.new (true : Bool)
  pure { port := 0, shared := shared, stopCell := stopCell, thread := thread, stopped := stopped }

def cv12MakeH2Peer (shared : H2PeerShared) : IO H2Peer := do
  let thread ← IO.asTask (pure () : IO Unit)
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let stopped ← Std.Mutex.new (true : Bool)
  pure { port := 0, shared := shared, stopCell := stopCell, thread := thread, stopped := stopped }

def cv12RegisterCloseWaiter (state : Std.Mutex CloseState) (target : Nat) :
    IO (LeanIn.Task.Join Unit) := do
  let waiter ← LeanIn.Task.Join.new (α := Unit)
  state.atomically do
    let current ← get
    set { current with waiters := current.waiters.push (target, waiter) }
  pure waiter

def cv12PeerIoControl : IO (List String) := do
  let failureRef ← IO.mkRef ([] : List String)
  let check (label : String) (condition : Bool) : IO Unit := do
    if !condition then do
      let current ← failureRef.get
      failureRef.set (current ++ [label])
  let recvReset := IO.Error.userError "a socket read failed: ECONNRESET (-104)"
  let sendPipe := IO.Error.userError "a socket write failed: EPIPE (-32)"
  let shutdownNotConn :=
    IO.Error.userError "shutting a socket's write side down failed: ENOTCONN (-107)"
  let acceptStopped := IO.Error.userError "Io: the listener's accept loop was stopped"
  let acceptCanceled :=
    IO.Error.userError "an accept dispatch failed: ECANCELED (-125)"
  let recvTimeout := IO.Error.userError "a socket read failed: ETIMEDOUT (-110)"
  let slotFull :=
    IO.Error.userError "Io: no free connection slot (the shim's slot table is full)"
  let teardownStopped :=
    IO.Error.userError "Io: the loop was stopped while a raw operation was outstanding"
  let nearMissStatus :=
    IO.Error.userError "a socket read failed: ECONNRESET (-999)"
  let nearMissPrefix :=
    IO.Error.userError "a socket read failed: an unrelated cause"
  let nonUser := IO.Error.otherError (0 : UInt32) "synthetic"
  check "CV12 control expected recv reset accepted"
    (isExpectedPeerIoClose .recv false recvReset)
  check "CV12 control expected send broken pipe accepted"
    (isExpectedPeerIoClose .send false sendPipe)
  check "CV12 control expected shutdown not-connected accepted"
    (isExpectedPeerIoClose .shutdown false shutdownNotConn)
  check "CV12 control teardown message rejected outside teardown"
    (!(isExpectedPeerIoClose .recv false teardownStopped))
  check "CV12 control teardown message accepted during teardown"
    (isExpectedPeerIoClose .recv true teardownStopped)
  check "CV12 control unexpected recv timeout rejected"
    (!(isExpectedPeerIoClose .recv true recvTimeout))
  check "CV12 control unexpected accept slot error rejected"
    (!(isExpectedPeerIoClose .accept true slotFull))
  check "CV12 control near-miss libuv status rejected"
    (!(isExpectedPeerIoClose .recv false nearMissStatus))
  check "CV12 control near-miss read prefix rejected"
    (!(isExpectedPeerIoClose .recv false nearMissPrefix))
  check "CV12 control non-user error rejected"
    (!(isExpectedPeerIoClose .recv true nonUser))
  check "CV12 control accept stopped requires teardown"
    (!(isExpectedPeerIoClose .accept false acceptStopped)
      && isExpectedPeerIoClose .accept true acceptStopped)
  check "CV12 control accept dispatch cancel requires teardown"
    (!(isExpectedPeerIoClose .accept false acceptCanceled)
      && isExpectedPeerIoClose .accept true acceptCanceled)
  check "CV12 control accept rejects recv-form error"
    (!(isExpectedPeerIoClose .accept true recvReset))
  let h1ExpectedShared ← cv12PeerShared
  let h1ExpectedWaiter ← cv12RegisterCloseWaiter h1ExpectedShared.closeState 1
  let h1ExpectedPeer ← cv12MakePeer h1ExpectedShared
  h1ExpectedShared.handleIoError 7 .recv recvReset
  let h1ExpectedFailure? ← Peer.failureText? h1ExpectedPeer
  let h1ExpectedResolved? ← LeanIn.Task.Join.value? h1ExpectedWaiter
  let h1ExpectedCloses ← Peer.closesSnapshot h1ExpectedPeer
  check "CV12 control h1 expected close records no failure"
    h1ExpectedFailure?.isNone
  check "CV12 control h1 expected close resolves close waiter"
    h1ExpectedResolved?.isSome
  check "CV12 control h1 expected close records the close"
    (h1ExpectedCloses.contains 7)
  let h1UnexpectedShared ← cv12PeerShared
  let h1UnexpectedWaiter ← cv12RegisterCloseWaiter h1UnexpectedShared.closeState 1
  let h1UnexpectedPeer ← cv12MakePeer h1UnexpectedShared
  h1UnexpectedShared.handleIoError 8 .recv recvTimeout
  let h1UnexpectedFailure? ← Peer.failureText? h1UnexpectedPeer
  let h1UnexpectedResolved? ← LeanIn.Task.Join.value? h1UnexpectedWaiter
  let h1UnexpectedCloses ← Peer.closesSnapshot h1UnexpectedPeer
  check "CV12 control h1 unexpected failure surfaces through failureText?"
    (h1UnexpectedFailure? == some (peerIoFailureMessage "h1" (some 8) .recv recvTimeout))
  check "CV12 control h1 unexpected failure resolves close waiter"
    h1UnexpectedResolved?.isSome
  check "CV12 control h1 unexpected failure records the close"
    (h1UnexpectedCloses.contains 8)
  let h2ExpectedShared ← cv12H2PeerShared
  let h2ExpectedWaiter ← cv12RegisterCloseWaiter h2ExpectedShared.closeState 1
  let h2ExpectedPeer ← cv12MakeH2Peer h2ExpectedShared
  h2ExpectedShared.handleIoError 3 .send sendPipe
  let h2ExpectedFailure? ← H2Peer.failureText? h2ExpectedPeer
  let h2ExpectedResolved? ← LeanIn.Task.Join.value? h2ExpectedWaiter
  let h2ExpectedCloses ← H2Peer.closesSnapshot h2ExpectedPeer
  check "CV12 control h2 expected close records no failure"
    h2ExpectedFailure?.isNone
  check "CV12 control h2 expected close resolves close waiter"
    h2ExpectedResolved?.isSome
  check "CV12 control h2 expected close records the close"
    (h2ExpectedCloses.contains 3)
  let h2UnexpectedShared ← cv12H2PeerShared
  let h2UnexpectedWaiter ← cv12RegisterCloseWaiter h2UnexpectedShared.closeState 1
  let h2UnexpectedPeer ← cv12MakeH2Peer h2UnexpectedShared
  h2UnexpectedShared.handleIoError 4 .recv recvTimeout
  let h2UnexpectedFailure? ← H2Peer.failureText? h2UnexpectedPeer
  let h2UnexpectedResolved? ← LeanIn.Task.Join.value? h2UnexpectedWaiter
  let h2UnexpectedCloses ← H2Peer.closesSnapshot h2UnexpectedPeer
  check "CV12 control h2 unexpected failure surfaces through failureText?"
    (h2UnexpectedFailure? == some (peerIoFailureMessage "h2" (some 4) .recv recvTimeout))
  check "CV12 control h2 unexpected failure resolves close waiter"
    h2UnexpectedResolved?.isSome
  check "CV12 control h2 unexpected failure records the close"
    (h2UnexpectedCloses.contains 4)
  failureRef.get

def runCV12 : IO Bool := do
  let _ : Type := cv12ClientType
  let _ : Type := cv12StandaloneType
  let _ : Type := cv12OriginPoolType
  let _ : Type := cv12StreamHandleType
  let _ : Type := cv12ErrorType
  let _ : Type := cv12ConfigType
  let _ : Type := cv12ConnectionConfigType
  let _ : Type := cv12PoolKeyType
  let _ := @cv12ClientNew
  let _ := @cv12ClientRun
  let _ := @cv12ClientOpenStream
  let _ := @cv12ClientClose
  let _ := @cv12StandaloneNew
  let _ := @cv12StandaloneRun
  let _ := @cv12StandaloneOpenStream
  let _ := @cv12StandaloneClose
  let _ := @cv12OriginPoolNew
  let _ := @cv12OriginPoolClose
  let _ := @cv12PoolKey
  let _ := @cv12StreamId
  let _ := @cv12StreamNext
  let _ := @cv12StreamAwait
  let _ := @cv12StreamComplete
  let _ := @cv12StreamCancel
  let _ := @cv12StreamDeadline
  let _ : Type := cv12Connection
  let _ : Type := cv12Stream
  let _ : Type := cv12Takeover
  let _ : Type := cv12Exchange
  let _ : Type := cv12H2CarrierConnection
  let _ : Type := cv12H2OutboundSession
  let _ := @cv12PooledCarrier
  let _ := @cv12PooledPool
  let _ := @cv12SharedPooledPool
  let _ := @cv12H2CarrierConnect
  let _ := @cv12H2PoolH2Carrier
  let _ := @cv12H2PoolH2Pool
  let _ := @cv12H2OutboundConnect
  let controlFailures ← cv12PeerIoControl
  finishRow "CV12" controlFailures

end ClientVerificationContract

def main : IO UInt32 := do
  let mut ok := true
  ok := (← ClientVerificationContract.runCV1) && ok
  ok := (← ClientVerificationContract.runCV2) && ok
  ok := (← ClientVerificationContract.runCV3) && ok
  ok := (← ClientVerificationContract.runCV4) && ok
  ok := (← ClientVerificationContract.runCV5) && ok
  ok := (← ClientVerificationContract.runCV6) && ok
  ok := (← ClientVerificationContract.runCV7) && ok
  ok := (← ClientVerificationContract.runCV8) && ok
  ok := (← ClientVerificationContract.runCV9) && ok
  ok := (← ClientVerificationContract.runCV10) && ok
  ok := (← ClientVerificationContract.runCV11) && ok
  ok := (← ClientVerificationContract.runCV12) && ok
  pure (if ok then 0 else 1)
