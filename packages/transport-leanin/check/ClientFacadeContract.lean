/-
  Behavior contract for the `TransportLeanin.Client` standalone facade.

  Actor: Lean caller computations running as worker tasks on a `LeanIn.Runtime.Executor`
  (one- or two-worker executors with carriers), calling the public `TransportLeanin.Client`
  `Standalone` and `StreamHandle` operations and observing `Async.currentOwnerLane?` and
  `Async.worker?` through the public P252 reads; plus a check-owned in-process loopback peer on
  `127.0.0.1` at an ephemeral port that serves the HTTP/1.1 script and, through the public pure
  `Http.H2.Codec`, a multi-connection h2c peer (server SETTINGS/ACK, PING, GOAWAY lastStreamId,
  HEADERS/DATA, WINDOW_UPDATE and RST_STREAM).

  Boundary: public `Standalone.new`/`run`/`openStream`/`close`, the `StreamHandle` operations
  `streamId?`/`next?`/`await`/`complete`/`cancel`/`deadline`, and the typed outcomes; beside the
  peer's observable socket accepts, recorded HTTP/1.1 request heads and paths, recorded h2c
  client/server frames (order, stream id, flags, payload and decoded request path), served
  response scripts, and observed connection closes. No private pool, actor or runtime state is
  named.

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
    preamble on the same origin; explicit `.http2` on https and `.http3` are refused at
    `Standalone.new` with no socket work; each standalone keeps its own selection.
  * CF7 h2 flow-control backpressure and consumer-gated WINDOW_UPDATE — with
    `INITIAL_WINDOW_SIZE=0`, an upload request sends only HEADERS, pulls at most one source
    piece, still acknowledges SETTINGS/PING, then sends credit-bounded DATA in exact source byte
    order/END_STREAM after WINDOW_UPDATE; response DATA is consumed only on owner pulls, with no
    stream or connection WINDOW_UPDATE for its octets before `next?` and matching updates after.
  * CF8 GOAWAY no-overlap replacement and lastStreamId classification — peer sends GOAWAY
    lastStreamId 1/error 11 while holding stream 1; stream 3 fails typed
    `goAwayUnprocessed 1` with no DATA/RST for it, a request issued while draining is deferred,
    overflow returns typed `busy`, and a replacement connection is accepted only after the old
    connection closes and serves the deferred request once without replaying stream 3.
  * CF9 GOAWAY drain deadline — a held active stream on a GOAWAY connection expires at a
    `HarnessClock`-advanced `drainDeadlineMs` and reports typed `drainDeadline`; the old
    connection closes and a deferred request lazily opens a replacement connection and completes.
  * CF10 typed transport loss and failed-open error — closing an active connection while a
    stream is active and another queued fails both with typed `connectionLost` and a later
    request opens a replacement; a failed-open peer that accepts then closes before SETTINGS
    makes concurrent opens fail typed `connectionLost` with no half-open handle and no further
    accepts.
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

  Every caller uses `TransportLeanin.Controls.withoutStop` with a `LeanIn.Runtime.HarnessClock`
  clock composed with the executor's wake; ordering is through in-process gates and join cells,
  and drain deadlines are advanced through harness-clock event-loop rounds. No external process,
  fixture file, public network, wall-clock sleep, elapsed-time assertion or model is used.

  Run from the package directory:
    lake build transport-leanin-client-facade-contract &&
    lake exe transport-leanin-client-facade-contract
-/
import TransportLeanin
import TransportLeanin.Client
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
  frames : Std.Mutex (Array H2FrameRecord)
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

structure H2Behavior where
  settings : Array Http.H2.Codec.Settings.Setting := #[]
  closeBeforeSettings : Bool := false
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
    (extra : Array (String × String) := #[]) (endStream : Bool := false) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let fields :=
    #[({ name := ":status".toUTF8, value := "200".toUTF8 } :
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
    let ctx : H2ConnCtx := { connId := connId, conn := conn, hooks := hooks, shared := shared, buf := buf }
    if behavior.closeBeforeSettings then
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
  let frames ← Std.Mutex.new (#[] : Array H2FrameRecord)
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
         | .error err =>
             if isProtocolRefusedError err then []
             else [s!".http2 on https expected protocolRefused, got error {reprStr err}"]
         | .ok _ => [".http2 on https unexpectedly constructed a standalone"])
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
  let goAwaySent ← Signal.new
  let gateReleaseOne ← Gate.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/one" => do
          ioAsync (stream1Ref.set (some frame.streamId))
          pure true
      | "HEADERS", some "/three" => do
          let _ ← ctx.sendGoAway 1 11
          ioAsync (Signal.resolve goAwaySent clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateReleaseOne)
          let stream1? ← ioAsync stream1Ref.get
          match stream1? with
          | some streamId =>
              let _ ← ctx.sendResponse streamId "one".toUTF8
              pure true
          | none => pure true
      | "HEADERS", some "/deferred" => do
          let _ ← ctx.sendResponse frame.streamId "deferred".toUTF8
          pure true
      | _, _ => pure true }
  withH2Peer clientPush behavior "CF8" fun peer => do
    let port := peer.port
    let config ← makeStandaloneConfigFor "http" port (.negotiate)
      (pendingLimit := 1)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"CF8 Standalone.new failed: {reprStr err}"]
      | .ok s => do
          let h1Out ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/one") .awaitOnly
          let h3Out ← TransportLeanin.Client.Standalone.openStream s
            (getRequest port "/three") .awaitOnly
          let _ ← noteFailures failRef
            ((match h1Out with
              | .ok _ => []
              | .error failure => [s!"stream 1 openStream failed: {reprStr failure}"])
             ++ (match h3Out with
                 | .ok _ => []
                 | .error failure => [s!"stream 3 openStream failed: {reprStr failure}"]))
          let _ ← Signal.await goAwaySent
          match h1Out, h3Out with
          | .ok h1, .ok h3 => do
              let h3Await ← TransportLeanin.Client.StreamHandle.await h3
              let _ ← noteFailures failRef
                (expectStreamFailure "stream 3 await" (isGoAwayUnprocessedStream 1)
                  ".stream (.transport (.goAwayUnprocessed 1))" h3Await)
              let framesGoAway ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (let paths := headerPathsOf framesGoAway
                 let stream3RstOrData := framesGoAway.toList.filter fun frame =>
                   frame.direction == "client" && frame.streamId == 3
                     && (frame.kind == "DATA" || frame.kind == "RST_STREAM")
                 let goAway? := framesGoAway.toList.findSome? fun frame =>
                   if frame.direction == "server" && frame.kind == "GOAWAY" then some frame
                   else none
                 (if paths == ["/one", "/three"] then []
                  else [s!"expected client HEADERS [/one, /three], got {paths}"])
                 ++ (if stream3RstOrData.isEmpty then []
                     else [s!"failed stream 3 sent extra frames: {reprStr (stream3RstOrData.map h2RecordText)}"])
                 ++ (match goAway? with
                     | some frame =>
                         if frame.lastStreamId? == some 1 && frame.errorCode? == some 11 then []
                         else [s!"GOAWAY expected lastStreamId 1 code 11, got {h2RecordText frame}"]
                     | none => ["peer did not record server GOAWAY"]))
              let startedDeferred ← Signal.new
              let deferredTask ← LeanIn.Task.Async.spawn (do
                let _ ← LeanIn.Task.Async.ofIO
                  (Signal.resolve startedDeferred clientPush)
                TransportLeanin.Client.Standalone.run s
                  (getRequest port "/deferred"))
              let _ ← Signal.await startedDeferred
              let overflowOut ← TransportLeanin.Client.Standalone.run s
                (getRequest port "/overflow")
              let _ ← noteFailures failRef
                (expectRunFailure "draining pending overflow" isBusyFailure
                  "Failure.transport (Error.busy _)" overflowOut)
              let acceptsBefore ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                ((if acceptsBefore == 1 then []
                  else [s!"replacement accepted before old stream drained: accepts {acceptsBefore}"])
                 ++ (if headerPathsOf framesBefore == ["/one", "/three"] then []
                     else [s!"deferred/overflow unexpectedly wrote HEADERS: {headerPathsOf framesBefore}"]))
              LeanIn.Task.Async.ofIO (peer.release gateReleaseOne)
              let h1Await ← TransportLeanin.Client.StreamHandle.await h1
              let _ ← noteFailures failRef
                (expectH2StreamResponse "stream 1 await" 200 "one" [] h1Await)
              let deferredOutcome ← LeanIn.Task.Async.await deferredTask
              let _ ← noteFailures failRef
                (expectH2Outcome "deferred replacement run" 200 "deferred" [] deferredOutcome)
          | _, _ => do
              LeanIn.Task.Async.ofIO (peer.release gateReleaseOne)
          let closeOut ← TransportLeanin.Client.Standalone.close s
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CF8 close returned some error {reprStr err}"]
             | .error err => [s!"CF8 close failed: {reprStr err}"])
          let _ ← peer.awaitCloses 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let frames ← peer.framesSnapshot
    let accepts ← peer.acceptsCount
    let closes ← peer.closesSnapshot
    let events ← peer.eventsSnapshot
    let headersConn0 := headersForConn frames 0
    let headersConn1 := headersForConn frames 1
    let stream3Count := (frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
        && frame.path? == some "/three").length
    let goAwayCount := frameCount frames fun frame =>
      frame.direction == "server" && frame.kind == "GOAWAY"
    pure (driverFailures
      ++ (if accepts == 2 then []
          else [s!"expected exactly 2 accepted connections, got {accepts}"])
      ++ (if h2CloseEventsOk events 0 1 then []
          else [s!"expected old connection 0 to close before replacement accept 1, events {reprStr events.toList}"])
      ++ (if closes.contains 0 && closes.contains 1 then []
          else [s!"expected closes of connections 0 and 1, got {reprStr closes.toList}"])
      ++ (if headersConn0.length == 2
            && headersConn0.map (·.path?) == [some "/one", some "/three"] then []
          else [s!"connection 0 expected /one and /three HEADERS, got {reprStr (headersConn0.map h2RecordText)}"])
      ++ (if singleHeaderPath? frames 1 == some "/deferred" then []
          else [s!"connection 1 expected one /deferred HEADERS, got {reprStr (headersConn1.map h2RecordText)}"])
      ++ (if stream3Count == 1 then []
          else [s!"stream 3 was sent {stream3Count} times, expected no replay"])
      ++ (if goAwayCount == 1 then []
          else [s!"expected one server GOAWAY, got {goAwayCount}"]))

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
  let behaviorLoss : H2Behavior := {
    settings := #[{ id := .maxConcurrentStreams, value := 1 }]
    onFrame := fun ctx frame record => do
      match record.kind, record.path?, ctx.connId with
      | "HEADERS", some "/lost", 0 => do
          ioAsync (Signal.resolve headersSeen clientPush)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateCloseLoss)
          pure false
      | "HEADERS", some "/after-loss", 1 => do
          let _ ← ctx.sendResponse frame.streamId "after".toUTF8
          pure true
      | _, _, _ => pure true }
  let gateBadClose ← Gate.new
  let badAccepted ← Signal.new
  let behaviorBad : H2Behavior := {
    closeBeforeSettings := true
    preSettingsGate := some gateBadClose
    onReady := some (fun _ => ioAsync (Signal.resolve badAccepted clientPush))
    onFrame := fun _ _ _ => pure true }
  let peer1? ←
    try
      pure (some (← startH2Peer clientPush behaviorLoss))
    catch error => do
      IO.println s!"FAIL CF10: starting h2 loss peer failed: {error}"
      pure none
  match peer1? with
  | none => pure false
  | some peer1 => do
      let peer2? ←
        try
          pure (some (← startH2Peer clientPush behaviorBad))
        catch error => do
          let _ ← peer1.stop
          IO.println s!"FAIL CF10: starting h2 failed-open peer failed: {error}"
          pure none
      match peer2? with
      | none => pure false
      | some peer2 => do
          let failRef ← Std.Mutex.new ([] : List String)
          let driver : LeanIn.Task.Async Unit := do
            let cfgLoss ← LeanIn.Task.Async.ofIO
              (makeStandaloneConfigFor "http" peer1.port (.negotiate))
            match ← TransportLeanin.Client.Standalone.new e cfgLoss controls with
            | .error err =>
                noteFailures failRef [s!"CF10 loss Standalone.new failed: {reprStr err}"]
            | .ok sLoss => do
                let activeTask ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Standalone.run sLoss
                    (getRequest peer1.port "/lost"))
                let _ ← Signal.await headersSeen
                let startedQueued ← Signal.new
                let queuedTask ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO
                    (Signal.resolve startedQueued clientPush)
                  TransportLeanin.Client.Standalone.run sLoss
                    (getRequest peer1.port "/queued"))
                let _ ← Signal.await startedQueued
                let framesHeld ← LeanIn.Task.Async.ofIO (peer1.framesSnapshot)
                let acceptsHeld ← LeanIn.Task.Async.ofIO (peer1.acceptsCount)
                let _ ← noteFailures failRef
                  ((if headerPathsOf framesHeld == ["/lost"] then []
                    else [s!"active loss expected HEADERS [/lost], got {headerPathsOf framesHeld}"])
                   ++ (if acceptsHeld == 1 then []
                       else [s!"active loss expected 1 accept while held, got {acceptsHeld}"]))
                LeanIn.Task.Async.ofIO (peer1.release gateCloseLoss)
                let activeOutcome ← LeanIn.Task.Async.await activeTask
                let queuedOutcome ← LeanIn.Task.Async.await queuedTask
                let _ ← noteFailures failRef
                  ((expectRunFailure "active loss run" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" activeOutcome)
                   ++ (expectRunFailure "queued loss run" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" queuedOutcome))
                let _ ← peer1.awaitCloses 1
                let afterOutcome ← TransportLeanin.Client.Standalone.run sLoss
                  (getRequest peer1.port "/after-loss")
                let _ ← noteFailures failRef
                  (expectH2Outcome "replacement after loss" 200 "after" [] afterOutcome)
                let framesAfter ← LeanIn.Task.Async.ofIO (peer1.framesSnapshot)
                let acceptsAfter ← LeanIn.Task.Async.ofIO (peer1.acceptsCount)
                let eventsAfter ← LeanIn.Task.Async.ofIO (peer1.eventsSnapshot)
                let closesAfter ← LeanIn.Task.Async.ofIO (peer1.closesSnapshot)
                let headersConn0 := headersForConn framesAfter 0
                let headersConn1 := headersForConn framesAfter 1
                let _ ← noteFailures failRef
                  ((if acceptsAfter == 2 then []
                    else [s!"loss replacement expected 2 accepts, got {acceptsAfter}"])
                   ++ (if h2CloseEventsOk eventsAfter 0 1 then []
                       else [s!"loss replacement expected close 0 before accept 1, events {reprStr eventsAfter.toList}"])
                   ++ (if singleHeaderPath? framesAfter 0 == some "/lost" then []
                       else [s!"old connection expected only /lost HEADERS, got {reprStr (headersConn0.map h2RecordText)}"])
                   ++ (if singleHeaderPath? framesAfter 1 == some "/after-loss" then []
                       else [s!"replacement connection expected only /after-loss, got {reprStr (headersConn1.map h2RecordText)}"])
                   ++ (if closesAfter.contains 0 then []
                       else ["peer did not observe old connection close on loss"]))
                let closeLossOut ← TransportLeanin.Client.Standalone.close sLoss
                let _ ← noteFailures failRef
                  (match closeLossOut with
                   | .ok none => []
                   | .ok (some err) => [s!"loss standalone close returned some error {reprStr err}"]
                   | .error err => [s!"loss standalone close failed: {reprStr err}"])
                let _ ← peer1.awaitCloses 2
            let cfgBad ← LeanIn.Task.Async.ofIO
              (makeStandaloneConfigFor "http" peer2.port (.negotiate))
            match ← TransportLeanin.Client.Standalone.new e cfgBad controls with
            | .error err =>
                noteFailures failRef [s!"failed-open Standalone.new failed: {reprStr err}"]
            | .ok sBad => do
                let started1 ← Signal.new
                let task1 ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve started1 clientPush)
                  TransportLeanin.Client.Standalone.run sBad
                    (getRequest peer2.port "/bad1"))
                let _ ← Signal.await started1
                let started2 ← Signal.new
                let task2 ← LeanIn.Task.Async.spawn (do
                  let _ ← LeanIn.Task.Async.ofIO (Signal.resolve started2 clientPush)
                  TransportLeanin.Client.Standalone.run sBad
                    (getRequest peer2.port "/bad2"))
                let _ ← Signal.await started2
                let _ ← Signal.await badAccepted
                let acceptsBadBefore ← LeanIn.Task.Async.ofIO (peer2.acceptsCount)
                let closesBadBefore ← LeanIn.Task.Async.ofIO (peer2.closesSnapshot)
                let _ ← noteFailures failRef
                  ((if acceptsBadBefore == 1 then []
                    else [s!"failed-open expected one in-progress accept before close, got {acceptsBadBefore}"])
                   ++ (if closesBadBefore.isEmpty then []
                       else [s!"failed-open peer closed before gate release: {reprStr closesBadBefore.toList}"]))
                LeanIn.Task.Async.ofIO (peer2.release gateBadClose)
                let out1 ← LeanIn.Task.Async.await task1
                let out2 ← LeanIn.Task.Async.await task2
                let _ ← noteFailures failRef
                  ((expectRunFailure "failed-open first wait" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" out1)
                   ++ (expectRunFailure "failed-open second wait" isConnectionLostFailure
                      "Failure.transport (.connectionLost _)" out2))
                let _ ← peer2.awaitCloses 1
                let acceptsBadAfter ← LeanIn.Task.Async.ofIO (peer2.acceptsCount)
                let _ ← noteFailures failRef
                  (if acceptsBadAfter == 1 then []
                   else [s!"failed-open peer accepted {acceptsBadAfter} connections, expected no further open"])
                let closeBadOut ← TransportLeanin.Client.Standalone.close sBad
                let _ ← noteFailures failRef
                  (match closeBadOut with
                   | .ok none => []
                   | .ok (some err) => [s!"failed-open standalone close returned some error {reprStr err}"]
                   | .error err => [s!"failed-open standalone close failed: {reprStr err}"])
          let driverResult ←
            try
              let _ ← LeanIn.Runtime.runCarriers e 1 driver
              pure (some (← failRef.atomically do pure (← get)))
            catch error => pure (some [s!"CF10 driver threw: {error}"])
          let peer1Failure? ← peer1.failureText?
          let peer2Failure? ← peer2.failureText?
          let stop1 ← (try peer1.stop catch error => pure (.error (.userError (toString error))))
          let stop2 ← (try peer2.stop catch error => pure (.error (.userError (toString error))))
          let driverFailures := driverResult.getD []
          finishRow "CF10" (driverFailures
            ++ (match stop1 with | .error err => [s!"loss peer teardown failed: {err}"] | .ok () => [])
            ++ (match stop2 with | .error err => [s!"failed-open peer teardown failed: {err}"] | .ok () => [])
            ++ (match peer1Failure? with | some detail => [s!"loss peer failure: {detail}"] | none => [])
            ++ (match peer2Failure? with | some detail => [s!"failed-open peer failure: {detail}"] | none => []))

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

/-! ## Entry point -/

def run : IO UInt32 := do
  let mut ok := true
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
  ok := (← runCF13) && ok
  ok := (← runCF13H2) && ok
  ok := (← runCF14) && ok
  ok := (← runCF14H2) && ok
  ok := (← runCF16) && ok
  pure (if ok then 0 else 1)

end ClientFacadeContract

def main : IO UInt32 := ClientFacadeContract.run
