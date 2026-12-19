/-
  Behavior contract for the `TransportLeanin.Client` standalone facade.

  Actor: Lean caller computations running as worker tasks on a `LeanIn.Runtime.Executor`
  (one- or two-worker executors with carriers), calling the public `TransportLeanin.Client`
  `Standalone` and `StreamHandle` operations and observing `Async.currentOwnerLane?` and
  `Async.worker?` through the public P252 reads; plus a check-owned in-process HTTP/1.1 loopback
  peer on `127.0.0.1` at an ephemeral port.

  Boundary: public `Standalone.new`/`run`/`openStream`/`close`, the `StreamHandle` operations
  `streamId?`/`next?`/`await`/`complete`/`cancel`/`deadline`, and the typed outcomes; beside the
  peer's observable socket accepts, recorded request heads and paths, served response script,
  and observed connection closes. No private pool, actor or runtime state is named.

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

  Every caller uses `TransportLeanin.Controls.withoutStop` with a `LeanIn.Runtime.HarnessClock`
  clock composed with the executor's wake; ordering is through in-process gates and join cells.
  No external process, fixture file, public network, wall-clock sleep, elapsed-time assertion or
  model is used.

  Run from the package directory:
    lake build transport-leanin-client-facade-contract &&
    lake exe transport-leanin-client-facade-contract
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.Engine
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

/-! ## Entry point -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← runCF3) && ok
  ok := (← runCF4) && ok
  ok := (← runCF5) && ok
  ok := (← runCF13) && ok
  ok := (← runCF14) && ok
  ok := (← runCF16) && ok
  pure (if ok then 0 else 1)

end ClientFacadeContract

def main : IO UInt32 := ClientFacadeContract.run
