/-
  Behavior contract for the client telemetry seam of the public
  `TransportLeanin.Client` facade.

  Actor: an application caller driving the public `TransportLeanin.Client`
  `Standalone` and `Client` buffered request entries (`run`, `runOn`) with an
  inert or recording `Http.Telemetry.Observer`, against check-owned in-process
  loopback HTTP/1.1 and h2c peers bound only to `127.0.0.1` on ephemeral ports.

  Boundary: public `Standalone.Config`, `Client.Config`,
  `Standalone.new`/`run`/`runOn`/`close`, `Client.new`/`run`/`runOn`/`close`,
  `OriginPool.new`/`close`, and the `Http.Telemetry.Observer` callbacks
  (`onClientStart`, `prepareHop`, `prepareAttempt`, `onPayload`, `onAttempt`,
  `onRetry`, `onRedirect`, `onClientComplete`) observed through the facade.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process
  exits nonzero on any FAIL):
  * `CT1`: inert default, explicit empty and `Observer.inert` configurations
    produce field-equal responses and byte-equal peer requests with no injected
    telemetry headers; a recording observer records no callback for pre-start
    refusals (`maxAttempts := 0`, wrong destination, unresolved destination on
    `Client.run`) while a valid control records a non-empty log.
  * `CT2`: a recording observer observes one client span per buffered request
    over HTTP/1.1 and HTTP/2, exact `onClientStart` method/URL/protocol,
    `prepareHop` on hop 0 and `prepareAttempt` per attempt with injected
    headers observed by the peer (including caller-header override), exact
    request/response payload increments and attempt bytes, terminal lifecycle,
    zero-length response omission, `runOn` single-span delegation, and pooled
    concurrent requests on one connection with independent per-URL lifecycle
    records.
  * `CT3`: retries, redirect chain, hop limit and an unrepresentable `Location`
    over HTTP/1.1 and HTTP/2 observe `onRetry` with policy delay and outcome,
    per-hop `prepareHop` and per-attempt `prepareAttempt` headers at the peer,
    `onRedirect` kinds (`followed`, `hopLimit`, `unsupportedLocation`), attempt
    numbering restarting per hop, exact retry/redirect counts and byte totals.
  * `CT4`: whole-body and source-backed request byte accounting, response
    byte accounting, a blocked redirect with a started source, and a transport
    failure before any response preserve peer-observed bodies, exact payload
    increments, attempt/lifecycle byte sums, typed errors and terminal outcomes.
  * `CT5`: stream `openStream`/`next?`/`await` over loopback HTTP/1.1 and h2c
    observe one `onClientStart` with exact method/URL/protocol, hop and attempt
    header preparation at the peer, whole-body and source request increments,
    incremental response payload increments plus the await remainder counting
    every payload byte once, one `onAttempt` and one terminal
    `onClientComplete` with exact bytes, and no duplicate callbacks from
    repeated `await`/`streamId?`/`complete`.
  * `CT6`: stream `cancel`/`deadline` end a live handle once with
    `.failure .cancelled`/`.failure .deadline` and bytes up to that point, a
    later `await` or repeated signal appends no callbacks, normal completion
    emits one attempt and one lifecycle, and a delivery-started 503 blocks
    retries.
  * `CT7`: stream retries, redirect chains, blocked source/delivery redirects
    and an unrepresentable `Location` observe per-hop/per-attempt preparation,
    `onRetry` with policy delay, `onRedirect` kinds, attempt numbering
    restarting per hop, and exact retry/redirect counts and byte totals.
  * `CT8`: pooled `Client.openStream`/`OriginPool` sharing and
    `openStreamOn`/handle `*On` delegation each produce one span per request,
    pre-start refusals emit zero callbacks while a valid control is non-empty,
    and the observer is excluded from pool identity.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-telemetry-contract &&
    lake exe transport-leanin-client-telemetry-contract

  The check uses no external process, public network, wall-clock sleep or
  elapsed-time assertion; ordering is through in-process gates, join cells and
  peer observations.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.H2
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Telemetry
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

namespace ClientTelemetryContract

abbrev Push := LeanIn.Task.Item → BaseIO Unit
abbrev RunOutcome := Except (Http.Session.Failure TransportLeanin.Client.Error) Response

/-! ## Reporting and value helpers -/

def finishRow (row : String) (failures : List String) : IO Bool := do
  match failures with
  | [] => do
      IO.println s!"PASS {row}"
      (← IO.getStdout).flush
      pure true
  | _ => do
      IO.println s!"FAIL {row}: {String.intercalate "; " failures}"
      (← IO.getStdout).flush
      pure false

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String)) (actual : Array Header) : Bool :=
  headerPairs actual == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def responseEqual (a b : Response) : Bool :=
  a.version == b.version
    && a.status == b.status
    && headerPairs a.headers == headerPairs b.headers
    && bytesEqual a.body b.body
    && headerPairs a.trailers == headerPairs b.trailers

def describeBytes (bytes : ByteArray) : String :=
  if bytes.size <= 24 then
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
  else
    s!"<{bytes.size} octets>"

def describeResponse (response : Response) : String :=
  s!"version {response.version.major}.{response.version.minor.getD 0}, status {response.status.code}, headers {reprStr (headerPairs response.headers)}, body {describeBytes response.body}, trailers {reprStr (headerPairs response.trailers)}"

def describeOutcome : RunOutcome → String
  | .ok response => s!"ok({describeResponse response})"
  | .error failure => s!"error({reprStr failure})"

def describePayload (p : Http.Telemetry.PayloadObservation) : String :=
  let dir := match p.direction with
    | .request => "request"
    | .response => "response"
  s!"hop {p.hop} attempt {p.attempt} {dir} {p.bytes}"

def outcomeLabel : Http.Telemetry.Outcome → String
  | .response status => s!"response:{status.code}"
  | .failure kind => s!"failure:{reprStr kind}"

def describeAttemptObservation (a : Http.Telemetry.AttemptObservation) : String :=
  s!"hop {a.hop} attempt {a.attempt} outcome {outcomeLabel a.outcome} bytes request {a.bytes.requestBytes} response {a.bytes.responseBytes}"

def describeLifecycle (c : Http.Telemetry.ClientLifecycle) : String :=
  s!"{Http.Method.toString c.method} {c.url.render} outcome {outcomeLabel c.outcome} retries {c.retries} redirects {c.redirects} bytes request {c.bytes.requestBytes} response {c.bytes.responseBytes} duration {reprStr c.durationMs}"

def sameRunOutcome (a b : RunOutcome) : Bool :=
  match a, b with
  | .ok left, .ok right => responseEqual left right
  | .error left, .error right => left == right
  | _, _ => false

def redirectKindLabel : Http.Telemetry.RedirectKind → String
  | .followed => "followed"
  | .notFollowed => "notFollowed"
  | .hopLimit => "hopLimit"
  | .blocked => "blocked"
  | .unsupportedLocation => "unsupportedLocation"

def payloadDirectionLabel : Http.Telemetry.PayloadDirection → String
  | .request => "request"
  | .response => "response"

def expectOkResponse (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : RunOutcome) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if !bytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
  | .error failure => [s!"{label}: expected status {expectedStatus}, got error {reprStr failure}"]

def expectRunError (label : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String)
    (outcome : RunOutcome) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok response => [s!"{label}: expected {detail}, got ok({describeResponse response})"]

def isInvalidRetryBudget : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .invalidRetryBudget => true
  | _ => false

def isWrongDestination : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.wrongDestination _ _) => true
  | _ => false

def isUnresolvedDestination (expected : Url) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.unresolvedDestination actual) => actual == expected
  | _ => false

def isUnsupportedLocation (reference : String) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .unsupportedLocation actual => actual == reference
  | _ => false

def isTransportFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport _ => true
  | _ => false

/-! ## Join cells, signals, gates, readiness and failure accumulation -/

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def awaitJoinE {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (awaitJoinCell cell)

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : Push) : IO Unit := do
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

def Gate.resolve (gate : Gate) (push : Push) : IO Unit := do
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

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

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

/-! ## Check-owned in-process HTTP/1.1 loopback peer -/

structure ReplySpec where
  head : ByteArray
  body : ByteArray
  pieces : Array (ByteArray × Option Gate) := #[]
  gateBeforeHead : Option Gate := none
  gateBeforeBody : Option Gate := none
  closeAfter : Bool := false
  closeBeforeReply : Bool := false

def mkPiecesReply (statusLine : String) (headers : List (String × String))
    (pieces : Array (ByteArray × Option Gate)) : ReplySpec :=
  let total := pieces.foldl (fun acc (bytes, _) => acc + bytes.size) 0
  let headerText := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let head :=
    s!"HTTP/1.1 {statusLine}\r\n{headerText}Content-Length: {total}\r\nConnection: keep-alive\r\n\r\n"
  { head := head.toUTF8, body := ByteArray.empty, pieces := pieces }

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

structure PeerShared where
  handler : PeerRequest → IO ReplySpec
  clientPush : Push
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array PeerRequest)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option Push)

def PeerShared.recordFailure (shared : PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def PeerShared.recordRequest (shared : PeerShared)
    (req : PeerRequest) : IO Unit := do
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

def PeerShared.push (shared : PeerShared) : IO Push := do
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

partial def sendPiecesSafe (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (pieces : List (ByteArray × Option Gate)) : LeanIn.Task.EAsync IO.Error Bool := do
  match pieces with
  | [] => pure true
  | (bytes, gate?) :: rest => do
      match gate? with
      | some gate =>
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
          pure ()
      | none => pure ()
      let sent ← sendBytesSafe conn hooks bytes
      if !sent then pure false else sendPiecesSafe conn hooks rest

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
            else if !reply.pieces.isEmpty then do
                let piecesSent ← sendPiecesSafe conn hooks reply.pieces.toList
                if !piecesSent then
                  ioAsync (shared.recordClose connId)
                else if reply.closeAfter then
                  let _ ← try LeanIn.Runtime.Conn.shutdown conn hooks catch _ => pure ()
                  ioAsync (shared.recordClose connId)
                else
                  serveConnection shared connId conn hooks extra
            else do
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

def startPeer (clientPush : Push)
    (handler : PeerRequest → IO ReplySpec) : IO Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array PeerRequest)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option Push)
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

def withPeerFailures (clientPush : Push)
    (handler : PeerRequest → IO ReplySpec) (label : String)
    (body : Peer → IO (List String)) : IO (List String) := do
  let started : Except String Peer ←
    try pure (.ok (← startPeer clientPush handler))
    catch error => pure (.error (toString error))
  match started with
  | .error detail =>
      pure [s!"{label}: starting the check-owned HTTP/1.1 peer failed: {detail}"]
  | .ok peer => do
      let failures ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      pure (failures
        ++ (match stopOutcome with
            | .error error => [s!"{label}: the HTTP/1.1 peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"{label}: the HTTP/1.1 peer recorded a failure: {detail}"]
            | none => []))

def pathsOf (requests : Array PeerRequest) : List String :=
  requests.toList.map (fun request => request.path)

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

def peerHasHeader (req : PeerRequest) (name : String) : Bool :=
  !(peerHeaderValues req name).isEmpty

def h1RequestEqual (a b : PeerRequest) : Bool :=
  a.method == b.method && a.path == b.path
    && bytesEqual a.head b.head && bytesEqual a.body b.body

/-! ## Check-owned in-process h2c loopback peer -/

structure H2Request where
  connId : Nat
  streamId : UInt32
  method : String
  path : String
  headers : List (String × String)
  body : ByteArray

def h2RequestViewEqual (a b : H2Request) : Bool :=
  a.method == b.method && a.path == b.path
    && a.headers == b.headers && bytesEqual a.body b.body

structure H2Reply where
  status : String := "200"
  headers : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty
  bodyPieces : Array (ByteArray × Option Gate) := #[]
  trailers : Array (String × String) := #[]
  gateBeforeHead : Option Gate := none
  closeBeforeReply : Bool := false

abbrev H2Handler := H2Request → IO H2Reply

structure H2PeerShared where
  handler : H2Handler
  clientPush : Push
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array H2Request)
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option Push)

def H2PeerShared.recordFailure (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def H2PeerShared.recordRequest (shared : H2PeerShared)
    (request : H2Request) : IO Unit := do
  shared.requests.atomically do
    let current ← get
    set (current.push request)

def H2PeerShared.nextConnId (shared : H2PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H2PeerShared.push (shared : H2PeerShared) : IO Push := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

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

def h2DecodedFields? (frame : Http.H2.Codec.Frame) :
    Option (List (String × String)) :=
  match Http.H2.Codec.applicationPayload? frame with
  | .error _ => none
  | .ok block =>
      match Http.H2.Codec.Hpack.decodeHeaders
          (Http.H2.Codec.Bytes.Slice.ofByteArray block) 65536 with
      | .error _ => none
      | .ok (headers, _) =>
          some (headers.toList.map fun field =>
            (String.fromUTF8? field.name |>.getD "",
             String.fromUTF8? field.value |>.getD ""))

def h2Field? (fields : List (String × String)) (name : String) : Option String :=
  fields.findSome? fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def h2RequestOf (connId : Nat) (frame : Http.H2.Codec.Frame) :
    Option H2Request :=
  match h2DecodedFields? frame with
  | none => none
  | some fields =>
      match h2Field? fields ":method", h2Field? fields ":path" with
      | some method, some path =>
          some { connId := connId
                 streamId := frame.streamId
                 method := method
                 path := path
                 headers := fields
                 body := ByteArray.empty }
      | _, _ => none

def frameEndStream (frame : Http.H2.Codec.Frame) : Bool :=
  (frame.frameType == .data || frame.frameType == .headers)
    && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

structure H2ConnState where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  shared : H2PeerShared
  buf : IO.Ref ByteArray
  pending : IO.Ref (List H2Request)

def H2ConnState.sendBytes (ctx : H2ConnState) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
  pure ()

def H2ConnState.sendFrame (ctx : H2ConnState) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (IO.userError s!"h2 peer encode failed: {reprStr error}")
  | .ok bytes => ctx.sendBytes bytes

partial def H2ConnState.sendDataPieces (ctx : H2ConnState) (streamId : UInt32)
    (pieces : List (ByteArray × Option Gate)) (endAfter : Bool) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match pieces with
  | [] => pure ()
  | (bytes, gate?) :: rest =>
      match gate? with
      | some gate =>
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
          pure ()
      | none => pure ()
      let isLast := rest.isEmpty
      let flags :=
        if endAfter && isLast then Http.H2.Codec.Flags.endStream
        else Http.H2.Codec.Flags.none
      let _ ← ctx.sendFrame {
        frameType := .data
        flags := flags
        streamId := streamId
        payload := bytes }
      H2ConnState.sendDataPieces ctx streamId rest endAfter

def H2ConnState.sendReply (ctx : H2ConnState) (streamId : UInt32)
    (reply : H2Reply) : LeanIn.Task.EAsync IO.Error Unit := do
  match reply.gateBeforeHead with
  | some gate =>
      let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
      pure ()
  | none => pure ()
  let fields :=
    #[({ name := ":status".toUTF8, value := reply.status.toUTF8 } :
        Http.H2.Codec.Hpack.HeaderField)]
      ++ reply.headers.map fun (name, value) =>
        ({ name := name.toUTF8, value := value.toUTF8 } :
          Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let hasTrailers := !reply.trailers.isEmpty
  let hasBody := !reply.body.isEmpty || !reply.bodyPieces.isEmpty || hasTrailers
  let headFlags :=
    if hasBody then Http.H2.Codec.Flags.endHeaders
    else
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream
  let _ ← ctx.sendFrame {
    frameType := .headers
    flags := headFlags
    streamId := streamId
    payload := block }
  if !reply.bodyPieces.isEmpty then
    H2ConnState.sendDataPieces ctx streamId reply.bodyPieces.toList !hasTrailers
  else if !reply.body.isEmpty then
    let flags :=
      if hasTrailers then Http.H2.Codec.Flags.none
      else Http.H2.Codec.Flags.endStream
    let _ ← ctx.sendFrame {
      frameType := .data
      flags := flags
      streamId := streamId
      payload := reply.body }
  if hasTrailers then do
    let trailerFields := reply.trailers.map fun (name, value) =>
      ({ name := name.toUTF8, value := value.toUTF8 } :
        Http.H2.Codec.Hpack.HeaderField)
    let trailerBlock := (Http.H2.Codec.Hpack.encodeHeaderList trailerFields
        Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
    let _ ← ctx.sendFrame {
      frameType := .headers
      flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream
      streamId := streamId
      payload := trailerBlock }
  pure ()

def H2ConnState.handleRequest (ctx : H2ConnState) (req : H2Request) :
    LeanIn.Task.EAsync IO.Error Bool := do
  ioAsync (ctx.shared.recordRequest req)
  let reply ← ioAsync (ctx.shared.handler req)
  if reply.closeBeforeReply then
    ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
    pure false
  else do
    ctx.sendReply req.streamId reply
    pure true

partial def h2RecvMore (ctx : H2ConnState) : LeanIn.Task.EAsync IO.Error Bool := do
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
        ioAsync do
          let buffer ← ctx.buf.get
          ctx.buf.set (buffer ++ bytes)
        pure true

partial def h2ReadFrame? (ctx : H2ConnState) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync (ctx.buf.get)
  match Http.H2.Codec.decode buffer 0 Http.H2.Codec.defaultMaxFrameSize with
  | .ok (frame, consumed) =>
      ioAsync (ctx.buf.set (buffer.extract consumed buffer.size))
      pure (some frame)
  | .error .incompleteHeader =>
      let more ← h2RecvMore ctx
      if more then h2ReadFrame? ctx
      else if buffer.isEmpty then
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

partial def h2ReadAtLeast (ctx : H2ConnState) (count : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let buffer ← ioAsync (ctx.buf.get)
  if buffer.size >= count then
    pure true
  else
    let more ← h2RecvMore ctx
    if more then h2ReadAtLeast ctx count else pure false

partial def h2ReadPreface (ctx : H2ConnState) :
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

partial def h2FrameLoop (ctx : H2ConnState) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2ReadFrame? ctx with
  | none => pure ()
  | some frame =>
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
        match Http.H2.Codec.Settings.frame (#[] : Array Http.H2.Codec.Settings.Setting) with
        | .error error =>
            ioAsync (ctx.shared.recordFailure
              s!"h2 peer connection {ctx.connId}: invalid server settings: {reprStr error}")
            h2FrameLoop ctx
        | .ok serverSettings => do
            let _ ← ctx.sendFrame serverSettings
            let _ ← ctx.sendFrame Http.H2.Codec.Settings.ackFrame
            h2FrameLoop ctx
      else if frame.frameType == .ping
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
        let _ ← ctx.sendFrame {
          frameType := .ping
          flags := Http.H2.Codec.Flags.ack
          streamId := 0
          payload := frame.payload }
        h2FrameLoop ctx
      else if frame.frameType == .headers then
        match h2RequestOf ctx.connId frame with
        | none => h2FrameLoop ctx
        | some req =>
            if frameEndStream frame then do
              let keepGoing ← ctx.handleRequest req
              if keepGoing then h2FrameLoop ctx else pure ()
            else do
              ioAsync (ctx.pending.modify fun pending => req :: pending)
              h2FrameLoop ctx
      else if frame.frameType == .data then do
        let pending ← ioAsync (ctx.pending.get)
        match pending.find? (fun r => r.streamId == frame.streamId) with
        | none => h2FrameLoop ctx
        | some partialReq =>
            let updated := { partialReq with body := partialReq.body ++ frame.payload }
            let rest := pending.filter (fun r => r.streamId != frame.streamId)
            if frameEndStream frame then do
              ioAsync (ctx.pending.set rest)
              let keepGoing ← ctx.handleRequest updated
              if keepGoing then h2FrameLoop ctx else pure ()
            else do
              ioAsync (ctx.pending.set (updated :: rest))
              h2FrameLoop ctx
      else
        h2FrameLoop ctx

partial def h2ConnectionMain (shared : H2PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let pending ← ioAsync (IO.mkRef ([] : List H2Request))
    let ctx : H2ConnState :=
      { connId := connId, conn := conn, hooks := hooks, shared := shared,
        buf := buf, pending := pending }
    let enough ← h2ReadAtLeast ctx 4
    if !enough then
      pure ()
    else do
      let buffer ← ioAsync (ctx.buf.get)
      if buffer.extract 0 4 == "PRI ".toUTF8 then do
        let prefaceOk ← h2ReadPreface ctx
        if prefaceOk then
          h2FrameLoop ctx
        else
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
      else do
        ioAsync (shared.recordFailure
          s!"h2 peer connection {connId}: client did not send the h2c preface")
        ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
  catch error => do
    ioAsync (shared.recordFailure s!"h2 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())

partial def h2AcceptLoop (shared : H2PeerShared) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ← try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2ConnectionMain shared connId conn hooks)
      h2AcceptLoop shared listener hooks

def h2PeerProgram (shared : H2PeerShared) (stopCell : LeanIn.Task.Join Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn (h2AcceptLoop shared listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
      LeanIn.Task.MonadAwait.await acceptHandle
    catch _ => pure ()
  pure ()

def h2PeerThreadMain (ready : Ready) (shared : H2PeerShared)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor (h2PeerProgram shared stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h2 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h2 peer thread failed: {error}"

structure H2Peer where
  port : Nat
  shared : H2PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def startH2Peer (clientPush : Push) (handler : H2Handler) : IO H2Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array H2Request)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option Push)
  let shared : H2PeerShared :=
    { handler := handler
      clientPush := clientPush
      accepts := accepts
      requests := requests
      failure := failure
      ready := ready
      pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (h2PeerThreadMain ready shared stopCell) _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port =>
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell,
             thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned h2c peer failed to start: {detail}")

def H2Peer.acceptsCount (peer : H2Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H2Peer.requestsSnapshot (peer : H2Peer) : IO (Array H2Request) :=
  peer.shared.requests.atomically do pure (← get)

def H2Peer.failureText? (peer : H2Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H2Peer.stop (peer : H2Peer) : IO (Except IO.Error Unit) := do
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

def withH2PeerFailures (clientPush : Push) (handler : H2Handler) (label : String)
    (body : H2Peer → IO (List String)) : IO (List String) := do
  let started : Except String H2Peer ←
    try pure (.ok (← startH2Peer clientPush handler))
    catch error => pure (.error (toString error))
  match started with
  | .error detail =>
      pure [s!"{label}: starting the check-owned h2c peer failed: {detail}"]
  | .ok peer => do
      let failures ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      pure (failures
        ++ (match stopOutcome with
            | .error error => [s!"{label}: the h2c peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"{label}: the h2c peer recorded a failure: {detail}"]
            | none => []))

def h2HeaderValue? (req : H2Request) (name : String) : Option String :=
  h2Field? req.headers name

def h2HasHeader (req : H2Request) (name : String) : Bool :=
  (h2HeaderValue? req name).isSome

/-! ## Executor, controls, request and configuration helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def loopbackOrigin (port : Nat) : IO Http.Client.Origin := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin => pure origin

def makeStandaloneConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .negotiate)
    (retry : Http.Policy.Retry.Policy Nat := {})
    (redirectLimits : Http.Policy.Redirect.Limits := {})
    (maxBodyBytes : Nat := 4096)
    (telemetry : Http.Telemetry.Observer := {}) :
    IO TransportLeanin.Client.Standalone.Config := do
  let origin ← loopbackOrigin port
  pure {
    destination :=
      { origin := origin
        protocol := protocol
        retry := retry
        redirectLimits := redirectLimits
        maxBodyBytes := maxBodyBytes }
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000
    telemetry := telemetry }

def makeStandaloneConfigDefaultTelemetry (port : Nat)
    (protocol : Http.Protocol.Preference := .negotiate) :
    IO TransportLeanin.Client.Standalone.Config := do
  let origin ← loopbackOrigin port
  pure {
    destination :=
      { origin := origin
        protocol := protocol
        maxBodyBytes := 4096 }
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000 }

def makeClientConfig (protocol : Http.Protocol.Preference := .negotiate)
    (retry : Http.Policy.Retry.Policy Nat := {})
    (redirectLimits : Http.Policy.Redirect.Limits := {})
    (maxBodyBytes : Nat := 4096)
    (telemetry : Http.Telemetry.Observer := {})
    (pool : Option TransportLeanin.Client.OriginPool := none)
    (maxConnections : Nat := 1) (pendingLimit : Nat := 64) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol, recvChunkSize := 65536 }
    retry := retry
    redirectLimits := redirectLimits
    maxBodyBytes := maxBodyBytes
    maxConnections := maxConnections
    pendingLimit := pendingLimit
    drainDeadlineMs := 5000
    pool := pool
    telemetry := telemetry }

def makeClientConfigDefaultTelemetry (protocol : Http.Protocol.Preference := .negotiate) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol, recvChunkSize := 65536 }
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000 }

def mkHeaderIO (name value : String) : IO Header := do
  match Header.of? name value with
  | .ok header => pure header
  | .error error => throw (IO.userError s!"invalid header {name}: {reprStr error}")

def mkHeadersIO (pairs : List (String × String)) : IO (Array Header) := do
  pairs.toArray.mapM fun (name, value) => mkHeaderIO name value

def makeRequestIO (method : Method) (port : Nat) (path : String)
    (headers : List (String × String) := [])
    (body : ByteArray := ByteArray.empty)
    (bodySource : Option BodySource := none) : IO Request := do
  let hs ← mkHeadersIO headers
  pure { method := method
         url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
         headers := hs
         body := body
         bodySource := bodySource }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def runUnpinnedIO {α : Type} (push : Push) (action : IO α) :
    LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def countingBodySource (pieces : Array ByteArray) :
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
          match pieces[index]? with
          | some piece => pure (.piece piece)
          | none => pure .end } }
  pure (source, opens, pulls)

def runStandalone {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls)
    (config : TransportLeanin.Client.Standalone.Config) (request : Request) :
    LeanIn.Task.Async RunOutcome := do
  match ← TransportLeanin.Client.Standalone.new e config controls with
  | .error error => pure (.error (.transport error))
  | .ok standalone => do
      let outcome ← TransportLeanin.Client.Standalone.run standalone request
      let _ ← TransportLeanin.Client.Standalone.close standalone
      pure outcome

def runClientOnce {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) (push : Push)
    (config : TransportLeanin.Client.Config) (request : Request) :
    LeanIn.Task.Async RunOutcome := do
  match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
  | .error error => pure (.error (.transport error))
  | .ok client => do
      let outcome ← TransportLeanin.Client.Client.run client request
      let _ ← runUnpinnedIO push (TransportLeanin.Client.Client.close client)
      pure outcome

/-! ## Recording telemetry observer -/

structure HopRecord where
  ctx : Http.Telemetry.HopContext
  method : Method
  url : Url
  headers : List (String × String)
deriving Repr

structure AttemptPrepRecord where
  ctx : Http.Telemetry.AttemptContext
  method : Method
  url : Url
  headers : List (String × String)
deriving Repr

structure TelemetryLog where
  starts : Array Http.Telemetry.ClientStart := #[]
  hops : Array HopRecord := #[]
  attemptPreps : Array AttemptPrepRecord := #[]
  payloads : Array Http.Telemetry.PayloadObservation := #[]
  attempts : Array Http.Telemetry.AttemptObservation := #[]
  retries : Array Http.Telemetry.RetryObservation := #[]
  redirects : Array Http.Telemetry.RedirectObservation := #[]
  completes : Array Http.Telemetry.ClientLifecycle := #[]
  order : Array String := #[]

def TelemetryLog.isEmpty (log : TelemetryLog) : Bool :=
  log.starts.isEmpty && log.hops.isEmpty && log.attemptPreps.isEmpty
    && log.payloads.isEmpty && log.attempts.isEmpty && log.retries.isEmpty
    && log.redirects.isEmpty && log.completes.isEmpty && log.order.isEmpty

def recordingObserver (log : Std.Mutex TelemetryLog) (injectHeaders : Bool) :
    Http.Telemetry.Observer :=
  { prepareHop := fun ctx req => do
      log.atomically do
        let st ← get
        set { st with
              hops := st.hops.push
                { ctx := ctx, method := req.method, url := req.url,
                  headers := headerPairs req.headers }
              order := st.order.push s!"hop:{ctx.hop}" }
      if injectHeaders then
        pure #[← mkHeaderIO "x-hop" (toString ctx.hop)]
      else
        pure #[]
    prepareAttempt := fun ctx req => do
      log.atomically do
        let st ← get
        set { st with
              attemptPreps := st.attemptPreps.push
                { ctx := ctx, method := req.method, url := req.url,
                  headers := headerPairs req.headers }
              order := st.order.push s!"attemptPrep:{ctx.hop}:{ctx.attempt}" }
      if injectHeaders then
        pure #[← mkHeaderIO "x-attempt" (toString ctx.attempt),
              ← mkHeaderIO "x-trace" (toString ctx.attempt)]
      else
        pure #[]
    onClientStart := fun start => do
      log.atomically do
        let st ← get
        set { st with starts := st.starts.push start, order := st.order.push "start" }
    onPayload := fun payload => do
      log.atomically do
        let st ← get
        set { st with
              payloads := st.payloads.push payload
              order := st.order.push
                s!"payload:{payload.hop}:{payload.attempt}:{payloadDirectionLabel payload.direction}:{payload.bytes}" }
    onAttempt := fun attempt => do
      log.atomically do
        let st ← get
        set { st with
              attempts := st.attempts.push attempt
              order := st.order.push
                s!"attempt:{attempt.hop}:{attempt.attempt}:{outcomeLabel attempt.outcome}:{attempt.bytes.requestBytes}:{attempt.bytes.responseBytes}" }
    onRetry := fun retry => do
      log.atomically do
        let st ← get
        set { st with
              retries := st.retries.push retry
              order := st.order.push s!"retry:{retry.hop}:{retry.attempt}:{retry.delayMs}" }
    onRedirect := fun redirect => do
      log.atomically do
        let st ← get
        set { st with
              redirects := st.redirects.push redirect
              order := st.order.push
                s!"redirect:{redirect.hop}:{redirect.status.code}:{redirectKindLabel redirect.kind}" }
    onClientComplete := fun complete => do
      log.atomically do
        let st ← get
        set { st with
              completes := st.completes.push complete
              order := st.order.push "complete" } }

def snapshotLog (log : Std.Mutex TelemetryLog) : IO TelemetryLog :=
  log.atomically do pure (← get)

def resetLog (log : Std.Mutex TelemetryLog) : IO Unit :=
  log.atomically do set ({} : TelemetryLog)

instance : Inhabited HopRecord :=
  ⟨{ ctx := { hop := 0 }, method := .get, url := { host := "" }, headers := [] }⟩

instance : Inhabited AttemptPrepRecord :=
  ⟨{ ctx := { hop := 0, attempt := 0 }, method := .get,
     url := { host := "" }, headers := [] }⟩

instance : Inhabited Http.Telemetry.ClientStart :=
  ⟨{ method := .get, url := { host := "" }, protocol := none }⟩

instance : Inhabited Http.Telemetry.ClientLifecycle :=
  ⟨{ method := .get, url := { host := "" }, outcome := .failure .other,
     retries := 0, redirects := 0, bytes := {} }⟩

/-! ## Rows -/

def containsHeader (headers : List (String × String)) (name value : String) : Bool :=
  headers.any fun (fieldName, fieldValue) =>
    fieldName.toLower == name.toLower && fieldValue == value

def headerValuesOf (headers : List (String × String)) (name : String) : List String :=
  headers.filterMap fun (fieldName, fieldValue) =>
    if fieldName.toLower == name.toLower then some fieldValue else none

def hopRecordMatches (rec : HopRecord) (hop : Nat) (method : Method) (url : Url)
    (required : List (String × String)) : Bool :=
  rec.ctx.hop == hop && rec.method == method && rec.url == url
    && required.all (fun (name, value) => containsHeader rec.headers name value)

def attemptPrepMatches (rec : AttemptPrepRecord) (hop attempt : Nat)
    (method : Method) (url : Url) (required : List (String × String)) : Bool :=
  rec.ctx.hop == hop && rec.ctx.attempt == attempt
    && rec.method == method && rec.url == url
    && required.all (fun (name, value) => containsHeader rec.headers name value)

def lookupOutcome (arr : Array (String × RunOutcome)) (label : String) : Option RunOutcome :=
  match arr.find? (fun pair => pair.1 == label) with
  | some pair => some pair.2
  | none => none

def checkOutcome (failures : List String) (label : String)
    (arr : Array (String × RunOutcome)) (check : RunOutcome → List String) : List String :=
  match lookupOutcome arr label with
  | some out => failures ++ check out
  | none => failures ++ [s!"{label}: outcome was not recorded"]

def expectLifecycleResponse (label : String) (complete : Http.Telemetry.ClientLifecycle)
    (method : Method) (url : Url) (status : Nat) (retries redirects : Nat)
    (requestBytes responseBytes : Nat) : List String :=
  (if complete.method != method then
    [s!"{label}: expected lifecycle method {method.toString}, got {complete.method.toString}"]
   else [])
  ++ (if complete.url != url then
      [s!"{label}: expected lifecycle url {url.render}, got {complete.url.render}"]
     else [])
  ++ (if complete.outcome != .response { code := status } then
      [s!"{label}: expected lifecycle outcome response {status}, got {outcomeLabel complete.outcome}"]
     else [])
  ++ (if complete.retries != retries then
      [s!"{label}: expected lifecycle retries {retries}, got {complete.retries}"]
     else [])
  ++ (if complete.redirects != redirects then
      [s!"{label}: expected lifecycle redirects {redirects}, got {complete.redirects}"]
     else [])
  ++ (if complete.bytes.requestBytes != requestBytes || complete.bytes.responseBytes != responseBytes then
      [s!"{label}: expected lifecycle bytes request {requestBytes} response {responseBytes}, got request {complete.bytes.requestBytes} response {complete.bytes.responseBytes}"]
     else [])
  ++ (if complete.durationMs.isSome then
      [s!"{label}: expected lifecycle durationMs none, got {reprStr complete.durationMs}"]
     else [])

def expectLifecycleFailure (label : String) (complete : Http.Telemetry.ClientLifecycle)
    (method : Method) (url : Url) (kind : Http.Telemetry.FailureKind) (retries redirects : Nat)
    (requestBytes responseBytes : Nat) : List String :=
  (if complete.method != method then
    [s!"{label}: expected lifecycle method {method.toString}, got {complete.method.toString}"]
   else [])
  ++ (if complete.url != url then
      [s!"{label}: expected lifecycle url {url.render}, got {complete.url.render}"]
     else [])
  ++ (if complete.outcome != .failure kind then
      [s!"{label}: expected lifecycle outcome failure {reprStr kind}, got {outcomeLabel complete.outcome}"]
     else [])
  ++ (if complete.retries != retries then
      [s!"{label}: expected lifecycle retries {retries}, got {complete.retries}"]
     else [])
  ++ (if complete.redirects != redirects then
      [s!"{label}: expected lifecycle redirects {redirects}, got {complete.redirects}"]
     else [])
  ++ (if complete.bytes.requestBytes != requestBytes || complete.bytes.responseBytes != responseBytes then
      [s!"{label}: expected lifecycle bytes request {requestBytes} response {responseBytes}, got request {complete.bytes.requestBytes} response {complete.bytes.responseBytes}"]
     else [])

def expectAttempt (label : String) (attempt : Http.Telemetry.AttemptObservation)
    (hop index : Nat) (outcome : Http.Telemetry.Outcome)
    (requestBytes responseBytes : Nat) : List String :=
  (if attempt.hop != hop || attempt.attempt != index then
    [s!"{label}: expected attempt hop {hop} attempt {index}, got hop {attempt.hop} attempt {attempt.attempt}"]
   else [])
  ++ (if attempt.outcome != outcome then
      [s!"{label}: expected attempt outcome {outcomeLabel outcome}, got {outcomeLabel attempt.outcome}"]
     else [])
  ++ (if attempt.bytes.requestBytes != requestBytes || attempt.bytes.responseBytes != responseBytes then
      [s!"{label}: expected attempt bytes request {requestBytes} response {responseBytes}, got request {attempt.bytes.requestBytes} response {attempt.bytes.responseBytes}"]
     else [])

def runCT1 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/inert" => pure (mkReply "200 OK" [("x-peer", "inert")] "inert-body".toUTF8)
    | "/control" => pure (mkReply "200 OK" [("x-peer", "control")] "control-body".toUTF8)
    | _ => pure (mkReply "200 OK" [("x-peer", req.path)] req.path.toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT1-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let sDefault ← makeStandaloneConfigDefaultTelemetry port .http1
    let sEmpty ← makeStandaloneConfig port .http1 (telemetry := ({} : Http.Telemetry.Observer))
    let sInert ← makeStandaloneConfig port .http1 (telemetry := Http.Telemetry.Observer.inert)
    let cDefault := makeClientConfigDefaultTelemetry .http1
    let cEmpty := makeClientConfig .http1 (telemetry := ({} : Http.Telemetry.Observer))
    let cInert := makeClientConfig .http1 (telemetry := Http.Telemetry.Observer.inert)
    let reqInert ← makeRequestIO .get port "/inert" [("x-caller", "v")]
    let resultsRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let driver : LeanIn.Task.Async Unit := do
      let o1 ← runStandalone e controls sDefault reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-default", o1))
      let o2 ← runStandalone e controls sEmpty reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-empty", o2))
      let o3 ← runStandalone e controls sInert reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-inert", o3))
      let o4 ← runClientOnce e controls push cDefault reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-default", o4))
      let o5 ← runClientOnce e controls push cEmpty reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-empty", o5))
      let o6 ← runClientOnce e controls push cInert reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-inert", o6))
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let results ← resultsRef.get
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    match results.toList with
    | (_, baseline) :: rest =>
        if results.size != 6 then
          failures := failures ++ [s!"H1 expected 6 inert outcomes, got {results.size}"]
        for (label, out) in rest do
          if !sameRunOutcome baseline out then
            failures := failures ++
              [s!"H1 {label} differs from the inert default: {describeOutcome out} vs {describeOutcome baseline}"]
    | [] => failures := failures ++ ["H1 recorded no inert outcomes"]
    match reqs.toList with
    | first :: rest =>
        if reqs.size != 6 then
          failures := failures ++ [s!"H1 expected 6 peer requests, got {reqs.size}"]
        for req in rest do
          if !h1RequestEqual first req then
            failures := failures ++
              [s!"H1 peer request differs from the first: path {req.path}, head {reprStr (String.fromUTF8? req.head)}"]
        if peerHasHeader first "x-hop" || peerHasHeader first "x-attempt"
            || peerHasHeader first "x-trace" then
          failures := failures ++ ["H1 inert request carried a telemetry header"]
    | [] => failures := failures ++ ["H1 recorded no peer requests"]
    let log ← Std.Mutex.new ({} : TelemetryLog)
    let observer := recordingObserver log true
    let sRefuse ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 0 }) (telemetry := observer)
    let sControl ← makeStandaloneConfig port .http1 (telemetry := observer)
    let cRefuse := makeClientConfig .http1
      (retry := { maxAttempts := 0 }) (telemetry := observer)
    let cControl := makeClientConfig .http1 (telemetry := observer)
    let wrongReq : Request :=
      { method := .get
        url := { scheme := "https", host := "127.0.0.1", port := some port, path := "/wrong" } }
    let unresolvedReq : Request :=
      { method := .get
        url := { scheme := "ftp", host := "127.0.0.1", port := some port, path := "/unresolved" } }
    let observedRef ← IO.mkRef (#[] : Array (String × RunOutcome × TelemetryLog))
    let record (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit := do
      let snap ← LeanIn.Task.Async.ofIO (snapshotLog log)
      LeanIn.Task.Async.ofIO (observedRef.modify fun arr => arr.push (label, out, snap))
      LeanIn.Task.Async.ofIO (resetLog log)
    let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls2 ← freshControlsIO e2
    let push2 := LeanIn.Runtime.sharedPush e2
    let driver2 : LeanIn.Task.Async Unit := do
      let o1 ← runStandalone e2 controls2 sRefuse (getRequest port "/inert")
      record "standalone-maxAttempts-0" o1
      let o2 ← runStandalone e2 controls2 sRefuse wrongReq
      record "standalone-wrong-destination" o2
      let o3 ← runClientOnce e2 controls2 push2 cRefuse (getRequest port "/inert")
      record "client-maxAttempts-0" o3
      let o4 ← runStandalone e2 controls2 sControl (getRequest port "/control")
      record "standalone-control" o4
      let o5 ← runClientOnce e2 controls2 push2 cControl (getRequest port "/control")
      record "client-control" o5
      let o6 ← runClientOnce e2 controls2 push2 cControl unresolvedReq
      record "client-unresolved-destination" o6
    let _ ← LeanIn.Runtime.runCarriers e2 1 driver2
    let observed ← observedRef.get
    for (label, out, snap) in observed.toList do
      match label with
      | "standalone-maxAttempts-0" =>
          failures := failures ++
            expectRunError "CT1 H1 standalone maxAttempts-0" isInvalidRetryBudget
              ".invalidRetryBudget" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H1 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "standalone-wrong-destination" =>
          failures := failures ++
            expectRunError "CT1 H1 standalone wrong-destination" isWrongDestination
              ".transport (.wrongDestination _ _)" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H1 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "client-maxAttempts-0" =>
          failures := failures ++
            expectRunError "CT1 H1 client maxAttempts-0" isInvalidRetryBudget
              ".invalidRetryBudget" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H1 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "standalone-control" =>
          failures := failures ++
            expectOkResponse "CT1 H1 standalone control" 200 "control-body".toUTF8 out
          if snap.isEmpty then
            failures := failures ++
              ["CT1 H1 standalone control with a recording observer recorded no callbacks"]
          else if snap.starts.size != 1 || snap.completes.size != 1 then
            failures := failures ++
              [s!"CT1 H1 standalone control: expected 1 start and 1 complete, got {snap.starts.size}/{snap.completes.size}"]
      | "client-control" =>
          failures := failures ++
            expectOkResponse "CT1 H1 client control" 200 "control-body".toUTF8 out
          if snap.isEmpty then
            failures := failures ++
              ["CT1 H1 client control with a recording observer recorded no callbacks"]
          else if snap.starts.size != 1 || snap.completes.size != 1 then
            failures := failures ++
              [s!"CT1 H1 client control: expected 1 start and 1 complete, got {snap.starts.size}/{snap.completes.size}"]
      | "client-unresolved-destination" =>
          failures := failures ++
            expectRunError "CT1 H1 client unresolved-destination"
              (isUnresolvedDestination unresolvedReq.url)
              s!".transport (.unresolvedDestination {unresolvedReq.url.render})" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H1 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | _ => failures := failures ++ [s!"CT1 H1 unexpected observation label {label}"]
    pure failures
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/inert" =>
        pure { status := "200", headers := #[("x-peer", "inert")], body := "inert-body".toUTF8 }
    | "/control" =>
        pure { status := "200", headers := #[("x-peer", "control")], body := "control-body".toUTF8 }
    | _ => pure { status := "200", headers := #[("x-peer", req.path)], body := req.path.toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT1-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let sDefault ← makeStandaloneConfigDefaultTelemetry port .http2
    let sEmpty ← makeStandaloneConfig port .http2 (telemetry := ({} : Http.Telemetry.Observer))
    let sInert ← makeStandaloneConfig port .http2 (telemetry := Http.Telemetry.Observer.inert)
    let cDefault := makeClientConfigDefaultTelemetry .http2
    let cEmpty := makeClientConfig .http2 (telemetry := ({} : Http.Telemetry.Observer))
    let cInert := makeClientConfig .http2 (telemetry := Http.Telemetry.Observer.inert)
    let reqInert ← makeRequestIO .get port "/inert" [("x-caller", "v")]
    let resultsRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let driver : LeanIn.Task.Async Unit := do
      let o1 ← runStandalone e controls sDefault reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-default", o1))
      let o2 ← runStandalone e controls sEmpty reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-empty", o2))
      let o3 ← runStandalone e controls sInert reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("standalone-inert", o3))
      let o4 ← runClientOnce e controls push cDefault reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-default", o4))
      let o5 ← runClientOnce e controls push cEmpty reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-empty", o5))
      let o6 ← runClientOnce e controls push cInert reqInert
      LeanIn.Task.Async.ofIO (resultsRef.modify fun arr => arr.push ("client-inert", o6))
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let results ← resultsRef.get
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    match results.toList with
    | (_, baseline) :: rest =>
        if results.size != 6 then
          failures := failures ++ [s!"H2 expected 6 inert outcomes, got {results.size}"]
        for (label, out) in rest do
          if !sameRunOutcome baseline out then
            failures := failures ++
              [s!"H2 {label} differs from the inert default: {describeOutcome out} vs {describeOutcome baseline}"]
    | [] => failures := failures ++ ["H2 recorded no inert outcomes"]
    match reqs.toList with
    | first :: rest =>
        if reqs.size != 6 then
          failures := failures ++ [s!"H2 expected 6 peer requests, got {reqs.size}"]
        for req in rest do
          if !h2RequestViewEqual first req then
            failures := failures ++
              [s!"H2 peer request differs from the first: method {req.method} path {req.path} headers {reprStr req.headers} body {describeBytes req.body}"]
        if h2HasHeader first "x-hop" || h2HasHeader first "x-attempt"
            || h2HasHeader first "x-trace" then
          failures := failures ++ ["H2 inert request carried a telemetry header"]
    | [] => failures := failures ++ ["H2 recorded no peer requests"]
    let log ← Std.Mutex.new ({} : TelemetryLog)
    let observer := recordingObserver log true
    let sRefuse ← makeStandaloneConfig port .http2
      (retry := { maxAttempts := 0 }) (telemetry := observer)
    let sControl ← makeStandaloneConfig port .http2 (telemetry := observer)
    let cRefuse := makeClientConfig .http2
      (retry := { maxAttempts := 0 }) (telemetry := observer)
    let cControl := makeClientConfig .http2 (telemetry := observer)
    let wrongReq : Request :=
      { method := .get
        url := { scheme := "https", host := "127.0.0.1", port := some port, path := "/wrong" } }
    let unresolvedReq : Request :=
      { method := .get
        url := { scheme := "ftp", host := "127.0.0.1", port := some port, path := "/unresolved" } }
    let observedRef ← IO.mkRef (#[] : Array (String × RunOutcome × TelemetryLog))
    let record (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit := do
      let snap ← LeanIn.Task.Async.ofIO (snapshotLog log)
      LeanIn.Task.Async.ofIO (observedRef.modify fun arr => arr.push (label, out, snap))
      LeanIn.Task.Async.ofIO (resetLog log)
    let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls2 ← freshControlsIO e2
    let push2 := LeanIn.Runtime.sharedPush e2
    let driver2 : LeanIn.Task.Async Unit := do
      let o1 ← runStandalone e2 controls2 sRefuse (getRequest port "/inert")
      record "standalone-maxAttempts-0" o1
      let o2 ← runStandalone e2 controls2 sRefuse wrongReq
      record "standalone-wrong-destination" o2
      let o3 ← runClientOnce e2 controls2 push2 cRefuse (getRequest port "/inert")
      record "client-maxAttempts-0" o3
      let o4 ← runStandalone e2 controls2 sControl (getRequest port "/control")
      record "standalone-control" o4
      let o5 ← runClientOnce e2 controls2 push2 cControl (getRequest port "/control")
      record "client-control" o5
      let o6 ← runClientOnce e2 controls2 push2 cControl unresolvedReq
      record "client-unresolved-destination" o6
    let _ ← LeanIn.Runtime.runCarriers e2 1 driver2
    let observed ← observedRef.get
    for (label, out, snap) in observed.toList do
      match label with
      | "standalone-maxAttempts-0" =>
          failures := failures ++
            expectRunError "CT1 H2 standalone maxAttempts-0" isInvalidRetryBudget
              ".invalidRetryBudget" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H2 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "standalone-wrong-destination" =>
          failures := failures ++
            expectRunError "CT1 H2 standalone wrong-destination" isWrongDestination
              ".transport (.wrongDestination _ _)" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H2 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "client-maxAttempts-0" =>
          failures := failures ++
            expectRunError "CT1 H2 client maxAttempts-0" isInvalidRetryBudget
              ".invalidRetryBudget" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H2 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | "standalone-control" =>
          failures := failures ++
            expectOkResponse "CT1 H2 standalone control" 200 "control-body".toUTF8 out
          if snap.isEmpty then
            failures := failures ++
              ["CT1 H2 standalone control with a recording observer recorded no callbacks"]
          else
            let protoOk := match snap.starts.toList with
              | [start] => start.protocol == some Http.Protocol.Selected.http2
              | _ => false
            if !protoOk || snap.starts.size != 1 || snap.completes.size != 1 then
              failures := failures ++
                [s!"CT1 H2 standalone control: expected 1 start with protocol http2 and 1 complete, got starts {snap.starts.size} completes {snap.completes.size}"]
      | "client-control" =>
          failures := failures ++
            expectOkResponse "CT1 H2 client control" 200 "control-body".toUTF8 out
          if snap.isEmpty then
            failures := failures ++
              ["CT1 H2 client control with a recording observer recorded no callbacks"]
          else if snap.starts.size != 1 || snap.completes.size != 1 then
            failures := failures ++
              [s!"CT1 H2 client control: expected 1 start and 1 complete, got {snap.starts.size}/{snap.completes.size}"]
      | "client-unresolved-destination" =>
          failures := failures ++
            expectRunError "CT1 H2 client unresolved-destination"
              (isUnresolvedDestination unresolvedReq.url)
              s!".transport (.unresolvedDestination {unresolvedReq.url.render})" out
          if !snap.isEmpty then
            failures := failures ++
              [s!"CT1 H2 {label}: expected no callbacks, got order {reprStr snap.order.toList}"]
      | _ => failures := failures ++ [s!"CT1 H2 unexpected observation label {label}"]
    pure failures
  finishRow "CT1" (f1 ++ f2)

def runCT2 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/post" => pure (mkReply "200 OK" [("x-peer", "/post")] "resp-body".toUTF8)
    | "/empty" => pure (mkReply "200 OK" [] ByteArray.empty)
    | "/runon" => pure (mkReply "200 OK" [("x-peer", "/runon")] "runon-body".toUTF8)
    | "/runon-client" =>
        pure (mkReply "200 OK" [("x-peer", "/runon-client")] "client-runon".toUTF8)
    | "/pool-h1/a" => pure (mkReply "200 OK" [("x-peer", "a")] "A".toUTF8)
    | "/pool-h1/b" => pure (mkReply "201 Created" [("x-peer", "b")] "B".toUTF8)
    | _ => pure (mkReply "200 OK" [("x-peer", req.path)] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT2-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let execPush := LeanIn.Runtime.sharedPush e
    let logA ← Std.Mutex.new ({} : TelemetryLog)
    let obsA := recordingObserver logA true
    let cfgA ← makeStandaloneConfig port .http1 (telemetry := obsA)
    let reqA ← makeRequestIO .post port "/post"
      [("x-trace", "caller"), ("x-caller", "yes")] "post-body".toUTF8
    let logB ← Std.Mutex.new ({} : TelemetryLog)
    let obsB := recordingObserver logB true
    let cfgB ← makeStandaloneConfig port .http1 (telemetry := obsB)
    let reqB ← makeRequestIO .post port "/empty" [("x-caller", "yes")] "abc".toUTF8
    let logC ← Std.Mutex.new ({} : TelemetryLog)
    let obsC := recordingObserver logC true
    let cfgC ← makeStandaloneConfig port .http1 (telemetry := obsC)
    let reqC ← makeRequestIO .get port "/runon" []
    let logG ← Std.Mutex.new ({} : TelemetryLog)
    let obsG := recordingObserver logG true
    let cfgG := makeClientConfig .http1 (telemetry := obsG)
    let reqG ← makeRequestIO .get port "/runon-client" []
    let pool ← TransportLeanin.Client.OriginPool.new e controls
    let logE ← Std.Mutex.new ({} : TelemetryLog)
    let obsE := recordingObserver logE true
    let cfgE := makeClientConfig .http1 (telemetry := obsE) (pool := some pool)
      (maxConnections := 1) (pendingLimit := 64)
    let reqEA ← makeRequestIO .get port "/pool-h1/a" []
    let reqEB ← makeRequestIO .get port "/pool-h1/b" []
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let closeErrorsRef ← IO.mkRef (#[] : Array String)
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oA ← runStandalone e controls cfgA reqA
      push "H1-standalone" oA
      let oB ← runStandalone e controls cfgB reqB
      push "H1-empty" oB
      match ← TransportLeanin.Client.Standalone.new e cfgC controls with
      | .error error =>
          push "H1-runOn" (.error (.transport error))
      | .ok standalone => do
          let oC ← TransportLeanin.Client.Standalone.runOn standalone 0 reqC
          let _ ← TransportLeanin.Client.Standalone.close standalone
          push "H1-runOn" oC
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgG controls) with
      | .error error =>
          push "H1-client-runOn" (.error (.transport error))
      | .ok client => do
          let oG ← TransportLeanin.Client.Client.runOn client 0 reqG
          push "H1-client-runOn" oG
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error =>
              LeanIn.Task.Async.ofIO (closeErrorsRef.modify fun arr => arr.push s!"Client.close returned {reprStr error}")
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgE controls) with
      | .error error => do
          push "H1-pool-a" (.error (.transport error))
          push "H1-pool-b" (.error (.transport error))
      | .ok client => do
          let tA ← LeanIn.Task.Async.spawn (TransportLeanin.Client.Client.run client reqEA)
          let tB ← LeanIn.Task.Async.spawn (TransportLeanin.Client.Client.run client reqEB)
          let oEA ← LeanIn.Task.Async.await tA
          let oEB ← LeanIn.Task.Async.await tB
          push "H1-pool-a" oEA
          push "H1-pool-b" oEB
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error =>
              LeanIn.Task.Async.ofIO (closeErrorsRef.modify fun arr => arr.push s!"Client.close returned {reprStr error}")
      let _ ← runUnpinnedIO execPush (TransportLeanin.Client.OriginPool.close pool)
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let closeErrors ← closeErrorsRef.get
    let snapA ← snapshotLog logA
    let snapB ← snapshotLog logB
    let snapC ← snapshotLog logC
    let snapG ← snapshotLog logG
    let snapE ← snapshotLog logE
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := closeErrors.toList
    failures := checkOutcome failures "H1-standalone"
      outcomes (expectOkResponse "CT2 H1 standalone" 200 "resp-body".toUTF8)
    -- Scenario A span assertions.
    let expectedStartA : Http.Telemetry.ClientStart :=
      { method := .post, url := reqA.url, protocol := some Http.Protocol.Selected.http1 }
    if snapA.starts != #[expectedStartA] then
      failures := failures ++
        [s!"CT2 H1 standalone: expected starts [{reprStr expectedStartA}], got {reprStr snapA.starts.toList}"]
    if snapA.hops.size != 1 ||
        !hopRecordMatches snapA.hops[0]! 0 .post reqA.url
          [("x-trace", "caller"), ("x-caller", "yes")] then
      failures := failures ++
        [s!"CT2 H1 standalone: expected one hop 0 post on the caller base request, got {reprStr (snapA.hops.toList.map (fun h => (h.ctx.hop, h.method.toString, h.url.render, h.headers)))}"]
    if snapA.attemptPreps.size != 1 ||
        !attemptPrepMatches snapA.attemptPreps[0]! 0 1 .post reqA.url
          [("x-hop", "0"), ("x-trace", "caller"), ("x-caller", "yes")] then
      failures := failures ++
        [s!"CT2 H1 standalone: expected one prepareAttempt (0,1) receiving the hop-prepared request, got {reprStr (snapA.attemptPreps.toList.map (fun h => (h.ctx.hop, h.ctx.attempt, h.method.toString, h.headers)))}"]
    let expectedPayloadsA : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 9 },
      { hop := 0, attempt := 1, direction := .response, bytes := 9 }]
    if snapA.payloads != expectedPayloadsA then
      failures := failures ++
        [s!"CT2 H1 standalone: expected payloads {reprStr (expectedPayloadsA.toList.map describePayload)}, got {reprStr (snapA.payloads.toList.map describePayload)}"]
    let expectedAttemptsA : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 9, responseBytes := 9 } }]
    if snapA.attempts != expectedAttemptsA then
      failures := failures ++
        [s!"CT2 H1 standalone: expected attempt {reprStr (expectedAttemptsA.toList.map describeAttemptObservation)}, got {reprStr (snapA.attempts.toList.map describeAttemptObservation)}"]
    let expectedCompleteA : Http.Telemetry.ClientLifecycle :=
      { method := .post, url := reqA.url, outcome := .response { code := 200 },
        retries := 0, redirects := 0,
        bytes := { requestBytes := 9, responseBytes := 9 } }
    if snapA.completes != #[expectedCompleteA] then
      failures := failures ++
        [s!"CT2 H1 standalone: expected lifecycle {reprStr (describeLifecycle expectedCompleteA)}, got {reprStr (snapA.completes.toList.map describeLifecycle)}"]
    let expectedOrderA := ["start", "hop:0", "attemptPrep:0:1",
      s!"payload:0:1:request:9", s!"payload:0:1:response:9",
      "attempt:0:1:response:200:9:9", "complete"]
    if snapA.order.toList != expectedOrderA then
      failures := failures ++
        [s!"CT2 H1 standalone: expected callback order {reprStr expectedOrderA}, got {reprStr snapA.order.toList}"]
    match reqs.toList.find? (fun req => req.path == "/post") with
    | none => failures := failures ++ ["CT2 H1 standalone: peer recorded no /post request"]
    | some req => do
        let mut checks : List String := []
        if req.method != "POST" then checks := checks ++ [s!"method {req.method}"]
        if peerHeader? req "x-hop" != some "0" then
          checks := checks ++ [s!"x-hop {reprStr (peerHeader? req "x-hop")}"]
        if peerHeader? req "x-attempt" != some "1" then
          checks := checks ++ [s!"x-attempt {reprStr (peerHeader? req "x-attempt")}"]
        if peerHeader? req "x-trace" != some "1" then
          checks := checks ++ [s!"x-trace {reprStr (peerHeader? req "x-trace")}"]
        if peerHeader? req "x-caller" != some "yes" then
          checks := checks ++ [s!"x-caller {reprStr (peerHeader? req "x-caller")}"]
        if !bytesEqual "post-body".toUTF8 req.body then
          checks := checks ++ [s!"body {describeBytes req.body}"]
        if !checks.isEmpty then
          failures := failures ++ [s!"CT2 H1 standalone: peer request {String.intercalate ", " checks}"]
    -- Scenario B zero-length response.
    failures := checkOutcome failures "H1-empty"
      outcomes (expectOkResponse "CT2 H1 empty" 200 ByteArray.empty)
    let expectedPayloadsB : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 }]
    if snapB.payloads != expectedPayloadsB then
      failures := failures ++
        [s!"CT2 H1 empty: expected payloads {reprStr (expectedPayloadsB.toList.map describePayload)}, got {reprStr (snapB.payloads.toList.map describePayload)}"]
    let expectedAttemptsB : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 3, responseBytes := 0 } }]
    if snapB.attempts != expectedAttemptsB then
      failures := failures ++
        [s!"CT2 H1 empty: expected attempt {reprStr (expectedAttemptsB.toList.map describeAttemptObservation)}, got {reprStr (snapB.attempts.toList.map describeAttemptObservation)}"]
    if snapB.completes.size != 1 ||
        !(expectLifecycleResponse "CT2 H1 empty" snapB.completes[0]! .post reqB.url 200 0 0 3 0).isEmpty then
      failures := failures ++
        [s!"CT2 H1 empty: expected one lifecycle for the empty response with bytes request 3 response 0, got {reprStr (snapB.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/empty") with
    | none => failures := failures ++ ["CT2 H1 empty: peer recorded no /empty request"]
    | some req =>
        if !bytesEqual "abc".toUTF8 req.body then
          failures := failures ++
            [s!"CT2 H1 empty: peer request body {describeBytes req.body}, expected abc"]
    -- Scenario C runOn single span.
    failures := checkOutcome failures "H1-runOn"
      outcomes (expectOkResponse "CT2 H1 runOn" 200 "runon-body".toUTF8)
    if snapC.starts.size != 1 || snapC.completes.size != 1
        || snapC.attempts.size != 1 || snapC.hops.size != 1
        || snapC.attemptPreps.size != 1 then
      failures := failures ++
        [s!"CT2 H1 runOn: expected one span, got starts {snapC.starts.size} hops {snapC.hops.size} attemptPreps {snapC.attemptPreps.size} attempts {snapC.attempts.size} completes {snapC.completes.size}"]
    else do
        let start := snapC.starts[0]!
        if start.method != .get || start.url != reqC.url
            || start.protocol != some Http.Protocol.Selected.http1 then
          failures := failures ++
            [s!"CT2 H1 runOn: start mismatch {reprStr start}"]
        failures := failures ++
          expectLifecycleResponse "CT2 H1 runOn" snapC.completes[0]! .get reqC.url 200 0 0 0 10
    match reqs.toList.find? (fun req => req.path == "/runon") with
    | none => failures := failures ++ ["CT2 H1 runOn: peer recorded no /runon request"]
    | some req =>
        if peerHeader? req "x-hop" != some "0"
            || peerHeader? req "x-attempt" != some "1" then
          failures := failures ++
            [s!"CT2 H1 runOn: peer headers x-hop {reprStr (peerHeader? req "x-hop")} x-attempt {reprStr (peerHeader? req "x-attempt")}"]
    -- Client.runOn single-span delegation.
    failures := checkOutcome failures "H1-client-runOn"
      outcomes (expectOkResponse "CT2 H1 client runOn" 200 "client-runon".toUTF8)
    if snapG.starts.size != 1 || snapG.completes.size != 1
        || snapG.attempts.size != 1 || snapG.hops.size != 1
        || snapG.attemptPreps.size != 1 then
      failures := failures ++
        [s!"CT2 H1 client runOn: expected one span, got starts {snapG.starts.size} hops {snapG.hops.size} attemptPreps {snapG.attemptPreps.size} attempts {snapG.attempts.size} completes {snapG.completes.size}"]
    else do
        let start := snapG.starts[0]!
        if start.method != .get || start.url != reqG.url
            || start.protocol != some Http.Protocol.Selected.http1 then
          failures := failures ++
            [s!"CT2 H1 client runOn: start mismatch {reprStr start}"]
        failures := failures ++
          expectLifecycleResponse "CT2 H1 client runOn" snapG.completes[0]! .get reqG.url 200 0 0 0 12
    match reqs.toList.find? (fun req => req.path == "/runon-client") with
    | none => failures := failures ++ ["CT2 H1 client runOn: peer recorded no /runon-client request"]
    | some req =>
        if peerHeader? req "x-hop" != some "0"
            || peerHeader? req "x-attempt" != some "1" then
          failures := failures ++
            [s!"CT2 H1 client runOn: peer headers x-hop {reprStr (peerHeader? req "x-hop")} x-attempt {reprStr (peerHeader? req "x-attempt")}"]
    -- Scenario E pooled concurrent HTTP/1.1 requests on one connection.
    failures := checkOutcome failures "H1-pool-a"
      outcomes (expectOkResponse "CT2 H1 pool a" 200 "A".toUTF8)
    failures := checkOutcome failures "H1-pool-b"
      outcomes (expectOkResponse "CT2 H1 pool b" 201 "B".toUTF8)
    let completedFor (url : Url) : List Http.Telemetry.ClientLifecycle :=
      snapE.completes.toList.filter fun complete => complete.url == url
    for (label, url, status, body) in
        [("CT2 H1 pool a", reqEA.url, 200, "A"), ("CT2 H1 pool b", reqEB.url, 201, "B")] do
      match completedFor url with
      | [complete] =>
          failures := failures ++
            expectLifecycleResponse label complete .get url status 0 0 0 body.length
      | other =>
          failures := failures ++
            [s!"{label}: expected one lifecycle for {url.render}, got {other.length}"]
    if snapE.payloads.toList.length != 2
        || !snapE.payloads.toList.all (fun p =>
            p.hop == 0 && p.attempt == 1 && p.direction == .response && p.bytes == 1) then
      failures := failures ++
        [s!"CT2 H1 pool: expected two response increments of 1 byte, got {reprStr (snapE.payloads.toList.map describePayload)}"]
    if snapE.attempts.toList.length != 2
        || !snapE.attempts.toList.all (fun a =>
            a.hop == 0 && a.attempt == 1 && a.bytes.requestBytes == 0
              && a.bytes.responseBytes == 1
              && (a.outcome == .response { code := 200 }
                  || a.outcome == .response { code := 201 })) then
      failures := failures ++
        [s!"CT2 H1 pool: expected two attempt records for status 200 and 201, got {reprStr (snapE.attempts.toList.map describeAttemptObservation)}"]
    if !snapE.attempts.toList.any (fun a => a.outcome == .response { code := 200 })
        || !snapE.attempts.toList.any (fun a => a.outcome == .response { code := 201 }) then
      failures := failures ++
        ["CT2 H1 pool: attempt outcomes did not include both statuses 200 and 201"]
    if snapE.starts.size != 2 || snapE.hops.size != 2
        || snapE.attemptPreps.size != 2 || snapE.retries.size != 0
        || snapE.redirects.size != 0 then
      failures := failures ++
        [s!"CT2 H1 pool: expected 2 starts/hops/attemptPreps and 0 retries/redirects, got {snapE.starts.size}/{snapE.hops.size}/{snapE.attemptPreps.size}/{snapE.retries.size}/{snapE.redirects.size}"]
    let startsBoundE :=
      snapE.starts.toList.length == 2
        && snapE.starts.toList.all (fun start =>
            start.method == .get
              && start.protocol == some Http.Protocol.Selected.http1
              && (start.url == reqEA.url || start.url == reqEB.url))
        && snapE.starts.toList.any (fun start => start.url == reqEA.url)
        && snapE.starts.toList.any (fun start => start.url == reqEB.url)
    if !startsBoundE then
      failures := failures ++
        [s!"CT2 H1 pool: starts not bound to both pooled URLs with method get and protocol http1: {reprStr (snapE.starts.toList.map (fun s => (s.method.toString, s.url.render, reprStr s.protocol)))}"]
    let hopsBoundE :=
      snapE.hops.toList.length == 2
        && snapE.hops.toList.all (fun hop =>
            hop.ctx.hop == 0 && hop.method == .get
              && (hop.url == reqEA.url || hop.url == reqEB.url))
        && snapE.hops.toList.any (fun hop => hop.url == reqEA.url)
        && snapE.hops.toList.any (fun hop => hop.url == reqEB.url)
    if !hopsBoundE then
      failures := failures ++
        [s!"CT2 H1 pool: hop records not bound to both pooled URLs at hop 0 with method get: {reprStr (snapE.hops.toList.map (fun h => (h.ctx.hop, h.method.toString, h.url.render)))}"]
    let prepsBoundE :=
      snapE.attemptPreps.toList.length == 2
        && snapE.attemptPreps.toList.all (fun prep =>
            prep.ctx.hop == 0 && prep.ctx.attempt == 1 && prep.method == .get
              && (prep.url == reqEA.url || prep.url == reqEB.url))
        && snapE.attemptPreps.toList.any (fun prep => prep.url == reqEA.url)
        && snapE.attemptPreps.toList.any (fun prep => prep.url == reqEB.url)
    if !prepsBoundE then
      failures := failures ++
        [s!"CT2 H1 pool: attempt-prep records not bound to both pooled URLs at (0,1) with method get: {reprStr (snapE.attemptPreps.toList.map (fun p => (p.ctx.hop, p.ctx.attempt, p.method.toString, p.url.render)))}"]
    let poolReqs := reqs.toList.filter fun req =>
      req.path == "/pool-h1/a" || req.path == "/pool-h1/b"
    match poolReqs with
    | [ra, rb] =>
        if ra.connId != rb.connId then
          failures := failures ++
            [s!"CT2 H1 pool: expected both requests on one connection, got {ra.connId} and {rb.connId}"]
        if (pathsOf reqs).length != 6 then
          failures := failures ++
            [s!"CT2 H1 pool: expected 6 total peer requests, got {pathsOf reqs}"]
    | other =>
        failures := failures ++
          [s!"CT2 H1 pool: expected two pooled peer requests, got {other.length}"]
    pure failures
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2post" =>
        pure { status := "200", headers := #[("x-peer", "/h2post")], body := "h2-resp".toUTF8 }
    | "/pool-h2/a" =>
        pure { status := "200", headers := #[("x-peer", "a")], body := "HA".toUTF8 }
    | "/pool-h2/b" =>
        pure { status := "201", headers := #[("x-peer", "b")], body := "HB".toUTF8 }
    | _ => pure { status := "200", headers := #[("x-peer", req.path)], body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT2-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let execPush := LeanIn.Runtime.sharedPush e
    let logD ← Std.Mutex.new ({} : TelemetryLog)
    let obsD := recordingObserver logD true
    let cfgD ← makeStandaloneConfig port .http2 (telemetry := obsD)
    let reqD ← makeRequestIO .post port "/h2post"
      [("x-trace", "caller"), ("x-caller", "yes")] "h2-post".toUTF8
    let pool ← TransportLeanin.Client.OriginPool.new e controls
    let logF ← Std.Mutex.new ({} : TelemetryLog)
    let obsF := recordingObserver logF true
    let cfgF := makeClientConfig .http2 (telemetry := obsF) (pool := some pool)
      (maxConnections := 1) (pendingLimit := 64)
    let reqFA ← makeRequestIO .get port "/pool-h2/a" []
    let reqFB ← makeRequestIO .get port "/pool-h2/b" []
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let closeErrorsRef ← IO.mkRef (#[] : Array String)
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oD ← runStandalone e controls cfgD reqD
      push "H2-standalone" oD
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgF controls) with
      | .error error => do
          push "H2-pool-a" (.error (.transport error))
          push "H2-pool-b" (.error (.transport error))
      | .ok client => do
          let tA ← LeanIn.Task.Async.spawn (TransportLeanin.Client.Client.run client reqFA)
          let tB ← LeanIn.Task.Async.spawn (TransportLeanin.Client.Client.run client reqFB)
          let oFA ← LeanIn.Task.Async.await tA
          let oFB ← LeanIn.Task.Async.await tB
          push "H2-pool-a" oFA
          push "H2-pool-b" oFB
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error =>
              LeanIn.Task.Async.ofIO (closeErrorsRef.modify fun arr => arr.push s!"Client.close returned {reprStr error}")
      let _ ← runUnpinnedIO execPush (TransportLeanin.Client.OriginPool.close pool)
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let closeErrors ← closeErrorsRef.get
    let snapD ← snapshotLog logD
    let snapF ← snapshotLog logF
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := closeErrors.toList
    failures := checkOutcome failures "H2-standalone"
      outcomes (expectOkResponse "CT2 H2 standalone" 200 "h2-resp".toUTF8)
    let expectedStartD : Http.Telemetry.ClientStart :=
      { method := .post, url := reqD.url, protocol := some Http.Protocol.Selected.http2 }
    if snapD.starts != #[expectedStartD] then
      failures := failures ++
        [s!"CT2 H2 standalone: expected starts [{reprStr expectedStartD}], got {reprStr snapD.starts.toList}"]
    if snapD.hops.size != 1 ||
        !hopRecordMatches snapD.hops[0]! 0 .post reqD.url
          [("x-trace", "caller"), ("x-caller", "yes")] then
      failures := failures ++
        ["CT2 H2 standalone: expected one hop 0 post on the caller base request"]
    if snapD.attemptPreps.size != 1 ||
        !attemptPrepMatches snapD.attemptPreps[0]! 0 1 .post reqD.url
          [("x-hop", "0"), ("x-trace", "caller"), ("x-caller", "yes")] then
      failures := failures ++
        ["CT2 H2 standalone: expected one prepareAttempt (0,1) receiving the hop-prepared request"]
    let expectedPayloadsD : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 7 },
      { hop := 0, attempt := 1, direction := .response, bytes := 7 }]
    if snapD.payloads != expectedPayloadsD then
      failures := failures ++
        [s!"CT2 H2 standalone: expected payloads {reprStr (expectedPayloadsD.toList.map describePayload)}, got {reprStr (snapD.payloads.toList.map describePayload)}"]
    let expectedAttemptsD : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 7, responseBytes := 7 } }]
    if snapD.attempts != expectedAttemptsD then
      failures := failures ++
        [s!"CT2 H2 standalone: expected attempt bytes request 7 response 7, got {reprStr (snapD.attempts.toList.map describeAttemptObservation)}"]
    if snapD.completes.size != 1 ||
        !(expectLifecycleResponse "CT2 H2 standalone" snapD.completes[0]! .post reqD.url 200 0 0 7 7).isEmpty then
      failures := failures ++
        [s!"CT2 H2 standalone: lifecycle mismatch {reprStr (snapD.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h2post") with
    | none => failures := failures ++ ["CT2 H2 standalone: peer recorded no /h2post request"]
    | some req => do
        let mut checks : List String := []
        if req.method != "POST" then checks := checks ++ [s!"method {req.method}"]
        if h2HeaderValue? req "x-hop" != some "0" then
          checks := checks ++ [s!"x-hop {reprStr (h2HeaderValue? req "x-hop")}"]
        if h2HeaderValue? req "x-attempt" != some "1" then
          checks := checks ++ [s!"x-attempt {reprStr (h2HeaderValue? req "x-attempt")}"]
        if h2HeaderValue? req "x-trace" != some "1" then
          checks := checks ++ [s!"x-trace {reprStr (h2HeaderValue? req "x-trace")}"]
        if h2HeaderValue? req "x-caller" != some "yes" then
          checks := checks ++ [s!"x-caller {reprStr (h2HeaderValue? req "x-caller")}"]
        if !bytesEqual "h2-post".toUTF8 req.body then
          checks := checks ++ [s!"body {describeBytes req.body}"]
        if !checks.isEmpty then
          failures := failures ++ [s!"CT2 H2 standalone: peer request {String.intercalate ", " checks}"]
    failures := checkOutcome failures "H2-pool-a"
      outcomes (expectOkResponse "CT2 H2 pool a" 200 "HA".toUTF8)
    failures := checkOutcome failures "H2-pool-b"
      outcomes (expectOkResponse "CT2 H2 pool b" 201 "HB".toUTF8)
    let completedFor (url : Url) : List Http.Telemetry.ClientLifecycle :=
      snapF.completes.toList.filter fun complete => complete.url == url
    for (label, url, status, bytes) in
        [("CT2 H2 pool a", reqFA.url, 200, 2), ("CT2 H2 pool b", reqFB.url, 201, 2)] do
      match completedFor url with
      | [complete] =>
          failures := failures ++
            expectLifecycleResponse label complete .get url status 0 0 0 bytes
      | other =>
          failures := failures ++
            [s!"{label}: expected one lifecycle for {url.render}, got {other.length}"]
    if snapF.payloads.toList.length != 2
        || !snapF.payloads.toList.all (fun p =>
            p.hop == 0 && p.attempt == 1 && p.direction == .response && p.bytes == 2) then
      failures := failures ++
        [s!"CT2 H2 pool: expected two response increments of 2 bytes, got {reprStr (snapF.payloads.toList.map describePayload)}"]
    if snapF.attempts.toList.length != 2
        || !snapF.attempts.toList.all (fun a =>
            a.hop == 0 && a.attempt == 1 && a.bytes.requestBytes == 0
              && a.bytes.responseBytes == 2
              && (a.outcome == .response { code := 200 }
                  || a.outcome == .response { code := 201 })) then
      failures := failures ++
        [s!"CT2 H2 pool: expected two attempt records for status 200 and 201, got {reprStr (snapF.attempts.toList.map describeAttemptObservation)}"]
    if !snapF.attempts.toList.any (fun a => a.outcome == .response { code := 200 })
        || !snapF.attempts.toList.any (fun a => a.outcome == .response { code := 201 }) then
      failures := failures ++
        ["CT2 H2 pool: attempt outcomes did not include both statuses 200 and 201"]
    if snapF.starts.size != 2 || snapF.hops.size != 2
        || snapF.attemptPreps.size != 2 || snapF.retries.size != 0
        || snapF.redirects.size != 0 then
      failures := failures ++
        [s!"CT2 H2 pool: expected 2 starts/hops/attemptPreps and 0 retries/redirects, got {snapF.starts.size}/{snapF.hops.size}/{snapF.attemptPreps.size}/{snapF.retries.size}/{snapF.redirects.size}"]
    let startsBoundF :=
      snapF.starts.toList.length == 2
        && snapF.starts.toList.all (fun start =>
            start.method == .get
              && start.protocol == some Http.Protocol.Selected.http2
              && (start.url == reqFA.url || start.url == reqFB.url))
        && snapF.starts.toList.any (fun start => start.url == reqFA.url)
        && snapF.starts.toList.any (fun start => start.url == reqFB.url)
    if !startsBoundF then
      failures := failures ++
        [s!"CT2 H2 pool: starts not bound to both pooled URLs with method get and protocol http2: {reprStr (snapF.starts.toList.map (fun s => (s.method.toString, s.url.render, reprStr s.protocol)))}"]
    let hopsBoundF :=
      snapF.hops.toList.length == 2
        && snapF.hops.toList.all (fun hop =>
            hop.ctx.hop == 0 && hop.method == .get
              && (hop.url == reqFA.url || hop.url == reqFB.url))
        && snapF.hops.toList.any (fun hop => hop.url == reqFA.url)
        && snapF.hops.toList.any (fun hop => hop.url == reqFB.url)
    if !hopsBoundF then
      failures := failures ++
        [s!"CT2 H2 pool: hop records not bound to both pooled URLs at hop 0 with method get: {reprStr (snapF.hops.toList.map (fun h => (h.ctx.hop, h.method.toString, h.url.render)))}"]
    let prepsBoundF :=
      snapF.attemptPreps.toList.length == 2
        && snapF.attemptPreps.toList.all (fun prep =>
            prep.ctx.hop == 0 && prep.ctx.attempt == 1 && prep.method == .get
              && (prep.url == reqFA.url || prep.url == reqFB.url))
        && snapF.attemptPreps.toList.any (fun prep => prep.url == reqFA.url)
        && snapF.attemptPreps.toList.any (fun prep => prep.url == reqFB.url)
    if !prepsBoundF then
      failures := failures ++
        [s!"CT2 H2 pool: attempt-prep records not bound to both pooled URLs at (0,1) with method get: {reprStr (snapF.attemptPreps.toList.map (fun p => (p.ctx.hop, p.ctx.attempt, p.method.toString, p.url.render)))}"]
    let poolReqs := reqs.toList.filter fun req =>
      req.path == "/pool-h2/a" || req.path == "/pool-h2/b"
    match poolReqs with
    | [ra, rb] =>
        if ra.connId != rb.connId then
          failures := failures ++
            [s!"CT2 H2 pool: expected both requests on one connection, got {ra.connId} and {rb.connId}"]
        for req in [ra, rb] do
          if h2HeaderValue? req "x-hop" != some "0"
              || h2HeaderValue? req "x-attempt" != some "1" then
            failures := failures ++
              [s!"CT2 H2 pool: request {req.path} missing injected headers"]
    | other =>
        failures := failures ++
          [s!"CT2 H2 pool: expected two pooled peer requests, got {other.length}"]
    pure failures
  finishRow "CT2" (f1 ++ f2)

def runCT3 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let retryCount ← IO.mkRef (0 : Nat)
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/retry-fail" => do
        let count ← retryCount.get
        retryCount.set (count + 1)
        if count == 0 then
          let base := mkReply "200 OK" [] "ok".toUTF8
          pure { base with closeBeforeReply := true }
        else
          pure (mkReply "200 OK" [("x-peer", "/retry-fail")] "ok".toUTF8)
    | "/start" => pure (mkReply "302 Found" [("Location", "/final")] "move".toUTF8)
    | "/final" => pure (mkReply "200 OK" [("x-peer", "/final")] "final".toUTF8)
    | "/hop0" => pure (mkReply "302 Found" [("Location", "/hop1")] "m0".toUTF8)
    | "/hop1" => pure (mkReply "302 Found" [("Location", "/hop2")] "m1".toUTF8)
    | "/hop2" => pure (mkReply "200 OK" [] "never".toUTF8)
    | "/unsupported" => pure (mkReply "302 Found" [("Location", "http://")] "bad".toUTF8)
    | _ => pure (mkReply "200 OK" [("x-peer", req.path)] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT3-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let logR ← Std.Mutex.new ({} : TelemetryLog)
    let obsR := recordingObserver logR true
    let cfgR ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 2, initialDelayMs := 17 }) (telemetry := obsR)
    let reqR ← makeRequestIO .get port "/retry-fail" []
    let logRed ← Std.Mutex.new ({} : TelemetryLog)
    let obsRed := recordingObserver logRed true
    let cfgRed ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 1 }) (telemetry := obsRed)
    let reqRed ← makeRequestIO .post port "/start" [("x-caller", "a")] "x".toUTF8
    let logH ← Std.Mutex.new ({} : TelemetryLog)
    let obsH := recordingObserver logH true
    let cfgH ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 1 })
      (redirectLimits := { maxRedirects := 1 }) (telemetry := obsH)
    let reqH ← makeRequestIO .get port "/hop0" []
    let logU ← Std.Mutex.new ({} : TelemetryLog)
    let obsU := recordingObserver logU true
    let cfgU ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 1 }) (telemetry := obsU)
    let reqU ← makeRequestIO .get port "/unsupported" []
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oR ← runStandalone e controls cfgR reqR
      push "H1-retry" oR
      let oRed ← runStandalone e controls cfgRed reqRed
      push "H1-redirect" oRed
      let oH ← runStandalone e controls cfgH reqH
      push "H1-hopLimit" oH
      let oU ← runStandalone e controls cfgU reqU
      push "H1-unsupported" oU
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let snapR ← snapshotLog logR
    let snapRed ← snapshotLog logRed
    let snapH ← snapshotLog logH
    let snapU ← snapshotLog logU
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    -- Retry scenario.
    failures := checkOutcome failures "H1-retry"
      outcomes (expectOkResponse "CT3 H1 retry" 200 "ok".toUTF8)
    let expectedStartR : Http.Telemetry.ClientStart :=
      { method := .get, url := reqR.url, protocol := some Http.Protocol.Selected.http1 }
    if snapR.starts != #[expectedStartR] then
      failures := failures ++ ["CT3 H1 retry: start mismatch"]
    if snapR.hops.size != 1 || !hopRecordMatches snapR.hops[0]! 0 .get reqR.url [] then
      failures := failures ++ ["CT3 H1 retry: expected one hop 0 on the original request"]
    if snapR.attemptPreps.size != 2 ||
        !attemptPrepMatches snapR.attemptPreps[0]! 0 1 .get reqR.url [("x-hop", "0")] ||
        !attemptPrepMatches snapR.attemptPreps[1]! 0 2 .get reqR.url [("x-hop", "0")] then
      failures := failures ++ ["CT3 H1 retry: expected prepareAttempt (0,1) then (0,2) on the hop-prepared request"]
    let expectedPayloadsR : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 2, direction := .response, bytes := 2 }]
    if snapR.payloads != expectedPayloadsR then
      failures := failures ++
        [s!"CT3 H1 retry: payloads mismatch {reprStr (snapR.payloads.toList.map describePayload)}"]
    let expectedAttemptsR : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .failure .transport,
        bytes := { requestBytes := 0, responseBytes := 0 } },
      { hop := 0, attempt := 2, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 2 } }]
    if snapR.attempts != expectedAttemptsR then
      failures := failures ++
        [s!"CT3 H1 retry: attempts mismatch {reprStr (snapR.attempts.toList.map describeAttemptObservation)}"]
    let expectedRetriesR : Array Http.Telemetry.RetryObservation := #[
      { hop := 0, attempt := 1, delayMs := 17, outcome := .failure .transport }]
    if snapR.retries != expectedRetriesR then
      failures := failures ++
        [s!"CT3 H1 retry: retry observations mismatch {reprStr snapR.retries.toList}"]
    if !snapR.redirects.isEmpty then
      failures := failures ++ ["CT3 H1 retry: unexpected redirect observation"]
    if snapR.completes.size != 1 ||
        !(expectLifecycleResponse "CT3 H1 retry" snapR.completes[0]! .get reqR.url 200 1 0 0 2).isEmpty then
      failures := failures ++
        [s!"CT3 H1 retry: lifecycle mismatch {reprStr (snapR.completes.toList.map describeLifecycle)}"]
    let expectedOrderR := ["start", "hop:0", "attemptPrep:0:1",
      s!"attempt:0:1:{outcomeLabel (.failure .transport)}:0:0",
      "retry:0:1:17", "attemptPrep:0:2",
      "payload:0:2:response:2",
      s!"attempt:0:2:{outcomeLabel (.response { code := 200 })}:0:2", "complete"]
    if snapR.order.toList != expectedOrderR then
      failures := failures ++
        [s!"CT3 H1 retry: callback order mismatch {reprStr snapR.order.toList}"]
    let retryReqs := reqs.toList.filter fun req => req.path == "/retry-fail"
    match retryReqs with
    | [first, second] =>
        if first.connId == second.connId then
          failures := failures ++ ["CT3 H1 retry: expected the closed first attempt and the replay on distinct connections"]
        if peerHeader? first "x-hop" != some "0" || peerHeader? first "x-attempt" != some "1"
            || peerHeader? first "x-trace" != some "1" then
          failures := failures ++
            [s!"CT3 H1 retry: first attempt headers x-hop {reprStr (peerHeader? first "x-hop")} x-attempt {reprStr (peerHeader? first "x-attempt")} x-trace {reprStr (peerHeader? first "x-trace")}"]
        if peerHeader? second "x-hop" != some "0" || peerHeader? second "x-attempt" != some "2"
            || peerHeader? second "x-trace" != some "2" then
          failures := failures ++
            [s!"CT3 H1 retry: second attempt headers x-hop {reprStr (peerHeader? second "x-hop")} x-attempt {reprStr (peerHeader? second "x-attempt")} x-trace {reprStr (peerHeader? second "x-trace")}"]
    | other =>
        failures := failures ++
          [s!"CT3 H1 retry: expected two peer requests, got {other.length}"]
    -- Redirect scenario.
    failures := checkOutcome failures "H1-redirect"
      outcomes (expectOkResponse "CT3 H1 redirect" 200 "final".toUTF8)
    let finalUrl : Url :=
      { scheme := "http", host := "127.0.0.1", port := some port, path := "/final" }
    let expectedStartRed : Http.Telemetry.ClientStart :=
      { method := .post, url := reqRed.url, protocol := some Http.Protocol.Selected.http1 }
    if snapRed.starts != #[expectedStartRed] then
      failures := failures ++ ["CT3 H1 redirect: start mismatch"]
    if snapRed.hops.size != 2 ||
        !hopRecordMatches snapRed.hops[0]! 0 .post reqRed.url [("x-caller", "a")] ||
        !hopRecordMatches snapRed.hops[1]! 1 .get finalUrl [("x-caller", "a")] then
      failures := failures ++
        [s!"CT3 H1 redirect: hop records mismatch {reprStr (snapRed.hops.toList.map (fun h => (h.ctx.hop, h.method.toString, h.url.render, h.headers)))}"]
    if snapRed.attemptPreps.size != 2 ||
        !attemptPrepMatches snapRed.attemptPreps[0]! 0 1 .post reqRed.url
          [("x-hop", "0"), ("x-caller", "a")] ||
        !attemptPrepMatches snapRed.attemptPreps[1]! 1 1 .get finalUrl
          [("x-hop", "1"), ("x-caller", "a")] then
      failures := failures ++
        [s!"CT3 H1 redirect: prepareAttempt records mismatch {reprStr (snapRed.attemptPreps.toList.map (fun h => (h.ctx.hop, h.ctx.attempt, h.method.toString, h.url.render, h.headers)))}"]
    let expectedPayloadsRed : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 1 },
      { hop := 0, attempt := 1, direction := .response, bytes := 4 },
      { hop := 1, attempt := 1, direction := .response, bytes := 5 }]
    if snapRed.payloads != expectedPayloadsRed then
      failures := failures ++
        [s!"CT3 H1 redirect: payloads mismatch {reprStr (snapRed.payloads.toList.map describePayload)}"]
    let expectedAttemptsRed : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 1, responseBytes := 4 } },
      { hop := 1, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 5 } }]
    if snapRed.attempts != expectedAttemptsRed then
      failures := failures ++
        [s!"CT3 H1 redirect: attempts mismatch {reprStr (snapRed.attempts.toList.map describeAttemptObservation)}"]
    let expectedRedirectsRed : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .followed }]
    if snapRed.redirects != expectedRedirectsRed then
      failures := failures ++
        [s!"CT3 H1 redirect: redirect observations mismatch {reprStr snapRed.redirects.toList}"]
    if !snapRed.retries.isEmpty then
      failures := failures ++ ["CT3 H1 redirect: unexpected retry observation"]
    if snapRed.completes.size != 1 ||
        !(expectLifecycleResponse "CT3 H1 redirect" snapRed.completes[0]! .post reqRed.url 200 0 1 1 9).isEmpty then
      failures := failures ++
        [s!"CT3 H1 redirect: lifecycle mismatch {reprStr (snapRed.completes.toList.map describeLifecycle)}"]
    let startReq? := reqs.toList.find? (fun req => req.path == "/start")
    let finalReq? := reqs.toList.find? (fun req => req.path == "/final")
    match startReq?, finalReq? with
    | some startReq, some finalReq => do
        if startReq.method != "POST" || !bytesEqual "x".toUTF8 startReq.body
            || peerHeader? startReq "x-hop" != some "0"
            || peerHeader? startReq "x-attempt" != some "1"
            || peerHeader? startReq "x-trace" != some "1" then
          failures := failures ++
            [s!"CT3 H1 redirect: /start request mismatch method {startReq.method} body {describeBytes startReq.body} x-hop {reprStr (peerHeader? startReq "x-hop")} x-attempt {reprStr (peerHeader? startReq "x-attempt")} x-trace {reprStr (peerHeader? startReq "x-trace")}"]
        if finalReq.method != "GET" || !finalReq.body.isEmpty
            || peerHeader? finalReq "x-hop" != some "1"
            || peerHeader? finalReq "x-attempt" != some "1"
            || peerHeader? finalReq "x-trace" != some "1" then
          failures := failures ++
            [s!"CT3 H1 redirect: /final request mismatch method {finalReq.method} body {describeBytes finalReq.body} x-hop {reprStr (peerHeader? finalReq "x-hop")} x-attempt {reprStr (peerHeader? finalReq "x-attempt")} x-trace {reprStr (peerHeader? finalReq "x-trace")}"]
    | _, _ =>
        failures := failures ++ ["CT3 H1 redirect: peer did not record both /start and /final requests"]
    -- Hop-limit scenario.
    failures := checkOutcome failures "H1-hopLimit"
      outcomes (expectOkResponse "CT3 H1 hopLimit" 302 "m1".toUTF8)
    let expectedRedirectsH : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .followed },
      { hop := 1, status := { code := 302 }, kind := .hopLimit }]
    if snapH.redirects != expectedRedirectsH then
      failures := failures ++
        [s!"CT3 H1 hopLimit: redirect observations mismatch {reprStr snapH.redirects.toList}"]
    if snapH.hops.size != 2 || snapH.attemptPreps.size != 2 then
      failures := failures ++
        [s!"CT3 H1 hopLimit: expected two hops and two attempt preparations, got {snapH.hops.size}/{snapH.attemptPreps.size}"]
    let expectedPayloadsH : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 1, attempt := 1, direction := .response, bytes := 2 }]
    if snapH.payloads != expectedPayloadsH then
      failures := failures ++
        [s!"CT3 H1 hopLimit: payloads mismatch {reprStr (snapH.payloads.toList.map describePayload)}"]
    let expectedAttemptsH : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 2 } },
      { hop := 1, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 2 } }]
    if snapH.attempts != expectedAttemptsH then
      failures := failures ++
        [s!"CT3 H1 hopLimit: attempts mismatch {reprStr (snapH.attempts.toList.map describeAttemptObservation)}"]
    if snapH.completes.size != 1 ||
        !(expectLifecycleResponse "CT3 H1 hopLimit" snapH.completes[0]! .get reqH.url 302 0 1 0 4).isEmpty then
      failures := failures ++
        [s!"CT3 H1 hopLimit: lifecycle mismatch {reprStr (snapH.completes.toList.map describeLifecycle)}"]
    let hopPaths := (pathsOf reqs).filter (fun path =>
      path == "/hop0" || path == "/hop1" || path == "/hop2")
    if hopPaths != ["/hop0", "/hop1"] then
      failures := failures ++
        [s!"CT3 H1 hopLimit: expected peer paths [/hop0, /hop1], got {hopPaths}"]
    -- Unsupported Location scenario.
    failures := checkOutcome failures "H1-unsupported"
      outcomes (expectRunError "CT3 H1 unsupported" (isUnsupportedLocation "http://")
        ".unsupportedLocation \"http://\"" )
    let expectedRedirectsU : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .unsupportedLocation }]
    if snapU.redirects != expectedRedirectsU then
      failures := failures ++
        [s!"CT3 H1 unsupported: redirect observations mismatch {reprStr snapU.redirects.toList}"]
    if snapU.hops.size != 1 then
      failures := failures ++ ["CT3 H1 unsupported: expected one hop"]
    let expectedAttemptsU : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 3 } }]
    if snapU.attempts != expectedAttemptsU then
      failures := failures ++
        [s!"CT3 H1 unsupported: attempts mismatch {reprStr (snapU.attempts.toList.map describeAttemptObservation)}"]
    if snapU.completes.size != 1 ||
        !(expectLifecycleFailure "CT3 H1 unsupported" snapU.completes[0]! .get reqU.url
          .unsupportedLocation 0 0 0 3).isEmpty then
      failures := failures ++
        [s!"CT3 H1 unsupported: lifecycle mismatch {reprStr (snapU.completes.toList.map describeLifecycle)}"]
    let unsupportedReqs := reqs.toList.filter fun req => req.path == "/unsupported"
    if unsupportedReqs.length != 1 then
      failures := failures ++
        [s!"CT3 H1 unsupported: expected one /unsupported peer request, got {unsupportedReqs.length}"]
    pure failures
  let h2RetryCount ← IO.mkRef (0 : Nat)
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2retry" => do
        let count ← h2RetryCount.get
        h2RetryCount.set (count + 1)
        if count == 0 then
          pure { status := "503", body := "retry".toUTF8 }
        else
          pure { status := "200", body := "ok".toUTF8 }
    | "/h2start" =>
        pure { status := "302", headers := #[("Location", "/h2final")], body := "mh2".toUTF8 }
    | "/h2final" =>
        pure { status := "200", headers := #[("x-peer", "/h2final")], body := "h2final".toUTF8 }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT3-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let logHR ← Std.Mutex.new ({} : TelemetryLog)
    let obsHR := recordingObserver logHR true
    let cfgHR ← makeStandaloneConfig port .http2
      (retry := { maxAttempts := 2, initialDelayMs := 17, retryableCodes := [503] })
      (telemetry := obsHR)
    let reqHR ← makeRequestIO .get port "/h2retry" []
    let logHRed ← Std.Mutex.new ({} : TelemetryLog)
    let obsHRed := recordingObserver logHRed true
    let cfgHRed ← makeStandaloneConfig port .http2
      (retry := { maxAttempts := 1 }) (telemetry := obsHRed)
    let reqHRed ← makeRequestIO .get port "/h2start" []
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oHR ← runStandalone e controls cfgHR reqHR
      push "H2-retry" oHR
      let oHRed ← runStandalone e controls cfgHRed reqHRed
      push "H2-redirect" oHRed
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let snapHR ← snapshotLog logHR
    let snapHRed ← snapshotLog logHRed
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    failures := checkOutcome failures "H2-retry"
      outcomes (expectOkResponse "CT3 H2 retry" 200 "ok".toUTF8)
    let expectedStartHR : Http.Telemetry.ClientStart :=
      { method := .get, url := reqHR.url, protocol := some Http.Protocol.Selected.http2 }
    if snapHR.starts != #[expectedStartHR] then
      failures := failures ++ ["CT3 H2 retry: start mismatch"]
    if snapHR.hops.size != 1 || !hopRecordMatches snapHR.hops[0]! 0 .get reqHR.url [] then
      failures := failures ++ ["CT3 H2 retry: expected one hop 0"]
    if snapHR.attemptPreps.size != 2 ||
        !attemptPrepMatches snapHR.attemptPreps[0]! 0 1 .get reqHR.url [("x-hop", "0")] ||
        !attemptPrepMatches snapHR.attemptPreps[1]! 0 2 .get reqHR.url [("x-hop", "0")] then
      failures := failures ++ ["CT3 H2 retry: prepareAttempt records mismatch"]
    let expectedPayloadsHR : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 5 },
      { hop := 0, attempt := 2, direction := .response, bytes := 2 }]
    if snapHR.payloads != expectedPayloadsHR then
      failures := failures ++
        [s!"CT3 H2 retry: payloads mismatch {reprStr (snapHR.payloads.toList.map describePayload)}"]
    let expectedAttemptsHR : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 503 },
        bytes := { requestBytes := 0, responseBytes := 5 } },
      { hop := 0, attempt := 2, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 2 } }]
    if snapHR.attempts != expectedAttemptsHR then
      failures := failures ++
        [s!"CT3 H2 retry: attempts mismatch {reprStr (snapHR.attempts.toList.map describeAttemptObservation)}"]
    let expectedRetriesHR : Array Http.Telemetry.RetryObservation := #[
      { hop := 0, attempt := 1, delayMs := 17, outcome := .response { code := 503 } }]
    if snapHR.retries != expectedRetriesHR then
      failures := failures ++
        [s!"CT3 H2 retry: retry observations mismatch {reprStr snapHR.retries.toList}"]
    if snapHR.completes.size != 1 ||
        !(expectLifecycleResponse "CT3 H2 retry" snapHR.completes[0]! .get reqHR.url 200 1 0 0 7).isEmpty then
      failures := failures ++
        [s!"CT3 H2 retry: lifecycle mismatch {reprStr (snapHR.completes.toList.map describeLifecycle)}"]
    let retryReqs := reqs.toList.filter fun req => req.path == "/h2retry"
    match retryReqs with
    | [first, second] =>
        if h2HeaderValue? first "x-hop" != some "0"
            || h2HeaderValue? first "x-attempt" != some "1"
            || h2HeaderValue? first "x-trace" != some "1" then
          failures := failures ++ ["CT3 H2 retry: first attempt injected headers mismatch"]
        if h2HeaderValue? second "x-hop" != some "0"
            || h2HeaderValue? second "x-attempt" != some "2"
            || h2HeaderValue? second "x-trace" != some "2" then
          failures := failures ++ ["CT3 H2 retry: second attempt injected headers mismatch"]
    | other =>
        failures := failures ++
          [s!"CT3 H2 retry: expected two peer requests, got {other.length}"]
    failures := checkOutcome failures "H2-redirect"
      outcomes (expectOkResponse "CT3 H2 redirect" 200 "h2final".toUTF8)
    let h2FinalUrl : Url :=
      { scheme := "http", host := "127.0.0.1", port := some port, path := "/h2final" }
    if snapHRed.hops.size != 2 ||
        !hopRecordMatches snapHRed.hops[0]! 0 .get reqHRed.url [] ||
        !hopRecordMatches snapHRed.hops[1]! 1 .get h2FinalUrl [] then
      failures := failures ++
        [s!"CT3 H2 redirect: hop records mismatch {reprStr (snapHRed.hops.toList.map (fun h => (h.ctx.hop, h.method.toString, h.url.render)))}"]
    if snapHRed.attemptPreps.size != 2 ||
        !attemptPrepMatches snapHRed.attemptPreps[0]! 0 1 .get reqHRed.url [("x-hop", "0")] ||
        !attemptPrepMatches snapHRed.attemptPreps[1]! 1 1 .get h2FinalUrl [("x-hop", "1")] then
      failures := failures ++ ["CT3 H2 redirect: prepareAttempt records mismatch"]
    let expectedPayloadsHRed : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 3 },
      { hop := 1, attempt := 1, direction := .response, bytes := 7 }]
    if snapHRed.payloads != expectedPayloadsHRed then
      failures := failures ++
        [s!"CT3 H2 redirect: payloads mismatch {reprStr (snapHRed.payloads.toList.map describePayload)}"]
    let expectedAttemptsHRed : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 3 } },
      { hop := 1, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 7 } }]
    if snapHRed.attempts != expectedAttemptsHRed then
      failures := failures ++
        [s!"CT3 H2 redirect: attempts mismatch {reprStr (snapHRed.attempts.toList.map describeAttemptObservation)}"]
    let expectedRedirectsHRed : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .followed }]
    if snapHRed.redirects != expectedRedirectsHRed then
      failures := failures ++
        [s!"CT3 H2 redirect: redirect observations mismatch {reprStr snapHRed.redirects.toList}"]
    if snapHRed.completes.size != 1 ||
        !(expectLifecycleResponse "CT3 H2 redirect" snapHRed.completes[0]! .get reqHRed.url 200 0 1 0 10).isEmpty then
      failures := failures ++
        [s!"CT3 H2 redirect: lifecycle mismatch {reprStr (snapHRed.completes.toList.map describeLifecycle)}"]
    let startReq? := reqs.toList.find? (fun req => req.path == "/h2start")
    let finalReq? := reqs.toList.find? (fun req => req.path == "/h2final")
    match startReq?, finalReq? with
    | some startReq, some finalReq => do
        if h2HeaderValue? startReq "x-hop" != some "0"
            || h2HeaderValue? startReq "x-attempt" != some "1"
            || h2HeaderValue? startReq "x-trace" != some "1" then
          failures := failures ++ ["CT3 H2 redirect: /h2start injected headers mismatch"]
        if h2HeaderValue? finalReq "x-hop" != some "1"
            || h2HeaderValue? finalReq "x-attempt" != some "1"
            || h2HeaderValue? finalReq "x-trace" != some "1" then
          failures := failures ++ ["CT3 H2 redirect: /h2final injected headers mismatch"]
    | _, _ => failures := failures ++ ["CT3 H2 redirect: peer did not record both /h2start and /h2final"]
    pure failures
  finishRow "CT3" (f1 ++ f2)

def runCT4 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/whole" =>
        pure (mkReply "200 OK" [("x-peer", "whole")] "response-456".toUTF8)
    | "/source" =>
        pure (mkReply "200 OK" [("x-peer", "source")] "src-resp".toUTF8)
    | "/blocked-source" =>
        pure (mkReply "307 Temporary Redirect" [("Location", "/blocked-target")] "stop".toUTF8)
    | "/blocked-target" =>
        pure (mkReply "200 OK" [("x-peer", "blocked-target")] "target".toUTF8)
    | "/fail" =>
        let base := mkReply "200 OK" [] "never".toUTF8
        pure { base with closeBeforeReply := true }
    | _ => pure (mkReply "200 OK" [("x-peer", req.path)] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT4-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let logW ← Std.Mutex.new ({} : TelemetryLog)
    let obsW := recordingObserver logW false
    let cfgW ← makeStandaloneConfig port .http1 (telemetry := obsW)
    let reqW ← makeRequestIO .post port "/whole" [("x-caller", "yes")] "whole-body-123".toUTF8
    let logS ← Std.Mutex.new ({} : TelemetryLog)
    let obsS := recordingObserver logS false
    let cfgS ← makeStandaloneConfig port .http1 (telemetry := obsS)
    let (sourceS, opensS, pullsS) ← countingBodySource
      #["abc".toUTF8, ByteArray.empty, "defgh".toUTF8]
    let reqS ← makeRequestIO .post port "/source" [] ByteArray.empty (some sourceS)
    let logB ← Std.Mutex.new ({} : TelemetryLog)
    let obsB := recordingObserver logB false
    let cfgB ← makeStandaloneConfig port .http1 (telemetry := obsB)
    let (sourceB, _, _) ← countingBodySource #["block".toUTF8, "ed".toUTF8]
    let reqB ← makeRequestIO .post port "/blocked-source" [] ByteArray.empty (some sourceB)
    let cfgBI ← makeStandaloneConfig port .http1
    let (sourceBI, _, _) ← countingBodySource #["block".toUTF8, "ed".toUTF8]
    let reqBI ← makeRequestIO .post port "/blocked-source" [] ByteArray.empty (some sourceBI)
    let logF ← Std.Mutex.new ({} : TelemetryLog)
    let obsF := recordingObserver logF false
    let cfgF ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 1 }) (telemetry := obsF)
    let cfgFI ← makeStandaloneConfig port .http1 (retry := { maxAttempts := 1 })
    let reqF ← makeRequestIO .post port "/fail" [] "fail-req".toUTF8
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oW ← runStandalone e controls cfgW reqW
      push "H1-whole" oW
      let oS ← runStandalone e controls cfgS reqS
      push "H1-source" oS
      let oB ← runStandalone e controls cfgB reqB
      push "H1-blocked" oB
      let oBI ← runStandalone e controls cfgBI reqBI
      push "H1-blocked-inert" oBI
      let oF ← runStandalone e controls cfgF reqF
      push "H1-failure" oF
      let oFI ← runStandalone e controls cfgFI reqF
      push "H1-failure-inert" oFI
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let snapW ← snapshotLog logW
    let snapS ← snapshotLog logS
    let snapB ← snapshotLog logB
    let snapF ← snapshotLog logF
    let opensSValue ← opensS.get
    let pullsSValue ← pullsS.get
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    -- Whole-body scenario.
    failures := checkOutcome failures "H1-whole"
      outcomes (expectOkResponse "CT4 H1 whole" 200 "response-456".toUTF8)
    match lookupOutcome outcomes "H1-whole" with
    | some (.ok response) =>
        if response.header? "x-peer" != some "whole" then
          failures := failures ++
            [s!"CT4 H1 whole: response x-peer header {reprStr (response.header? "x-peer")}"]
    | _ => pure ()
    let expectedPayloadsW : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 14 },
      { hop := 0, attempt := 1, direction := .response, bytes := 12 }]
    if snapW.payloads != expectedPayloadsW then
      failures := failures ++
        [s!"CT4 H1 whole: payloads mismatch {reprStr (snapW.payloads.toList.map describePayload)}"]
    let expectedAttemptsW : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 14, responseBytes := 12 } }]
    if snapW.attempts != expectedAttemptsW then
      failures := failures ++
        [s!"CT4 H1 whole: attempts mismatch {reprStr (snapW.attempts.toList.map describeAttemptObservation)}"]
    if snapW.completes.size != 1 ||
        !(expectLifecycleResponse "CT4 H1 whole" snapW.completes[0]! .post reqW.url 200 0 0 14 12).isEmpty then
      failures := failures ++
        [s!"CT4 H1 whole: lifecycle mismatch {reprStr (snapW.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/whole") with
    | none => failures := failures ++ ["CT4 H1 whole: peer recorded no /whole request"]
    | some req =>
        if !bytesEqual "whole-body-123".toUTF8 req.body then
          failures := failures ++
            [s!"CT4 H1 whole: peer body {describeBytes req.body}"]
    -- Source scenario.
    failures := checkOutcome failures "H1-source"
      outcomes (expectOkResponse "CT4 H1 source" 200 "src-resp".toUTF8)
    let expectedPayloadsS : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 },
      { hop := 0, attempt := 1, direction := .request, bytes := 5 },
      { hop := 0, attempt := 1, direction := .response, bytes := 8 }]
    if snapS.payloads != expectedPayloadsS then
      failures := failures ++
        [s!"CT4 H1 source: payloads mismatch {reprStr (snapS.payloads.toList.map describePayload)}"]
    let expectedAttemptsS : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 8, responseBytes := 8 } }]
    if snapS.attempts != expectedAttemptsS then
      failures := failures ++
        [s!"CT4 H1 source: attempts mismatch {reprStr (snapS.attempts.toList.map describeAttemptObservation)}"]
    if snapS.completes.size != 1 ||
        !(expectLifecycleResponse "CT4 H1 source" snapS.completes[0]! .post reqS.url 200 0 0 8 8).isEmpty then
      failures := failures ++
        [s!"CT4 H1 source: lifecycle mismatch {reprStr (snapS.completes.toList.map describeLifecycle)}"]
    if opensSValue != 1 then
      failures := failures ++
        [s!"CT4 H1 source: expected 1 source open, got {opensSValue}"]
    match reqs.toList.find? (fun req => req.path == "/source") with
    | none => failures := failures ++ ["CT4 H1 source: peer recorded no /source request"]
    | some req =>
        if !bytesEqual "abcdefgh".toUTF8 req.body then
          failures := failures ++
            [s!"CT4 H1 source: peer body {describeBytes req.body}, expected abcdefgh (pulls {pullsSValue})"]
    -- Blocked redirect scenario.
    failures := checkOutcome failures "H1-blocked"
      outcomes (expectOkResponse "CT4 H1 blocked" 307 "stop".toUTF8)
    failures := checkOutcome failures "H1-blocked-inert"
      outcomes (expectOkResponse "CT4 H1 blocked inert control" 307 "stop".toUTF8)
    match lookupOutcome outcomes "H1-blocked" with
    | some (.ok response) =>
        if response.header? "Location" != some "/blocked-target" then
          failures := failures ++
            [s!"CT4 H1 blocked: response Location {reprStr (response.header? "Location")}"]
    | _ => pure ()
    match lookupOutcome outcomes "H1-blocked", lookupOutcome outcomes "H1-blocked-inert" with
    | some recordingOut, some inertOut =>
        if !sameRunOutcome recordingOut inertOut then
          failures := failures ++
            [s!"CT4 H1 blocked: recording response {describeOutcome recordingOut} differs field-for-field from inert {describeOutcome inertOut}"]
    | _, _ => failures := failures ++ ["CT4 H1 blocked: missing recording or inert outcome"]
    let expectedRedirectsB : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 307 }, kind := .blocked }]
    if snapB.redirects != expectedRedirectsB then
      failures := failures ++
        [s!"CT4 H1 blocked: redirect observations mismatch {reprStr snapB.redirects.toList}"]
    if snapB.hops.size != 1 || snapB.attemptPreps.size != 1 then
      failures := failures ++
        [s!"CT4 H1 blocked: expected one hop and one attempt preparation, got {snapB.hops.size}/{snapB.attemptPreps.size}"]
    let expectedPayloadsB : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 5 },
      { hop := 0, attempt := 1, direction := .request, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
    if snapB.payloads != expectedPayloadsB then
      failures := failures ++
        [s!"CT4 H1 blocked: payloads mismatch {reprStr (snapB.payloads.toList.map describePayload)}"]
    let expectedAttemptsB : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 307 },
        bytes := { requestBytes := 7, responseBytes := 4 } }]
    if snapB.attempts != expectedAttemptsB then
      failures := failures ++
        [s!"CT4 H1 blocked: attempts mismatch {reprStr (snapB.attempts.toList.map describeAttemptObservation)}"]
    if snapB.completes.size != 1 ||
        !(expectLifecycleResponse "CT4 H1 blocked" snapB.completes[0]! .post reqB.url 307 0 0 7 4).isEmpty then
      failures := failures ++
        [s!"CT4 H1 blocked: lifecycle mismatch {reprStr (snapB.completes.toList.map describeLifecycle)}"]
    let blockedReqs := reqs.toList.filter fun req =>
      req.path == "/blocked-source" || req.path == "/blocked-target"
    if blockedReqs.length != 2
        || !blockedReqs.all (fun req =>
            req.path == "/blocked-source" && bytesEqual "blocked".toUTF8 req.body) then
      failures := failures ++
        [s!"CT4 H1 blocked: expected two /blocked-source requests with no followed hop, got {blockedReqs.map (fun req => (req.path, describeBytes req.body))}"]
    -- Failure scenario.
    match lookupOutcome outcomes "H1-failure", lookupOutcome outcomes "H1-failure-inert" with
    | some recordingOut, some inertOut => do
        failures := failures ++
          expectRunError "CT4 H1 failure" isTransportFailure ".transport _" recordingOut
        failures := failures ++
          expectRunError "CT4 H1 failure inert control" isTransportFailure ".transport _" inertOut
        if !sameRunOutcome recordingOut inertOut then
          failures := failures ++
            [s!"CT4 H1 failure: recording outcome {describeOutcome recordingOut} differs from inert {describeOutcome inertOut}"]
    | _, _ => failures := failures ++ ["CT4 H1 failure: missing recording or inert outcome"]
    let expectedPayloadsF : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 8 }]
    if snapF.payloads != expectedPayloadsF then
      failures := failures ++
        [s!"CT4 H1 failure: payloads mismatch {reprStr (snapF.payloads.toList.map describePayload)}"]
    let expectedAttemptsF : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .failure .transport,
        bytes := { requestBytes := 8, responseBytes := 0 } }]
    if snapF.attempts != expectedAttemptsF then
      failures := failures ++
        [s!"CT4 H1 failure: attempts mismatch {reprStr (snapF.attempts.toList.map describeAttemptObservation)}"]
    if snapF.completes.size != 1 ||
        !(expectLifecycleFailure "CT4 H1 failure" snapF.completes[0]! .post reqF.url
          .transport 0 0 8 0).isEmpty then
      failures := failures ++
        [s!"CT4 H1 failure: lifecycle mismatch {reprStr (snapF.completes.toList.map describeLifecycle)}"]
    let failReqs := reqs.toList.filter fun req => req.path == "/fail"
    if failReqs.length != 2
        || !failReqs.all (fun req => bytesEqual "fail-req".toUTF8 req.body) then
      failures := failures ++
        [s!"CT4 H1 failure: expected two /fail peer requests with body fail-req, got {failReqs.length}"]
    pure failures
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2whole" =>
        pure { status := "200", headers := #[("x-peer", "h2whole")], body := "h2-response".toUTF8 }
    | "/h2source" =>
        pure { status := "200", headers := #[("x-peer", "h2source")], body := "h2src".toUTF8 }
    | "/h2fail" =>
        let base : H2Reply := { status := "200", body := "never".toUTF8 }
        pure { base with closeBeforeReply := true }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT4-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let logW ← Std.Mutex.new ({} : TelemetryLog)
    let obsW := recordingObserver logW false
    let cfgW ← makeStandaloneConfig port .http2 (telemetry := obsW)
    let reqW ← makeRequestIO .post port "/h2whole" [("x-caller", "yes")] "h2-whole".toUTF8
    let logS ← Std.Mutex.new ({} : TelemetryLog)
    let obsS := recordingObserver logS false
    let cfgS ← makeStandaloneConfig port .http2 (telemetry := obsS)
    let (sourceS, opensS, _) ← countingBodySource
      #["a".toUTF8, ByteArray.empty, "bc".toUTF8]
    let reqS ← makeRequestIO .post port "/h2source" [] ByteArray.empty (some sourceS)
    let logF ← Std.Mutex.new ({} : TelemetryLog)
    let obsF := recordingObserver logF false
    let cfgF ← makeStandaloneConfig port .http2
      (retry := { maxAttempts := 1 }) (telemetry := obsF)
    let cfgFI ← makeStandaloneConfig port .http2 (retry := { maxAttempts := 1 })
    let reqF ← makeRequestIO .post port "/h2fail" [] "h2fail".toUTF8
    let outcomesRef ← IO.mkRef (#[] : Array (String × RunOutcome))
    let push (label : String) (out : RunOutcome) : LeanIn.Task.Async Unit :=
      LeanIn.Task.Async.ofIO (outcomesRef.modify fun arr => arr.push (label, out))
    let driver : LeanIn.Task.Async Unit := do
      let oW ← runStandalone e controls cfgW reqW
      push "H2-whole" oW
      let oS ← runStandalone e controls cfgS reqS
      push "H2-source" oS
      let oF ← runStandalone e controls cfgF reqF
      push "H2-failure" oF
      let oFI ← runStandalone e controls cfgFI reqF
      push "H2-failure-inert" oFI
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let outcomes ← outcomesRef.get
    let snapW ← snapshotLog logW
    let snapS ← snapshotLog logS
    let snapF ← snapshotLog logF
    let opensSValue ← opensS.get
    let reqs ← peer.requestsSnapshot
    let mut failures : List String := []
    failures := checkOutcome failures "H2-whole"
      outcomes (expectOkResponse "CT4 H2 whole" 200 "h2-response".toUTF8)
    let expectedPayloadsW : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 8 },
      { hop := 0, attempt := 1, direction := .response, bytes := 11 }]
    if snapW.payloads != expectedPayloadsW then
      failures := failures ++
        [s!"CT4 H2 whole: payloads mismatch {reprStr (snapW.payloads.toList.map describePayload)}"]
    let expectedAttemptsW : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 8, responseBytes := 11 } }]
    if snapW.attempts != expectedAttemptsW then
      failures := failures ++
        [s!"CT4 H2 whole: attempts mismatch {reprStr (snapW.attempts.toList.map describeAttemptObservation)}"]
    if snapW.completes.size != 1 ||
        !(expectLifecycleResponse "CT4 H2 whole" snapW.completes[0]! .post reqW.url 200 0 0 8 11).isEmpty then
      failures := failures ++
        [s!"CT4 H2 whole: lifecycle mismatch {reprStr (snapW.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h2whole") with
    | none => failures := failures ++ ["CT4 H2 whole: peer recorded no /h2whole request"]
    | some req =>
        if !bytesEqual "h2-whole".toUTF8 req.body then
          failures := failures ++
            [s!"CT4 H2 whole: peer body {describeBytes req.body}"]
    failures := checkOutcome failures "H2-source"
      outcomes (expectOkResponse "CT4 H2 source" 200 "h2src".toUTF8)
    let expectedPayloadsS : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 1 },
      { hop := 0, attempt := 1, direction := .request, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 5 }]
    if snapS.payloads != expectedPayloadsS then
      failures := failures ++
        [s!"CT4 H2 source: payloads mismatch {reprStr (snapS.payloads.toList.map describePayload)}"]
    let expectedAttemptsS : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 3, responseBytes := 5 } }]
    if snapS.attempts != expectedAttemptsS then
      failures := failures ++
        [s!"CT4 H2 source: attempts mismatch {reprStr (snapS.attempts.toList.map describeAttemptObservation)}"]
    if snapS.completes.size != 1 ||
        !(expectLifecycleResponse "CT4 H2 source" snapS.completes[0]! .post reqS.url 200 0 0 3 5).isEmpty then
      failures := failures ++
        [s!"CT4 H2 source: lifecycle mismatch {reprStr (snapS.completes.toList.map describeLifecycle)}"]
    if opensSValue != 1 then
      failures := failures ++
        [s!"CT4 H2 source: expected 1 source open, got {opensSValue}"]
    match reqs.toList.find? (fun req => req.path == "/h2source") with
    | none => failures := failures ++ ["CT4 H2 source: peer recorded no /h2source request"]
    | some req =>
        if !bytesEqual "abc".toUTF8 req.body then
          failures := failures ++
            [s!"CT4 H2 source: peer body {describeBytes req.body}, expected abc"]
    match lookupOutcome outcomes "H2-failure", lookupOutcome outcomes "H2-failure-inert" with
    | some recordingOut, some inertOut => do
        failures := failures ++
          expectRunError "CT4 H2 failure" isTransportFailure ".transport _" recordingOut
        failures := failures ++
          expectRunError "CT4 H2 failure inert control" isTransportFailure ".transport _" inertOut
        if !sameRunOutcome recordingOut inertOut then
          failures := failures ++
            [s!"CT4 H2 failure: recording outcome {describeOutcome recordingOut} differs from inert {describeOutcome inertOut}"]
    | _, _ => failures := failures ++ ["CT4 H2 failure: missing recording or inert outcome"]
    let expectedPayloadsF : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 6 }]
    if snapF.payloads != expectedPayloadsF then
      failures := failures ++
        [s!"CT4 H2 failure: payloads mismatch {reprStr (snapF.payloads.toList.map describePayload)}"]
    let expectedAttemptsF : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .failure .transport,
        bytes := { requestBytes := 6, responseBytes := 0 } }]
    if snapF.attempts != expectedAttemptsF then
      failures := failures ++
        [s!"CT4 H2 failure: attempts mismatch {reprStr (snapF.attempts.toList.map describeAttemptObservation)}"]
    if snapF.completes.size != 1 ||
        !(expectLifecycleFailure "CT4 H2 failure" snapF.completes[0]! .post reqF.url
          .transport 0 0 6 0).isEmpty then
      failures := failures ++
        [s!"CT4 H2 failure: lifecycle mismatch {reprStr (snapF.completes.toList.map describeLifecycle)}"]
    pure failures
  finishRow "CT4" (f1 ++ f2)

/-! ## Stream helpers -/

def describeStreamEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (headerPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) => s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def describeStreamFailure
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : String :=
  reprStr failure

def expectStreamResponse (label : String) (status : Nat) (body : ByteArray)
    (trailers : List (String × String) := [])
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != status then
        [s!"{label}: expected status {status}, got {response.status.code}"]
       else [])
      ++ (if !bytesEqual body response.body then
          [s!"{label}: expected body {describeBytes body}, got {describeBytes response.body}"]
         else [])
      ++ (if headerPairs response.trailers != trailers then
          [s!"{label}: expected trailers {reprStr trailers}, got {reprStr (headerPairs response.trailers)}"]
         else [])
  | .error failure =>
      [s!"{label}: expected response status {status}, got error {describeStreamFailure failure}"]

def expectStreamFailure (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :
    List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {describeStreamFailure failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {describeStreamFailure failure}"]

def expectStreamIdNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some id) => [s!"{label}: expected .ok none, got .ok (some {id})"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeStreamFailure failure}"]

def isStreamCancelled :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .cancelled => true
  | _ => false

def isStreamDeadline :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .deadline => true
  | _ => false

def isStreamUnsupportedLocation (reference : String) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal (.unsupportedLocation actual) => actual == reference
  | _ => false

def isStreamUnsupportedKind (kind : Http.Session.StreamKind) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal (.unsupportedKind actual) => actual == kind
  | _ => false

def isStreamWrongDestination :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.wrongDestination _ _)) => true
  | _ => false

def isStreamWrongWorker :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .wrongWorker => true
  | _ => false

def isStreamUnbound :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .unboundContext => true
  | _ => false

def expectHeadEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
      else []
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected head event, got error {describeStreamFailure failure}"]

def expectDataEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeStreamFailure failure}"]

def expectNextNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeStreamFailure failure}"]

def exceptOk? {ε α : Type} : Except ε α → Option α
  | .ok value => some value
  | .error _ => none


def expectStreamAddress (label : String) (start : Http.Telemetry.ClientStart)
    (method : Method) (url : Url) (protocol : Http.Protocol.Selected) : List String :=
  (if start.method != method then
    [s!"{label}: expected start method {method.toString}, got {start.method.toString}"]
   else [])
  ++ (if start.url != url then
      [s!"{label}: expected start url {url.render}, got {start.url.render}"]
     else [])
  ++ (if start.protocol != some protocol then
      [s!"{label}: expected start protocol {reprStr protocol}, got {reprStr start.protocol}"]
     else [])

def Peer.wantCloses (peer : Peer) (n : Nat) : IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= n then pure false
    else do
      set { state with waiters := state.waiters.push (n, cell) }
      pure true
  if needed then pure (some cell) else pure none

def Peer.awaitCloses (peer : Peer) (n : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses n) with
  | none => pure ()
  | some cell => awaitJoinCell cell

def finishCarriers {cap : Nat} (carriers : LeanIn.Runtime.Carriers cap) : IO Unit := do
  try LeanIn.Runtime.Carriers.stop carriers catch _ => pure ()
  try LeanIn.Runtime.Carriers.join carriers catch _ => pure ()

def runOnForeignExecutor {cap : Nat} {α : Type}
    (target : LeanIn.Runtime.Executor cap) (driverPush : Push)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let worker : LeanIn.Task.Async Unit := do
    let value ← action
    LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst cell driverPush value)
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.Spawn.spawn target .normal worker)
  awaitJoinCell cell

def startUnboundCtx {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO LeanIn.Task.Ctx := do
  let cancel ← LeanIn.Task.Cancel.new
  pure (LeanIn.Task.Ctx.unbound cancel (LeanIn.Runtime.sharedPush e))

def runStepCapture {α : Type} (action : LeanIn.Task.Async α) (ctx : LeanIn.Task.Ctx) :
    IO (Option α) := do
  let cell ← Std.Mutex.new (none : Option α)
  action.step (fun value _ => cell.atomically do set (some value)) ctx
  cell.atomically do pure (← get)

/-! ## Row CT5 — stream open span, header preparation, payload increments and await remainder -/

def runCT5 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let gateH1 ← Gate.new
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/h1-await" =>
        pure (mkReply "200 OK" [("x-peer", "h1-await")] "resp".toUTF8)
    | "/h1-source" =>
        pure (mkReply "200 OK" [("x-peer", "h1-source")] "src-resp".toUTF8)
    | "/h1-stream" =>
        pure (mkPiecesReply "200 OK" [("x-peer", "h1-stream")]
          #[("aa".toUTF8, none), ("bb".toUTF8, some gateH1)])
    | _ => pure (mkReply "200 OK" [] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT5-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let failRef ← Std.Mutex.new ([] : List String)
    let logA ← Std.Mutex.new ({} : TelemetryLog)
    let obsA := recordingObserver logA true
    let cfgA ← makeStandaloneConfig port .http1 (telemetry := obsA)
    let reqA ← makeRequestIO .post port "/h1-await"
      [("x-trace", "caller"), ("x-caller", "yes")] "post".toUTF8
    let logB ← Std.Mutex.new ({} : TelemetryLog)
    let obsB := recordingObserver logB true
    let cfgB ← makeStandaloneConfig port .http1 (telemetry := obsB)
    let (sourceB, _, _) ← countingBodySource
      #["abc".toUTF8, ByteArray.empty, "de".toUTF8]
    let reqB ← makeRequestIO .post port "/h1-source" [] ByteArray.empty (some sourceB)
    let logC ← Std.Mutex.new ({} : TelemetryLog)
    let obsC := recordingObserver logC true
    let cfgC ← makeStandaloneConfig port .http1 (telemetry := obsC)
    let reqC ← makeRequestIO .get port "/h1-stream" [("x-caller", "yes")]
    let reqA2 := reqA
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e cfgA controls with
      | .error error => noteFailures failRef [s!"CT5 H1 await standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqA .awaitOnly with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H1 await open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let nextOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectNextNone "CT5 H1 await next?" nextOut)
              let wait1 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H1 await" 200 "resp".toUTF8 [] wait1)
              let snapBefore ← LeanIn.Task.Async.ofIO (snapshotLog logA)
              let orderBefore := snapBefore.order
              let wait2 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (match wait1, wait2 with
                 | .ok a, .ok b =>
                     if responseEqual a b then [] else ["CT5 H1 await repeated response differed"]
                 | _, _ => ["CT5 H1 await repeated await failed"])
              let idOut ← TransportLeanin.Client.StreamHandle.streamId? handle
              let _ ← noteFailures failRef
                (expectStreamIdNone "CT5 H1 await streamId?" idOut)
              let compOut ← TransportLeanin.Client.StreamHandle.complete handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT5 H1 await complete" compOut)
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logA)
              let orderAfter := snapAfter.order
              let _ ← noteFailures failRef
                (if orderAfter == orderBefore then [] else
                 [s!"CT5 H1 await: next?/streamId?/complete appended callbacks {reprStr orderAfter.toList} vs {reprStr orderBefore.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgB controls with
      | .error error => noteFailures failRef [s!"CT5 H1 source standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqB .awaitOnly with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H1 source open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H1 source" 200 "src-resp".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgC controls with
      | .error error => noteFailures failRef [s!"CT5 H1 stream standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqC .streaming with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H1 stream open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamId? handle
              let _ ← noteFailures failRef
                (expectStreamIdNone "CT5 H1 stream streamId?" idOut)
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT5 H1 stream head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT5 H1 stream data" dataOut "aa".toUTF8)
              let _ ← LeanIn.Task.Async.ofIO (peer.release gateH1)
              let wait1 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H1 stream await" 200 "aabb".toUTF8 [] wait1)
              match wait1 with
              | .ok response =>
                  if response.header? "x-peer" != some "h1-stream" then
                    noteFailures failRef
                      [s!"CT5 H1 stream: response x-peer {reprStr (response.header? "x-peer")}"]
                  else pure ()
              | _ => pure ()
              let snapBefore ← LeanIn.Task.Async.ofIO (snapshotLog logC)
              let orderBefore := snapBefore.order
              let wait2 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (match wait1, wait2 with
                 | .ok a, .ok b =>
                     if responseEqual a b then [] else ["CT5 H1 stream repeated await response differed"]
                 | _, _ => ["CT5 H1 stream repeated await failed"])
              let compOut ← TransportLeanin.Client.StreamHandle.complete handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT5 H1 stream complete" compOut)
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logC)
              let orderAfter := snapAfter.order
              let _ ← noteFailures failRef
                (if orderAfter == orderBefore then [] else
                 [s!"CT5 H1 stream: repeated await/complete appended callbacks {reprStr orderAfter.toList} vs {reprStr orderBefore.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapA ← snapshotLog logA
    let snapB ← snapshotLog logB
    let snapC ← snapshotLog logC
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    -- Await-only whole-body assertions.
    if snapA.starts.size != 1 then
      all := all ++ [s!"CT5 H1 await: expected 1 start, got {snapA.starts.size}"]
    else
      all := all ++ expectStreamAddress "CT5 H1 await" snapA.starts[0]! .post reqA2.url .http1
    if snapA.hops.size != 1 ||
        !hopRecordMatches snapA.hops[0]! 0 .post reqA2.url
          [("x-trace", "caller"), ("x-caller", "yes")] then
      all := all ++ ["CT5 H1 await: expected one hop 0 post on caller request"]
    if snapA.attemptPreps.size != 1 ||
        !attemptPrepMatches snapA.attemptPreps[0]! 0 1 .post reqA2.url
          [("x-hop", "0"), ("x-trace", "caller"), ("x-caller", "yes")] then
      all := all ++ ["CT5 H1 await: expected prepareAttempt (0,1) on hop-prepared request"]
    let expectedPayloadsA : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 4 },
      { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
    if snapA.payloads != expectedPayloadsA then
      all := all ++
        [s!"CT5 H1 await: payloads mismatch {reprStr (snapA.payloads.toList.map describePayload)}"]
    let expectedAttemptsA : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 4, responseBytes := 4 } }]
    if snapA.attempts != expectedAttemptsA then
      all := all ++
        [s!"CT5 H1 await: attempts mismatch {reprStr (snapA.attempts.toList.map describeAttemptObservation)}"]
    if snapA.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H1 await" snapA.completes[0]! .post reqA2.url 200 0 0 4 4).isEmpty then
      all := all ++
        [s!"CT5 H1 await: lifecycle mismatch {reprStr (snapA.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h1-await") with
    | none => all := all ++ ["CT5 H1 await: peer recorded no /h1-await request"]
    | some req => do
        let mut checks : List String := []
        if req.method != "POST" then checks := checks ++ [s!"method {req.method}"]
        if peerHeader? req "x-hop" != some "0" then
          checks := checks ++ [s!"x-hop {reprStr (peerHeader? req "x-hop")}"]
        if peerHeader? req "x-attempt" != some "1" then
          checks := checks ++ [s!"x-attempt {reprStr (peerHeader? req "x-attempt")}"]
        if peerHeader? req "x-trace" != some "1" then
          checks := checks ++ [s!"x-trace {reprStr (peerHeader? req "x-trace")}"]
        if peerHeader? req "x-caller" != some "yes" then
          checks := checks ++ [s!"x-caller {reprStr (peerHeader? req "x-caller")}"]
        if !bytesEqual "post".toUTF8 req.body then
          checks := checks ++ [s!"body {describeBytes req.body}"]
        if !checks.isEmpty then
          all := all ++ [s!"CT5 H1 await: peer request {String.intercalate ", " checks}"]
    -- Source-backed request assertions.
    if snapB.starts.size != 1 then
      all := all ++ [s!"CT5 H1 source: expected 1 start, got {snapB.starts.size}"]
    else
      all := all ++ expectStreamAddress "CT5 H1 source" snapB.starts[0]! .post reqB.url .http1
    let expectedPayloadsB : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 },
      { hop := 0, attempt := 1, direction := .request, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 8 }]
    if snapB.payloads != expectedPayloadsB then
      all := all ++
        [s!"CT5 H1 source: payloads mismatch {reprStr (snapB.payloads.toList.map describePayload)}"]
    let expectedAttemptsB : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 5, responseBytes := 8 } }]
    if snapB.attempts != expectedAttemptsB then
      all := all ++
        [s!"CT5 H1 source: attempts mismatch {reprStr (snapB.attempts.toList.map describeAttemptObservation)}"]
    if snapB.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H1 source" snapB.completes[0]! .post reqB.url 200 0 0 5 8).isEmpty then
      all := all ++
        [s!"CT5 H1 source: lifecycle mismatch {reprStr (snapB.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h1-source") with
    | none => all := all ++ ["CT5 H1 source: peer recorded no /h1-source request"]
    | some req =>
        if !bytesEqual "abcde".toUTF8 req.body then
          all := all ++ [s!"CT5 H1 source: peer body {describeBytes req.body}"]
    -- Streaming retaining assertions.
    if snapC.starts.size != 1 then
      all := all ++ [s!"CT5 H1 stream: expected 1 start, got {snapC.starts.size}"]
    else
      all := all ++ expectStreamAddress "CT5 H1 stream" snapC.starts[0]! .get reqC.url .http1
    if snapC.hops.size != 1 ||
        !hopRecordMatches snapC.hops[0]! 0 .get reqC.url [("x-caller", "yes")] then
      all := all ++ ["CT5 H1 stream: expected one hop 0 get"]
    if snapC.attemptPreps.size != 1 ||
        !attemptPrepMatches snapC.attemptPreps[0]! 0 1 .get reqC.url
          [("x-hop", "0"), ("x-caller", "yes")] then
      all := all ++ ["CT5 H1 stream: expected prepareAttempt (0,1)"]
    let expectedPayloadsC : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapC.payloads != expectedPayloadsC then
      all := all ++
        [s!"CT5 H1 stream: payloads mismatch {reprStr (snapC.payloads.toList.map describePayload)}"]
    let expectedAttemptsC : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 4 } }]
    if snapC.attempts != expectedAttemptsC then
      all := all ++
        [s!"CT5 H1 stream: attempts mismatch {reprStr (snapC.attempts.toList.map describeAttemptObservation)}"]
    if snapC.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H1 stream" snapC.completes[0]! .get reqC.url 200 0 0 0 4).isEmpty then
      all := all ++
        [s!"CT5 H1 stream: lifecycle mismatch {reprStr (snapC.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h1-stream") with
    | none => all := all ++ ["CT5 H1 stream: peer recorded no /h1-stream request"]
    | some req =>
        if peerHeader? req "x-hop" != some "0"
            || peerHeader? req "x-attempt" != some "1"
            || peerHeader? req "x-trace" != some "1"
            || peerHeader? req "x-caller" != some "yes" then
          all := all ++
            [s!"CT5 H1 stream: peer headers x-hop {reprStr (peerHeader? req "x-hop")} x-attempt {reprStr (peerHeader? req "x-attempt")} x-trace {reprStr (peerHeader? req "x-trace")} x-caller {reprStr (peerHeader? req "x-caller")}"]
    pure all
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2-await" =>
        pure { status := "200", headers := #[("x-peer", "h2-await")], body := "h2resp".toUTF8 }
    | "/h2-stream" =>
        pure { status := "200", headers := #[("x-peer", "h2-stream")],
               bodyPieces := #[("aa".toUTF8, none), ("bb".toUTF8, none)],
               trailers := #[("x-tail", "done")] }
    | "/h2-nonretain" =>
        pure { status := "200", headers := #[("x-peer", "h2-nonretain")],
               bodyPieces := #[("aa".toUTF8, none), ("bb".toUTF8, none)],
               trailers := #[("x-tail", "done")] }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT5-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let failRef ← Std.Mutex.new ([] : List String)
    let logA ← Std.Mutex.new ({} : TelemetryLog)
    let obsA := recordingObserver logA true
    let cfgA ← makeStandaloneConfig port .http2 (telemetry := obsA)
    let reqA ← makeRequestIO .post port "/h2-await"
      [("x-trace", "caller"), ("x-caller", "yes")] "h2body".toUTF8
    let logB ← Std.Mutex.new ({} : TelemetryLog)
    let obsB := recordingObserver logB true
    let cfgB ← makeStandaloneConfig port .http2 (telemetry := obsB)
    let reqB ← makeRequestIO .get port "/h2-stream" [("x-caller", "yes")]
    let logC ← Std.Mutex.new ({} : TelemetryLog)
    let obsC := recordingObserver logC true
    let cfgC ← makeStandaloneConfig port .http2 (telemetry := obsC)
    let reqC ← makeRequestIO .get port "/h2-nonretain" []
    let cfgCI ← makeStandaloneConfigDefaultTelemetry port .http2
    let reqCI ← makeRequestIO .get port "/h2-nonretain" []
    let recResponseRef ← IO.mkRef (none : Option Response)
    let inertResponseRef ← IO.mkRef (none : Option Response)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e cfgA controls with
      | .error error => noteFailures failRef [s!"CT5 H2 await standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqA .awaitOnly with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H2 await open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H2 await" 200 "h2resp".toUTF8 [] waitOut)
              match waitOut with
              | .ok response =>
                  if response.header? "x-peer" != some "h2-await" then
                    noteFailures failRef
                      [s!"CT5 H2 await: response x-peer {reprStr (response.header? "x-peer")}"]
                  else pure ()
              | _ => pure ()
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgB controls with
      | .error error => noteFailures failRef [s!"CT5 H2 stream standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqB .streaming with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H2 stream open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT5 H2 stream head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT5 H2 stream data" dataOut "aa".toUTF8)
              let wait1 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H2 stream await" 200 "aabb".toUTF8
                  [("x-tail", "done")] wait1)
              match wait1 with
              | .ok response =>
                  if response.header? "x-peer" != some "h2-stream" then
                    noteFailures failRef
                      [s!"CT5 H2 stream: response x-peer {reprStr (response.header? "x-peer")}"]
                  else pure ()
              | _ => pure ()
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgC controls with
      | .error error => noteFailures failRef [s!"CT5 H2 nonretain standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqC .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H2 nonretain open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT5 H2 nonretain head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT5 H2 nonretain data" dataOut "aa".toUTF8)
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT5 H2 nonretain await" 200 ByteArray.empty
                  [("x-tail", "done")] waitOut)
              match waitOut with
              | .ok response => do
                  LeanIn.Task.Async.ofIO (recResponseRef.set (some response))
                  if response.header? "x-peer" != some "h2-nonretain" then
                    noteFailures failRef
                      [s!"CT5 H2 nonretain: response x-peer {reprStr (response.header? "x-peer")}"]
                  else pure ()
              | _ => pure ()
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgCI controls with
      | .error error => noteFailures failRef [s!"CT5 H2 nonretain inert standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqCI .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef
                [s!"CT5 H2 nonretain inert open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              match waitOut with
              | .ok response => LeanIn.Task.Async.ofIO (inertResponseRef.set (some response))
              | .error _ => pure ()
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapA ← snapshotLog logA
    let snapB ← snapshotLog logB
    let snapC ← snapshotLog logC
    let recResponse? ← recResponseRef.get
    let inertResponse? ← inertResponseRef.get
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    -- H2 await-only assertions.
    if snapA.starts.size != 1 then
      all := all ++ [s!"CT5 H2 await: expected 1 start, got {snapA.starts.size}"]
    else
      all := all ++ expectStreamAddress "CT5 H2 await" snapA.starts[0]! .post reqA.url .http2
    if snapA.hops.size != 1 ||
        !hopRecordMatches snapA.hops[0]! 0 .post reqA.url
          [("x-trace", "caller"), ("x-caller", "yes")] then
      all := all ++ ["CT5 H2 await: expected one hop 0 post"]
    if snapA.attemptPreps.size != 1 ||
        !attemptPrepMatches snapA.attemptPreps[0]! 0 1 .post reqA.url
          [("x-hop", "0"), ("x-trace", "caller"), ("x-caller", "yes")] then
      all := all ++ ["CT5 H2 await: expected prepareAttempt (0,1)"]
    let expectedPayloadsA : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 6 },
      { hop := 0, attempt := 1, direction := .response, bytes := 6 }]
    if snapA.payloads != expectedPayloadsA then
      all := all ++
        [s!"CT5 H2 await: payloads mismatch {reprStr (snapA.payloads.toList.map describePayload)}"]
    let expectedAttemptsA : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 6, responseBytes := 6 } }]
    if snapA.attempts != expectedAttemptsA then
      all := all ++
        [s!"CT5 H2 await: attempts mismatch {reprStr (snapA.attempts.toList.map describeAttemptObservation)}"]
    if snapA.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H2 await" snapA.completes[0]! .post reqA.url 200 0 0 6 6).isEmpty then
      all := all ++
        [s!"CT5 H2 await: lifecycle mismatch {reprStr (snapA.completes.toList.map describeLifecycle)}"]
    match reqs.toList.find? (fun req => req.path == "/h2-await") with
    | none => all := all ++ ["CT5 H2 await: peer recorded no /h2-await request"]
    | some req => do
        let mut checks : List String := []
        if req.method != "POST" then checks := checks ++ [s!"method {req.method}"]
        if h2HeaderValue? req "x-hop" != some "0" then
          checks := checks ++ [s!"x-hop {reprStr (h2HeaderValue? req "x-hop")}"]
        if h2HeaderValue? req "x-attempt" != some "1" then
          checks := checks ++ [s!"x-attempt {reprStr (h2HeaderValue? req "x-attempt")}"]
        if h2HeaderValue? req "x-trace" != some "1" then
          checks := checks ++ [s!"x-trace {reprStr (h2HeaderValue? req "x-trace")}"]
        if !bytesEqual "h2body".toUTF8 req.body then
          checks := checks ++ [s!"body {describeBytes req.body}"]
        if !checks.isEmpty then
          all := all ++ [s!"CT5 H2 await: peer request {String.intercalate ", " checks}"]
    -- H2 retaining streaming assertions.
    if snapB.starts.size != 1 then
      all := all ++ [s!"CT5 H2 stream: expected 1 start, got {snapB.starts.size}"]
    else
      all := all ++ expectStreamAddress "CT5 H2 stream" snapB.starts[0]! .get reqB.url .http2
    let expectedPayloadsB : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapB.payloads != expectedPayloadsB then
      all := all ++
        [s!"CT5 H2 stream: payloads mismatch {reprStr (snapB.payloads.toList.map describePayload)}"]
    let expectedAttemptsB : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 4 } }]
    if snapB.attempts != expectedAttemptsB then
      all := all ++
        [s!"CT5 H2 stream: attempts mismatch {reprStr (snapB.attempts.toList.map describeAttemptObservation)}"]
    if snapB.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H2 stream" snapB.completes[0]! .get reqB.url 200 0 0 0 4).isEmpty then
      all := all ++
        [s!"CT5 H2 stream: lifecycle mismatch {reprStr (snapB.completes.toList.map describeLifecycle)}"]
    -- H2 non-retaining assertions.
    if snapC.starts.size != 1 then
      all := all ++ [s!"CT5 H2 nonretain: expected 1 start, got {snapC.starts.size}"]
    let expectedPayloadsC : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapC.payloads != expectedPayloadsC then
      all := all ++
        [s!"CT5 H2 nonretain: payloads mismatch {reprStr (snapC.payloads.toList.map describePayload)}"]
    let expectedAttemptsC : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 4 } }]
    if snapC.attempts != expectedAttemptsC then
      all := all ++
        [s!"CT5 H2 nonretain: attempts mismatch {reprStr (snapC.attempts.toList.map describeAttemptObservation)}"]
    if snapC.completes.size != 1 ||
        !(expectLifecycleResponse "CT5 H2 nonretain" snapC.completes[0]! .get reqC.url 200 0 0 0 4).isEmpty then
      all := all ++
        [s!"CT5 H2 nonretain: lifecycle mismatch {reprStr (snapC.completes.toList.map describeLifecycle)}"]
    match recResponse?, inertResponse? with
    | some recResponse, some inertResponse =>
        if !responseEqual recResponse inertResponse then
          all := all ++
            [s!"CT5 H2 nonretain: recording response {describeResponse recResponse} differs from inert {describeResponse inertResponse}"]
    | _, _ => all := all ++ ["CT5 H2 nonretain: missing recording or inert control response"]
    match reqs.toList.filter (fun req => req.path == "/h2-nonretain") with
    | [_rec, _inert] => pure ()
    | other => all := all ++
        [s!"CT5 H2 nonretain: expected two /h2-nonretain peer requests, got {other.length}"]
    match reqs.toList.find? (fun req => req.path == "/h2-nonretain") with
    | none => all := all ++ ["CT5 H2 nonretain: peer recorded no /h2-nonretain request"]
    | some req =>
        if h2HeaderValue? req "x-hop" != some "0"
            || h2HeaderValue? req "x-attempt" != some "1" then
          all := all ++ ["CT5 H2 nonretain: peer request missing injected headers"]
    pure all
  finishRow "CT5" (f1 ++ f2)

/-! ## Row CT6 — stream cancel/deadline lifecycles, post-completion signals and delivery-started retry block -/

def runCT6 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateH1 ← Gate.new
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/cancel-stream" =>
        pure (mkPiecesReply "200 OK" [("x-peer", "cancel")]
          #[("part1".toUTF8, none), ("part2".toUTF8, some gateH1)])
    | "/deadline-stream" =>
        pure (mkReply "200 OK" [("x-peer", "deadline")] "body".toUTF8)
    | _ => pure (mkReply "200 OK" [] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT6-H1" fun peer => do
    let port := peer.port
    let controls ← freshControlsIO e
    let failRef ← Std.Mutex.new ([] : List String)
    let logCancel ← Std.Mutex.new ({} : TelemetryLog)
    let obsCancel := recordingObserver logCancel true
    let cfgCancel ← makeStandaloneConfig port .http1 (telemetry := obsCancel)
    let reqCancel ← makeRequestIO .post port "/cancel-stream" [] "req".toUTF8
    let logDeadline ← Std.Mutex.new ({} : TelemetryLog)
    let obsDeadline := recordingObserver logDeadline true
    let cfgDeadline ← makeStandaloneConfig port .http1 (telemetry := obsDeadline)
    let reqDeadline ← makeRequestIO .post port "/deadline-stream" [] "dead".toUTF8
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e cfgCancel controls with
      | .error error => noteFailures failRef [s!"CT6 H1 cancel new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqCancel .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT6 H1 cancel open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT6 H1 cancel head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT6 H1 cancel data" dataOut "part1".toUTF8)
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancel handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H1 cancel" cancelOut)
              let snapCancel ← LeanIn.Task.Async.ofIO (snapshotLog logCancel)
              let _ ← LeanIn.Task.Async.ofIO (peer.release gateH1)
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure "CT6 H1 cancel await" isStreamCancelled
                  ".stream .cancelled" awaitOut)
              let cancel2 ← TransportLeanin.Client.StreamHandle.cancel handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H1 cancel second" cancel2)
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logCancel)
              let _ ← noteFailures failRef
                (if snapAfter.order == snapCancel.order then [] else
                 [s!"CT6 H1 cancel: post-cancel await/cancel appended callbacks {reprStr snapAfter.order.toList}"])
              let _ ← peer.awaitCloses 1
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgDeadline controls with
      | .error error => noteFailures failRef [s!"CT6 H1 deadline new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqDeadline .streaming with
          | .error failure =>
              noteFailures failRef
                [s!"CT6 H1 deadline open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H1 deadline" deadlineOut)
              let snapDeadline ← LeanIn.Task.Async.ofIO (snapshotLog logDeadline)
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure "CT6 H1 deadline await" isStreamDeadline
                  ".stream .deadline" awaitOut)
              let deadline2 ← TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H1 deadline second" deadline2)
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logDeadline)
              let _ ← noteFailures failRef
                (if snapAfter.order == snapDeadline.order then [] else
                 [s!"CT6 H1 deadline: post-deadline await/deadline appended callbacks {reprStr snapAfter.order.toList}"])
              let _ ← peer.awaitCloses 2
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapCancel ← snapshotLog logCancel
    let snapDeadline ← snapshotLog logDeadline
    let mut all := failures
    -- Cancel assertions.
    if snapCancel.starts.size != 1 ||
        !(expectStreamAddress "CT6 H1 cancel" snapCancel.starts[0]! .post reqCancel.url .http1).isEmpty then
      all := all ++ [s!"CT6 H1 cancel: start mismatch {reprStr (snapCancel.starts.toList.map (fun s => (s.method.toString, s.url.render)))}"]
    let expectedCancelPayloads : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 },
      { hop := 0, attempt := 1, direction := .response, bytes := 5 }]
    if snapCancel.payloads != expectedCancelPayloads then
      all := all ++
        [s!"CT6 H1 cancel: payloads mismatch {reprStr (snapCancel.payloads.toList.map describePayload)}"]
    if !snapCancel.attempts.isEmpty then
      all := all ++ ["CT6 H1 cancel: expected no attempt observation from cancel"]
    if snapCancel.completes.size != 1 ||
        !(expectLifecycleFailure "CT6 H1 cancel" snapCancel.completes[0]! .post reqCancel.url
          .cancelled 0 0 3 5).isEmpty then
      all := all ++
        [s!"CT6 H1 cancel: lifecycle mismatch {reprStr (snapCancel.completes.toList.map describeLifecycle)}"]
    let cancels ← peer.closesSnapshot
    if cancels.isEmpty then
      all := all ++ ["CT6 H1 cancel: peer saw no close"]
    -- Deadline assertions.
    if snapDeadline.starts.size != 1 ||
        !(expectStreamAddress "CT6 H1 deadline" snapDeadline.starts[0]! .post reqDeadline.url .http1).isEmpty then
      all := all ++ ["CT6 H1 deadline: start mismatch"]
    let expectedDeadlinePayloads : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 4 }]
    if snapDeadline.payloads != expectedDeadlinePayloads then
      all := all ++
        [s!"CT6 H1 deadline: payloads mismatch {reprStr (snapDeadline.payloads.toList.map describePayload)}"]
    if !snapDeadline.attempts.isEmpty then
      all := all ++ ["CT6 H1 deadline: expected no attempt observation from deadline"]
    if snapDeadline.completes.size != 1 ||
        !(expectLifecycleFailure "CT6 H1 deadline" snapDeadline.completes[0]! .post reqDeadline.url
          .deadline 0 0 4 0).isEmpty then
      all := all ++
        [s!"CT6 H1 deadline: lifecycle mismatch {reprStr (snapDeadline.completes.toList.map describeLifecycle)}"]
    pure all
  let blockCount ← IO.mkRef (0 : Nat)
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2-normal" =>
        pure { status := "200", headers := #[("x-peer", "h2-normal")],
               bodyPieces := #[("nn".toUTF8, none), ("mm".toUTF8, none)] }
    | "/h2-retry-block" => do
        let count ← blockCount.get
        blockCount.set (count + 1)
        pure { status := "503", headers := #[("x-peer", "blocked")],
               bodyPieces := #[("rr".toUTF8, none)] }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let pushExec2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let f2 ← withH2PeerFailures (LeanIn.Runtime.sharedPush pushExec2) handlerH2 "CT6-H2" fun peer => do
    let port := peer.port
    let controls ← freshControlsIO e2
    let failRef ← Std.Mutex.new ([] : List String)
    let logNormal ← Std.Mutex.new ({} : TelemetryLog)
    let obsNormal := recordingObserver logNormal true
    let cfgNormal ← makeStandaloneConfig port .http2 (telemetry := obsNormal)
    let reqNormal ← makeRequestIO .get port "/h2-normal" []
    let logBlock ← Std.Mutex.new ({} : TelemetryLog)
    let obsBlock := recordingObserver logBlock true
    let cfgBlock ← makeStandaloneConfig port .http2
      (retry := { maxAttempts := 2, initialDelayMs := 17, retryableCodes := [503] })
      (telemetry := obsBlock)
    let reqBlock ← makeRequestIO .get port "/h2-retry-block" []
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e2 cfgNormal controls with
      | .error error => noteFailures failRef [s!"CT6 H2 normal new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqNormal .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT6 H2 normal open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT6 H2 normal head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT6 H2 normal data" dataOut "nn".toUTF8)
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT6 H2 normal await" 200 "nnmm".toUTF8 [] waitOut)
              match waitOut with
              | .ok response =>
                  if response.header? "x-peer" != some "h2-normal" then
                    noteFailures failRef
                      [s!"CT6 H2 normal: response x-peer {reprStr (response.header? "x-peer")}"]
                  else pure ()
              | _ => pure ()
              let snapBefore ← LeanIn.Task.Async.ofIO (snapshotLog logNormal)
              let compOut ← TransportLeanin.Client.StreamHandle.complete handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H2 normal complete" compOut)
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancel handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H2 normal post-completion cancel" cancelOut)
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT6 H2 normal post-completion deadline" deadlineOut)
              let wait2 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (match waitOut, wait2 with
                 | .ok a, .ok b =>
                     if responseEqual a b then [] else ["CT6 H2 normal repeated await differed"]
                 | _, _ => ["CT6 H2 normal repeated await failed"])
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logNormal)
              let _ ← noteFailures failRef
                (if snapAfter.order == snapBefore.order then [] else
                 [s!"CT6 H2 normal: post-completion signals appended callbacks {reprStr snapAfter.order.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e2 cfgBlock controls with
      | .error error => noteFailures failRef [s!"CT6 H2 block new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqBlock .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT6 H2 block open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT6 H2 block head" headOut 503)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT6 H2 block data" dataOut "rr".toUTF8)
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT6 H2 block await" 503 "rr".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e2 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapNormal ← snapshotLog logNormal
    let snapBlock ← snapshotLog logBlock
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    let expectedPayloadsNormal : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapNormal.payloads != expectedPayloadsNormal then
      all := all ++
        [s!"CT6 H2 normal: payloads mismatch {reprStr (snapNormal.payloads.toList.map describePayload)}"]
    let expectedAttemptsNormal : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 4 } }]
    if snapNormal.attempts != expectedAttemptsNormal then
      all := all ++
        [s!"CT6 H2 normal: attempts mismatch {reprStr (snapNormal.attempts.toList.map describeAttemptObservation)}"]
    if snapNormal.completes.size != 1 ||
        !(expectLifecycleResponse "CT6 H2 normal" snapNormal.completes[0]! .get reqNormal.url
          200 0 0 0 4).isEmpty then
      all := all ++
        [s!"CT6 H2 normal: lifecycle mismatch {reprStr (snapNormal.completes.toList.map describeLifecycle)}"]
    let expectedPayloadsBlock : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapBlock.payloads != expectedPayloadsBlock then
      all := all ++
        [s!"CT6 H2 block: payloads mismatch {reprStr (snapBlock.payloads.toList.map describePayload)}"]
    let expectedAttemptsBlock : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 503 },
        bytes := { requestBytes := 0, responseBytes := 2 } }]
    if snapBlock.attempts != expectedAttemptsBlock then
      all := all ++
        [s!"CT6 H2 block: attempts mismatch {reprStr (snapBlock.attempts.toList.map describeAttemptObservation)}"]
    if !snapBlock.retries.isEmpty then
      all := all ++ ["CT6 H2 block: delivery-started retry emitted onRetry"]
    if snapBlock.completes.size != 1 ||
        !(expectLifecycleResponse "CT6 H2 block" snapBlock.completes[0]! .get reqBlock.url
          503 0 0 0 2).isEmpty then
      all := all ++
        [s!"CT6 H2 block: lifecycle mismatch {reprStr (snapBlock.completes.toList.map describeLifecycle)}"]
    let blockReqs := reqs.toList.filter (fun req => req.path == "/h2-retry-block")
    if blockReqs.length != 1 then
      all := all ++
        [s!"CT6 H2 block: expected one /h2-retry-block peer request, got {blockReqs.length}"]
    pure all
  finishRow "CT6" (f1 ++ f2)

/-! ## Row CT7 — stream retries, redirects, blocked redirects and per-hop/attempt preparation -/

def runCT7 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let retryCount ← IO.mkRef (0 : Nat)
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/sretry" => do
        let count ← retryCount.get
        retryCount.set (count + 1)
        if count == 0 then
          pure (mkReply "503 Service Unavailable" [("x-peer", "busy")] "busy".toUTF8)
        else
          pure (mkReply "200 OK" [("x-peer", "fine")] "fine".toUTF8)
    | "/bsource" =>
        pure (mkReply "307 Temporary Redirect" [("Location", "/btarget")] "stop".toUTF8)
    | "/btarget" => pure (mkReply "200 OK" [] "target-never".toUTF8)
    | "/bdelivery" =>
        pure (mkReply "302 Found" [("Location", "/dtarget")] "dddd".toUTF8)
    | "/dtarget" => pure (mkReply "200 OK" [] "delivery-never".toUTF8)
    | "/sloc" =>
        pure (mkReply "302 Found" [("Location", "http://")] "bad".toUTF8)
    | _ => pure (mkReply "200 OK" [] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT7-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let failRef ← Std.Mutex.new ([] : List String)
    let logR ← Std.Mutex.new ({} : TelemetryLog)
    let obsR := recordingObserver logR true
    let cfgR ← makeStandaloneConfig port .http1
      (retry := { maxAttempts := 2, initialDelayMs := 17, retryableCodes := [503] })
      (telemetry := obsR)
    let reqR ← makeRequestIO .get port "/sretry" []
    let logBS ← Std.Mutex.new ({} : TelemetryLog)
    let obsBS := recordingObserver logBS true
    let cfgBS ← makeStandaloneConfig port .http1 (telemetry := obsBS)
    let (sourceBS, _, _) ← countingBodySource #["abc".toUTF8, "de".toUTF8]
    let reqBS ← makeRequestIO .post port "/bsource" [] ByteArray.empty (some sourceBS)
    let logBD ← Std.Mutex.new ({} : TelemetryLog)
    let obsBD := recordingObserver logBD true
    let cfgBD ← makeStandaloneConfig port .http1 (telemetry := obsBD)
    let reqBD ← makeRequestIO .get port "/bdelivery" []
    let logU ← Std.Mutex.new ({} : TelemetryLog)
    let obsU := recordingObserver logU true
    let cfgU ← makeStandaloneConfig port .http1 (telemetry := obsU)
    let reqU ← makeRequestIO .get port "/sloc" []
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e cfgR controls with
      | .error error => noteFailures failRef [s!"CT7 H1 retry new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqR .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT7 H1 retry open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT7 H1 retry" 200 "fine".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgBS controls with
      | .error error => noteFailures failRef [s!"CT7 H1 blocked source new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqBS .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT7 H1 blocked source open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT7 H1 blocked source" 307 "stop".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgBD controls with
      | .error error => noteFailures failRef [s!"CT7 H1 blocked delivery new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqBD .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT7 H1 blocked delivery open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT7 H1 blocked delivery head" headOut 302)
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT7 H1 blocked delivery data" dataOut "dddd".toUTF8)
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT7 H1 blocked delivery" 302 "dddd".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgU controls with
      | .error error => noteFailures failRef [s!"CT7 H1 unsupported new: {reprStr error}"]
      | .ok s => do
          let openOut ← TransportLeanin.Client.Standalone.openStream s reqU .streaming
          match openOut with
          | .error _ =>
              let _ ← noteFailures failRef
                (expectStreamFailure "CT7 H1 unsupported open" (isStreamUnsupportedLocation "http://")
                  ".refusal (.unsupportedLocation \"http://\")" openOut)
              pure ()
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure "CT7 H1 unsupported await" (isStreamUnsupportedLocation "http://")
                  ".refusal (.unsupportedLocation \"http://\")" waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapR ← snapshotLog logR
    let snapBS ← snapshotLog logBS
    let snapBD ← snapshotLog logBD
    let snapU ← snapshotLog logU
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    -- Retry assertions.
    if snapR.starts.size != 1 ||
        !(expectStreamAddress "CT7 H1 retry" snapR.starts[0]! .get reqR.url .http1).isEmpty then
      all := all ++ ["CT7 H1 retry: start mismatch"]
    if snapR.hops.size != 1 ||
        !hopRecordMatches snapR.hops[0]! 0 .get reqR.url [] then
      all := all ++ ["CT7 H1 retry: expected one hop 0 on original request"]
    if snapR.attemptPreps.size != 2 ||
        !attemptPrepMatches snapR.attemptPreps[0]! 0 1 .get reqR.url [("x-hop", "0")] ||
        !attemptPrepMatches snapR.attemptPreps[1]! 0 2 .get reqR.url [("x-hop", "0")] then
      all := all ++ ["CT7 H1 retry: expected prepareAttempt (0,1) then (0,2)"]
    let expectedPayloadsR : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 4 },
      { hop := 0, attempt := 2, direction := .response, bytes := 4 }]
    if snapR.payloads != expectedPayloadsR then
      all := all ++
        [s!"CT7 H1 retry: payloads mismatch {reprStr (snapR.payloads.toList.map describePayload)}"]
    let expectedAttemptsR : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 503 },
        bytes := { requestBytes := 0, responseBytes := 4 } },
      { hop := 0, attempt := 2, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 4 } }]
    if snapR.attempts != expectedAttemptsR then
      all := all ++
        [s!"CT7 H1 retry: attempts mismatch {reprStr (snapR.attempts.toList.map describeAttemptObservation)}"]
    let expectedRetriesR : Array Http.Telemetry.RetryObservation := #[
      { hop := 0, attempt := 1, delayMs := 17, outcome := .response { code := 503 } }]
    if snapR.retries != expectedRetriesR then
      all := all ++
        [s!"CT7 H1 retry: retry observations mismatch {reprStr snapR.retries.toList}"]
    if !snapR.redirects.isEmpty then
      all := all ++ ["CT7 H1 retry: unexpected redirect observation"]
    if snapR.completes.size != 1 ||
        !(expectLifecycleResponse "CT7 H1 retry" snapR.completes[0]! .get reqR.url
          200 1 0 0 8).isEmpty then
      all := all ++
        [s!"CT7 H1 retry: lifecycle mismatch {reprStr (snapR.completes.toList.map describeLifecycle)}"]
    let retryReqs := reqs.toList.filter (fun req => req.path == "/sretry")
    match retryReqs with
    | [first, second] =>
        if peerHeader? first "x-hop" != some "0" || peerHeader? first "x-attempt" != some "1"
            || peerHeader? first "x-trace" != some "1" then
          all := all ++ ["CT7 H1 retry: first attempt headers mismatch"]
        if peerHeader? second "x-hop" != some "0" || peerHeader? second "x-attempt" != some "2"
            || peerHeader? second "x-trace" != some "2" then
          all := all ++ ["CT7 H1 retry: second attempt headers mismatch"]
    | other =>
        all := all ++ [s!"CT7 H1 retry: expected two /sretry peer requests, got {other.length}"]
    -- Blocked source assertions.
    let expectedPayloadsBS : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 },
      { hop := 0, attempt := 1, direction := .request, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
    if snapBS.payloads != expectedPayloadsBS then
      all := all ++
        [s!"CT7 H1 blocked source: payloads mismatch {reprStr (snapBS.payloads.toList.map describePayload)}"]
    let expectedAttemptsBS : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 307 },
        bytes := { requestBytes := 5, responseBytes := 4 } }]
    if snapBS.attempts != expectedAttemptsBS then
      all := all ++
        [s!"CT7 H1 blocked source: attempts mismatch {reprStr (snapBS.attempts.toList.map describeAttemptObservation)}"]
    let expectedRedirectsBS : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 307 }, kind := .blocked }]
    if snapBS.redirects != expectedRedirectsBS then
      all := all ++
        [s!"CT7 H1 blocked source: redirects mismatch {reprStr snapBS.redirects.toList}"]
    if snapBS.completes.size != 1 ||
        !(expectLifecycleResponse "CT7 H1 blocked source" snapBS.completes[0]! .post
          reqBS.url 307 0 0 5 4).isEmpty then
      all := all ++
        [s!"CT7 H1 blocked source: lifecycle mismatch {reprStr (snapBS.completes.toList.map describeLifecycle)}"]
    let bsourceReqs := reqs.toList.filter (fun req => req.path == "/bsource")
    match bsourceReqs with
    | [req] =>
        if !bytesEqual "abcde".toUTF8 req.body then
          all := all ++
            [s!"CT7 H1 blocked source: /bsource peer body {describeBytes req.body}"]
    | other =>
        all := all ++
          [s!"CT7 H1 blocked source: expected one /bsource request with body abcde, got {other.length}"]
    if (reqs.toList.filter (fun req => req.path == "/btarget")).length != 0 then
      all := all ++ ["CT7 H1 blocked source: peer observed the blocked target request"]
    -- Blocked delivery assertions.
    let expectedPayloadsBD : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
    if snapBD.payloads != expectedPayloadsBD then
      all := all ++
        [s!"CT7 H1 blocked delivery: payloads mismatch {reprStr (snapBD.payloads.toList.map describePayload)}"]
    let expectedRedirectsBD : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .blocked }]
    if snapBD.redirects != expectedRedirectsBD then
      all := all ++
        [s!"CT7 H1 blocked delivery: redirects mismatch {reprStr snapBD.redirects.toList}"]
    if snapBD.completes.size != 1 ||
        !(expectLifecycleResponse "CT7 H1 blocked delivery" snapBD.completes[0]! .get
          reqBD.url 302 0 0 0 4).isEmpty then
      all := all ++
        [s!"CT7 H1 blocked delivery: lifecycle mismatch {reprStr (snapBD.completes.toList.map describeLifecycle)}"]
    if (reqs.toList.filter (fun req => req.path == "/dtarget")).length != 0 then
      all := all ++ ["CT7 H1 blocked delivery: peer observed the blocked target request"]
    -- Unsupported location assertions.
    let expectedPayloadsU : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 3 }]
    if snapU.payloads != expectedPayloadsU then
      all := all ++
        [s!"CT7 H1 unsupported: payloads mismatch {reprStr (snapU.payloads.toList.map describePayload)}"]
    let expectedAttemptsU : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 3 } }]
    if snapU.attempts != expectedAttemptsU then
      all := all ++
        [s!"CT7 H1 unsupported: attempts mismatch {reprStr (snapU.attempts.toList.map describeAttemptObservation)}"]
    let expectedRedirectsU : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .unsupportedLocation }]
    if snapU.redirects != expectedRedirectsU then
      all := all ++
        [s!"CT7 H1 unsupported: redirects mismatch {reprStr snapU.redirects.toList}"]
    if snapU.completes.size != 1 ||
        !(expectLifecycleFailure "CT7 H1 unsupported" snapU.completes[0]! .get reqU.url
          .unsupportedLocation 0 0 0 3).isEmpty then
      all := all ++
        [s!"CT7 H1 unsupported: lifecycle mismatch {reprStr (snapU.completes.toList.map describeLifecycle)}"]
    let slocReqs := reqs.toList.filter (fun req => req.path == "/sloc")
    if slocReqs.length != 1 then
      all := all ++
        [s!"CT7 H1 unsupported: expected one /sloc request, got {slocReqs.length}"]
    pure all
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/sstart" =>
        pure { status := "302", headers := #[("Location", "/sfinal")], body := "move".toUTF8 }
    | "/sfinal" =>
        pure { status := "200", headers := #[("x-peer", "final")], body := "final".toUTF8 }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT7-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let failRef ← Std.Mutex.new ([] : List String)
    let logD ← Std.Mutex.new ({} : TelemetryLog)
    let obsD := recordingObserver logD true
    let cfgD ← makeStandaloneConfig port .http2 (telemetry := obsD)
    let reqD ← makeRequestIO .get port "/sstart" []
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e cfgD controls with
      | .error error => noteFailures failRef [s!"CT7 H2 redirect new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqD .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT7 H2 redirect open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT7 H2 redirect" 200 "final".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapD ← snapshotLog logD
    let finalUrl : Url :=
      { scheme := "http", host := "127.0.0.1", port := some port, path := "/sfinal" }
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    if snapD.starts.size != 1 ||
        !(expectStreamAddress "CT7 H2 redirect" snapD.starts[0]! .get reqD.url .http2).isEmpty then
      all := all ++ ["CT7 H2 redirect: start mismatch"]
    if snapD.hops.size != 2 ||
        !hopRecordMatches snapD.hops[0]! 0 .get reqD.url [] ||
        !hopRecordMatches snapD.hops[1]! 1 .get finalUrl [] then
      all := all ++
        [s!"CT7 H2 redirect: hop records mismatch {reprStr (snapD.hops.toList.map (fun h => (h.ctx.hop, h.url.render)))}"]
    if snapD.attemptPreps.size != 2 ||
        !attemptPrepMatches snapD.attemptPreps[0]! 0 1 .get reqD.url [("x-hop", "0")] ||
        !attemptPrepMatches snapD.attemptPreps[1]! 1 1 .get finalUrl [("x-hop", "1")] then
      all := all ++
        [s!"CT7 H2 redirect: attemptPrep records mismatch {reprStr (snapD.attemptPreps.toList.map (fun p => (p.ctx.hop, p.ctx.attempt, p.url.render)))}"]
    let expectedPayloadsD : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 4 },
      { hop := 1, attempt := 1, direction := .response, bytes := 5 }]
    if snapD.payloads != expectedPayloadsD then
      all := all ++
        [s!"CT7 H2 redirect: payloads mismatch {reprStr (snapD.payloads.toList.map describePayload)}"]
    let expectedAttemptsD : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 302 },
        bytes := { requestBytes := 0, responseBytes := 4 } },
      { hop := 1, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 5 } }]
    if snapD.attempts != expectedAttemptsD then
      all := all ++
        [s!"CT7 H2 redirect: attempts mismatch {reprStr (snapD.attempts.toList.map describeAttemptObservation)}"]
    let expectedRedirectsD : Array Http.Telemetry.RedirectObservation := #[
      { hop := 0, status := { code := 302 }, kind := .followed }]
    if snapD.redirects != expectedRedirectsD then
      all := all ++
        [s!"CT7 H2 redirect: redirect observations mismatch {reprStr snapD.redirects.toList}"]
    if !snapD.retries.isEmpty then
      all := all ++ ["CT7 H2 redirect: unexpected retry observation"]
    if snapD.completes.size != 1 ||
        !(expectLifecycleResponse "CT7 H2 redirect" snapD.completes[0]! .get reqD.url
          200 0 1 0 9).isEmpty then
      all := all ++
        [s!"CT7 H2 redirect: lifecycle mismatch {reprStr (snapD.completes.toList.map describeLifecycle)}"]
    let startReqs := reqs.toList.filter (fun req => req.path == "/sstart")
    let finalReqs := reqs.toList.filter (fun req => req.path == "/sfinal")
    match startReqs, finalReqs with
    | [startReq], [finalReq] =>
        if h2HeaderValue? startReq "x-hop" != some "0"
            || h2HeaderValue? startReq "x-attempt" != some "1"
            || h2HeaderValue? startReq "x-trace" != some "1" then
          all := all ++ ["CT7 H2 redirect: /sstart headers mismatch"]
        if h2HeaderValue? finalReq "x-hop" != some "1"
            || h2HeaderValue? finalReq "x-attempt" != some "1"
            || h2HeaderValue? finalReq "x-trace" != some "1" then
          all := all ++ ["CT7 H2 redirect: /sfinal headers mismatch"]
        if startReq.connId != finalReq.connId then
          all := all ++ ["CT7 H2 redirect: followed hop used a different connection"]
    | _, _ =>
        all := all ++
          [s!"CT7 H2 redirect: expected one /sstart and one /sfinal peer request, got {startReqs.length}/{finalReqs.length}"]
    pure all
  finishRow "CT7" (f1 ++ f2)

/-! ## Row CT8 — pooled client sharing, openStreamOn/handle *On delegation and pre-start refusals -/

def runCT8 : IO Bool := do
  let pushExec ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientPush := LeanIn.Runtime.sharedPush pushExec
  let gateHandle ← Gate.new
  let handlerH1 : PeerRequest → IO ReplySpec := fun req => do
    match req.path with
    | "/pool-stream/a" => pure (mkReply "200 OK" [("x-peer", "a")] "AA".toUTF8)
    | "/pool-stream/b" => pure (mkReply "201 Created" [("x-peer", "b")] "BB".toUTF8)
    | "/on-standalone" => pure (mkReply "200 OK" [("x-peer", "on-s")] "standalone-on".toUTF8)
    | "/on-client" => pure (mkReply "200 OK" [("x-peer", "on-c")] "client-on".toUTF8)
    | "/on-handle" =>
        pure (mkPiecesReply "200 OK" [("x-peer", "handle")]
          #[("aa".toUTF8, none), ("bb".toUTF8, some gateHandle)])
    | "/on-cancel" => pure (mkReply "200 OK" [("x-peer", "cancel")] "cancel-body".toUTF8)
    | "/on-deadline" => pure (mkReply "200 OK" [("x-peer", "deadline")] "deadline-body".toUTF8)
    | "/control" => pure (mkReply "200 OK" [("x-peer", "control")] "control-body".toUTF8)
    | "/control-client" =>
        pure (mkReply "200 OK" [("x-peer", "control-client")] "client-control-body".toUTF8)
    | "/pool-identity/a" => pure (mkReply "200 OK" [("x-peer", "id")] "ID".toUTF8)
    | "/pool-identity/b" => pure (mkReply "200 OK" [("x-peer", "id")] "ID".toUTF8)
    | _ => pure (mkReply "200 OK" [] "ok".toUTF8)
  let f1 ← withPeerFailures clientPush handlerH1 "CT8-H1" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let eForeign ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let execPush := LeanIn.Runtime.sharedPush e
    let failRef ← Std.Mutex.new ([] : List String)
    let poolA ← TransportLeanin.Client.OriginPool.new e controls
    let logPool ← Std.Mutex.new ({} : TelemetryLog)
    let obsPool := recordingObserver logPool true
    let cfgPool := makeClientConfig .http1 (telemetry := obsPool) (pool := some poolA)
      (maxConnections := 1) (pendingLimit := 64)
    let reqPA ← makeRequestIO .get port "/pool-stream/a" []
    let reqPB ← makeRequestIO .get port "/pool-stream/b" []
    let logS ← Std.Mutex.new ({} : TelemetryLog)
    let obsS := recordingObserver logS true
    let cfgS ← makeStandaloneConfig port .http1 (telemetry := obsS)
    let reqOS ← makeRequestIO .get port "/on-standalone" []
    let logOC ← Std.Mutex.new ({} : TelemetryLog)
    let obsOC := recordingObserver logOC true
    let cfgOC := makeClientConfig .http1 (telemetry := obsOC)
    let reqOC ← makeRequestIO .get port "/on-client" []
    let logOH ← Std.Mutex.new ({} : TelemetryLog)
    let obsOH := recordingObserver logOH true
    let cfgOH ← makeStandaloneConfig port .http1 (telemetry := obsOH)
    let reqOH ← makeRequestIO .post port "/on-handle" [] "abc".toUTF8
    let logOCan ← Std.Mutex.new ({} : TelemetryLog)
    let obsOCan := recordingObserver logOCan true
    let cfgOCan ← makeStandaloneConfig port .http1 (telemetry := obsOCan)
    let reqOCan ← makeRequestIO .get port "/on-cancel" []
    let logODead ← Std.Mutex.new ({} : TelemetryLog)
    let obsODead := recordingObserver logODead true
    let cfgODead ← makeStandaloneConfig port .http1 (telemetry := obsODead)
    let reqODead ← makeRequestIO .get port "/on-deadline" []
    let logRef ← Std.Mutex.new ({} : TelemetryLog)
    let obsRef := recordingObserver logRef true
    let cfgRef ← makeStandaloneConfig port .http1 (telemetry := obsRef)
    let wrongReq : Request :=
      { method := .get
        url := { scheme := "https", host := "127.0.0.1", port := some port, path := "/wrong" } }
    let reqRefKind ← makeRequestIO .get port "/refuse-kind" []
    let logF ← Std.Mutex.new ({} : TelemetryLog)
    let obsF := recordingObserver logF true
    let cfgF := makeClientConfig .http1 (telemetry := obsF)
    let logId ← Std.Mutex.new ({} : TelemetryLog)
    let obsId := recordingObserver logId true
    let poolId ← TransportLeanin.Client.OriginPool.new e controls
    let cfgIdRec := makeClientConfig .http1 (telemetry := obsId) (pool := some poolId)
      (maxConnections := 1) (pendingLimit := 64)
    let cfgIdInert := makeClientConfig .http1 (pool := some poolId)
      (maxConnections := 1) (pendingLimit := 64)
    let reqIdA ← makeRequestIO .get port "/pool-identity/a" []
    let reqIdB ← makeRequestIO .get port "/pool-identity/b" []
    let idResponsesRef ← IO.mkRef (#[] : Array (String × Option Response))
    let eForeignCarriers ← LeanIn.Runtime.startCarriers eForeign 1
    let driver : LeanIn.Task.Async Unit := do
      -- Pooled concurrent HTTP/1.1 streams.
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgPool controls) with
      | .error error => noteFailures failRef [s!"CT8 H1 pool client new: {reprStr error}"]
      | .ok client => do
          match ← TransportLeanin.Client.Client.openStream client reqPA .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 H1 pool a open failed: {describeStreamFailure failure}"]
          | .ok handleA => do
              let tB ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.Client.openStream client reqPB .awaitOnly)
              let waitA ← TransportLeanin.Client.StreamHandle.await handleA
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 H1 pool a" 200 "AA".toUTF8 [] waitA)
              let hB ← LeanIn.Task.Async.await tB
              match hB with
              | .error failure =>
                  noteFailures failRef [s!"CT8 H1 pool b open failed: {describeStreamFailure failure}"]
              | .ok handleB => do
                  let waitB ← TransportLeanin.Client.StreamHandle.await handleB
                  let _ ← noteFailures failRef
                    (expectStreamResponse "CT8 H1 pool b" 201 "BB".toUTF8 [] waitB)
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error => noteFailures failRef [s!"CT8 H1 pool close: {reprStr error}"]
      let _ ← runUnpinnedIO execPush (TransportLeanin.Client.OriginPool.close poolA)
      -- Standalone.openStreamOn delegation.
      match ← TransportLeanin.Client.Standalone.new e cfgS controls with
      | .error error => noteFailures failRef [s!"CT8 openStreamOn standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStreamOn s 0 reqOS .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 standalone openStreamOn failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let nextOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectNextNone "CT8 standalone openStreamOn next?" nextOut)
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 standalone openStreamOn" 200 "standalone-on".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      -- Client.openStreamOn delegation.
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgOC controls) with
      | .error error => noteFailures failRef [s!"CT8 openStreamOn client new: {reprStr error}"]
      | .ok client => do
          match ← TransportLeanin.Client.Client.openStreamOn client 0 reqOC .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 client openStreamOn failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 client openStreamOn" 200 "client-on".toUTF8 [] waitOut)
              match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
              | none => pure ()
              | some error => noteFailures failRef [s!"CT8 client openStreamOn close: {reprStr error}"]
      -- Handle *On delegation.
      match ← TransportLeanin.Client.Standalone.new e cfgOH controls with
      | .error error => noteFailures failRef [s!"CT8 handle *On standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqOH .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT8 handle *On open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handle
              let _ ← noteFailures failRef
                (expectStreamIdNone "CT8 handle streamIdOn?" idOut)
              let headOut ← TransportLeanin.Client.StreamHandle.nextOn? handle
              let _ ← noteFailures failRef
                (expectHeadEvent "CT8 handle head" headOut 200)
              let dataOut ← TransportLeanin.Client.StreamHandle.nextOn? handle
              let _ ← noteFailures failRef
                (expectDataEvent "CT8 handle data" dataOut "aa".toUTF8)
              let _ ← LeanIn.Task.Async.ofIO (peer.release gateHandle)
              let wait1 ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 handle awaitOn" 200 "aabb".toUTF8 [] wait1)
              let snapBefore ← LeanIn.Task.Async.ofIO (snapshotLog logOH)
              let compOut ← TransportLeanin.Client.StreamHandle.completeOn handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT8 handle completeOn" compOut)
              let wait2 ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (match wait1, wait2 with
                 | .ok a, .ok b =>
                     if responseEqual a b then [] else ["CT8 handle repeated awaitOn differed"]
                 | _, _ => ["CT8 handle repeated awaitOn failed"])
              let snapAfter ← LeanIn.Task.Async.ofIO (snapshotLog logOH)
              let _ ← noteFailures failRef
                (if snapAfter.order == snapBefore.order then [] else
                 [s!"CT8 handle: completeOn/repeated awaitOn appended callbacks {reprStr snapAfter.order.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgOCan controls with
      | .error error => noteFailures failRef [s!"CT8 cancelOn standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqOCan .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT8 cancelOn open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancelOn handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT8 cancelOn" cancelOut)
              let snapCancelBefore ← LeanIn.Task.Async.ofIO (snapshotLog logOCan)
              let waitOut ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (expectStreamFailure "CT8 cancelOn awaitOn" isStreamCancelled
                  ".stream .cancelled" waitOut)
              let snapCancelAfter ← LeanIn.Task.Async.ofIO (snapshotLog logOCan)
              let _ ← noteFailures failRef
                (if snapCancelAfter.order == snapCancelBefore.order then [] else
                 [s!"CT8 cancelOn: later awaitOn appended callbacks {reprStr snapCancelAfter.order.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      match ← TransportLeanin.Client.Standalone.new e cfgODead controls with
      | .error error => noteFailures failRef [s!"CT8 deadlineOn standalone new: {reprStr error}"]
      | .ok s => do
          match ← TransportLeanin.Client.Standalone.openStream s reqODead .streaming with
          | .error failure =>
              noteFailures failRef [s!"CT8 deadlineOn open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadlineOn handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CT8 deadlineOn" deadlineOut)
              let snapDeadlineBefore ← LeanIn.Task.Async.ofIO (snapshotLog logODead)
              let waitOut ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (expectStreamFailure "CT8 deadlineOn awaitOn" isStreamDeadline
                  ".stream .deadline" waitOut)
              let snapDeadlineAfter ← LeanIn.Task.Async.ofIO (snapshotLog logODead)
              let _ ← noteFailures failRef
                (if snapDeadlineAfter.order == snapDeadlineBefore.order then [] else
                 [s!"CT8 deadlineOn: later awaitOn appended callbacks {reprStr snapDeadlineAfter.order.toList}"])
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      -- Standalone pre-start refusals and valid control.
      match ← TransportLeanin.Client.Standalone.new e cfgRef controls with
      | .error error => noteFailures failRef [s!"CT8 refusals standalone new: {reprStr error}"]
      | .ok s => do
          let wrongOut ← TransportLeanin.Client.Standalone.openStream s wrongReq .awaitOnly
          match wrongOut with
          | .error _ =>
              let _ ← noteFailures failRef
                (expectStreamFailure "CT8 wrong destination" isStreamWrongDestination
                  ".stream (.transport (.wrongDestination _ _))" wrongOut)
          | .ok _ => noteFailures failRef ["CT8 wrong destination unexpectedly succeeded"]
          let snapWrong ← LeanIn.Task.Async.ofIO (snapshotLog logRef)
          let _ ← noteFailures failRef
            (if snapWrong.isEmpty then [] else
             [s!"CT8 wrong destination emitted callbacks {reprStr snapWrong.order.toList}"])
          let kindOut ← TransportLeanin.Client.Standalone.openStream s reqRefKind .duplex
              (options := { retainBody := false })
          match kindOut with
          | .error _ =>
              let _ ← noteFailures failRef
                (expectStreamFailure "CT8 unsupported kind" (isStreamUnsupportedKind .duplex)
                  ".refusal (.unsupportedKind .duplex)" kindOut)
          | .ok _ => noteFailures failRef ["CT8 unsupported kind unexpectedly succeeded"]
          let snapKind ← LeanIn.Task.Async.ofIO (snapshotLog logRef)
          let _ ← noteFailures failRef
            (if snapKind.isEmpty then [] else
             [s!"CT8 unsupported kind emitted callbacks {reprStr snapKind.order.toList}"])
          match ← TransportLeanin.Client.Standalone.openStream s (getRequest port "/control") .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 control open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 control" 200 "control-body".toUTF8 [] waitOut)
              let _ ← TransportLeanin.Client.Standalone.close s
              pure ()
      -- Client pre-start refusals and valid control.
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgF controls) with
      | .error error => noteFailures failRef [s!"CT8 client refusals new: {reprStr error}"]
      | .ok client => do
          let foreignOut ← runOnForeignExecutor eForeign execPush
            (TransportLeanin.Client.Client.openStream client (getRequest port "/foreign") .awaitOnly)
          let _ ← noteFailures failRef
            (expectStreamFailure "CT8 client foreign executor" isStreamWrongWorker
              ".refusal .wrongWorker" foreignOut)
          let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
          let unboundOut? ← LeanIn.Task.Async.ofIO
            (runStepCapture (TransportLeanin.Client.Client.openStream client
              (getRequest port "/unbound") .awaitOnly) unboundCtx)
          match unboundOut? with
          | some out =>
              let _ ← noteFailures failRef
                (expectStreamFailure "CT8 client unbound context" isStreamUnbound
                  ".refusal .unboundContext" out)
          | none => noteFailures failRef ["CT8 client unbound context captured no outcome"]
          let snapClientRef ← LeanIn.Task.Async.ofIO (snapshotLog logF)
          let _ ← noteFailures failRef
            (if snapClientRef.isEmpty then [] else
             [s!"CT8 client refusals emitted callbacks {reprStr snapClientRef.order.toList}"])
          match ← TransportLeanin.Client.Client.openStream client
              (getRequest port "/control-client") .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 client control open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamResponse "CT8 client control" 200 "client-control-body".toUTF8 [] waitOut)
              pure ()
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error => noteFailures failRef [s!"CT8 client refusals close: {reprStr error}"]
      -- Pool identity with recording and inert clients.
      let recOut ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgIdRec controls)
      let inertOut ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgIdInert controls)
      match recOut, inertOut with
      | .ok clientRec, .ok clientInert => do
          match ← TransportLeanin.Client.Client.openStream clientRec reqIdA .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 pool identity rec open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitRec ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← LeanIn.Task.Async.ofIO (idResponsesRef.modify fun arr => arr.push
                ("rec", exceptOk? waitRec))
          match ← TransportLeanin.Client.Client.openStream clientInert reqIdB .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 pool identity inert open failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let waitInert ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← LeanIn.Task.Async.ofIO (idResponsesRef.modify fun arr => arr.push
                ("inert", exceptOk? waitInert))
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close clientRec) with
          | none => pure ()
          | some error => noteFailures failRef [s!"CT8 pool identity rec close: {reprStr error}"]
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close clientInert) with
          | none => pure ()
          | some error => noteFailures failRef [s!"CT8 pool identity inert close: {reprStr error}"]
      | _, _ => noteFailures failRef ["CT8 pool identity clients could not be created"]
      let _ ← runUnpinnedIO execPush (TransportLeanin.Client.OriginPool.close poolId)
      pure ()
    try
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
    catch error => do
      finishCarriers eForeignCarriers
      throw error
    finishCarriers eForeignCarriers
    let failures ← failRef.atomically do pure (← get)
    let snapPool ← snapshotLog logPool
    let snapS ← snapshotLog logS
    let snapOC ← snapshotLog logOC
    let snapOH ← snapshotLog logOH
    let snapOCan ← snapshotLog logOCan
    let snapODead ← snapshotLog logODead
    let snapRef ← snapshotLog logRef
    let snapF ← snapshotLog logF
    let snapId ← snapshotLog logId
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    -- Pooled H1 stream span assertions.
    if snapPool.starts.size != 2 then
      all := all ++ [s!"CT8 H1 pool: expected 2 starts, got {snapPool.starts.size}"]
    else
      for start in snapPool.starts.toList do
        if start.method != .get || start.protocol != some Http.Protocol.Selected.http1
            || (start.url != reqPA.url && start.url != reqPB.url) then
          all := all ++ [s!"CT8 H1 pool: start not bound to pooled URL {reprStr (start.method.toString, start.url.render)}"]
      if !(snapPool.starts.toList.any (fun s => s.url == reqPA.url))
          || !(snapPool.starts.toList.any (fun s => s.url == reqPB.url)) then
        all := all ++ ["CT8 H1 pool: starts did not include both pooled URLs"]
    let hopsBoundPool := snapPool.hops.toList.length == 2
      && snapPool.hops.toList.all (fun hop =>
          hop.ctx.hop == 0 && hop.method == .get
            && (hop.url == reqPA.url || hop.url == reqPB.url))
      && snapPool.hops.toList.any (fun h => h.url == reqPA.url)
      && snapPool.hops.toList.any (fun h => h.url == reqPB.url)
    if !hopsBoundPool then
      all := all ++ ["CT8 H1 pool: hop records not bound to both pooled URLs"]
    let prepsBoundPool := snapPool.attemptPreps.toList.length == 2
      && snapPool.attemptPreps.toList.all (fun prep =>
          prep.ctx.hop == 0 && prep.ctx.attempt == 1 && prep.method == .get
            && (prep.url == reqPA.url || prep.url == reqPB.url))
      && snapPool.attemptPreps.toList.any (fun p => p.url == reqPA.url)
      && snapPool.attemptPreps.toList.any (fun p => p.url == reqPB.url)
    if !prepsBoundPool then
      all := all ++ ["CT8 H1 pool: attempt-prep records not bound to both pooled URLs"]
    if snapPool.payloads.toList.length != 2
        || !snapPool.payloads.toList.all (fun p =>
            p.hop == 0 && p.attempt == 1 && p.direction == .response && p.bytes == 2) then
      all := all ++
        [s!"CT8 H1 pool: payloads mismatch {reprStr (snapPool.payloads.toList.map describePayload)}"]
    let attemptsPoolBound :=
      snapPool.attempts.toList.length == 2
        && snapPool.attempts.toList.all (fun a =>
            a.hop == 0 && a.attempt == 1 && a.bytes.requestBytes == 0
              && a.bytes.responseBytes == 2
              && (a.outcome == .response { code := 200 }
                  || a.outcome == .response { code := 201 }))
        && snapPool.attempts.toList.any (fun a => a.outcome == .response { code := 200 })
        && snapPool.attempts.toList.any (fun a => a.outcome == .response { code := 201 })
    if !attemptsPoolBound then
      all := all ++
        [s!"CT8 H1 pool: attempt records mismatch {reprStr (snapPool.attempts.toList.map describeAttemptObservation)}"]
    for (label, url, status) in
        [("CT8 H1 pool a", reqPA.url, 200), ("CT8 H1 pool b", reqPB.url, 201)] do
      let matched := snapPool.completes.toList.filter (fun c => c.url == url)
      match matched with
      | [complete] =>
          all := all ++ expectLifecycleResponse label complete .get url status 0 0 0 2
      | _ => all := all ++ [s!"{label}: expected one lifecycle, got {matched.length}"]
    if !snapPool.retries.isEmpty || !snapPool.redirects.isEmpty then
      all := all ++ ["CT8 H1 pool: unexpected retry or redirect observations"]
    let poolReqs := reqs.toList.filter fun req =>
      req.path == "/pool-stream/a" || req.path == "/pool-stream/b"
    match poolReqs with
    | [ra, rb] =>
        if ra.connId != rb.connId then
          all := all ++ ["CT8 H1 pool: pooled streams used different connections"]
        if peerHeader? ra "x-hop" != some "0" || peerHeader? ra "x-attempt" != some "1"
            || peerHeader? rb "x-hop" != some "0" || peerHeader? rb "x-attempt" != some "1" then
          all := all ++ ["CT8 H1 pool: injected headers missing on pooled request"]
    | other => all := all ++ [s!"CT8 H1 pool: expected two pooled peer requests, got {other.length}"]
    -- openStreamOn assertions.
    if snapS.starts.size != 1 || snapS.completes.size != 1
        || snapS.hops.size != 1 || snapS.attemptPreps.size != 1
        || snapS.attempts.size != 1 then
      all := all ++
        [s!"CT8 standalone openStreamOn: expected one span, got starts {snapS.starts.size} hops {snapS.hops.size} preps {snapS.attemptPreps.size} attempts {snapS.attempts.size} completes {snapS.completes.size}"]
    else do
      all := all ++ expectStreamAddress "CT8 standalone openStreamOn" snapS.starts[0]! .get reqOS.url .http1
      if !hopRecordMatches snapS.hops[0]! 0 .get reqOS.url [] then
        all := all ++ ["CT8 standalone openStreamOn: hop 0 record mismatch"]
      if !attemptPrepMatches snapS.attemptPreps[0]! 0 1 .get reqOS.url [("x-hop", "0")] then
        all := all ++ ["CT8 standalone openStreamOn: attemptPrep (0,1) record mismatch"]
      let expectedAttemptS : Array Http.Telemetry.AttemptObservation := #[
        { hop := 0, attempt := 1, outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := "standalone-on".toUTF8.size } }]
      if snapS.attempts != expectedAttemptS then
        all := all ++
          [s!"CT8 standalone openStreamOn: attempts mismatch {reprStr (snapS.attempts.toList.map describeAttemptObservation)}"]
      all := all ++
        expectLifecycleResponse "CT8 standalone openStreamOn" snapS.completes[0]! .get
          reqOS.url 200 0 0 0 "standalone-on".toUTF8.size
    if snapOC.starts.size != 1 || snapOC.completes.size != 1
        || snapOC.hops.size != 1 || snapOC.attemptPreps.size != 1
        || snapOC.attempts.size != 1 then
      all := all ++
        [s!"CT8 client openStreamOn: expected one span, got starts {snapOC.starts.size} hops {snapOC.hops.size} preps {snapOC.attemptPreps.size} attempts {snapOC.attempts.size} completes {snapOC.completes.size}"]
    else do
      all := all ++ expectStreamAddress "CT8 client openStreamOn" snapOC.starts[0]! .get reqOC.url .http1
      if !hopRecordMatches snapOC.hops[0]! 0 .get reqOC.url [] then
        all := all ++ ["CT8 client openStreamOn: hop 0 record mismatch"]
      if !attemptPrepMatches snapOC.attemptPreps[0]! 0 1 .get reqOC.url [("x-hop", "0")] then
        all := all ++ ["CT8 client openStreamOn: attemptPrep (0,1) record mismatch"]
      let expectedAttemptOC : Array Http.Telemetry.AttemptObservation := #[
        { hop := 0, attempt := 1, outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := "client-on".toUTF8.size } }]
      if snapOC.attempts != expectedAttemptOC then
        all := all ++
          [s!"CT8 client openStreamOn: attempts mismatch {reprStr (snapOC.attempts.toList.map describeAttemptObservation)}"]
      all := all ++
        expectLifecycleResponse "CT8 client openStreamOn" snapOC.completes[0]! .get
          reqOC.url 200 0 0 0 "client-on".toUTF8.size
    match reqs.toList.find? (fun req => req.path == "/on-standalone") with
    | none => all := all ++ ["CT8 standalone openStreamOn: peer recorded no /on-standalone request"]
    | some req =>
        if req.method != "GET" || peerHeader? req "x-hop" != some "0"
            || peerHeader? req "x-attempt" != some "1"
            || peerHeader? req "x-trace" != some "1" then
          all := all ++
            [s!"CT8 standalone openStreamOn: peer request method {req.method} headers x-hop {reprStr (peerHeader? req "x-hop")} x-attempt {reprStr (peerHeader? req "x-attempt")} x-trace {reprStr (peerHeader? req "x-trace")}"]
    match reqs.toList.find? (fun req => req.path == "/on-client") with
    | none => all := all ++ ["CT8 client openStreamOn: peer recorded no /on-client request"]
    | some req =>
        if req.method != "GET" || peerHeader? req "x-hop" != some "0"
            || peerHeader? req "x-attempt" != some "1"
            || peerHeader? req "x-trace" != some "1" then
          all := all ++
            [s!"CT8 client openStreamOn: peer request method {req.method} headers x-hop {reprStr (peerHeader? req "x-hop")} x-attempt {reprStr (peerHeader? req "x-attempt")} x-trace {reprStr (peerHeader? req "x-trace")}"]
    -- Handle *On assertions.
    if snapOH.starts.size != 1 ||
        !(expectStreamAddress "CT8 handle" snapOH.starts[0]! .post reqOH.url .http1).isEmpty then
      all := all ++ ["CT8 handle: start mismatch"]
    let expectedPayloadsOH : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .request, bytes := 3 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 },
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapOH.payloads != expectedPayloadsOH then
      all := all ++
        [s!"CT8 handle: payloads mismatch {reprStr (snapOH.payloads.toList.map describePayload)}"]
    let expectedAttemptsOH : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 3, responseBytes := 4 } }]
    if snapOH.attempts != expectedAttemptsOH then
      all := all ++ ["CT8 handle: attempts mismatch"]
    if snapOH.completes.size != 1 ||
        !(expectLifecycleResponse "CT8 handle" snapOH.completes[0]! .post reqOH.url
          200 0 0 3 4).isEmpty then
      all := all ++
        [s!"CT8 handle: lifecycle mismatch {reprStr (snapOH.completes.toList.map describeLifecycle)}"]
    if snapOCan.completes.size != 1 ||
        !(expectLifecycleFailure "CT8 cancelOn" snapOCan.completes[0]! .get reqOCan.url
          .cancelled 0 0 0 0).isEmpty then
      all := all ++
        [s!"CT8 cancelOn: lifecycle mismatch {reprStr (snapOCan.completes.toList.map describeLifecycle)}"]
    if !snapOCan.attempts.isEmpty then
      all := all ++ ["CT8 cancelOn: expected no attempt observation"]
    if snapODead.completes.size != 1 ||
        !(expectLifecycleFailure "CT8 deadlineOn" snapODead.completes[0]! .get reqODead.url
          .deadline 0 0 0 0).isEmpty then
      all := all ++
        [s!"CT8 deadlineOn: lifecycle mismatch {reprStr (snapODead.completes.toList.map describeLifecycle)}"]
    if !snapODead.attempts.isEmpty then
      all := all ++ ["CT8 deadlineOn: expected no attempt observation"]
    -- Pre-start refusal/control assertions.
    if snapRef.starts.size != 1 || snapRef.completes.size != 1 then
      all := all ++ ["CT8 refusals: valid control did not record one span"]
    if snapF.starts.size != 1 || snapF.completes.size != 1 then
      all := all ++ ["CT8 client refusals: valid control did not record one span"]
    -- Pool identity assertions.
    if snapId.starts.size != 1 || snapId.completes.size != 1 ||
        !(expectStreamAddress "CT8 pool identity" snapId.starts[0]! .get reqIdA.url .http1).isEmpty then
      all := all ++ ["CT8 pool identity: recording client span mismatch"]
    else do
      all := all ++
        expectLifecycleResponse "CT8 pool identity" snapId.completes[0]! .get
          reqIdA.url 200 0 0 0 2
    let expectedAttemptsId : Array Http.Telemetry.AttemptObservation := #[
      { hop := 0, attempt := 1, outcome := .response { code := 200 },
        bytes := { requestBytes := 0, responseBytes := 2 } }]
    if snapId.attempts != expectedAttemptsId then
      all := all ++
        [s!"CT8 pool identity: attempts mismatch {reprStr (snapId.attempts.toList.map describeAttemptObservation)}"]
    let expectedPayloadsId : Array Http.Telemetry.PayloadObservation := #[
      { hop := 0, attempt := 1, direction := .response, bytes := 2 }]
    if snapId.payloads != expectedPayloadsId then
      all := all ++
        [s!"CT8 pool identity: payloads mismatch {reprStr (snapId.payloads.toList.map describePayload)}"]
    let idResponses ← idResponsesRef.get
    let recResp? := match idResponses.toList.find? (fun p => p.1 == "rec") with
      | some (_, response?) => response?
      | none => none
    let inertResp? := match idResponses.toList.find? (fun p => p.1 == "inert") with
      | some (_, response?) => response?
      | none => none
    match recResp?, inertResp? with
    | some r, some i =>
        if !responseEqual r i then
          all := all ++
            [s!"CT8 pool identity: recording response {describeResponse r} differs from inert {describeResponse i}"]
    | _, _ => all := all ++ ["CT8 pool identity: missing recording or inert response"]
    let idReqs := reqs.toList.filter fun req =>
      req.path == "/pool-identity/a" || req.path == "/pool-identity/b"
    match idReqs with
    | [ra, rb] =>
        if ra.connId != rb.connId then
          all := all ++ ["CT8 pool identity: recording and inert clients did not share a connection"]
        if peerHeader? ra "x-hop" != some "0" || peerHeader? ra "x-attempt" != some "1" then
          all := all ++ ["CT8 pool identity: recording request missing injected headers"]
        if peerHeader? rb "x-hop" != none || peerHeader? rb "x-attempt" != none
            || peerHeader? rb "x-trace" != none then
          all := all ++ ["CT8 pool identity: inert request carried telemetry headers"]
    | other => all := all ++ [s!"CT8 pool identity: expected two peer requests, got {other.length}"]
    pure all
  let handlerH2 : H2Handler := fun req => do
    match req.path with
    | "/h2-pool-stream/a" =>
        pure { status := "200", headers := #[("x-peer", "ha")], body := "HA".toUTF8 }
    | "/h2-pool-stream/b" =>
        pure { status := "201", headers := #[("x-peer", "hb")], body := "HB".toUTF8 }
    | _ => pure { status := "200", body := "ok".toUTF8 }
  let f2 ← withH2PeerFailures clientPush handlerH2 "CT8-H2" fun peer => do
    let port := peer.port
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let execPush := LeanIn.Runtime.sharedPush e
    let failRef ← Std.Mutex.new ([] : List String)
    let poolH2 ← TransportLeanin.Client.OriginPool.new e controls
    let logH2 ← Std.Mutex.new ({} : TelemetryLog)
    let obsH2 := recordingObserver logH2 true
    let cfgH2 := makeClientConfig .http2 (telemetry := obsH2) (pool := some poolH2)
      (maxConnections := 1) (pendingLimit := 64)
    let reqHA ← makeRequestIO .get port "/h2-pool-stream/a" []
    let reqHB ← makeRequestIO .get port "/h2-pool-stream/b" []
    let driver : LeanIn.Task.Async Unit := do
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfgH2 controls) with
      | .error error => noteFailures failRef [s!"CT8 H2 pool client new: {reprStr error}"]
      | .ok client => do
          match ← TransportLeanin.Client.Client.openStream client reqHA .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"CT8 H2 pool a open failed: {describeStreamFailure failure}"]
          | .ok handleA => do
              match ← TransportLeanin.Client.Client.openStream client reqHB .awaitOnly with
              | .error failure =>
                  noteFailures failRef [s!"CT8 H2 pool b open failed: {describeStreamFailure failure}"]
              | .ok handleB => do
                  let waitA ← TransportLeanin.Client.StreamHandle.await handleA
                  let _ ← noteFailures failRef
                    (expectStreamResponse "CT8 H2 pool a" 200 "HA".toUTF8 [] waitA)
                  let waitB ← TransportLeanin.Client.StreamHandle.await handleB
                  let _ ← noteFailures failRef
                    (expectStreamResponse "CT8 H2 pool b" 201 "HB".toUTF8 [] waitB)
          match ← runUnpinnedIO execPush (TransportLeanin.Client.Client.close client) with
          | none => pure ()
          | some error => noteFailures failRef [s!"CT8 H2 pool close: {reprStr error}"]
      let _ ← runUnpinnedIO execPush (TransportLeanin.Client.OriginPool.close poolH2)
      pure ()
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let failures ← failRef.atomically do pure (← get)
    let snapH2 ← snapshotLog logH2
    let reqs ← peer.requestsSnapshot
    let mut all := failures
    if snapH2.starts.size != 2 then
      all := all ++ [s!"CT8 H2 pool: expected 2 starts, got {snapH2.starts.size}"]
    else
      for start in snapH2.starts.toList do
        if start.method != .get || start.protocol != some Http.Protocol.Selected.http2
            || (start.url != reqHA.url && start.url != reqHB.url) then
          all := all ++ ["CT8 H2 pool: start not bound to pooled URL"]
      if !(snapH2.starts.toList.any (fun s => s.url == reqHA.url))
          || !(snapH2.starts.toList.any (fun s => s.url == reqHB.url)) then
        all := all ++ ["CT8 H2 pool: starts did not include both pooled URLs"]
    let hopsBoundH2 := snapH2.hops.toList.length == 2
      && snapH2.hops.toList.all (fun hop =>
          hop.ctx.hop == 0 && hop.method == .get
            && (hop.url == reqHA.url || hop.url == reqHB.url))
      && snapH2.hops.toList.any (fun h => h.url == reqHA.url)
      && snapH2.hops.toList.any (fun h => h.url == reqHB.url)
    if !hopsBoundH2 then
      all := all ++ ["CT8 H2 pool: hop records not bound to both pooled URLs"]
    let prepsBoundH2 := snapH2.attemptPreps.toList.length == 2
      && snapH2.attemptPreps.toList.all (fun prep =>
          prep.ctx.hop == 0 && prep.ctx.attempt == 1 && prep.method == .get
            && (prep.url == reqHA.url || prep.url == reqHB.url))
      && snapH2.attemptPreps.toList.any (fun p => p.url == reqHA.url)
      && snapH2.attemptPreps.toList.any (fun p => p.url == reqHB.url)
    if !prepsBoundH2 then
      all := all ++ ["CT8 H2 pool: attempt-prep records not bound to both pooled URLs"]
    if snapH2.payloads.toList.length != 2
        || !snapH2.payloads.toList.all (fun p =>
            p.hop == 0 && p.attempt == 1 && p.direction == .response && p.bytes == 2) then
      all := all ++ ["CT8 H2 pool: payloads mismatch"]
    let attemptsH2Bound :=
      snapH2.attempts.toList.length == 2
        && snapH2.attempts.toList.all (fun a =>
            a.hop == 0 && a.attempt == 1 && a.bytes.requestBytes == 0
              && a.bytes.responseBytes == 2
              && (a.outcome == .response { code := 200 }
                  || a.outcome == .response { code := 201 }))
        && snapH2.attempts.toList.any (fun a => a.outcome == .response { code := 200 })
        && snapH2.attempts.toList.any (fun a => a.outcome == .response { code := 201 })
    if !attemptsH2Bound then
      all := all ++
        [s!"CT8 H2 pool: attempt records mismatch {reprStr (snapH2.attempts.toList.map describeAttemptObservation)}"]
    for (label, url, status) in
        [("CT8 H2 pool a", reqHA.url, 200), ("CT8 H2 pool b", reqHB.url, 201)] do
      let matched := snapH2.completes.toList.filter (fun c => c.url == url)
      match matched with
      | [complete] =>
          all := all ++ expectLifecycleResponse label complete .get url status 0 0 0 2
      | _ => all := all ++ [s!"{label}: expected one lifecycle, got {matched.length}"]
    if !snapH2.retries.isEmpty || !snapH2.redirects.isEmpty then
      all := all ++ ["CT8 H2 pool: unexpected retry or redirect observations"]
    let h2Reqs := reqs.toList.filter fun req =>
      req.path == "/h2-pool-stream/a" || req.path == "/h2-pool-stream/b"
    match h2Reqs with
    | [ra, rb] =>
        if ra.connId != rb.connId then
          all := all ++ ["CT8 H2 pool: pooled streams used different connections"]
        if h2HeaderValue? ra "x-hop" != some "0" || h2HeaderValue? ra "x-attempt" != some "1"
            || h2HeaderValue? rb "x-hop" != some "0" || h2HeaderValue? rb "x-attempt" != some "1" then
          all := all ++ ["CT8 H2 pool: injected headers missing on pooled request"]
    | other => all := all ++ [s!"CT8 H2 pool: expected two pooled peer requests, got {other.length}"]
    pure all
  finishRow "CT8" (f1 ++ f2)

/-! ## Entry point -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← runCT1) && ok
  ok := (← runCT2) && ok
  ok := (← runCT3) && ok
  ok := (← runCT4) && ok
  ok := (← runCT5) && ok
  ok := (← runCT6) && ok
  ok := (← runCT7) && ok
  ok := (← runCT8) && ok
  pure (if ok then 0 else 1)

end ClientTelemetryContract

def main : IO UInt32 := ClientTelemetryContract.run
