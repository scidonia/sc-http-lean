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
    refusals (`maxAttempts := 0`, wrong destination) while a valid control
    records a non-empty log.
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

def H2ConnState.sendReply (ctx : H2ConnState) (streamId : UInt32)
    (reply : H2Reply) : LeanIn.Task.EAsync IO.Error Unit := do
  let fields :=
    #[({ name := ":status".toUTF8, value := reply.status.toUTF8 } :
        Http.H2.Codec.Hpack.HeaderField)]
      ++ reply.headers.map fun (name, value) =>
        ({ name := name.toUTF8, value := value.toUTF8 } :
          Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let headFlags :=
    if reply.body.isEmpty then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  let _ ← ctx.sendFrame {
    frameType := .headers
    flags := headFlags
    streamId := streamId
    payload := block }
  if reply.body.isEmpty then
    pure ()
  else
    let _ ← ctx.sendFrame {
      frameType := .data
      flags := Http.H2.Codec.Flags.endStream
      streamId := streamId
      payload := reply.body }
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

/-! ## Entry point -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← runCT1) && ok
  ok := (← runCT2) && ok
  ok := (← runCT3) && ok
  ok := (← runCT4) && ok
  pure (if ok then 0 else 1)

end ClientTelemetryContract

def main : IO UInt32 := ClientTelemetryContract.run
