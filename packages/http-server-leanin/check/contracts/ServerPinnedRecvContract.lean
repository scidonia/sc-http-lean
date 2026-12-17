/-
  Server and UpgradeChannel pinned receive controls: the public routes and the upgrade channel
  read their connections through `PinnedConn.recvWith?` under the route's clock and per-call
  controls, and the typed observations reach the caller through the public surfaces.

  Actor: the contract executable acts as a public consumer of `HttpServerLeanin`. It calls
  `serve`, `serveUpgrade`, `serveDispatchedWithReport` and `serveDispatched` with the trailing
  public `readControls : PinnedReadControls` parameter, supplies scripted `PinnedHandler`,
  `PinnedUpgradeHandler` and inline `DispatchHandler` values, observes the public
  `Http.BodyRead` returned by `PinnedRequest.body.next`, and calls public
  `UpgradeChannel.recv` and `UpgradeChannel.recvWith?` on a handover channel. Its loopback
  clients are check-owned `Std.Async.TCP.Socket.Client` sockets.

  Boundary: the public route results (`.k ()` or `.error (.userError …)`), the `DispatchReport`
  returned by the reported route, the real loopback wire read by the client (response bytes,
  parsed response head, connection close), the public typed `Http.BodyRead` delivered to a
  handler, and the public `UpgradeChannel.recvWith?` typed outcome
  `Except LeanIn.Net.Error (Option (Option ByteArray))` or the named `IO.Error.userError`
  thrown by `UpgradeChannel.recv`. Controls enter only through public `PinnedReadControls`
  (`clock?`, `stop?`, `readDeadline?`) at the trailing route parameter and public
  `LeanIn.Runtime.PinnedRecvControls` (`size`, `deadline`, `stop`) at
  `UpgradeChannel.recvWith?`.

  Rows:
    `server-head-stop-typed` — a pre-fired route stop makes `serve`'s request-head read fail
      with `"the request head read was stopped"` and close the connection with no response byte;
      a wrapped non-swept harness clock whose route read deadline is advanced expires the head
      read with `"the request head read expired"`; the default controls serve a complete request
      and parse to the scripted status and body bytes.
    `server-body-stop-typed` — after the handler enters and pull of `request.body.next` is
      released, firing the route stop makes the pull return `.error "the request body read was
      stopped"`, and advancing the wrapped harness clock past the route read deadline makes it
      return `.error "the request body read expired"`; each handler response still parses on the
      client wire and the route settles `.ok ()`.
    `dispatched-head-body-stop-typed` — the inline selection on `serveDispatchedWithReport`
      observes the same head stop, head deadline, body stop and body deadline bounds, and
      `serveDispatched` forwards the trailing controls to its reported route; a default-control
      keep-alive pair of requests parses to the scripted status and body bytes.
    `upgrade-channel-recvd-typed` — on a `serveUpgrade` handover, `UpgradeChannel.recvWith?`
      returns data bytes, clean end of stream `.ok (some none)`, the pre-fired per-call stop
      `.error .cancelled` and the per-call deadline `.ok none`; `UpgradeChannel.recv` returns
      data then end of stream under default controls and throws the named user error
      `"UpgradeChannel.recv: the receive was stopped"` when the route-carried stop is fired.
    `upgrade-channel-recv-deadline-typed` — after the handover entry gate, advancing the wrapped
      harness clock past the route read deadline makes `UpgradeChannel.recv` throw the named
      user error `"UpgradeChannel.recv: the receive expired"` and the route settles with that
      exact error.

  Determinism: each part builds a fresh executor, loopback route, announce, gates and recorder.
  Stop tokens are public `LeanIn.Task.Task Unit` values built from `Join.new` and `Cancel.new`;
  pre-fired stops fire before the route call, and body/handover stops fire behind entry/proceed
  gates before the controlled read is issued. Deadline rows use a fresh
  `LeanIn.Runtime.HarnessClock` wrapped by a check-owned recording clock that preserves `now`
  and `swept` and delegates `schedule` and `scheduleCancel` while counting arms and signalling an
  armed gate; the check advances the harness clock only after the read arms. No live clock, sleep
  or external network is used.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-server-pinned-recv-contract
    lake exe http-server-leanin-server-pinned-recv-contract
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace ServerPinnedRecvContract

/-! ## Reporting -/

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- The failures gathered by one row, with every entry naming the expected and observed value. -/
structure Failures where
  items : IO.Ref (Array String)

def Failures.new : IO Failures := do
  pure { items := ← IO.mkRef (#[] : Array String) }

def Failures.add (f : Failures) (detail : String) : IO Unit :=
  f.items.modify fun entries => entries.push detail

def Failures.finish (f : Failures) (label : String) : IO Bool := do
  let entries ← f.items.get
  if entries.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: {String.intercalate "; " entries.toList}"
    pure false

def Failures.checkEqNat (f : Failures) (what : String) (expected actual : Nat) : IO Unit :=
  if expected == actual then pure ()
  else f.add s!"{what}: expected {expected}, observed {actual}"

def Failures.checkEqBytes (f : Failures) (what : String)
    (expected actual : ByteArray) : IO Unit :=
  if expected == actual then pure ()
  else f.add s!"{what}: expected {describeBytes expected}, observed {describeBytes actual}"

def Failures.checkThat (f : Failures) (what : String) (detail : String)
    (condition : Bool) : IO Unit :=
  if condition then pure ()
  else f.add s!"{what}: {detail}"

def describeError (error : IO.Error) : String :=
  match error with
  | .userError detail => s!"userError {reprStr detail}"
  | other => toString other

def describeRouteOutcome : Except IO.Error Unit → String
  | .ok () => ".ok ()"
  | .error error => s!".error ({describeError error})"

def Failures.checkRouteOk (f : Failures) (what : String)
    (outcome : Except IO.Error Unit) : IO Unit :=
  match outcome with
  | .ok () => pure ()
  | .error _ =>
      f.add s!"{what}: expected route outcome .ok (), observed {describeRouteOutcome outcome}"

def Failures.checkRouteUserError (f : Failures) (what : String) (expected : String)
    (outcome : Except IO.Error Unit) : IO Unit :=
  match outcome with
  | .error (.userError detail) =>
      if detail == expected then pure ()
      else
        f.add s!"{what}: expected route outcome .error (.userError {reprStr expected}), \
          observed {describeRouteOutcome outcome}"
  | _ =>
      f.add s!"{what}: expected route outcome .error (.userError {reprStr expected}), \
        observed {describeRouteOutcome outcome}"

def describeBodyRead : Http.BodyRead → String
  | .piece bytes => s!".piece {describeBytes bytes}"
  | .end => ".end"
  | .error detail => s!".error {reprStr detail}"

def Failures.checkBodyReadError (f : Failures) (what : String) (expected : String)
    (actual? : Option Http.BodyRead) : IO Unit :=
  match actual? with
  | none => f.add s!"{what}: expected .error {reprStr expected}, observed no body read"
  | some (.error detail) =>
      if detail == expected then pure ()
      else
        f.add s!"{what}: expected .error {reprStr expected}, observed .error {reprStr detail}"
  | some other =>
      f.add s!"{what}: expected .error {reprStr expected}, observed {describeBodyRead other}"

def describeNetError : LeanIn.Net.Error → String
  | .connect message => s!"connect {reprStr message}"
  | .dns message => s!"dns {reprStr message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {reprStr message}"

abbrev RecvOutcome := Except LeanIn.Net.Error (Option (Option ByteArray))

def describeRecvOutcome : RecvOutcome → String
  | .ok (some (some bytes)) => s!".ok (some (some {describeBytes bytes}))"
  | .ok (some none) => ".ok (some none)"
  | .ok none => ".ok none"
  | .error error => s!".error ({describeNetError error})"

def isRecvCleanEof : RecvOutcome → Bool
  | .ok (some none) => true
  | _ => false

def isRecvDeadline : RecvOutcome → Bool
  | .ok none => true
  | _ => false

def isRecvCancelled : RecvOutcome → Bool
  | .error .cancelled => true
  | _ => false

def Failures.checkRecvOutcome (f : Failures) (what : String)
    (expectedLabel : String) (accepts : RecvOutcome → Bool)
    (actual? : Option RecvOutcome) : IO Unit :=
  match actual? with
  | none => f.add s!"{what}: expected {expectedLabel}, observed no recvWith? call"
  | some outcome =>
      if accepts outcome then pure ()
      else f.add s!"{what}: expected {expectedLabel}, observed {describeRecvOutcome outcome}"

def Failures.checkRecvDataSequence (f : Failures) (what : String) (payload : ByteArray)
    (outcomes : Array RecvOutcome) : IO Unit := do
  let mut concat := ByteArray.empty
  let mut allData := true
  for outcome in outcomes.toList do
    match outcome with
    | .ok (some (some bytes)) =>
        if bytes.isEmpty then do
          f.add s!"{what}: expected nonempty data bytes, observed empty bytes"
          allData := false
        else
          concat := concat ++ bytes
    | other => do
        f.add s!"{what}: expected .ok (some (some bytes)), observed {describeRecvOutcome other}"
        allData := false
  if outcomes.isEmpty then
    f.add s!"{what}: expected at least one data outcome, observed none"
  if allData && concat != payload then
    f.add s!"{what}: expected concatenated data {describeBytes payload}, \
      observed {describeBytes concat}"

def Failures.checkRecvCalls (f : Failures) (what : String) (payload : ByteArray)
    (calls : Array (Option ByteArray)) : IO Unit := do
  let mut concat := ByteArray.empty
  let mut allData := true
  for call in calls.toList do
    match call with
    | some bytes =>
        if bytes.isEmpty then do
          f.add s!"{what}: expected nonempty data bytes, observed empty bytes"
          allData := false
        else
          concat := concat ++ bytes
    | none => do
        f.add s!"{what}: expected some bytes, observed none"
        allData := false
  if calls.isEmpty then
    f.add s!"{what}: expected data calls, observed none"
  if allData && concat != payload then
    f.add s!"{what}: expected concatenated data {describeBytes payload}, \
      observed {describeBytes concat}"

def Failures.checkFinalRecvNone (f : Failures) (what : String)
    (final? : Option (Option ByteArray)) : IO Unit :=
  match final? with
  | none => f.add s!"{what}: expected final recv none, observed no final call"
  | some none => pure ()
  | some (some bytes) =>
      f.add s!"{what}: expected final recv none, observed some {describeBytes bytes}"

def Failures.checkAfterHead (f : Failures) (what : String)
    (afterHead? : Option ByteArray) : IO Unit :=
  match afterHead? with
  | none => f.add s!"{what}: the handover continuation did not run"
  | some bytes =>
      if bytes.isEmpty then pure ()
      else
        f.add s!"{what}: expected no bytes past the request head, observed {describeBytes bytes}"

def describeRefusals (seen : Array HandoverRefusal) : String :=
  "[" ++ String.intercalate ", " (seen.toList.map fun refusal => reprStr refusal) ++ "]"

def Failures.checkNoRefusals (f : Failures) (what : String)
    (refusals : Array HandoverRefusal) : IO Unit :=
  if refusals.isEmpty then pure ()
  else f.add s!"{what}: expected no handover refusal, observed {describeRefusals refusals}"

structure ParsedResponse where
  statusCode : Nat
  body : ByteArray

def Failures.checkParsedResponse (f : Failures) (what : String)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (result : Except String ParsedResponse) : IO Unit :=
  match result with
  | .error detail => f.add s!"{what}: the response did not parse: {detail}"
  | .ok parsed => do
      if parsed.statusCode != expectedStatus then
        f.add s!"{what}: expected status {expectedStatus}, observed {parsed.statusCode}"
      if parsed.body != expectedBody then
        f.add s!"{what}: expected body {describeBytes expectedBody}, \
          observed {describeBytes parsed.body}"

def Failures.checkUpgradeHead (f : Failures) (what : String)
    (result : Except String (Http.Wire.ResponseHead × ByteArray)) : IO Unit :=
  match result with
  | .error detail => f.add s!"{what}: {detail}"
  | .ok (head, rest) => do
      if head.status.code != 101 then
        f.add s!"{what}: expected 101 response head, observed status {head.status.code}"
      if !rest.isEmpty then
        f.add s!"{what}: expected no response bytes after the 101 head, \
          observed {describeBytes rest}"

/-! ## Pinned crossings, gates, stops and the wrapped harness clock -/

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- A one-shot signal from one side of a part to the other: entry, proceed or armed. -/
structure Gate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.release (gate : Gate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def Gate.wait (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do return (← get))
    (k := pure ())

/-- The number of clock arms observed, with a condition-variable wait until a fresh arm lands.
The condition closes the race between reading the count and the controlled read arming. -/
structure ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def ArmCounter.new : IO ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def ArmCounter.bump (counter : ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def ArmCounter.count (counter : ArmCounter) : IO Nat :=
  counter.state.atomically do return (← get)

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

/-- A non-swept harness clock wrapped to count and signal every arm at the injection boundary:
`schedule` and `scheduleCancel` delegate to the harness clock, increment the arm counter and
signal the armed gate; `now`, `sleep` and `swept` are the harness clock's own. -/
def recordingClock (base : LeanIn.Runtime.Clock) (arms : ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

/-- A public stop token: a fresh `Join Unit` cell and `Cancel` token. -/
def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

/-! ## In-memory response bodies and loopback clients -/

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def connectClient (address : Std.Net.SocketAddress) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

def sendBytes (client : Std.Async.TCP.Socket.Client) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)

def shutdownClient (client : Std.Async.TCP.Socket.Client) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

def readToEnd (client : Std.Async.TCP.Socket.Client) : IO ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Run `body` with a fresh loopback client and shut the client's write side in a `finally`. -/
def withLoopbackClient {α : Type} (address : Std.Net.SocketAddress)
    (body : Std.Async.TCP.Socket.Client → IO α) : IO α := do
  let client ← connectClient address
  try
    body client
  finally
    try
      shutdownClient client
    catch _error => pure ()

/-- Read one response frame incrementally and stop at its decoder-reported end. -/
partial def readResponse (client : Std.Async.TCP.Socket.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    IO (Except String ParsedResponse) := do
  match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
  | none => pure (.error "the peer closed before a complete response arrived")
  | some bytes =>
      match Http.Wire.Decoder.step {} state bytes with
      | .error error => pure (.error s!"the served response does not parse: {repr error}")
      | .terminal _ =>
          pure (.error "the decoder reached a terminal state before a response completed")
      | .needMore next => readResponse client next body
      | .data chunk next =>
          let body := body ++ chunk
          match next.phase with
          | .complete =>
              match next.head? with
              | none => pure (.error "the served response did not deliver a parsed head")
              | some head =>
                  pure (.ok { statusCode := head.status.code, body := body })
          | _ => readResponse client next body

/-- Read one response head and return the bytes after it, using the shared head decoder. -/
partial def readResponseHead (client : Std.Async.TCP.Socket.Client) (input : ByteArray) :
    IO (Except String (Http.Wire.ResponseHead × ByteArray)) := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) input with
  | .ok (head, rest) => pure (.ok (head, rest))
  | .error .headIncomplete =>
      match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
      | none =>
          pure (.error s!"the connection ended before a complete response head arrived: \
            {describeBytes input}")
      | some bytes => readResponseHead client (input ++ bytes)
  | .error error => pure (.error s!"the response head does not parse: {reprStr error}")

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def getRequestClose (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def partialBodyHead (target : String) (length : Nat) : ByteArray :=
  ("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
      ++ toString length ++ "\r\n\r\n").toUTF8

def handoverHead (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\n\
    Upgrade: pinned-recv-test\r\n\r\n").toUTF8

/-! ## Announce and route launch helpers -/

/-- The bound address a route publishes, handed to the check's client once the group listens. -/
structure Announce where
  state : Std.Mutex (Option Std.Net.SocketAddress)
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    set (some address)
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO Std.Net.SocketAddress :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some address => return address
      | none =>
        throw (IO.userError "ServerPinnedRecvContract: the route woke without a bound address"))

def serveWith {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (handler : PinnedHandler Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  match readControls? with
  | none =>
      HttpServerLeanin.serve executor () 1 (LeanIn.Runtime.loopback 0) handler
        (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
  | some readControls =>
      HttpServerLeanin.serve executor () 1 (LeanIn.Runtime.loopback 0) handler
        (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
        (readControls := readControls)

def launchServe {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (handler : PinnedHandler Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit))) := do
  let task ← IO.asTask (do
      let (_carriers, outcome) ← serveWith executor handler announce readControls?
      pure outcome)
    _root_.Task.Priority.dedicated
  pure task

def serveUpgradeWith {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (handler : PinnedUpgradeHandler Unit (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  match readControls? with
  | none =>
      HttpServerLeanin.serveUpgrade executor () 1 (LeanIn.Runtime.loopback 0) handler onRefusal
        (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
  | some readControls =>
      HttpServerLeanin.serveUpgrade executor () 1 (LeanIn.Runtime.loopback 0) handler onRefusal
        (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
        (readControls := readControls)

def launchUpgrade {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (handler : PinnedUpgradeHandler Unit (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit))) := do
  let task ← IO.asTask (do
      let (_carriers, outcome) ← serveUpgradeWith executor handler onRefusal announce readControls?
      pure outcome)
    _root_.Task.Priority.dedicated
  pure task

def serveDispatchedWithReportWith {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (selection : DispatchSelection Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × DispatchReport) := do
  match readControls? with
  | none =>
      HttpServerLeanin.serveDispatchedWithReport executor () 1 (LeanIn.Runtime.loopback 0)
        selection (options := {}) (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
  | some readControls =>
      HttpServerLeanin.serveDispatchedWithReport executor () 1 (LeanIn.Runtime.loopback 0)
        selection (options := {}) (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
        (readControls := readControls)

def launchDispatchedWithReport {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (selection : DispatchSelection Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit × DispatchReport))) := do
  let task ← IO.asTask (do
      let (_carriers, outcome, report) ←
        serveDispatchedWithReportWith executor selection announce readControls?
      pure (outcome, report))
    _root_.Task.Priority.dedicated
  pure task

def serveDispatchedWith {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (selection : DispatchSelection Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  match readControls? with
  | none =>
      HttpServerLeanin.serveDispatched executor () 1 (LeanIn.Runtime.loopback 0)
        selection (options := {}) (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
  | some readControls =>
      HttpServerLeanin.serveDispatched executor () 1 (LeanIn.Runtime.loopback 0)
        selection (options := {}) (count? := some 1) (forceHandoff := true)
        (announce := fun address _ => Announce.publish announce address)
        (readControls := readControls)

def launchDispatched {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (selection : DispatchSelection Unit) (announce : Announce)
    (readControls? : Option PinnedReadControls) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit))) := do
  let task ← IO.asTask (do
      let (_carriers, outcome) ← serveDispatchedWith executor selection announce readControls?
      pure outcome)
    _root_.Task.Priority.dedicated
  pure task

/-- Drive one announced route with `drive`, await its task, and return its inner outcome.
A route outer task failure, a drive exception, and cleanup both add one named failure and settle
the route before `Io.stop`. -/
def driveRouteTask {cap : Nat} {β : Type} (f : Failures) (part : String)
    (executor : LeanIn.Runtime.Executor cap) (announce : Announce)
    (server : _root_.Task (Except IO.Error β)) (drive : Std.Net.SocketAddress → IO Unit)
    (extract : β → Except IO.Error Unit) :
    IO (Option (Except IO.Error Unit)) := do
  let body : IO (Option (Except IO.Error Unit)) := do
    let address ← Announce.wait announce
    drive address
    match ← IO.wait server with
    | .error error => do
        f.add s!"{part}: the route task failed: {describeError error}"
        pure none
    | .ok result => pure (some (extract result))
  let outcome? ← try
      body
    catch error => do
      f.add s!"{part}: the part failed before its assertions: {describeError error}"
      (try executor.stop catch _error => pure ())
      (try
        let _ ← IO.wait server
        pure ()
      catch _error => pure ())
      pure none
  (try LeanIn.Runtime.Io.stop catch _error => pure ())
  pure outcome?

def driveRoute {cap : Nat} (f : Failures) (part : String)
    (executor : LeanIn.Runtime.Executor cap) (announce : Announce)
    (server : _root_.Task (Except IO.Error (Except IO.Error Unit)))
    (drive : Std.Net.SocketAddress → IO Unit) :
    IO (Option (Except IO.Error Unit)) :=
  driveRouteTask f part executor announce server drive (fun outcome => outcome)

def driveReportRoute {cap : Nat} (f : Failures) (part : String)
    (executor : LeanIn.Runtime.Executor cap) (announce : Announce)
    (server : _root_.Task (Except IO.Error (Except IO.Error Unit × DispatchReport)))
    (drive : Std.Net.SocketAddress → IO Unit) :
    IO (Option (Except IO.Error Unit)) :=
  driveRouteTask f part executor announce server drive (fun result => result.1)

/-! ## Row 1 — `server-head-stop-typed` -/

def serverHeadStopTyped : IO Bool := do
  let label := "server-head-stop-typed"
  let f ← Failures.new
  let responseStatus : Nat := 200
  let responseBody : ByteArray := "server-head-control-body".toUTF8
  -- Stop part: the pre-fired route stop fails the head read and closes with no response byte.
  let stopPart : IO Unit := do
    let part := s!"{label} stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let invocations ← IO.mkRef (0 : Nat)
    let stop ← newStop
    fireStop stop
    let handler : PinnedHandler Unit := fun _ _ => do
      let _ ← pinnedIO (invocations.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let server ← launchServe executor handler announce (some { stop? := some stop })
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        let wire ← readToEnd client
        wireRef.set wire)
    let wire ← wireRef.get
    f.checkEqBytes s!"{part}: the client read-to-end is empty" ByteArray.empty wire
    f.checkEqNat s!"{part}: the handler invocation count" 0 (← invocations.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome"
          "the request head read was stopped" outcome
  try stopPart catch error =>
    f.add s!"{label} stop: the part failed before its assertions: {describeError error}"
  -- Deadline part: the wrapped harness clock advances the armed head-read deadline.
  let deadlinePart : IO Unit := do
    let part := s!"{label} deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let invocations ← IO.mkRef (0 : Nat)
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler : PinnedHandler Unit := fun _ _ => do
      let _ ← pinnedIO (invocations.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let server ← launchServe executor handler announce (some readControls)
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        arms.waitAbove 0
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let wire ← readToEnd client
        wireRef.set wire)
    let wire ← wireRef.get
    f.checkEqBytes s!"{part}: the client read-to-end is empty" ByteArray.empty wire
    f.checkEqNat s!"{part}: the handler invocation count" 0 (← invocations.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome"
          "the request head read expired" outcome
  try deadlinePart catch error =>
    f.add s!"{label} deadline: the part failed before its assertions: {describeError error}"
  -- Default control: the same route controls serve one request and parse on the wire.
  let controlPart : IO Unit := do
    let part := s!"{label} default-control"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let invocations ← IO.mkRef (0 : Nat)
    let handler : PinnedHandler Unit := fun _ _ => do
      let _ ← pinnedIO (invocations.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let server ← launchServe executor handler announce none
    let responseRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (getRequestClose "/server-head-control")
        let response ← readResponse client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty
        responseRef.set (some response)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    match ← responseRef.get with
    | none => f.add s!"{part}: expected a parsed response, observed no response"
    | some response =>
        f.checkParsedResponse s!"{part}: the parsed response"
          responseStatus responseBody response
    f.checkEqBytes s!"{part}: the connection closes with no bytes after the response"
      ByteArray.empty (← trailingRef.get)
    f.checkEqNat s!"{part}: the handler invocation count" 1 (← invocations.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try controlPart catch error =>
    f.add s!"{label} default-control: the part failed before its assertions: {describeError error}"
  f.finish label

/-! ## Row 2 — `server-body-stop-typed` -/

def serverBodyStopTyped : IO Bool := do
  let label := "server-body-stop-typed"
  let f ← Failures.new
  let responseStatus : Nat := 200
  let responseBody : ByteArray := "server-body-stop-response".toUTF8
  let bodyHead := partialBodyHead "/server-body-stop" 16
  let expectedStop := "the request body read was stopped"
  let expectedDeadline := "the request body read expired"
  -- Stop part: the route stop fires after handler entry and before the body pull.
  let stopPart : IO Unit := do
    let part := s!"{label} stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let entry ← Gate.new
    let proceed ← Gate.new
    let observed ← IO.mkRef (none : Option Http.BodyRead)
    let stop ← newStop
    let handler : PinnedHandler Unit := fun _ request => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      let read ← request.body.next
      let _ ← pinnedIO (observed.set (some read))
      pure { status := { code := responseStatus }, body := some (finiteSource responseBody) }
    let server ← launchServe executor handler announce (some { stop? := some stop })
    let responseRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client bodyHead
        entry.wait
        fireStop stop
        proceed.release
        let response ← readResponse client (Http.Wire.DecoderState.initialFor .post) ByteArray.empty
        responseRef.set (some response)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    f.checkBodyReadError s!"{part}: the handler's body read" expectedStop (← observed.get)
    match ← responseRef.get with
    | none => f.add s!"{part}: expected a parsed response, observed no response"
    | some response =>
        f.checkParsedResponse s!"{part}: the parsed response"
          responseStatus responseBody response
    f.checkEqBytes s!"{part}: the connection closes after the response"
      ByteArray.empty (← trailingRef.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try stopPart catch error =>
    f.add s!"{label} stop: the part failed before its assertions: {describeError error}"
  -- Deadline part: the wrapped harness clock expires the armed body read.
  let deadlinePart : IO Unit := do
    let part := s!"{label} deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let entry ← Gate.new
    let proceed ← Gate.new
    let observed ← IO.mkRef (none : Option Http.BodyRead)
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler : PinnedHandler Unit := fun _ request => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      let read ← request.body.next
      let _ ← pinnedIO (observed.set (some read))
      pure { status := { code := responseStatus }, body := some (finiteSource responseBody) }
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let server ← launchServe executor handler announce (some readControls)
    let responseRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client bodyHead
        entry.wait
        let before ← arms.count
        proceed.release
        arms.waitAbove before
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let response ← readResponse client (Http.Wire.DecoderState.initialFor .post) ByteArray.empty
        responseRef.set (some response)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    f.checkBodyReadError s!"{part}: the handler's body read" expectedDeadline (← observed.get)
    match ← responseRef.get with
    | none => f.add s!"{part}: expected a parsed response, observed no response"
    | some response =>
        f.checkParsedResponse s!"{part}: the parsed response"
          responseStatus responseBody response
    f.checkEqBytes s!"{part}: the connection closes after the response"
      ByteArray.empty (← trailingRef.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try deadlinePart catch error =>
    f.add s!"{label} deadline: the part failed before its assertions: {describeError error}"
  f.finish label

/-! ## Row 3 — `dispatched-head-body-stop-typed` -/

def dispatchedHeadBodyStopTyped : IO Bool := do
  let label := "dispatched-head-body-stop-typed"
  let f ← Failures.new
  let responseStatus : Nat := 200
  let responseBody : ByteArray := "dispatched-response-body".toUTF8
  let expectedHeadStop := "the request head read was stopped"
  let expectedHeadDeadline := "the request head read expired"
  let expectedBodyStop := "the request body read was stopped"
  let expectedBodyDeadline := "the request body read expired"
  let bodyHead := partialBodyHead "/dispatched-body" 16
  -- Head stop part with the reported route.
  let headStopPart : IO Unit := do
    let part := s!"{label} head-stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let starts ← IO.mkRef (0 : Nat)
    let stop ← newStop
    fireStop stop
    let handler : DispatchHandler Unit := fun _ _ => do
      let _ ← pinnedIO (starts.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let server ← launchDispatchedWithReport executor (DispatchSelection.inline handler) announce
      (some { stop? := some stop })
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveReportRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        let wire ← readToEnd client
        wireRef.set wire)
    f.checkEqBytes s!"{part}: the client read-to-end is empty" ByteArray.empty (← wireRef.get)
    f.checkEqNat s!"{part}: the handler start count" 0 (← starts.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome" expectedHeadStop outcome
  try headStopPart catch error =>
    f.add s!"{label} head-stop: the part failed before its assertions: {describeError error}"
  -- Head deadline part with the reported route.
  let headDeadlinePart : IO Unit := do
    let part := s!"{label} head-deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let starts ← IO.mkRef (0 : Nat)
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler : DispatchHandler Unit := fun _ _ => do
      let _ ← pinnedIO (starts.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let server ← launchDispatchedWithReport executor (DispatchSelection.inline handler) announce
      (some readControls)
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveReportRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        arms.waitAbove 0
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let wire ← readToEnd client
        wireRef.set wire)
    f.checkEqBytes s!"{part}: the client read-to-end is empty" ByteArray.empty (← wireRef.get)
    f.checkEqNat s!"{part}: the handler start count" 0 (← starts.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome" expectedHeadDeadline outcome
  try headDeadlinePart catch error =>
    f.add s!"{label} head-deadline: the part failed before its assertions: {describeError error}"
  -- Body stop part with the reported route.
  let bodyStopPart : IO Unit := do
    let part := s!"{label} body-stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let entry ← Gate.new
    let proceed ← Gate.new
    let observed ← IO.mkRef (none : Option Http.BodyRead)
    let stop ← newStop
    let handler : DispatchHandler Unit := fun _ request => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      match request.body with
      | .live next =>
          let read ← next
          let _ ← pinnedIO (observed.set (some read))
          pure { status := { code := responseStatus },
                 body := some (finiteSource responseBody) }
      | .buffered _ =>
          throw (.userError "the inline dispatch delivered a buffered request body")
    let server ← launchDispatchedWithReport executor (DispatchSelection.inline handler) announce
      (some { stop? := some stop })
    let responseRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveReportRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client bodyHead
        entry.wait
        fireStop stop
        proceed.release
        let response ← readResponse client (Http.Wire.DecoderState.initialFor .post) ByteArray.empty
        responseRef.set (some response)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    f.checkBodyReadError s!"{part}: the handler's body read" expectedBodyStop (← observed.get)
    match ← responseRef.get with
    | none => f.add s!"{part}: expected a parsed response, observed no response"
    | some response =>
        f.checkParsedResponse s!"{part}: the parsed response"
          responseStatus responseBody response
    f.checkEqBytes s!"{part}: the connection closes after the response"
      ByteArray.empty (← trailingRef.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try bodyStopPart catch error =>
    f.add s!"{label} body-stop: the part failed before its assertions: {describeError error}"
  -- Body deadline part with the reported route.
  let bodyDeadlinePart : IO Unit := do
    let part := s!"{label} body-deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let entry ← Gate.new
    let proceed ← Gate.new
    let observed ← IO.mkRef (none : Option Http.BodyRead)
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler : DispatchHandler Unit := fun _ request => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      match request.body with
      | .live next =>
          let read ← next
          let _ ← pinnedIO (observed.set (some read))
          pure { status := { code := responseStatus },
                 body := some (finiteSource responseBody) }
      | .buffered _ =>
          throw (.userError "the inline dispatch delivered a buffered request body")
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let server ← launchDispatchedWithReport executor (DispatchSelection.inline handler) announce
      (some readControls)
    let responseRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveReportRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client bodyHead
        entry.wait
        let before ← arms.count
        proceed.release
        arms.waitAbove before
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let response ← readResponse client (Http.Wire.DecoderState.initialFor .post) ByteArray.empty
        responseRef.set (some response)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    f.checkBodyReadError s!"{part}: the handler's body read" expectedBodyDeadline (← observed.get)
    match ← responseRef.get with
    | none => f.add s!"{part}: expected a parsed response, observed no response"
    | some response =>
        f.checkParsedResponse s!"{part}: the parsed response"
          responseStatus responseBody response
    f.checkEqBytes s!"{part}: the connection closes after the response"
      ByteArray.empty (← trailingRef.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try bodyDeadlinePart catch error =>
    f.add s!"{label} body-deadline: the part failed before its assertions: {describeError error}"
  -- `serveDispatched` forwarding: the pre-fired trailing controls reach the reported route.
  let forwardingPart : IO Unit := do
    let part := s!"{label} forwarding"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let starts ← IO.mkRef (0 : Nat)
    let stop ← newStop
    fireStop stop
    let handler : DispatchHandler Unit := fun _ _ => do
      let _ ← pinnedIO (starts.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let server ← launchDispatched executor (DispatchSelection.inline handler) announce
      (some { stop? := some stop })
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        let wire ← readToEnd client
        wireRef.set wire)
    f.checkEqBytes s!"{part}: the client read-to-end is empty" ByteArray.empty (← wireRef.get)
    f.checkEqNat s!"{part}: the handler start count" 0 (← starts.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome" expectedHeadStop outcome
  try forwardingPart catch error =>
    f.add s!"{label} forwarding: the part failed before its assertions: {describeError error}"
  -- Default keep-alive control with two sequential requests on one connection.
  let controlPart : IO Unit := do
    let part := s!"{label} default-control"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let starts ← IO.mkRef (0 : Nat)
    let handler : DispatchHandler Unit := fun _ _ => do
      let _ ← pinnedIO (starts.modify fun count => count + 1)
      pure { status := { code := responseStatus },
             body := some (finiteSource responseBody) }
    let server ← launchDispatchedWithReport executor (DispatchSelection.inline handler) announce
      none
    let firstRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let secondRef ← IO.mkRef (none : Option (Except String ParsedResponse))
    let trailingRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveReportRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (getRequest "/dispatched-keepalive-one")
        let first ← readResponse client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty
        firstRef.set (some first)
        sendBytes client (getRequestClose "/dispatched-keepalive-two")
        let second ← readResponse client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty
        secondRef.set (some second)
        let trailing ← readToEnd client
        trailingRef.set trailing)
    match ← firstRef.get with
    | none => f.add s!"{part}: expected a parsed first response, observed none"
    | some first =>
        f.checkParsedResponse s!"{part}: the first keep-alive response"
          responseStatus responseBody first
    match ← secondRef.get with
    | none => f.add s!"{part}: expected a parsed second response, observed none"
    | some second =>
        f.checkParsedResponse s!"{part}: the second keep-alive response"
          responseStatus responseBody second
    f.checkEqBytes s!"{part}: the connection closes with no bytes after the second response"
      ByteArray.empty (← trailingRef.get)
    f.checkEqNat s!"{part}: the handler start count" 2 (← starts.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try controlPart catch error =>
    f.add s!"{label} default-control: the part failed before its assertions: {describeError error}"
  f.finish label

/-! ## Row 4 and row 5 — `UpgradeChannel` typed outcomes on handovers -/

/-- The distinctive payload `UpgradeChannel` receives on the data-bearing handover parts. -/
def upgradePayload : ByteArray := "0123456789abcdef".toUTF8

/-- The finite status-101 head every handover part writes before its continuation runs. -/
def upgradeStatus : Nat := 101

partial def recvWithDataLoop {cap : Nat} (channel : UpgradeChannel cap) (targetSize : Nat)
    (collected : ByteArray) (outcomes : IO.Ref (Array RecvOutcome)) :
    LeanIn.Runtime.Pinned ByteArray := do
  let outcome ← UpgradeChannel.recvWith? channel
  let _ ← pinnedIO (outcomes.modify fun seen => seen.push outcome)
  match outcome with
  | .ok (some (some bytes)) =>
      let collected := collected ++ bytes
      if collected.size >= targetSize then pure collected
      else recvWithDataLoop channel targetSize collected outcomes
  | _ => pure collected

partial def recvDataLoop {cap : Nat} (channel : UpgradeChannel cap) (targetSize : Nat)
    (collected : ByteArray) (calls : IO.Ref (Array (Option ByteArray))) :
    LeanIn.Runtime.Pinned ByteArray := do
  let result ← UpgradeChannel.recv channel
  let _ ← pinnedIO (calls.modify fun seen => seen.push result)
  match result with
  | some bytes =>
      let collected := collected ++ bytes
      if collected.size >= targetSize then pure collected
      else recvDataLoop channel targetSize collected calls
  | none => pure collected

/-- Build a fresh handover handler whose continuation records bytes read past the request head,
runs `act` with the channel, and returns. -/
def handoverHandler {cap : Nat} (afterHeadRef : IO.Ref (Option ByteArray))
    (act : UpgradeChannel cap → LeanIn.Runtime.Pinned Unit) :
    PinnedUpgradeHandler Unit (UpgradeChannel cap) :=
  fun _ _ =>
    pure (.handover
      { response := { status := { code := upgradeStatus } }
        continuation := fun afterHead channel => do
          let _ ← pinnedIO (afterHeadRef.set (some afterHead))
          act channel })

def newRefusals : IO (IO.Ref (Array HandoverRefusal)) :=
  IO.mkRef (#[] : Array HandoverRefusal)

def refusalRecorder (refusals : IO.Ref (Array HandoverRefusal)) :
    HandoverRefusal → IO Unit :=
  fun refusal => refusals.modify fun seen => seen.push refusal

def upgradeChannelRecvdTyped : IO Bool := do
  let label := "upgrade-channel-recvd-typed"
  let f ← Failures.new
  -- Part 1: recvWith? data under default controls.
  let dataPart : IO Unit := do
    let part := s!"{label} recvWith-data"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let outcomes ← IO.mkRef (#[] : Array RecvOutcome)
    let handler := handoverHandler afterHeadRef fun channel => do
      let _ ← recvWithDataLoop channel upgradePayload.size ByteArray.empty outcomes
      pure ()
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce none
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recvwith-data")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        sendBytes client upgradePayload
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover payload"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkRecvDataSequence s!"{part}: the recvWith? outcomes" upgradePayload (← outcomes.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try dataPart catch error =>
    f.add s!"{label} recvWith-data: the part failed before its assertions: {describeError error}"
  -- Part 2: recvWith? clean end of stream.
  let eofPart : IO Unit := do
    let part := s!"{label} recvWith-eof"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let outcomeRef ← IO.mkRef (none : Option RecvOutcome)
    let handler := handoverHandler afterHeadRef fun channel => do
      let outcome ← UpgradeChannel.recvWith? channel
      let _ ← pinnedIO (outcomeRef.set (some outcome))
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce none
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recvwith-eof")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        shutdownClient client
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkRecvOutcome s!"{part}: the recvWith? outcome"
      ".ok (some none)" isRecvCleanEof (← outcomeRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try eofPart catch error =>
    f.add s!"{label} recvWith-eof: the part failed before its assertions: {describeError error}"
  -- Part 3: recvWith? per-call stop, pre-fired before the call.
  let stopPart : IO Unit := do
    let part := s!"{label} recvWith-stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let outcomeRef ← IO.mkRef (none : Option RecvOutcome)
    let perCallStop ← newStop
    fireStop perCallStop
    let handler := handoverHandler afterHeadRef fun channel => do
      let outcome ← UpgradeChannel.recvWith? channel
        (controls := { size := 65536, deadline := none, stop := some perCallStop })
      let _ ← pinnedIO (outcomeRef.set (some outcome))
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce none
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recvwith-stop")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkRecvOutcome s!"{part}: the recvWith? outcome"
      ".error .cancelled" isRecvCancelled (← outcomeRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try stopPart catch error =>
    f.add s!"{label} recvWith-stop: the part failed before its assertions: {describeError error}"
  -- Part 4: recvWith? per-call deadline with the route's wrapped clock.
  let deadlinePart : IO Unit := do
    let part := s!"{label} recvWith-deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let outcomeRef ← IO.mkRef (none : Option RecvOutcome)
    let entry ← Gate.new
    let proceed ← Gate.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler := handoverHandler afterHeadRef fun channel => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      let outcome ← UpgradeChannel.recvWith? channel
        (controls := { size := 65536, deadline := some bound, stop := none })
      let _ ← pinnedIO (outcomeRef.set (some outcome))
    let readControls : PinnedReadControls := { clock? := some clock }
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce
      (some readControls)
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recvwith-deadline")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        entry.wait
        let before ← arms.count
        proceed.release
        arms.waitAbove before
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkRecvOutcome s!"{part}: the recvWith? outcome"
      ".ok none" isRecvDeadline (← outcomeRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try deadlinePart catch error =>
    f.add s!"{label} recvWith-deadline: the part failed before its assertions: {describeError error}"
  -- Part 5: existing recv data and clean end of stream under default controls.
  let recvPart : IO Unit := do
    let part := s!"{label} recv-data-eof"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let calls ← IO.mkRef (#[] : Array (Option ByteArray))
    let finalRef ← IO.mkRef (none : Option (Option ByteArray))
    let handler := handoverHandler afterHeadRef fun channel => do
      let _ ← recvDataLoop channel upgradePayload.size ByteArray.empty calls
      let final ← UpgradeChannel.recv channel
      let _ ← pinnedIO (finalRef.set (some final))
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce none
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recv-data-eof")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        sendBytes client upgradePayload
        shutdownClient client
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkRecvCalls s!"{part}: the recv data calls" upgradePayload (← calls.get)
    f.checkFinalRecvNone s!"{part}: the final recv call" (← finalRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try recvPart catch error =>
    f.add s!"{label} recv-data-eof: the part failed before its assertions: {describeError error}"
  -- Part 6: route-carried stop fired after the handover head, via existing recv.
  let routeStopPart : IO Unit := do
    let part := s!"{label} recv-route-stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let entry ← Gate.new
    let proceed ← Gate.new
    let routeStop ← newStop
    let handler := handoverHandler afterHeadRef fun channel => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      let _ ← UpgradeChannel.recv channel
      pure ()
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce
      (some { stop? := some routeStop })
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recv-route-stop")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        entry.wait
        fireStop routeStop
        proceed.release
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome"
          "UpgradeChannel.recv: the receive was stopped" outcome
  try routeStopPart catch error =>
    f.add s!"{label} recv-route-stop: the part failed before its assertions: {describeError error}"
  f.finish label

def upgradeChannelRecvDeadlineTyped : IO Bool := do
  let label := "upgrade-channel-recv-deadline-typed"
  let f ← Failures.new
  let part := label
  let runPart : IO Unit := do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let refusals ← newRefusals
    let afterHeadRef ← IO.mkRef (none : Option ByteArray)
    let entry ← Gate.new
    let proceed ← Gate.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler := handoverHandler afterHeadRef fun channel => do
      let _ ← pinnedIO entry.release
      let _ ← pinnedIO proceed.wait
      let _ ← UpgradeChannel.recv channel
      pure ()
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let server ← launchUpgrade executor handler (refusalRecorder refusals) announce
      (some readControls)
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withLoopbackClient address fun client => do
        sendBytes client (handoverHead "/upgrade-recv-deadline")
        let head ← readResponseHead client ByteArray.empty
        f.checkUpgradeHead s!"{part}: the handover response head" head
        entry.wait
        let before ← arms.count
        proceed.release
        arms.waitAbove before
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let trailing ← readToEnd client
        f.checkEqBytes s!"{part}: the connection closes with no payload bytes after the handover"
          ByteArray.empty trailing)
    f.checkAfterHead s!"{part}: the continuation's post-head bytes" (← afterHeadRef.get)
    f.checkNoRefusals s!"{part}: the refusal register" (← refusals.get)
    match outcome? with
    | none => pure ()
    | some outcome =>
        f.checkRouteUserError s!"{part}: the route outcome"
          "UpgradeChannel.recv: the receive expired" outcome
  try runPart catch error =>
    f.add s!"{label}: the part failed before its assertions: {describeError error}"
  f.finish label

end ServerPinnedRecvContract

open ServerPinnedRecvContract

def main : IO UInt32 := do
  let headOk ← serverHeadStopTyped
  let bodyOk ← serverBodyStopTyped
  let dispatchedOk ← dispatchedHeadBodyStopTyped
  let recvOk ← upgradeChannelRecvdTyped
  let deadlineOk ← upgradeChannelRecvDeadlineTyped
  let ok := headOk && bodyOk && dispatchedOk && recvOk && deadlineOk
  IO.println (if ok then
    "PASS ServerPinnedRecvContract: all five rows passed"
  else
    "FAIL ServerPinnedRecvContract: one or more rows failed")
  pure (if ok then 0 else 1)
