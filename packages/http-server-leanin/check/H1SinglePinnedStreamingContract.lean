/-
  H1 single-acceptor pinned streaming contract: the public
  `HttpServerLeanin.serveH1SinglePinnedStreaming` route serves streaming HTTP/1.1 with one acceptor
  on the caller-owned carrier loop and worker `0` on that same loop and thread.

  Model: topology = single with one acceptor on the caller-owned loop's owner lane and one worker
  (worker 0) on the same loop and thread; placement = pinned (every accepted connection is a
  `PinnedConn` body owned by the caller loop's owner lane, with no queued placement, no shared
  inject, no carrier group and no cross-carrier migration); handler contract = streaming
  (`PinnedStreamingHandler Context`, a live `PinnedBodyReader` request cursor, optional streamed response
  body source over the route's width-4 blocking pool); protocol = h1.

  Actor: a consumer of `http-server-leanin` that creates an executor (`Executor.new
  LeanIn.Task.Item 256 1`), enters `LeanIn.Runtime.withCarrierLoop` on its server thread, calls
  the public `serveH1SinglePinnedStreaming` route over loopback with a check-owned `PinnedStreamingHandler
  Unit`, a required `onBodyFailure`, optional `onAccepted?`, `RequestLimits`, `count?`, `announce`
  and `readControls`, and check-owned raw TCP clients driven from a separate client loop.

  Boundary: the public `serveH1SinglePinnedStreaming` route entry, its announced loopback
  listener/port, raw HTTP/1.1 wire bytes on `127.0.0.1`, the handler/`onBodyFailure`/`onAccepted?`
  callbacks, `RequestLimits`, `count?`/`announce`/`onAccepted?`, `ReadControls`, public
  `CarrierLoop.ownerTid?`, handler `IO.getTID`, and the returned
  `Except LeanIn.Runtime.PinnedServeFailure Unit`. Nothing inside the route helpers, connection
  machine, blocking pool, or runtime internals is reached.

  No mock or fake exists: every row uses the real public route over loopback with check-owned
  clients, handler/callback values, mutex registers, gates and latches; no assertion reads elapsed
  time, calls `IO.sleep`, or reads a wall clock. The read-deadline row uses a non-swept
  `LeanIn.Runtime.HarnessClock` wrapped by a check-owned recording clock that counts arms and
  signals when the route arms a timer.

  Rows:
    R1 `single-acceptor-owner-lane-affinity` — a `count? := some 2` route with a one-worker
       executor announces IPv4 loopback with a nonzero port once; the route-call thread TID equals
       `CarrierLoop.ownerTid?`; two connections each record one `onAccepted?` entry of
       `some routeCallTid` (never the client thread TID) and serve an exact fixed 200 response
       with explicit Content-Length and the constructed 200-byte body; every handler `IO.getTID`
       sampled through the pinned crossing equals the route-call TID; the route returns `.ok ()`
       and `onBodyFailure` stays empty.
    R2 `streaming-request-body-incremental` — a `POST` whose body is split around a check-owned
       gate: the handler records the first body piece before the client sends the remaining bytes,
       then pulls the request cursor to `.end`; the full decoded body equals the sent body and the
       scripted 200 response parses; a same-run complete-body control serves its exact response.
    R3 `streamed-response-and-owner-lane-responsiveness` — an unknown-length response source
       yields a first piece, parks on a check-owned latch before its second pull, and yields a
       second piece then `.end`; a client reads the head and first piece while the source is
       parked, a second connection's `/other` request completes with its exact fixed 200 response
       while the first source is still parked, then releasing the latch yields the terminal
       chunk and the exact combined body.
    R4 `handler-exchange-refusals-and-limits` — keep-alive exchange across bodyless, fixed,
       chunked-with-trailer, second bodyless and close requests with exact request bytes and
       scripted responses; configured head/field/body limits and malformed framing refusals
       (`431`, `413`, `400`, `501`) close without dispatch while same-run controls parse; a
       chunked body over `maxBodyBytes` and a trailer section over `maxHeaderFields` expose the
       streaming handler to the admitted prefix, report the exact reader error, suppress the
       response and close without a status; an informational `101` handler result is refused
       before any response byte with the exact error reported once to `onBodyFailure` beside a
       same-run 200 control.
    R5 `containment-and-callback-error` — a throwing handler and a response source whose
       `openReader` throws are each contained to their connection, report their exact error once
       to `onBodyFailure`, close without a complete response, and leave the route serving a
       following exact 200 control with `.ok ()`; a fresh route whose `onBodyFailure` throws
       returns `.error (.failed callbackError)` with the handler error recorded once; an
       `onAccepted?` throw becomes `.error (.failed observeError)` with no contained callback.
    R6 `controls-count-announce-observe-readcontrols` — a `count? := some 2` route with
       `onAccepted? := some observe` records `some routeCallTid` per accept while a fresh
       `onAccepted? := none` control records none and serves the same responses; a pre-fired
       `readControls.stop?` and an expired `readControls.readDeadline?` under a wrapped harness
       clock each make the head read fail with their exact named error once, invoke no handler,
       write zero response bytes and keep the route `.ok ()`, each beside a same-run default
       control.
    R7 `typed-refusals-and-stop-drain` — a stopped executor returns
       `.error (.refused .stoppedLane)`, a non-owner calling thread passing a live loop returns
       `.error (.refused .nonOwner)`, and an owning thread with a raw `CarrierLoop.new` and no
       registered carrier loop returns `.error (.refused .unregisteredThread)`, each with no
       announce and no handler invocation, beside a valid `count? := some 1` control serving an
       exact 200 response; a response body source whose `openReader` waits on a check-owned
       release gate through the route's blocking pool keeps the route in flight after
       `executor.stop` until the gate is released, after which the route returns `.ok ()`, the
       connection failure is contained as one exact `pinnedClosedMessage` report to
       `onBodyFailure`, the client observes the exact chunked-200 head with no body bytes, and
       the listener refuses new connections.
    R8 `streaming-sink-route-owner-lane-refusals-containment-stop-drain` — the public
       `serveH1SinglePinnedStreamingSink` route's handler and streaming producer TIDs equal the
       route-call thread TID, `onAccepted?` records `some routeCallTid`; a stopped executor, a
       non-owner calling thread and an owning thread with no registered carrier loop are each
       refused as `.refused` with no announce and no handler invocation beside a valid
       `count? := some 1` control; a throwing handler and a throwing gated producer are each
       contained to their connection with the exact error reported once to `onBodyFailure` in
       order beside exact controls, a throwing `onBodyFailure` becomes the route's exact failed
       callback error with the handler error recorded once, and a throwing `onAccepted?` becomes
       the route's exact failed observation error with no contained callback; an
       `executor.stop` while a streamed producer is gated returns the route `.ok ()` without
       releasing the producer gate, reports the exact `pinnedClosedMessage` once, and leaves the
       client with the exact committed head and no body bytes or terminal chunk.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-single-pinned-streaming-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-single-pinned-streaming-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin

namespace H1SinglePinnedStreamingContract

/-! ## Reporting -/

private initialize passCountRef : IO.Ref Nat ← IO.mkRef 0
private initialize failCountRef : IO.Ref Nat ← IO.mkRef 0

def reportPass (label : String) : IO Unit := do
  passCountRef.modify fun count => count + 1
  IO.println s!"PASS {label}"

def reportFailure (label detail : String) : IO Unit := do
  failCountRef.modify fun count => count + 1
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, observed {reprStr actual}"
    pure false

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  checkEq label expected actual

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label "the condition did not hold"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label detail
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, observed {describeBytes actual}"
    pure false

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

def describeErrors (errors : Array IO.Error) : String :=
  if errors.isEmpty then "none"
  else String.intercalate "; " (errors.toList.map errorTag)

def checkNoFailures (label : String) (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 0 failures.size
  if countOk then
    pure true
  else do
    reportFailure label (describeErrors failures)
    pure false

def checkOneFailure (label : String) (expected : IO.Error)
    (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 1 failures.size
  match failures[0]? with
  | some actual =>
      if sameError expected actual then
        pure countOk
      else do
        reportFailure s!"{label}: exact payload {errorTag expected}"
          (describeErrors failures)
        pure false
  | none => do
      reportFailure s!"{label}: exact payload {errorTag expected}"
        (describeErrors failures)
      pure false

def checkExactError (label : String) (expected : IO.Error)
    (actual? : Option IO.Error) : IO Bool :=
  match actual? with
  | some actual =>
      if sameError expected actual then do
        reportPass label
        pure true
      else do
        reportFailure label s!"expected {errorTag expected}, got {errorTag actual}"
        pure false
  | none => do
      reportFailure label s!"expected {errorTag expected}, got no error"
      pure false

def describePinnedFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause => s!".failed ({describeErrorText cause})"

def checkRouteOkRecorded (label : String)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    (outer? : Option IO.Error := none) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error failure) => do
      reportFailure label s!"observed .error ({describePinnedFailure failure})"
      pure false
  | none => do
      let detail :=
        match outer? with
        | some error => s!"no route outcome was recorded; outer error {errorTag error}"
        | none => "no route outcome was recorded"
      reportFailure label detail
      pure false

def checkRouteFailed (label : String) (expected : IO.Error)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    (outer? : Option IO.Error := none) : IO Bool :=
  match outcome? with
  | some (.error (.failed cause)) =>
      if sameError expected cause then do
        reportPass label
        pure true
      else do
        reportFailure label
          s!"expected .error (.failed ({errorTag expected})), observed .error (.failed ({errorTag cause}))"
        pure false
  | some (.error (.refused refusal)) => do
      reportFailure label
        s!"expected .error (.failed ({errorTag expected})), observed .error (.refused {reprStr refusal})"
      pure false
  | some (.ok ()) => do
      reportFailure label s!"expected .error (.failed ({errorTag expected})), observed .ok ()"
      pure false
  | none => do
      let detail :=
        match outer? with
        | some error => s!"no route outcome was recorded; outer error {errorTag error}"
        | none => "no route outcome was recorded"
      reportFailure label detail
      pure false

def checkRouteRefused (label : String) (expected : LeanIn.Runtime.PinnedServeRefusal)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : IO Bool :=
  match outcome? with
  | some (.error (.refused refusal)) => checkEq label expected refusal
  | some (.error (.failed cause)) => do
      reportFailure label
        s!"expected .error (.refused {reprStr expected}), observed .error (.failed ({describeErrorText cause}))"
      pure false
  | some (.ok ()) => do
      reportFailure label s!"expected .error (.refused {reprStr expected}), observed .ok ()"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkAnnouncedLoopback (label : String)
    (announced? : Option Std.Net.SocketAddress) : IO Bool :=
  match announced? with
  | some (.v4 bound) =>
      if bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0 then do
        reportPass label
        pure true
      else do
        reportFailure label
          s!"observed address {toString bound.addr} and port {bound.port.toNat}"
        pure false
  | some address => do
      reportFailure label s!"observed {toString address}"
      pure false
  | none => do
      reportFailure label "no announced address was recorded"
      pure false

def checkCallerTidPair (label : String) (callerTid? callerLoopTid? : Option Nat) :
    IO (Option Nat) := do
  match callerTid?, callerLoopTid? with
  | some callerTid, some loopTid =>
      if callerTid == loopTid then do
        reportPass s!"{label}: the caller loop owner TID equals the calling thread TID"
        pure (some callerTid)
      else do
        reportFailure
          s!"{label}: the caller loop owner TID equals the calling thread TID"
          s!"owner TID {loopTid}, calling TID {callerTid}"
        pure (some callerTid)
  | some _, none => do
      reportFailure
        s!"{label}: the caller loop owner TID equals the calling thread TID"
        "the caller loop reported no owner TID"
      pure callerTid?
  | none, _ => do
      reportFailure
        s!"{label}: the caller loop owner TID equals the calling thread TID"
        "the calling thread TID was not recorded"
      pure none

def checkAcceptedEntries (label : String) (accepted : Array (Option Nat))
    (routeTid? : Option Nat) : IO Bool := do
  match routeTid? with
  | none => do
      reportFailure label "the route-call thread TID was not recorded"
      pure false
  | some routeTid =>
      let allMatch := accepted.all fun entry => entry == some routeTid
      checkThat label
        s!"expected every entry to be some {routeTid}, observed {reprStr accepted}"
        allMatch

def checkAcceptedNotClientTid (label : String) (accepted : Array (Option Nat))
    (clientTid : Nat) : IO Bool := do
  let noneMatch := accepted.all fun entry =>
    match entry with
    | some tid => tid != clientTid
    | none => true
  checkThat label
    s!"expected no entry to equal the client thread TID {clientTid}, observed {reprStr accepted}"
    noneMatch

def checkHandlerTids (label : String) (entries : Array Nat)
    (routeTid? : Option Nat) : IO Bool := do
  match routeTid? with
  | none => do
      reportFailure label "the route-call thread TID was not recorded"
      pure false
  | some routeTid =>
      let allMatch := entries.all fun tid => tid == routeTid
      checkThat label
        s!"expected every handler TID to equal {routeTid}, observed {reprStr entries}"
        allMatch

/-! ## Mutex-backed registers and check-owned gates -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

def mutexIncrement (m : Std.Mutex Nat) : IO Unit :=
  m.atomically do
    set ((← get) + 1)

/-- A one-shot condition variable gate: release is idempotent, wait parks until released. -/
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
  gate.state.atomicallyOnce gate.cv (pred := do return (← get)) (k := pure ())

def Gate.isSet (gate : Gate) : IO Bool :=
  gate.state.atomically do pure (← get)

/-! ## The wrapped harness clock and stop token -/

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

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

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

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

/-! ## In-memory bodies, pinned crossings and TID -/

def tidNow : IO Nat := do
  pure (← IO.getTID).toNat

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def responseWithLength (status : Nat) (body : ByteArray) : IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString body.size) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header], body := some (finiteSource body) }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

structure BodyObservation where
  pieces : Array ByteArray := #[]
  sawEnd : Bool := false
  errorDetail : Option String := none

def BodyObservation.bytes (observation : BodyObservation) : ByteArray :=
  observation.pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

partial def pinnedObserveBody (reader : PinnedBodyReader)
    (pieces : Array ByteArray := #[]) (sawEnd : Bool := false)
    (errorDetail : Option String := none) :
    LeanIn.Runtime.Pinned BodyObservation := do
  match ← reader.next with
  | .piece piece => pinnedObserveBody reader (pieces.push piece) sawEnd errorDetail
  | .end => pure { pieces := pieces, sawEnd := true, errorDetail := errorDetail }
  | .error detail => pure { pieces := pieces, sawEnd := sawEnd, errorDetail := some detail }

partial def pinnedDrainBody (reader : PinnedBodyReader) (acc : ByteArray := ByteArray.empty) :
    LeanIn.Runtime.Pinned (Except String ByteArray) := do
  match ← reader.next with
  | .piece piece => pinnedDrainBody reader (acc ++ piece)
  | .end => pure (.ok acc)
  | .error detail => pure (.error detail)

/-! ## The wire response -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { version := head.version, statusCode := head.status.code,
                 headers := head.headers, body }
      | .error error => throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

def contentLengthFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "content-length"

def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

def checkNoConnectionField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.isEmpty then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"{fields.size} Connection field(s) were served: {describeFields fields}"
    pure false

def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one Connection field, got {fields.size}: {describeFields fields}"
    pure false
  else
    match fields[0]? with
    | none => do
        reportFailure label "no Connection field was served"
        pure false
    | some field =>
        if field.value == "close" then do
          reportPass label
          pure true
        else do
          reportFailure label s!"expected the close directive \"close\", got {reprStr field.value}"
          pure false

def checkOneContentLengthValue (label : String) (expected : Nat)
    (headers : Array Header) : IO Bool := do
  let fields := contentLengthFields headers
  let countOk ← checkEq s!"{label}: carries exactly one Content-Length field" 1 fields.size
  let valueOk ←
    match fields[0]? with
    | some field =>
        checkThat s!"{label}: declares Content-Length {expected}"
          s!"expected {reprStr (toString expected)}, got {reprStr field.value}"
          (field.value == toString expected)
    | none => do
        reportFailure s!"{label}: declares Content-Length {expected}" "no Content-Length field was served"
        pure false
  pure (countOk && valueOk)

def checkParsedStatusBodyLength (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool := do
  let statusOk ← checkEq
    s!"{label}: status is the status of the handler result" expectedStatus parsed.statusCode
  let bodyOk ← checkEqBytes
    s!"{label}: body is the bytes the source yields" expectedBody parsed.body
  let lengthOk ← checkOneContentLengthValue label expectedBody.size parsed.headers
  pure (statusOk && bodyOk && lengthOk)

def checkParsedComplete (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) (keepAlive : Bool) : IO Bool := do
  let baseOk ← checkParsedStatusBodyLength label parsed expectedStatus expectedBody
  let connectionOk ←
    if keepAlive then
      checkNoConnectionField
        s!"{label}: the reusable response carries no Connection field" parsed.headers
    else
      checkOneCloseField
        s!"{label}: the response carries exactly one Connection: close" parsed.headers
  pure (baseOk && connectionOk)

inductive ReadOutcome where
  | complete (response : ParsedResponse)
  | closed (received : Nat) (detail : String)
  | failed (detail : String)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat)
    (pending : Option ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ←
    match pending with
    | some bytes => pure (.ok (some bytes))
    | none => try
        let bytes? ← LeanIn.Net.Tcp.recv client 65536
        pure (.ok bytes?)
      catch error =>
        pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.closed received s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size) none
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.failed "the served response did not deliver a parsed head")
            | some head =>
                pure (.complete
                  { version := head.version
                    statusCode := head.status.code
                    headers := head.headers
                    body })
        | _ =>
            readResponseLoop client next body (received + bytes.size) none

def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0 none

def readClosedConfirmation (client : LeanIn.Net.Tcp.Client) (detail : String) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"{detail}; the confirming receive failed instead of ending: {error}")
  | .ok none => pure (.closed 0 detail)
  | .ok (some bytes) =>
      pure (.failed
        s!"{detail}; the confirming receive returned {bytes.size} bytes instead of ending")

def sendThenRead (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error =>
      readClosedConfirmation client s!"the connection refused the request: {error}"
  | .ok () => readOneResponse client

inductive FollowUpOutcome where
  | ended (detail : String)
  | answered (response : ParsedResponse)
  | malformed (detail : String)
  | failed (detail : String)

def isRecognizedCloseError (error : IO.Error) : Bool :=
  match error with
  | .userError message =>
      message == "Tcp.Client: the connection is closed"
        || (message.startsWith "a socket read failed:" &&
            (message.contains "ECONNRESET" || message.contains "EPIPE"))
        || (message.startsWith "a socket write failed:" &&
            (message.contains "ECONNRESET" || message.contains "EPIPE"))
  | _ => false

def readCloseFollowUp (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error FollowUpOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error =>
      if isRecognizedCloseError error then
        pure (.ended s!"the follow-up write observed the closed connection: {error}")
      else
        pure (.failed s!"the follow-up write failed with an unexpected transport error: {error}")
  | .ok () => do
      let incoming : Except IO.Error (Option ByteArray) ← try
          let bytes? ← LeanIn.Net.Tcp.recv client 65536
          pure (.ok bytes?)
        catch error =>
          pure (.error error)
      match incoming with
      | .error error =>
          if isRecognizedCloseError error then
            pure (.ended s!"the follow-up receive observed the closed connection: {error}")
          else
            pure (.failed
              s!"the follow-up receive failed with an unexpected transport error: {error}")
      | .ok none => pure (.ended "the receive reported end-of-stream")
      | .ok (some bytes) =>
          match ← readResponseLoop client (Http.Wire.DecoderState.initialFor .get)
              ByteArray.empty 0 (some bytes) with
          | .complete response => pure (.answered response)
          | .closed _ detail =>
              pure (.malformed
                s!"the follow-up response was incomplete before the connection ended: {detail}")
          | .failed detail => pure (.malformed detail)

def readClosedFollowEnded (label : String) (outcome : FollowUpOutcome) : IO Bool :=
  match outcome with
  | .ended _ => do
      reportPass label
      pure true
  | .answered response => do
      reportFailure label s!"the follow-up was served a response with status {response.statusCode}"
      pure false
  | .malformed detail => do
      reportFailure label s!"the follow-up produced bytes that are not a complete response: {detail}"
      pure false
  | .failed detail => do
      reportFailure label s!"the follow-up failed with an unexpected transport error: {detail}"
      pure false

def checkCompleteResponse (label : String) (outcome : ReadOutcome)
    (expectedStatus : Nat) (expectedBody : ByteArray) (keepAlive : Bool) : IO Bool :=
  match outcome with
  | .complete parsed => checkParsedComplete label parsed expectedStatus expectedBody keepAlive
  | .closed received detail => do
      reportFailure label s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

def checkWireResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (keepAlive? : Option Bool := none) : IO Bool :=
  match parseWireResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed =>
      match keepAlive? with
      | some keepAlive => checkParsedComplete label parsed expectedStatus expectedBody keepAlive
      | none => checkParsedStatusBodyLength label parsed expectedStatus expectedBody

def checkNoResponseBytes (label : String) (outcome : ReadOutcome) : IO Bool := do
  match outcome with
  | .closed received _ =>
      if received == 0 then do
        reportPass label
        pure true
      else do
        reportFailure label s!"{received} response octets arrived before the close"
        pure false
  | .complete parsed => do
      reportFailure label s!"a response with status {parsed.statusCode} was written"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

structure RefusalPair where
  response : ReadOutcome
  follow : FollowUpOutcome

def checkRefusalPair (label : String) (expectedStatus : Nat)
    (pair : RefusalPair) : IO Bool := do
  let responseOk ←
    match pair.response with
    | .complete parsed => do
        let statusOk ← checkEq
          s!"{label}: the refusal status is {expectedStatus}" expectedStatus parsed.statusCode
        let bodyOk ← checkEqBytes
          s!"{label}: the refusal carries no body" ByteArray.empty parsed.body
        let closeOk ← checkOneCloseField
          s!"{label}: the refusal carries exactly one Connection: close" parsed.headers
        pure (statusOk && bodyOk && closeOk)
    | .closed received detail => do
        reportFailure s!"{label}: the refusal status is {expectedStatus}"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{label}: the refusal status is {expectedStatus}" detail
        pure false
  let followOk ← readClosedFollowEnded
    s!"{label}: the refusal ends instead of serving a follow-up" pair.follow
  pure (responseOk && followOk)

/-! ## Loopback client helpers and request builders -/

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

def readToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

partial def readToEndBestEffort (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      if isRecognizedCloseError error then pure acc else throw error
  | .ok none => pure acc
  | .ok (some bytes) => readToEndBestEffort client (acc ++ bytes)

def withClient {α : Type} (port : Nat)
    (action : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let result : Except IO.Error α ← try
      let value ← action client
      pure (.ok value)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match result with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

def sendCloseRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

def h1CloseRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def singleCloseResponseClient (port : Nat) (target : String) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => sendCloseRequestReadAll client (h1CloseRequest target)

def fixedRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body)

def fixedCloseRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\nConnection: close\r\n\r\n").toUTF8 ++ body)

def chunkedRequest (target : String) (pieces : List ByteArray) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  (head.toUTF8 ++ encoded) ++ "0\r\n\r\n".toUTF8

def chunkedTrailerRequest (target : String) (pieces : List ByteArray)
    (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head.toUTF8 ++ encoded) ++ ("0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

def trailerRequest (target : String) (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head ++ "3\r\nabc\r\n0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

def paddedRequest (target : String) (totalBytes : Nat) : ByteArray :=
  let padPrefix := "GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: "
  let padSuffix := "\r\n\r\n"
  let fixed := (padPrefix ++ padSuffix).toUTF8.size
  let pad := totalBytes - fixed
  (padPrefix ++ String.ofList (List.replicate pad 'a') ++ padSuffix).toUTF8

/-! ## Announce and caller-owned route runner -/

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () => Announce.fail announce (IO.userError "the route terminated before publishing its bound address")
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
          return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

structure StreamingRouteRun (α : Type) where
  callerTid? : Option Nat
  callerLoopTid? : Option Nat
  announced? : Option Std.Net.SocketAddress
  announcedRoute? : Option LeanIn.Runtime.ListenerRoute
  announceCount : Nat
  accepted : Array (Option Nat)
  failures : Array IO.Error
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  clientResult : Except IO.Error α

def withStreamingRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (StreamingRouteRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announcedRouteRef ← IO.mkRef (none : Option LeanIn.Runtime.ListenerRoute)
  let announceCountM ← Std.Mutex.new (0 : Nat)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let callerTidRef ← IO.mkRef (none : Option Nat)
  let callerLoopTidRef ← IO.mkRef (none : Option Nat)
  let onBodyFailure : IO.Error → IO Unit :=
    match onBodyFailure? with
    | some handle => handle
    | none => fun error => mutexPush failuresMutex error
  let onAccepted? : Option (Option Nat → IO Unit) :=
    match observe? with
    | none => none
    | some observe =>
        some (fun value => do
          mutexPush acceptedMutex value
          observe value)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let callerTid := (← IO.getTID).toNat
          let loopTid? ← loop.ownerTid?
          callerTidRef.set (some callerTid)
          callerLoopTidRef.set loopTid?
          let result ← serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (requestLimits := requestLimits)
            (count? := some connections)
            (announce := fun address route => do
              mutexIncrement announceCountM
              announcedRef.set (some address)
              announcedRouteRef.set (some route)
              Announce.publish announce address)
            (onBodyFailure := onBodyFailure)
            (onAccepted? := onAccepted?)
            (readControls := readControls)
          routeOutcomeRef.set (some result)
      catch error =>
        outerErrorRef.set (some error)
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := outcome }

/-! ## Fixed constructed response body -/

def fixedBodySize : Nat := 200

def fixedBody : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < fixedBodySize do
      out := out.push ((i * 37 + 11) % 251).toUInt8
      i := i + 1
    return out

/-! ## R1: single-acceptor owner-lane affinity -/

def r1Target : String := "/h1-single-pinned/r1/listener"

structure R1HandlerEntry where
  target : String
  tid : Nat
  firstRead : String
deriving Repr, BEq

def r1Handler (entries : Std.Mutex (Array R1HandlerEntry))
    (response : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () request => do
    let tid ← pinnedIO tidNow
    let read ← request.body.next
    let tag :=
      match read with
      | .end => "end"
      | .piece piece => s!"piece:{piece.size}"
      | .error detail => s!"error:{detail}"
    pinnedIO (mutexPush entries { target := request.head.target, tid := tid, firstRead := tag })
    pure response

def r1Client (port : Nat) (target : String) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × Nat) := do
  let clientTid ← monadLift (tidNow : IO Nat)
  let firstWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest target)
  let secondWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest target)
  pure (firstWire, secondWire, clientTid)

def runSingleAcceptorOwnerLaneAffinity : IO Bool := do
  let label := "R1 single-acceptor-owner-lane-affinity"
  try
    let fixedResponse ← responseWithLength 200 fixedBody
    let entries ← Std.Mutex.new (#[] : Array R1HandlerEntry)
    let handler := r1Handler entries fixedResponse
    let run ← withStreamingRoute 2 handler (fun port => r1Client port r1Target)
      (observe? := some (fun _ => pure ()))
    let mut ok := true
    ok := (← checkRouteOkRecorded
      s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
    ok := (← checkAnnouncedLoopback
      s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
      run.announced?) && ok
    ok := (← checkEq
      s!"{label}: the announce callback was invoked exactly once" 1 run.announceCount) && ok
    ok := (← checkNoFailures
      s!"{label}: no connection body failed on the route" run.failures) && ok
    let routeTid? ← checkCallerTidPair label run.callerTid? run.callerLoopTid?
    ok := (← checkEq
      s!"{label}: onAccepted? recorded one entry per accepted connection" 2 run.accepted.size) && ok
    ok := (← checkAcceptedEntries
      s!"{label}: every accepted-connection observation is some route-call TID"
      run.accepted routeTid?) && ok
    let handlerEntries ← mutexRead entries
    ok := (← checkEq
      s!"{label}: the handler entered once per request" 2 handlerEntries.size) && ok
    let targets := handlerEntries.map fun entry => entry.target
    ok := (← checkEq
      s!"{label}: the handler recorded the requested target for both connections"
      #[r1Target, r1Target] targets) && ok
    let reads := handlerEntries.map fun entry => entry.firstRead
    ok := (← checkEq
      s!"{label}: each bodyless request's first body pull is the end"
      #["end", "end"] reads) && ok
    ok := (← checkHandlerTids
      s!"{label}: every handler IO.getTID equals the route-call TID"
      (handlerEntries.map fun entry => entry.tid) routeTid?) && ok
    match run.clientResult with
    | .error error => do
        reportFailure
          s!"{label}: both raw loopback clients complete against the announced port"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok (firstWire, secondWire, clientTid) => do
        ok := (← checkAcceptedNotClientTid
          s!"{label}: no accepted-connection observation equals the client thread TID"
          run.accepted clientTid) && ok
        ok := (← checkWireResponse
          s!"{label} client 1" firstWire 200 fixedBody (some false)) && ok
        ok := (← checkWireResponse
          s!"{label} client 2" secondWire 200 fixedBody (some false)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R2: streaming request body incremental -/

def r2Target : String := "/h1-single-pinned/r2/upload"
def r2ControlTarget : String := "/h1-single-pinned/r2/control"

def r2FirstPiece : ByteArray := "first-part-".toUTF8
def r2RestPiece : ByteArray := "second-part".toUTF8
def r2FullBody : ByteArray := r2FirstPiece ++ r2RestPiece

def r2Head : ByteArray :=
  (("POST " ++ r2Target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString r2FullBody.size ++ "\r\nConnection: close\r\n\r\n").toUTF8)

structure R2Observation where
  firstPiece : ByteArray
  fullBody : ByteArray
  sawEnd : Bool
  errorDetail : Option String

partial def pinnedPullUntil (reader : PinnedBodyReader) (target : Nat) (acc : ByteArray) :
    LeanIn.Runtime.Pinned (ByteArray × Option String) := do
  if acc.size >= target then
    pure (acc, none)
  else
    match ← reader.next with
    | .piece piece => pinnedPullUntil reader target (acc ++ piece)
    | .end => pure (acc, some "the body ended before the first piece")
    | .error detail => pure (acc, some detail)

def r2Handler (events : Std.Mutex (Array String))
    (observations : IO.Ref (Option R2Observation))
    (firstSeen : Gate) (response : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () request => do
    if request.head.target != r2Target then
      throw (.userError s!"the R2 handler received an unexpected target {request.head.target}")
    let (first, firstError?) ← pinnedPullUntil request.body r2FirstPiece.size ByteArray.empty
    pinnedIO (mutexPush events "handler-first-piece")
    pinnedIO (firstSeen.release)
    let rest ← pinnedObserveBody request.body
    let full := first ++ rest.bytes
    let error? :=
      match firstError? with
      | some detail => some detail
      | none => rest.errorDetail
    pinnedIO (observations.set (some
      { firstPiece := first, fullBody := full, sawEnd := rest.sawEnd, errorDetail := error? }))
    pure response

def r2Client (port : Nat) (target : String) (firstSeen : Gate)
    (events : Std.Mutex (Array String)) : LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client (r2Head ++ r2FirstPiece) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (Gate.wait firstSeen : IO Unit)
    monadLift (mutexPush events "client-sends-rest" : IO Unit)
    let _ ← (LeanIn.Net.Tcp.send client r2RestPiece : LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client

structure R2ControlObservation where
  body : ByteArray
  sawEnd : Bool
  errorDetail : Option String

def r2ControlHandler (observations : IO.Ref (Option R2ControlObservation))
    (response : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () request => do
    if request.head.target != r2ControlTarget then
      throw (.userError s!"the R2 control handler received an unexpected target {request.head.target}")
    let observed ← pinnedObserveBody request.body
    pinnedIO (observations.set (some
      { body := observed.bytes, sawEnd := observed.sawEnd, errorDetail := observed.errorDetail }))
    pure response

def runStreamingRequestBodyIncremental : IO Bool := do
  let label := "R2 streaming-request-body-incremental"
  try
    let responseBody : ByteArray := "H1SinglePinned-r2-response-body".toUTF8
    let response ← responseWithLength 200 responseBody
    let events ← Std.Mutex.new (#[] : Array String)
    let observations ← IO.mkRef (none : Option R2Observation)
    let firstSeen ← Gate.new
    let handler := r2Handler events observations firstSeen response
    let run ← withStreamingRoute 1 handler (fun port => r2Client port r2Target firstSeen events)
    let mut ok := true
    ok := (← checkRouteOkRecorded
      s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures
      s!"{label}: no connection body failed on the route" run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the gated upload completes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire => do
        ok := (← checkWireResponse
          s!"{label} response" wire 200 responseBody (some false)) && ok
    let eventList ← mutexRead events
    ok := (← checkEq
      s!"{label}: the handler observed the first piece before the client sent the remaining bytes"
      #["handler-first-piece", "client-sends-rest"] eventList) && ok
    match ← observations.get with
    | none => do
        reportFailure s!"{label}: the handler recorded its body observation"
          "no body observation was recorded"
        ok := false
    | some observation => do
        ok := (← checkEqBytes
          s!"{label}: the handler observed the exact first piece before the remaining bytes were sent"
          r2FirstPiece observation.firstPiece) && ok
        ok := (← checkEqBytes
          s!"{label}: the handler decoded the complete request body"
          r2FullBody observation.fullBody) && ok
        ok := (← checkTrue
          s!"{label}: the handler's request body reader reached end" observation.sawEnd) && ok
        ok := (← checkEq
          s!"{label}: the handler's request body reader reported no error"
          (none : Option String) observation.errorDetail) && ok
    -- Same-run complete-body control on a fresh route.
    let controlBody : ByteArray := "H1SinglePinned-r2-control-request".toUTF8
    let controlResponseBody : ByteArray := "H1SinglePinned-r2-control-response".toUTF8
    let controlResponse ← responseWithLength 200 controlResponseBody
    let controlObservation ← IO.mkRef (none : Option R2ControlObservation)
    let controlHandler := r2ControlHandler controlObservation controlResponse
    let controlRun ← withStreamingRoute 1 controlHandler
      (fun port => withClient port fun client =>
        sendCloseRequestReadAll client
          (fixedCloseRequest r2ControlTarget controlBody))
    ok := (← checkRouteOkRecorded
      s!"{label} control: the fresh route returns .ok ()"
      controlRun.routeOutcome? controlRun.outerError?) && ok
    ok := (← checkNoFailures
      s!"{label} control: no connection body failed on the control route"
      controlRun.failures) && ok
    match controlRun.clientResult with
    | .error error => do
        reportFailure s!"{label} control: the complete-body control completes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire => do
        ok := (← checkWireResponse
          s!"{label} control response" wire 200 controlResponseBody (some false)) && ok
    match ← controlObservation.get with
    | none => do
        reportFailure s!"{label} control: the handler recorded its body observation"
          "no body observation was recorded"
        ok := false
    | some observation => do
        ok := (← checkEqBytes
          s!"{label} control: the handler decoded the complete control body"
          controlBody observation.body) && ok
        ok := (← checkTrue
          s!"{label} control: the handler's request body reader reached end"
          observation.sawEnd) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R3: streamed response and owner-lane responsiveness -/

def r3StreamTarget : String := "/h1-single-pinned/r3/stream"
def r3OtherTarget : String := "/h1-single-pinned/r3/other"

def r3FirstPiece : ByteArray := "stream-first-piece;".toUTF8
def r3SecondPiece : ByteArray := "stream-second-piece;".toUTF8
def r3OtherBody : ByteArray := "H1SinglePinned-r3-other-body".toUTF8

def gatedStreamSource (firstPiece secondPiece : ByteArray)
    (secondPullEntered releaseGate : Gate) (events : Std.Mutex (Array String)) : BodySource :=
  { length := none
    openReader := do
      mutexPush events "source-open"
      let pulls ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← pulls.modifyGet fun n => (n, n + 1)
        mutexPush events s!"source-pull-{index}"
        if index == 0 then
          pure (.piece firstPiece)
        else if index == 1 then do
          secondPullEntered.release
          releaseGate.wait
          pure (.piece secondPiece)
        else do
          mutexPush events "source-end"
          pure .end } }

structure StreamFirstObservation where
  statusCode : Nat
  headers : Array Header
  first : ByteArray
  state : Http.Wire.DecoderState

partial def readStreamFirst (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (statusCode? : Option Nat)
    (headers : Array Header) (first : ByteArray) :
    LeanIn.Task.EAsync IO.Error StreamFirstObservation := do
  match ← LeanIn.Net.Tcp.recv client 65536 with
  | none => throw (IO.userError "the stream response closed before its first piece")
  | some bytes =>
      match Http.Wire.Decoder.step {} state bytes with
      | .error error =>
          throw (IO.userError s!"the stream response does not parse: {repr error}")
      | .terminal _ =>
          throw (IO.userError "the stream response ended before its first piece")
      | .needMore next =>
          let statusCode? :=
            match statusCode?, next.head? with
            | some code, _ => some code
            | none, some head => some head.status.code
            | none, none => none
          let headers :=
            match headers.isEmpty, next.head? with
            | true, some head => head.headers
            | _, _ => headers
          readStreamFirst client next statusCode? headers first
      | .data chunk next =>
          let statusCode? :=
            match statusCode?, next.head? with
            | some code, _ => some code
            | none, some head => some head.status.code
            | none, none => none
          let headers :=
            match headers.isEmpty, next.head? with
            | true, some head => head.headers
            | _, _ => headers
          let first := first ++ chunk
          if first.isEmpty then
            readStreamFirst client next statusCode? headers first
          else
            match statusCode? with
            | some code => pure { statusCode := code, headers := headers, first := first, state := next }
            | none =>
                throw (IO.userError "the stream response delivered a piece before its head")

partial def continueStreamRead (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  match ← LeanIn.Net.Tcp.recv client 65536 with
  | none =>
      match Http.Wire.Decoder.endOfInput state with
      | .terminal _ => pure body
      | .error error => throw (IO.userError s!"the stream response did not complete: {repr error}")
      | _ => throw (IO.userError "the stream response did not reach its terminal state")
  | some bytes =>
      match Http.Wire.Decoder.step {} state bytes with
      | .error error =>
          throw (IO.userError s!"the stream response does not parse: {repr error}")
      | .terminal _ => pure body
      | .needMore next => continueStreamRead client next body
      | .data chunk next => continueStreamRead client next (body ++ chunk)

def r3Handler (source : BodySource) (otherResponse : Http.Server.Response)
    (invoked : Std.Mutex (Array String)) : PinnedStreamingHandler Unit :=
  fun () request => do
    pinnedIO (mutexPush invoked request.head.target)
    if request.head.target == r3StreamTarget then
      pure { status := { code := 200 }, body := some source }
    else if request.head.target == r3OtherTarget then
      pure otherResponse
    else
      throw (.userError s!"the R3 handler received an unexpected target {request.head.target}")

structure R3Outcomes where
  streamStatus : Nat
  streamHeaders : Array Header
  firstPiece : ByteArray
  otherResponse : ReadOutcome
  streamBody : ByteArray
  eventsBeforeRelease : Array String

def r3Client (port : Nat) (secondPullEntered releaseGate : Gate)
    (events : Std.Mutex (Array String)) : LeanIn.Task.EAsync IO.Error R3Outcomes := do
  withClient port fun streamClient => do
    let _ ← (LeanIn.Net.Tcp.send streamClient (h1CloseRequest r3StreamTarget) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (Gate.wait secondPullEntered : IO Unit)
    let first ← readStreamFirst streamClient (Http.Wire.DecoderState.initialFor .get)
      none #[] ByteArray.empty
    let otherResponse ← withClient port fun otherClient => do
      let response ← sendThenRead otherClient (h1CloseRequest r3OtherTarget)
      pure response
    let eventsBeforeRelease ← monadLift (mutexRead events : IO (Array String))
    monadLift (releaseGate.release : IO Unit)
    let body ← continueStreamRead streamClient first.state first.first
    pure { streamStatus := first.statusCode, streamHeaders := first.headers,
           firstPiece := first.first, otherResponse := otherResponse, streamBody := body,
           eventsBeforeRelease := eventsBeforeRelease }

def runStreamedResponseAndResponsiveness : IO Bool := do
  let label := "R3 streamed-response-and-owner-lane-responsiveness"
  try
    let otherResponse ← responseWithLength 200 r3OtherBody
    let events ← Std.Mutex.new (#[] : Array String)
    let invoked ← Std.Mutex.new (#[] : Array String)
    let secondPullEntered ← Gate.new
    let releaseGate ← Gate.new
    let source := gatedStreamSource r3FirstPiece r3SecondPiece secondPullEntered releaseGate events
    let handler := r3Handler source otherResponse invoked
    let run ← withStreamingRoute 2 handler (fun port => r3Client port secondPullEntered releaseGate events)
    let mut ok := true
    ok := (← checkRouteOkRecorded
      s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures
      s!"{label}: no connection body failed on the route" run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the streaming client and the second connection complete"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok outcome => do
        ok := (← checkEq
          s!"{label}: the streamed response head status is 200" 200 outcome.streamStatus) && ok
        let hasChunked := outcome.streamHeaders.any fun header =>
          header.nameEq "transfer-encoding" && header.value == "chunked"
        ok := (← checkThat
          s!"{label}: the streamed response announces chunked framing"
          s!"observed headers {reprStr outcome.streamHeaders}" hasChunked) && ok
        ok := (← checkEqBytes
          s!"{label}: the client read the first piece while the source was still parked"
          r3FirstPiece outcome.firstPiece) && ok
        ok := (← checkEq
          s!"{label}: the source events before release show the second pull parked"
          #["source-open", "source-pull-0", "source-pull-1"] outcome.eventsBeforeRelease) && ok
        ok := (← checkCompleteResponse
          s!"{label} /other while the stream source is parked" outcome.otherResponse
          200 r3OtherBody false) && ok
        ok := (← checkEqBytes
          s!"{label}: the released stream body is the exact combined pieces"
          (r3FirstPiece ++ r3SecondPiece) outcome.streamBody) && ok
    let invokedTargets ← mutexRead invoked
    ok := (← checkEq
      s!"{label}: the handler was invoked for the stream target then the other target"
      #[r3StreamTarget, r3OtherTarget] invokedTargets) && ok
    let finalEvents ← mutexRead events
    ok := (← checkEq
      s!"{label}: the source opened, pulled twice and reached its end"
      #["source-open", "source-pull-0", "source-pull-1", "source-pull-2", "source-end"]
      finalEvents) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R4: handler exchange, refusals and limits -/

def exchangeGet1Target : String := "/h1-single-pinned/r4/exchange/get1"
def exchangeFixedTarget : String := "/h1-single-pinned/r4/exchange/post-fixed"
def exchangeChunkedTarget : String := "/h1-single-pinned/r4/exchange/post-chunked"
def exchangeGet2Target : String := "/h1-single-pinned/r4/exchange/get2"
def exchangeCloseTarget : String := "/h1-single-pinned/r4/exchange/close"
def exchangeInfoTarget : String := "/h1-single-pinned/r4/final/informational"
def exchangeControlTarget : String := "/h1-single-pinned/r4/final/control"

def exchangeGet1Body : ByteArray := "H1SinglePinned-get1-response".toUTF8
def exchangeFixedBody : ByteArray := "H1SinglePinned-post-fixed-response".toUTF8
def exchangeChunkedBody : ByteArray := "H1SinglePinned-post-chunked-response".toUTF8
def exchangeGet2Body : ByteArray := "H1SinglePinned-get2-response".toUTF8
def exchangeCloseBody : ByteArray := "H1SinglePinned-close-response".toUTF8
def exchangeControlBody : ByteArray := "H1SinglePinned-final-control-body".toUTF8

def exchangeFixedRequestBytes : ByteArray := "H1SinglePinned-fixed-request".toUTF8
def exchangeChunkedPieces : List ByteArray := ["abc".toUTF8, "defgh".toUTF8]
def exchangeChunkedTrailerFields : List String := ["X-Check-Trailer: done"]

def exchangeGet1Request : ByteArray := h1Request exchangeGet1Target ""
def exchangePostFixedRequest : ByteArray := fixedRequest exchangeFixedTarget exchangeFixedRequestBytes
def exchangePostChunkedRequest : ByteArray :=
  chunkedTrailerRequest exchangeChunkedTarget exchangeChunkedPieces exchangeChunkedTrailerFields
def exchangeGet2Request : ByteArray := h1Request exchangeGet2Target ""
def exchangeCloseRequest : ByteArray := h1CloseRequest exchangeCloseTarget
def exchangeInfoRequest : ByteArray := h1CloseRequest exchangeInfoTarget
def exchangeFinalControlRequest : ByteArray := h1CloseRequest exchangeControlTarget

def finalInformationalError : IO.Error :=
  .userError "the response status 101 is informational; this route writes one final response"

structure ExchangeLoopOutcomes where
  get1 : ReadOutcome
  postFixed : ReadOutcome
  postChunked : ReadOutcome
  get2 : ReadOutcome
  closeWire : ByteArray
  closedFollow : FollowUpOutcome

structure ExchangeOutcomes where
  loop : ExchangeLoopOutcomes
  infoWire : ByteArray
  controlWire : ByteArray

def exchangeClient (port : Nat) : LeanIn.Task.EAsync IO.Error ExchangeOutcomes := do
  let loop ← withClient port fun client => do
    let get1 ← sendThenRead client exchangeGet1Request
    let postFixed ← sendThenRead client exchangePostFixedRequest
    let postChunked ← sendThenRead client exchangePostChunkedRequest
    let get2 ← sendThenRead client exchangeGet2Request
    let closeWire ← sendCloseRequestReadAll client exchangeCloseRequest
    let closedFollow ← readCloseFollowUp client exchangeGet1Request
    pure ({ get1 := get1, postFixed := postFixed, postChunked := postChunked, get2 := get2,
            closeWire := closeWire, closedFollow := closedFollow } : ExchangeLoopOutcomes)
  let infoWire ← withClient port fun client => sendCloseRequestReadAll client exchangeInfoRequest
  let controlWire ← withClient port fun client =>
    sendCloseRequestReadAll client exchangeFinalControlRequest
  pure { loop := loop, infoWire := infoWire, controlWire := controlWire }

def exchangeHandler (invoked : Std.Mutex (Array String))
    (bodyObservations : Std.Mutex (Array (String × BodyObservation)))
    (get1Response fixedResponse chunkedResponse get2Response closeResponse
      infoResponse controlResponse : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (mutexPush invoked target)
    let observation ← pinnedObserveBody request.body
    pinnedIO (mutexPush bodyObservations (target, observation))
    if target == exchangeGet1Target then pure get1Response
    else if target == exchangeFixedTarget then pure fixedResponse
    else if target == exchangeChunkedTarget then pure chunkedResponse
    else if target == exchangeGet2Target then pure get2Response
    else if target == exchangeCloseTarget then pure closeResponse
    else if target == exchangeInfoTarget then pure infoResponse
    else if target == exchangeControlTarget then pure controlResponse
    else pure { status := { code := 404 } }

def runExchangePart : IO Bool := do
  let label := "R4 handler-exchange-refusals-and-limits exchange"
  let get1Response ← responseWithLength 200 exchangeGet1Body
  let fixedResponse ← responseWithLength 201 exchangeFixedBody
  let chunkedResponse ← responseWithLength 202 exchangeChunkedBody
  let get2Response ← responseWithLength 203 exchangeGet2Body
  let closeResponse ← responseWithLength 207 exchangeCloseBody
  let infoResponse : Http.Server.Response := { status := { code := 101 } }
  let controlResponse ← responseWithLength 200 exchangeControlBody
  let invoked ← Std.Mutex.new (#[] : Array String)
  let bodyObservations ← Std.Mutex.new (#[] : Array (String × BodyObservation))
  let handler := exchangeHandler invoked bodyObservations get1Response fixedResponse
    chunkedResponse get2Response closeResponse infoResponse controlResponse
  let run ← withStreamingRoute 3 handler exchangeClient
  let mut ok := true
  ok := (← checkRouteOkRecorded
    s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
  ok := (← checkOneFailure
    s!"{label}: the informational 101 refusal is the one contained failure reported to onBodyFailure"
    finalInformationalError run.failures) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the keep-alive, informational and control connections complete"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok outcome => do
      ok := (← checkCompleteResponse
        s!"{label} GET 1" outcome.loop.get1 200 exchangeGet1Body true) && ok
      ok := (← checkCompleteResponse
        s!"{label} fixed POST" outcome.loop.postFixed 201 exchangeFixedBody true) && ok
      ok := (← checkCompleteResponse
        s!"{label} chunked POST" outcome.loop.postChunked 202 exchangeChunkedBody true) && ok
      ok := (← checkCompleteResponse
        s!"{label} GET 2" outcome.loop.get2 203 exchangeGet2Body true) && ok
      ok := (← checkWireResponse
        s!"{label} close GET" outcome.loop.closeWire 207 exchangeCloseBody (some false)) && ok
      ok := (← readClosedFollowEnded
        s!"{label}: the Connection: close request closes instead of serving a follow-up"
        outcome.loop.closedFollow) && ok
      ok := (← checkEqBytes
        s!"{label}: the informational 101 handler result commits zero response bytes"
        ByteArray.empty outcome.infoWire) && ok
      let controlPresent ← checkThat
        s!"{label}: the same-run 200 control carries response wire bytes"
        "no response bytes arrived" (outcome.controlWire.size > 0)
      ok := controlPresent && ok
      ok := (← checkWireResponse
        s!"{label} 200 control" outcome.controlWire 200 exchangeControlBody (some false)) && ok
  let invokedSeen ← mutexRead invoked
  ok := (← checkEq
    s!"{label}: the handler was invoked for the seven scripted requests in order"
    #[exchangeGet1Target, exchangeFixedTarget, exchangeChunkedTarget, exchangeGet2Target,
      exchangeCloseTarget, exchangeInfoTarget, exchangeControlTarget] invokedSeen) && ok
  let observations ← mutexRead bodyObservations
  let observationFor (target : String) : Option BodyObservation :=
    observations.findSome? fun pair => if pair.1 == target then some pair.2 else none
  let expectedChunkedRequest :=
    exchangeChunkedPieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  match observationFor exchangeGet1Target, observationFor exchangeFixedTarget,
      observationFor exchangeChunkedTarget, observationFor exchangeGet2Target,
      observationFor exchangeCloseTarget, observationFor exchangeInfoTarget,
      observationFor exchangeControlTarget with
  | some get1, some fixed, some chunked, some get2, some close, some info, some control => do
      ok := (← checkEqBytes
        s!"{label}: the bodyless GET 1 handler's first body pull reaches end with no bytes"
        ByteArray.empty (get1.bytes)) && ok
      ok := (← checkTrue
        s!"{label}: the bodyless GET 1 handler's body reader reaches end" get1.sawEnd) && ok
      ok := (← checkEqBytes
        s!"{label}: the fixed POST handler observes its exact request body bytes"
        exchangeFixedRequestBytes (fixed.bytes)) && ok
      ok := (← checkTrue
        s!"{label}: the fixed POST handler's body reader reaches end" fixed.sawEnd) && ok
      ok := (← checkEqBytes
        s!"{label}: the chunked POST handler observes its exact decoded request bytes outside its trailer"
        expectedChunkedRequest (chunked.bytes)) && ok
      ok := (← checkTrue
        s!"{label}: the chunked POST handler's body reader reaches end after the trailer"
        chunked.sawEnd) && ok
      ok := (← checkEqBytes
        s!"{label}: the bodyless GET 2 handler's first body pull reaches end with no bytes"
        ByteArray.empty (get2.bytes)) && ok
      ok := (← checkTrue
        s!"{label}: the bodyless GET 2 handler's body reader reaches end" get2.sawEnd) && ok
      ok := (← checkEqBytes
        s!"{label}: the close GET handler's first body pull reaches end with no bytes"
        ByteArray.empty (close.bytes)) && ok
      ok := (← checkTrue
        s!"{label}: the close GET handler's body reader reaches end" close.sawEnd) && ok
      ok := (← checkEqBytes
        s!"{label}: the informational handler's first body pull reaches end with no bytes"
        ByteArray.empty (info.bytes)) && ok
      ok := (← checkEqBytes
        s!"{label}: the control handler's first body pull reaches end with no bytes"
        ByteArray.empty (control.bytes)) && ok
      let observationErrorFree :=
        [get1, fixed, chunked, get2, close, info, control].all fun observation =>
          observation.errorDetail.isNone
      ok := (← checkThat
        s!"{label}: no request body reader reported an error"
        s!"observed errors {reprStr ([get1, fixed, chunked, get2, close, info, control].map fun o => o.errorDetail)}"
        observationErrorFree) && ok
  | _, _, _, _, _, _, _ => do
      reportFailure s!"{label}: the handler recorded every request body observation"
        s!"observed targets {reprStr (observations.map Prod.fst)}"
      ok := false
  pure ok

def limitsMaxHeadBytes : Nat := 512
def limitsMaxHeaderFields : Nat := 4
def limitsMaxBodyBytes : Nat := 4

def limitsConfig : RequestLimits :=
  { maxHeadBytes := limitsMaxHeadBytes,
    maxHeaderFields := limitsMaxHeaderFields,
    maxBodyBytes := some limitsMaxBodyBytes }

def limitsFixedControlTarget : String := "/h1-single-pinned/r4/limits/fixed-control"
def limitsChunkedControlTarget : String := "/h1-single-pinned/r4/limits/chunked-control"
def limitsTrailerControlTarget : String := "/h1-single-pinned/r4/limits/trailer-control"
def limitsChunkOverTarget : String := "/h1-single-pinned/r4/limits/chunk-over"
def limitsTrailerOverTarget : String := "/h1-single-pinned/r4/limits/trailer-over"
def limitsFinalControlTarget : String := "/h1-single-pinned/r4/limits/final-control"

def limitsFixedControlBody : ByteArray := "H1SinglePinned-r4-fixed-control".toUTF8
def limitsChunkedControlBody : ByteArray := "H1SinglePinned-r4-chunked-control".toUTF8
def limitsTrailerControlBody : ByteArray := "H1SinglePinned-r4-trailer-control".toUTF8
def limitsFinalControlBody : ByteArray := "H1SinglePinned-r4-final-control".toUTF8
def limitsCandidateBody : ByteArray := "H1SinglePinned-r4-candidate-response".toUTF8

def limitsFixedControlRequest : ByteArray :=
  fixedRequest limitsFixedControlTarget ("abcd".toUTF8)

def limitsChunkedControlRequest : ByteArray :=
  chunkedRequest limitsChunkedControlTarget ["abcd".toUTF8]

def limitsTrailerControlRequest : ByteArray :=
  trailerRequest limitsTrailerControlTarget
    ["X-Trailer-0: 0", "X-Trailer-1: 1", "X-Trailer-2: 2", "X-Trailer-3: 3"]

def limitsFixedFinalControlRequest : ByteArray :=
  fixedRequest limitsFinalControlTarget ("abcd".toUTF8)

def limitsChunkOverRequest : ByteArray :=
  chunkedRequest limitsChunkOverTarget ["abcde".toUTF8]

def limitsTrailerOverRequest : ByteArray :=
  trailerRequest limitsTrailerOverTarget
    ["X-Trailer-0: 0", "X-Trailer-1: 1", "X-Trailer-2: 2", "X-Trailer-3: 3", "X-Trailer-4: 4"]

structure RefusalCase where
  name : String
  target : String
  request : ByteArray
  expectedStatus : Nat

def limitsRefusalCases : List RefusalCase :=
  [
    { name := "head over maxHeadBytes"
      target := "/h1-single-pinned/r4/limits/head-over"
      request := paddedRequest "/h1-single-pinned/r4/limits/head-over" (limitsMaxHeadBytes + 1)
      expectedStatus := 431 },
    { name := "field count over maxHeaderFields"
      target := "/h1-single-pinned/r4/limits/field-over"
      request := h1Request "/h1-single-pinned/r4/limits/field-over"
        "X-1: a\r\nX-2: b\r\nX-3: c\r\nX-4: d\r\n"
      expectedStatus := 431 },
    { name := "fixed body declared over maxBodyBytes"
      target := "/h1-single-pinned/r4/limits/body-over"
      request := fixedRequest "/h1-single-pinned/r4/limits/body-over" ("abcde".toUTF8)
      expectedStatus := 413 },
    { name := "conflicting duplicate Content-Length"
      target := "/h1-single-pinned/r4/limits/duplicate-cl"
      request := h1Request "/h1-single-pinned/r4/limits/duplicate-cl"
        "Content-Length: 0\r\nContent-Length: 1\r\n"
      expectedStatus := 400 },
    { name := "non-decimal Content-Length"
      target := "/h1-single-pinned/r4/limits/non-decimal-cl"
      request := h1Request "/h1-single-pinned/r4/limits/non-decimal-cl"
        "Content-Length: 5x\r\n"
      expectedStatus := 400 },
    { name := "Content-Length with Transfer-Encoding"
      target := "/h1-single-pinned/r4/limits/cl-with-te"
      request := h1Request "/h1-single-pinned/r4/limits/cl-with-te"
        "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n"
      expectedStatus := 400 },
    { name := "non-final chunked coding"
      target := "/h1-single-pinned/r4/limits/non-final-chunked"
      request := h1Request "/h1-single-pinned/r4/limits/non-final-chunked"
        "Transfer-Encoding: chunked, gzip\r\n"
      expectedStatus := 400 },
    { name := "duplicate chunked coding"
      target := "/h1-single-pinned/r4/limits/duplicate-chunked"
      request := h1Request "/h1-single-pinned/r4/limits/duplicate-chunked"
        "Transfer-Encoding: chunked, chunked\r\n"
      expectedStatus := 400 },
    { name := "final non-chunked coding"
      target := "/h1-single-pinned/r4/limits/final-non-chunked"
      request := h1Request "/h1-single-pinned/r4/limits/final-non-chunked"
        "Transfer-Encoding: gzip\r\n"
      expectedStatus := 400 },
    { name := "unsupported coding before final chunked"
      target := "/h1-single-pinned/r4/limits/unsupported-before-chunked"
      request := h1Request "/h1-single-pinned/r4/limits/unsupported-before-chunked"
        "Transfer-Encoding: gzip, chunked\r\n"
      expectedStatus := 501 },
    { name := "identity before final chunked"
      target := "/h1-single-pinned/r4/limits/identity-before-chunked"
      request := h1Request "/h1-single-pinned/r4/limits/identity-before-chunked"
        "Transfer-Encoding: identity, chunked\r\n"
      expectedStatus := 501 }
  ]

structure LimitsOutcomes where
  fixedControl : ReadOutcome
  chunkedControl : ReadOutcome
  trailerControl : ReadOutcome
  refusals : List (RefusalCase × RefusalPair)
  chunkOver : ReadOutcome
  trailerOver : ReadOutcome
  finalControl : ReadOutcome

def limitsClient (port : Nat) : LeanIn.Task.EAsync IO.Error LimitsOutcomes := do
  let fixedControl ← withClient port fun client => sendThenRead client limitsFixedControlRequest
  let chunkedControl ← withClient port fun client =>
    sendThenRead client limitsChunkedControlRequest
  let trailerControl ← withClient port fun client =>
    sendThenRead client limitsTrailerControlRequest
  let mut refusals : List (RefusalCase × RefusalPair) := []
  for c in limitsRefusalCases do
    let pair ← withClient port fun client => do
      let response ← sendThenRead client c.request
      let follow ← readCloseFollowUp client (h1Request (c.target ++ "/follow-up") "")
      pure ({ response := response, follow := follow } : RefusalPair)
    refusals := refusals ++ [(c, pair)]
  let chunkOver ← withClient port fun client => sendThenRead client limitsChunkOverRequest
  let trailerOver ← withClient port fun client => sendThenRead client limitsTrailerOverRequest
  let finalControl ← withClient port fun client =>
    sendThenRead client limitsFixedFinalControlRequest
  pure { fixedControl := fixedControl, chunkedControl := chunkedControl,
         trailerControl := trailerControl, refusals := refusals,
         chunkOver := chunkOver, trailerOver := trailerOver, finalControl := finalControl }

def limitsHandler (invoked : Std.Mutex (Array String))
    (bodyObservations : Std.Mutex (Array (String × BodyObservation)))
    (fixedControlResponse chunkedControlResponse trailerControlResponse
      finalControlResponse candidateResponse : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (mutexPush invoked target)
    if target == limitsChunkOverTarget || target == limitsTrailerOverTarget then do
      let observation ← pinnedObserveBody request.body
      pinnedIO (mutexPush bodyObservations (target, observation))
      pure candidateResponse
    else if target == limitsFixedControlTarget then pure fixedControlResponse
    else if target == limitsChunkedControlTarget then pure chunkedControlResponse
    else if target == limitsTrailerControlTarget then pure trailerControlResponse
    else if target == limitsFinalControlTarget then pure finalControlResponse
    else pure { status := { code := 404 } }

def runLimitsPart : IO Bool := do
  let label := "R4 handler-exchange-refusals-and-limits limits"
  let fixedControlResponse ← responseWithLength 200 limitsFixedControlBody
  let chunkedControlResponse ← responseWithLength 200 limitsChunkedControlBody
  let trailerControlResponse ← responseWithLength 200 limitsTrailerControlBody
  let finalControlResponse ← responseWithLength 200 limitsFinalControlBody
  let candidateResponse ← responseWithLength 200 limitsCandidateBody
  let invoked ← Std.Mutex.new (#[] : Array String)
  let bodyObservations ← Std.Mutex.new (#[] : Array (String × BodyObservation))
  let handler := limitsHandler invoked bodyObservations fixedControlResponse
    chunkedControlResponse trailerControlResponse finalControlResponse candidateResponse
  let run ← withStreamingRoute 17 handler limitsClient
    (requestLimits := limitsConfig)
  let mut ok := true
  ok := (← checkRouteOkRecorded
    s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
  ok := (← checkNoFailures
    s!"{label}: no connection body failure is reported on the limits route" run.failures) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the control, refusal and suppressed-response connections complete"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok outcomes => do
      ok := (← checkCompleteResponse
        s!"{label} fixed in-limit control" outcomes.fixedControl 200 limitsFixedControlBody true) && ok
      ok := (← checkCompleteResponse
        s!"{label} chunked in-limit control" outcomes.chunkedControl 200 limitsChunkedControlBody true) && ok
      ok := (← checkCompleteResponse
        s!"{label} trailer in-limit control" outcomes.trailerControl 200 limitsTrailerControlBody true) && ok
      for (c, pair) in outcomes.refusals do
        ok := (← checkRefusalPair s!"{label} {c.name}" c.expectedStatus pair) && ok
      ok := (← checkNoResponseBytes
        s!"{label}: the over-limit chunked body response is suppressed and the socket closes without a status"
        outcomes.chunkOver) && ok
      ok := (← checkNoResponseBytes
        s!"{label}: the over-limit trailer section response is suppressed and the socket closes without a status"
        outcomes.trailerOver) && ok
      ok := (← checkCompleteResponse
        s!"{label} final in-limit control" outcomes.finalControl 200 limitsFinalControlBody true) && ok
  let invokedSeen ← mutexRead invoked
  ok := (← checkEq
    s!"{label}: only the in-limit controls and the two dispatched over-limit streaming requests reach the handler"
    #[limitsFixedControlTarget, limitsChunkedControlTarget, limitsTrailerControlTarget,
      limitsChunkOverTarget, limitsTrailerOverTarget, limitsFinalControlTarget] invokedSeen) && ok
  let observations ← mutexRead bodyObservations
  let observationFor (target : String) : Option BodyObservation :=
    observations.findSome? fun pair => if pair.1 == target then some pair.2 else none
  match observationFor limitsChunkOverTarget, observationFor limitsTrailerOverTarget with
  | some chunkOver, some trailerOver => do
      let expectedChunkError :=
        s!"the request body exceeds the configured limit of {limitsMaxBodyBytes} bytes"
      let chunkErrorOk :=
        match chunkOver.errorDetail with
        | some detail => detail == expectedChunkError && !chunkOver.sawEnd
        | none => false
      ok := (← checkThat
        s!"{label}: the over-limit chunked reader reports the configured body-cap error"
        s!"observed error {reprStr chunkOver.errorDetail} and end {chunkOver.sawEnd}"
        chunkErrorOk) && ok
      ok := (← checkThat
        s!"{label}: the over-limit chunked reader exposes at most the configured {limitsMaxBodyBytes} octets"
        s!"observed {chunkOver.bytes.size} octets"
        (chunkOver.bytes.size <= limitsMaxBodyBytes)) && ok
      let trailerErrorOk :=
        match trailerOver.errorDetail with
        | some detail => detail.contains "trailer" && detail.contains "field limit" && !trailerOver.sawEnd
        | none => false
      ok := (← checkThat
        s!"{label}: the over-limit trailer reader reports the trailer field-limit error"
        s!"observed error {reprStr trailerOver.errorDetail} and end {trailerOver.sawEnd}"
        trailerErrorOk) && ok
  | _, _ => do
      reportFailure s!"{label}: the handler recorded both over-limit streaming body observations"
        s!"observed targets {reprStr (observations.map Prod.fst)}"
      ok := false
  pure ok

def runHandlerExchangeRefusalsAndLimits : IO Bool := do
  let exchangeOk ← runExchangePart
  let limitsOk ← runLimitsPart
  pure (exchangeOk && limitsOk)

/-! ## R5: containment and callback error -/

def containThrowTarget : String := "/h1-single-pinned/r5/throw"
def containControlTarget : String := "/h1-single-pinned/r5/control"
def containSourceTarget : String := "/h1-single-pinned/r5/source-open"
def containObserveTarget : String := "/h1-single-pinned/r5/observe"

def containControlBody : ByteArray := "H1SinglePinned-r5-control-body".toUTF8

def containHandlerError : IO.Error := IO.userError "check-handler-boom"
def containSourceError : IO.Error := IO.userError "check-source-open-boom"
def containCallbackError : IO.Error := IO.userError "check-callback-boom"
def containObserveError : IO.Error := IO.userError "check-observe-boom"

def throwingSource (length : Nat) (error : IO.Error) : BodySource :=
  { length := some length, openReader := throw error }

def containHandler (controlResponse : Http.Server.Response)
    (sourceLength : Nat) : PinnedStreamingHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == containThrowTarget then
      throw containHandlerError
    else if target == containControlTarget then
      pure controlResponse
    else if target == containSourceTarget then
      pure { status := { code := 200 }, body := some (throwingSource sourceLength containSourceError) }
    else if target == containObserveTarget then
      pure controlResponse
    else
      pure { status := { code := 404 } }

def containmentClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
  let throwWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest containThrowTarget)
  let controlWire1 ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest containControlTarget)
  let sourceWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest containSourceTarget)
  let controlWire2 ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest containControlTarget)
  pure (throwWire, controlWire1, sourceWire, controlWire2)

def checkHeadPrefixOnly (label : String) (wire : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .ok (head, rest) =>
      let statusOk := head.status.code == 200
      let restOk := rest.isEmpty
      checkThat label
        s!"expected a 200 response head with no body bytes past it, observed status {head.status.code} and {rest.size} trailing bytes"
        (statusOk && restOk)
  | .error error => do
      reportFailure label
        s!"expected a complete response head prefix, observed {describeBytes wire} ({reprStr error})"
      pure false

def runContainmentPart : IO Bool := do
  let label := "R5 containment-and-callback-error"
  let mut ok := true
  let controlResponse ← responseWithLength 200 containControlBody
  let handler := containHandler controlResponse 13
  let runA ← withStreamingRoute 4 handler containmentClient
  ok := (← checkRouteOkRecorded
    s!"{label}: the count-bounded route returns .ok () after contained failures"
    runA.routeOutcome? runA.outerError?) && ok
  let failuresCountOk ← checkEq
    s!"{label}: onBodyFailure receives one entry per contained failure" 2 runA.failures.size
  let failuresPayloadOk :=
    match runA.failures[0]?, runA.failures[1]? with
    | some first, some second =>
        sameError containHandlerError first && sameError containSourceError second
    | _, _ => false
  ok := failuresCountOk && ok
  ok := (← checkThat
    s!"{label}: onBodyFailure receives the exact handler error then the exact source error"
    s!"observed {describeErrors runA.failures}" failuresPayloadOk) && ok
  match runA.clientResult with
  | .error error => do
      reportFailure s!"{label}: the throwing, source-failure and control connections complete"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok (throwWire, controlWire1, sourceWire, controlWire2) => do
      ok := (← checkEqBytes
        s!"{label}: the throwing handler connection closes with zero response bytes"
        ByteArray.empty throwWire) && ok
      ok := (← checkWireResponse
        s!"{label} control after the throwing handler" controlWire1
        200 containControlBody (some false)) && ok
      ok := (← checkHeadPrefixOnly
        s!"{label}: the failing response source leaves only its response head prefix on the wire"
        sourceWire) && ok
      ok := (← checkWireResponse
        s!"{label} control after the failing response source" controlWire2
        200 containControlBody (some false)) && ok
  -- Route B: a throwing onBodyFailure becomes the route's typed failure.
  let callbackSeen ← Std.Mutex.new (#[] : Array IO.Error)
  let onFailureB : IO.Error → IO Unit := fun error => do
    mutexPush callbackSeen error
    throw containCallbackError
  let runB ← withStreamingRoute 1 (containHandler controlResponse 13)
    (fun port => singleCloseResponseClient port containThrowTarget)
    (onBodyFailure? := some onFailureB)
  ok := (← checkRouteFailed
    s!"{label}: a throwing onBodyFailure becomes the route's exact failed callback error"
    containCallbackError runB.routeOutcome? runB.outerError?) && ok
  let callbackRegister ← mutexRead callbackSeen
  ok := (← checkOneFailure
    s!"{label}: the throwing callback register shows the exact handler error once"
    containHandlerError callbackRegister) && ok
  match runB.clientResult with
  | .error error => do
      reportFailure s!"{label}: the callback-error connection closes with zero response bytes"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok wire =>
      ok := (← checkEqBytes
        s!"{label}: the callback-error connection closes with zero response bytes"
        ByteArray.empty wire) && ok
  -- Optional observation: a throwing onAccepted? becomes the route's typed failure.
  let runC ← withStreamingRoute 1 (containHandler controlResponse 13)
    (fun port => withClient port fun client => do
      let _ : Except IO.Error Unit ← try
          LeanIn.Net.Tcp.send client (h1CloseRequest containThrowTarget)
          pure (.ok ())
        catch error => pure (.error error)
      readToEndBestEffort client ByteArray.empty)
    (observe? := some (fun _ => throw containObserveError))
  ok := (← checkRouteFailed
    s!"{label}: a throwing onAccepted? observation becomes the route's exact failed error"
    containObserveError runC.routeOutcome? runC.outerError?) && ok
  ok := (← checkNoFailures
    s!"{label}: a throwing onAccepted? observation does not invoke the contained onBodyFailure"
    runC.failures) && ok
  match runC.clientResult with
  | .error error => do
      reportFailure s!"{label}: the observe-error connection closes with zero response bytes"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok wire =>
      ok := (← checkEqBytes
        s!"{label}: the observe-error connection closes with zero response bytes"
        ByteArray.empty wire) && ok
  pure ok

def runContainmentAndCallbackError : IO Bool := do
  let label := "R5 containment-and-callback-error"
  try
    runContainmentPart
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R6: controls, count, announce, observation and read controls -/

def r6Target : String := "/h1-single-pinned/r6/response"
def r6Body : ByteArray := "H1SinglePinned-r6-response-body".toUTF8
def r6ControlTarget : String := "/h1-single-pinned/r6/control"
def r6ControlBody : ByteArray := "H1SinglePinned-r6-control-body".toUTF8

def runControlsCountAnnounceObserveReadControls : IO Bool := do
  let label := "R6 controls-count-announce-observe-readcontrols"
  try
    let mut ok := true
    let response ← responseWithLength 200 r6Body
    let observedHandler : PinnedStreamingHandler Unit := fun () _ => pure response
    let observedRun ← withStreamingRoute 2 observedHandler
      (fun port => do
        let firstWire ← withClient port fun client =>
          sendCloseRequestReadAll client (h1CloseRequest r6Target)
        let secondWire ← withClient port fun client =>
          sendCloseRequestReadAll client (h1CloseRequest r6Target)
        pure (firstWire, secondWire))
      (observe? := some (fun _ => pure ()))
    ok := (← checkRouteOkRecorded
      s!"{label}: the count-bounded observed route returns .ok ()"
      observedRun.routeOutcome? observedRun.outerError?) && ok
    ok := (← checkAnnouncedLoopback
      s!"{label}: the count-bounded observed route announces IPv4 loopback with a nonzero port"
      observedRun.announced?) && ok
    ok := (← checkEq
      s!"{label}: the count-bounded observed route announces exactly once"
      1 observedRun.announceCount) && ok
    ok := (← checkNoFailures
      s!"{label}: no connection body failed on the observed route" observedRun.failures) && ok
    let observedTid? ← checkCallerTidPair
      s!"{label} observed route" observedRun.callerTid? observedRun.callerLoopTid?
    ok := (← checkEq
      s!"{label}: onAccepted? records one entry per accepted connection"
      2 observedRun.accepted.size) && ok
    ok := (← checkAcceptedEntries
      s!"{label}: every observed connection entry equals some route-call TID"
      observedRun.accepted observedTid?) && ok
    match observedRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: both count-bounded observed close connections complete"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok (firstWire, secondWire) => do
        ok := (← checkWireResponse
          s!"{label} observed client 1" firstWire 200 r6Body (some false)) && ok
        ok := (← checkWireResponse
          s!"{label} observed client 2" secondWire 200 r6Body (some false)) && ok
    -- onAccepted? := none control route.
    let controlResponse ← responseWithLength 200 r6Body
    let controlHandler : PinnedStreamingHandler Unit := fun () _ => pure controlResponse
    let controlRun ← withStreamingRoute 2 controlHandler
      (fun port => do
        let firstWire ← withClient port fun client =>
          sendCloseRequestReadAll client (h1CloseRequest r6Target)
        let secondWire ← withClient port fun client =>
          sendCloseRequestReadAll client (h1CloseRequest r6Target)
        pure (firstWire, secondWire))
    ok := (← checkRouteOkRecorded
      s!"{label}: the onAccepted? := none control route returns .ok ()"
      controlRun.routeOutcome? controlRun.outerError?) && ok
    ok := (← checkEq
      s!"{label}: the onAccepted? := none control route announces exactly once"
      1 controlRun.announceCount) && ok
    ok := (← checkNoFailures
      s!"{label}: no connection body failed on the onAccepted? := none control route"
      controlRun.failures) && ok
    ok := (← checkEq
      s!"{label}: onAccepted? := none records zero observation calls"
      0 controlRun.accepted.size) && ok
    match controlRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: both onAccepted? := none control connections complete"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok (firstWire, secondWire) => do
        ok := (← checkWireResponse
          s!"{label} control client 1" firstWire 200 r6Body (some false)) && ok
        ok := (← checkWireResponse
          s!"{label} control client 2" secondWire 200 r6Body (some false)) && ok
    -- Read-control stop: a pre-fired stop fails the head read and contains it.
    let stop ← newStop
    fireStop stop
    let stopInvocations ← IO.mkRef (0 : Nat)
    let stopHandler : PinnedStreamingHandler Unit := fun () _ => do
      pinnedIO (stopInvocations.modify fun count => count + 1)
      pure response
    let stopReadControls : ReadControls := { stop? := some stop }
    let stopRun ← withStreamingRoute 1 stopHandler
      (fun port => withClient port fun client => readToEnd client)
      (readControls := stopReadControls)
    ok := (← checkRouteOkRecorded
      s!"{label}: the pre-fired stop route returns .ok ()"
      stopRun.routeOutcome? stopRun.outerError?) && ok
    ok := (← checkOneFailure
      s!"{label}: the pre-fired stop reports the exact stopped error once to onBodyFailure"
      (IO.userError "the request head read was stopped") stopRun.failures) && ok
    ok := (← checkEq
      s!"{label}: the pre-fired stop invokes no handler" 0 (← stopInvocations.get)) && ok
    match stopRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: the pre-fired stop client reads zero bytes to close"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkEqBytes
          s!"{label}: the pre-fired stop connection produces zero response bytes"
          ByteArray.empty wire) && ok
    let stopControlResponse ← responseWithLength 200 r6ControlBody
    let stopControlHandler : PinnedStreamingHandler Unit := fun () _ => pure stopControlResponse
    let stopControlRun ← withStreamingRoute 1 stopControlHandler
      (fun port => singleCloseResponseClient port r6ControlTarget)
    ok := (← checkRouteOkRecorded
      s!"{label}: the default-control route after the stop returns .ok ()"
      stopControlRun.routeOutcome? stopControlRun.outerError?) && ok
    match stopControlRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: the default-control route after the stop completes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkWireResponse
          s!"{label} default control after stop" wire 200 r6ControlBody (some false)) && ok
    -- Read-control deadline: a harness-clock expiry fails the head read and contains it.
    let deadlineInvocations ← IO.mkRef (0 : Nat)
    let deadlineHandler : PinnedStreamingHandler Unit := fun () _ => do
      pinnedIO (deadlineInvocations.modify fun count => count + 1)
      pure response
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clockExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush clockExecutor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let deadlineReadControls : ReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let deadlineRun ← withStreamingRoute 1 deadlineHandler
      (fun port => withClient port fun client => do
        monadLift (arms.waitAbove 0 : IO Unit)
        monadLift ((do let _ ← LeanIn.Runtime.HarnessClock.advance hc; pure ()) : IO Unit)
        readToEnd client)
      (readControls := deadlineReadControls)
      (executor? := some clockExecutor)
    ok := (← checkRouteOkRecorded
      s!"{label}: the read-deadline route returns .ok ()"
      deadlineRun.routeOutcome? deadlineRun.outerError?) && ok
    ok := (← checkOneFailure
      s!"{label}: the expired read deadline reports the exact expired error once to onBodyFailure"
      (IO.userError "the request head read expired") deadlineRun.failures) && ok
    ok := (← checkEq
      s!"{label}: the expired read deadline invokes no handler"
      0 (← deadlineInvocations.get)) && ok
    match deadlineRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: the read-deadline client reads zero bytes to close"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkEqBytes
          s!"{label}: the read-deadline connection produces zero response bytes"
          ByteArray.empty wire) && ok
    let deadlineControlResponse ← responseWithLength 200 r6ControlBody
    let deadlineControlHandler : PinnedStreamingHandler Unit := fun () _ => pure deadlineControlResponse
    let deadlineControlRun ← withStreamingRoute 1 deadlineControlHandler
      (fun port => singleCloseResponseClient port r6ControlTarget)
    ok := (← checkRouteOkRecorded
      s!"{label}: the default-control route after the deadline returns .ok ()"
      deadlineControlRun.routeOutcome? deadlineControlRun.outerError?) && ok
    match deadlineControlRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: the default-control route after the deadline completes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkWireResponse
          s!"{label} default control after deadline" wire 200 r6ControlBody (some false)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R7: typed refusals and stop-safe drain -/

def countPinnedHandler (invocations : IO.Ref Nat)
    (response : Http.Server.Response) : PinnedStreamingHandler Unit :=
  fun () _ => do
    pinnedIO (invocations.modify fun count => count + 1)
    pure response

def refusalMessage : String := "H1SinglePinned-r7-refusal-message"

def runStoppedLaneRefusal : IO Bool := do
  let label := "R7 typed-refusals-and-stop-drain stopped lane"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := countPinnedHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  executor.stop
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop =>
    serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
      (announce := fun _ _ => announceCount.modify fun count => count + 1)
      (onBodyFailure := fun _ => pure ())
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkRouteRefused
    s!"{label}: a stopped executor is refused with .error (.refused .stoppedLane)"
    LeanIn.Runtime.PinnedServeRefusal.stoppedLane (some outcome)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def runNonOwnerRefusal : IO Bool := do
  let label := "R7 typed-refusals-and-stop-drain non-owner loop"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := countPinnedHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let probeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let probeFailureRef ← IO.mkRef (none : Option String)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let outcome ← serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
            (onBodyFailure := fun _ => pure ())
          probeOutcomeRef.set (some outcome)
        catch error =>
          probeFailureRef.set (some (describeErrorText error)))
      _root_.Task.Priority.dedicated
    match ← IO.wait probeTask with
    | .ok () => pure ()
    | .error error =>
        if (← probeFailureRef.get).isNone then
          probeFailureRef.set (some (describeErrorText error))
        pure ()
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkEq s!"{label}: the probe reported no setup exception"
    (none : Option String) (← probeFailureRef.get)) && ok
  ok := (← checkRouteRefused
    s!"{label}: a non-owner calling thread is refused with .error (.refused .nonOwner)"
    LeanIn.Runtime.PinnedServeRefusal.nonOwner (← probeOutcomeRef.get)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def runUnregisteredLoopRefusal : IO Bool := do
  let label := "R7 typed-refusals-and-stop-drain unregistered loop"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := countPinnedHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let probeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let probeFailureRef ← IO.mkRef (none : Option String)
  let cleanupFailureRef ← IO.mkRef (none : Option String)
  let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let loop ← LeanIn.Runtime.Io.CarrierLoop.new
      let cleanup : IO Unit := do
        try
          loop.shutdownAndFree
        catch error =>
          cleanupFailureRef.set (some (describeErrorText error))
      try
        (try
          let outcome ← serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
            (onBodyFailure := fun _ => pure ())
          probeOutcomeRef.set (some outcome)
        catch error =>
          probeFailureRef.set (some (describeErrorText error)))
      finally
        cleanup)
    _root_.Task.Priority.dedicated
  match ← IO.wait probeTask with
  | .ok () => pure ()
  | .error error =>
      if (← probeFailureRef.get).isNone then
        probeFailureRef.set (some (describeErrorText error))
      pure ()
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkEq s!"{label}: the probe reported no setup exception"
    (none : Option String) (← probeFailureRef.get)) && ok
  ok := (← checkEq s!"{label}: the loop cleanup reported no failure"
    (none : Option String) (← cleanupFailureRef.get)) && ok
  ok := (← checkRouteRefused
    s!"{label}: an owning thread without a registered carrier loop is refused with .error (.refused .unregisteredThread)"
    LeanIn.Runtime.PinnedServeRefusal.unregisteredThread (← probeOutcomeRef.get)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def r7StopDrainTarget : String := "/h1-single-pinned/r7/stop-drain"

def runRefusalValidControl : IO Bool := do
  let label := "R7 typed-refusals-and-stop-drain valid control"
  let invocations ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := countPinnedHandler invocations response
  let run ← withStreamingRoute 1 handler (fun port => singleCloseResponseClient port r7StopDrainTarget)
  let mut ok := true
  ok := (← checkRouteOkRecorded
    s!"{label}: the valid count-bounded route returns .ok ()"
    run.routeOutcome? run.outerError?) && ok
  ok := (← checkAnnouncedLoopback
    s!"{label}: the valid route announces IPv4 loopback with a nonzero port"
    run.announced?) && ok
  ok := (← checkEq s!"{label}: the valid route announces exactly once" 1 run.announceCount) && ok
  ok := (← checkEq s!"{label}: the valid route invokes the handler once" 1 (← invocations.get)) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the valid route serves its exact 200 response"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok wire =>
      ok := (← checkWireResponse
        s!"{label} response" wire 200 fixedBody (some false)) && ok
  pure ok

def probeRetired (port : Nat) : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let refused ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let connected ← LeanIn.Runtime.runOn loop executor
      (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    match connected with
    | .error (.connect message) => pure (message.contains "ECONNREFUSED")
    | .error _ => pure false
    | .ok client => do
        let _ ← LeanIn.Runtime.runOn loop executor
          (LeanIn.Net.Tcp.close client : LeanIn.Task.EAsync IO.Error Unit)
        pure false
  try executor.stop catch _error => pure ()
  pure refused

def stopDrainClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => sendCloseRequestReadAll client (h1CloseRequest r7StopDrainTarget)

def stopDrainExpectedWire : ByteArray :=
  "HTTP/1.1 200 \r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".toUTF8

structure StopDrainControl where
  routeDoneAfterStop : Bool
  sourceCompletedAfterStop : Bool

def runStopDrain : IO Bool := do
  let label := "R7 typed-refusals-and-stop-drain stop-drain"
  try
    let entryGate ← Gate.new
    let sourceParkedGate ← Gate.new
    let completedGate ← Gate.new
    let releaseGate ← Gate.new
    let stopDrainBody : ByteArray := "H1SinglePinned-r7-stop-drain-body".toUTF8
    let source : BodySource :=
      { length := none
        openReader := do
          sourceParkedGate.release
          releaseGate.wait
          completedGate.release
          let pulls ← IO.mkRef (0 : Nat)
          pure { next := do
            let index ← pulls.modifyGet fun n => (n, n + 1)
            if index == 0 then pure (.piece stopDrainBody) else pure .end } }
    let handler : PinnedStreamingHandler Unit := fun () request => do
      if request.head.target != r7StopDrainTarget then
        throw (.userError
          s!"the stop-drain handler received an unexpected target {request.head.target}")
      pinnedIO entryGate.release
      pure { status := { code := 200 }, body := some source }
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
    let announceCountM ← Std.Mutex.new (0 : Nat)
    let failures ← Std.Mutex.new (#[] : Array IO.Error)
    let routeOutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let routeDoneRef ← IO.mkRef (false : Bool)
    let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
            serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
              (count? := some 1)
              (announce := fun address _ => do
                mutexIncrement announceCountM
                announcedRef.set (some address)
                Announce.publish announce address)
              (onBodyFailure := fun error => mutexPush failures error)
          routeOutcomeRef.set (some result)
          routeDoneRef.set true
        catch error =>
          routeDoneRef.set true
          Announce.fail announce error
          throw error)
      _root_.Task.Priority.dedicated
    Announce.watch announce server
    match ← Announce.wait announce with
    | .error error => do
        reportFailure s!"{label}: the route publishes its loopback address"
          (describeErrorText error)
        try executor.stop catch _error => pure ()
        let _ ← IO.wait server
        LeanIn.Runtime.Io.stop
        pure false
    | .ok address => do
        let mut ok := true
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          (some address)) && ok
        let port := portOfAddress address
        let controller : _root_.Task (Except IO.Error StopDrainControl) ← IO.asTask (do
            entryGate.wait
            sourceParkedGate.wait
            executor.stop
            let routeDoneAfterStop ← routeDoneRef.get
            let sourceCompletedAfterStop ← completedGate.isSet
            releaseGate.release
            pure { routeDoneAfterStop := routeDoneAfterStop,
                   sourceCompletedAfterStop := sourceCompletedAfterStop })
          _root_.Task.Priority.dedicated
        let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let clientResult : Except IO.Error ByteArray ←
          LeanIn.Runtime.withCarrierLoop fun loop => do
            let result : Except IO.Error ByteArray ← try
                LeanIn.Runtime.runOn loop clientExecutor (stopDrainClient port)
              catch error => pure (.error error)
            clientExecutor.stop
            pure result
        match clientResult with
        | .error _ => do
            entryGate.release
            sourceParkedGate.release
            releaseGate.release
        | .ok _ => pure ()
        let controllerResult ← IO.wait controller
        let _ ← IO.wait server
        try executor.stop catch _error => pure ()
        let routeOutcome? ← routeOutcomeRef.get
        let routeDoneAfter ← routeDoneRef.get
        let sourceCompletedAfter ← completedGate.isSet
        let failuresSnapshot ← mutexRead failures
        let announceCount ← mutexRead announceCountM
        let listed := ← probeRetired port
        LeanIn.Runtime.Io.stop
        ok := (← checkEq s!"{label}: the route announces exactly once" 1 announceCount) && ok
        match clientResult with
        | .error error => do
            reportFailure s!"{label}: the stop-drain client reads the response to its end"
              s!"the client failed: {errorTag error}"
            ok := false
        | .ok wire => do
            ok := (← checkEq
              s!"{label}: the stop-drain client wire is exactly 64 octets"
              64 wire.size) && ok
            ok := (← checkEqBytes
              s!"{label}: the stop-drain client observes the exact chunked-200 response head with no body bytes or terminal chunk"
              stopDrainExpectedWire wire) && ok
        match controllerResult with
        | .error error => do
            reportFailure s!"{label}: the controller stopped the executor and released the source gate"
              s!"observed controller error {errorTag error}"
            ok := false
        | .ok control => do
            if control.routeDoneAfterStop then do
              reportFailure
                s!"{label}: the route-completion latch is still unset after executor.stop while the source gate is closed"
                "the route had already completed after stop while the source gate was closed"
              ok := false
            else
              reportPass
                s!"{label}: the route-completion latch is still unset after executor.stop while the source gate is closed"
            if control.sourceCompletedAfterStop then do
              reportFailure
                s!"{label}: the source-completed latch is unset while its gate is closed after stop"
                "the source completion latch was already set"
              ok := false
            else
              reportPass
                s!"{label}: the source-completed latch is unset while its gate is closed after stop"
        ok := (← checkTrue
          s!"{label}: the route-completion latch is set after the source gate is released"
          routeDoneAfter) && ok
        ok := (← checkTrue
          s!"{label}: the source completed after the gate was released"
          sourceCompletedAfter) && ok
        ok := (← checkRouteOkRecorded
          s!"{label}: the route returns .ok () after the admitted body drains"
          routeOutcome?) && ok
        ok := (← checkOneFailure
          s!"{label}: onBodyFailure receives the exact closed-settlement error once"
          (IO.userError LeanIn.Runtime.pinnedClosedMessage) failuresSnapshot) && ok
        ok := (← checkThat
          s!"{label}: the listener refuses new connections after stop-drain completes"
          "a fresh loopback connection to the announced port was accepted after the route returned"
          listed) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

def runTypedRefusalsAndStopDrain : IO Bool := do
  let stoppedOk ← runStoppedLaneRefusal
  let nonOwnerOk ← runNonOwnerRefusal
  let unregisteredOk ← runUnregisteredLoopRefusal
  let controlOk ← runRefusalValidControl
  let stopDrainOk ← runStopDrain
  pure (stoppedOk && nonOwnerOk && unregisteredOk && controlOk && stopDrainOk)

/-! ## R8: streaming-sink single route owner lane, refusals, containment and stop-drain -/

structure ChannelGate where
  channel : LeanIn.Task.Sync.Channel Unit
  state : Std.Mutex Bool
  cv : Std.Condvar

def ChannelGate.new : IO ChannelGate := do
  let channel ← LeanIn.Task.Sync.Channel.new Unit 1
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { channel := channel, state := state, cv := cv }

def ChannelGate.release (gate : ChannelGate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll
  LeanIn.Task.Sync.Channel.close gate.channel

def ChannelGate.isSet (gate : ChannelGate) : IO Bool :=
  gate.state.atomically do pure (← get)

def ChannelGate.waitPinned (gate : ChannelGate) : LeanIn.Runtime.Pinned Unit := do
  match ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Sync.Channel.recv gate.channel) with
  | .value _ => pure ()
  | .closed => pure ()
  | .empty => throw (.userError "the check channel gate reported empty")

def withStreamingSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {}) :
    IO (StreamingRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announcedRouteRef ← IO.mkRef (none : Option LeanIn.Runtime.ListenerRoute)
  let announceCountM ← Std.Mutex.new (0 : Nat)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let callerTidRef ← IO.mkRef (none : Option Nat)
  let callerLoopTidRef ← IO.mkRef (none : Option Nat)
  let onBodyFailure : IO.Error → IO Unit :=
    match onBodyFailure? with
    | some handle => handle
    | none => fun error => mutexPush failuresMutex error
  let onAccepted? : Option (Option Nat → IO Unit) :=
    match observe? with
    | none => none
    | some observe =>
        some (fun value => do
          mutexPush acceptedMutex value
          observe value)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let callerTid := (← IO.getTID).toNat
          let loopTid? ← loop.ownerTid?
          callerTidRef.set (some callerTid)
          callerLoopTidRef.set loopTid?
          let result ← serveH1SinglePinnedStreamingSink loop executor ()
            (LeanIn.Runtime.loopback 0) handler
            (count? := some connections)
            (announce := fun address route => do
              mutexIncrement announceCountM
              announcedRef.set (some address)
              announcedRouteRef.set (some route)
              Announce.publish announce address)
            (onBodyFailure := onBodyFailure)
            (onAccepted? := onAccepted?)
            (readControls := readControls)
          routeOutcomeRef.set (some result)
      catch error =>
        outerErrorRef.set (some error)
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := outcome }

def sinkCountHandler (invocations : IO.Ref Nat)
    (response : Http.Server.Response) : PinnedResponsePlanHandler Unit :=
  fun () _ => do
    pinnedIO (invocations.modify fun count => count + 1)
    pure (.finite response)

def checkStreamingWireResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool :=
  match parseWireResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      let statusOk ← checkEq
        s!"{label}: status is the handler's status" expectedStatus parsed.statusCode
      let bodyOk ← checkEqBytes
        s!"{label}: body is the concatenated written pieces" expectedBody parsed.body
      let encodings := parsed.headers.filter fun header => header.nameEq "transfer-encoding"
      let encodingOk :=
        encodings.size == 1 && encodings[0]?.map (fun header => header.value) == some "chunked"
      let encodingCheck ← checkThat
        s!"{label}: carries exactly one Transfer-Encoding: chunked field"
        s!"observed Transfer-Encoding fields {reprStr (encodings.map fun header => header.value)}"
        encodingOk
      pure (statusOk && bodyOk && encodingCheck)

def r8AffinityTarget : String := "/h1-single-pinned-sink/r8/affinity"
def r8AffinityBody : ByteArray := "H1SinglePinnedSink-r8-affinity-body".toUTF8
def r8ControlTarget : String := "/h1-single-pinned-sink/r8/control"
def r8ThrowTarget : String := "/h1-single-pinned-sink/r8/throw"
def r8StreamFailTarget : String := "/h1-single-pinned-sink/r8/stream-fail"
def r8ControlBody : ByteArray := "H1SinglePinnedSink-r8-control-body".toUTF8
def r8StreamError : IO.Error := IO.userError "check-sink-stream-boom"

def runSinkOwnerLaneAffinity : IO Bool := do
  let label := "R8 streaming-sink-route owner-lane-affinity"
  try
    let handlerTids ← Std.Mutex.new (#[] : Array Nat)
    let producerTids ← Std.Mutex.new (#[] : Array Nat)
    let handler : PinnedResponsePlanHandler Unit := fun () request => do
      let tid ← pinnedIO tidNow
      pinnedIO (mutexPush handlerTids tid)
      let _ ← request.body.next
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let producerTid ← pinnedIO tidNow
        pinnedIO (mutexPush producerTids producerTid)
        let _ ← ResponseSink.write sink r8AffinityBody
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
    let run ← withStreamingSinkRoute 1 handler
      (fun port => singleCloseResponseClient port r8AffinityTarget)
      (observe? := some (fun _ => pure ()))
    let mut ok := true
    ok := (← checkRouteOkRecorded
      s!"{label}: the route returns .ok ()" run.routeOutcome? run.outerError?) && ok
    ok := (← checkAnnouncedLoopback
      s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
      run.announced?) && ok
    ok := (← checkEq s!"{label}: the announce callback was invoked exactly once"
      1 run.announceCount) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed on the route"
      run.failures) && ok
    let routeTid? ← checkCallerTidPair label run.callerTid? run.callerLoopTid?
    ok := (← checkEq s!"{label}: onAccepted? recorded one entry"
      1 run.accepted.size) && ok
    ok := (← checkAcceptedEntries
      s!"{label}: every accepted-connection observation is some route-call TID"
      run.accepted routeTid?) && ok
    let handlerEntries ← mutexRead handlerTids
    ok := (← checkEq s!"{label}: the handler entered once" 1 handlerEntries.size) && ok
    ok := (← checkHandlerTids
      s!"{label}: every handler IO.getTID equals the route-call TID"
      handlerEntries routeTid?) && ok
    let producerEntries ← mutexRead producerTids
    ok := (← checkEq s!"{label}: the producer ran once" 1 producerEntries.size) && ok
    ok := (← checkHandlerTids
      s!"{label}: every producer IO.getTID equals the route-call TID"
      producerEntries routeTid?) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the raw loopback client completes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkStreamingWireResponse s!"{label} client" wire 200 r8AffinityBody) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

def runSinkStoppedLaneRefusal : IO Bool := do
  let label := "R8 streaming-sink-route stopped lane"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := sinkCountHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  executor.stop
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop =>
    serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0) handler
      (announce := fun _ _ => announceCount.modify fun count => count + 1)
      (onBodyFailure := fun _ => pure ())
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkRouteRefused
    s!"{label}: a stopped executor is refused with .error (.refused .stoppedLane)"
    LeanIn.Runtime.PinnedServeRefusal.stoppedLane (some outcome)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def runSinkNonOwnerRefusal : IO Bool := do
  let label := "R8 streaming-sink-route non-owner loop"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := sinkCountHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let probeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let probeFailureRef ← IO.mkRef (none : Option String)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let outcome ← serveH1SinglePinnedStreamingSink loop executor ()
            (LeanIn.Runtime.loopback 0) handler
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
            (onBodyFailure := fun _ => pure ())
          probeOutcomeRef.set (some outcome)
        catch error =>
          probeFailureRef.set (some (describeErrorText error)))
      _root_.Task.Priority.dedicated
    match ← IO.wait probeTask with
    | .ok () => pure ()
    | .error error =>
        if (← probeFailureRef.get).isNone then
          probeFailureRef.set (some (describeErrorText error))
        pure ()
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkEq s!"{label}: the probe reported no setup exception"
    (none : Option String) (← probeFailureRef.get)) && ok
  ok := (← checkRouteRefused
    s!"{label}: a non-owner calling thread is refused with .error (.refused .nonOwner)"
    LeanIn.Runtime.PinnedServeRefusal.nonOwner (← probeOutcomeRef.get)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def runSinkUnregisteredLoopRefusal : IO Bool := do
  let label := "R8 streaming-sink-route unregistered loop"
  let invocations ← IO.mkRef (0 : Nat)
  let announceCount ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := sinkCountHandler invocations response
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let probeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let probeFailureRef ← IO.mkRef (none : Option String)
  let cleanupFailureRef ← IO.mkRef (none : Option String)
  let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let loop ← LeanIn.Runtime.Io.CarrierLoop.new
      let cleanup : IO Unit := do
        try
          loop.shutdownAndFree
        catch error =>
          cleanupFailureRef.set (some (describeErrorText error))
      try
        (try
          let outcome ← serveH1SinglePinnedStreamingSink loop executor ()
            (LeanIn.Runtime.loopback 0) handler
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
            (onBodyFailure := fun _ => pure ())
          probeOutcomeRef.set (some outcome)
        catch error =>
          probeFailureRef.set (some (describeErrorText error)))
      finally
        cleanup)
    _root_.Task.Priority.dedicated
  match ← IO.wait probeTask with
  | .ok () => pure ()
  | .error error =>
      if (← probeFailureRef.get).isNone then
        probeFailureRef.set (some (describeErrorText error))
      pure ()
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let mut ok := true
  ok := (← checkEq s!"{label}: the probe reported no setup exception"
    (none : Option String) (← probeFailureRef.get)) && ok
  ok := (← checkEq s!"{label}: the loop cleanup reported no failure"
    (none : Option String) (← cleanupFailureRef.get)) && ok
  ok := (← checkRouteRefused
    s!"{label}: an owning thread without a registered carrier loop is refused with .error (.refused .unregisteredThread)"
    LeanIn.Runtime.PinnedServeRefusal.unregisteredThread (← probeOutcomeRef.get)) && ok
  ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
  ok := (← checkEq s!"{label}: no handler was invoked" 0 (← invocations.get)) && ok
  pure ok

def runSinkRefusalValidControl : IO Bool := do
  let label := "R8 streaming-sink-route valid control"
  let invocations ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 fixedBody
  let handler := sinkCountHandler invocations response
  let run ← withStreamingSinkRoute 1 handler
    (fun port => singleCloseResponseClient port r8ControlTarget)
  let mut ok := true
  ok := (← checkRouteOkRecorded
    s!"{label}: the valid count-bounded route returns .ok ()"
    run.routeOutcome? run.outerError?) && ok
  ok := (← checkAnnouncedLoopback
    s!"{label}: the valid route announces IPv4 loopback with a nonzero port"
    run.announced?) && ok
  ok := (← checkEq s!"{label}: the valid route announces exactly once" 1 run.announceCount) && ok
  ok := (← checkEq s!"{label}: the valid route invokes the handler once" 1 (← invocations.get)) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the valid route serves its exact 200 response"
        s!"the client failed: {errorTag error}"
      ok := false
  | .ok wire =>
      ok := (← checkWireResponse s!"{label} response" wire 200 fixedBody (some false)) && ok
  pure ok

def runSinkTypedRefusals : IO Bool := do
  let stoppedOk ← runSinkStoppedLaneRefusal
  let nonOwnerOk ← runSinkNonOwnerRefusal
  let unregisteredOk ← runSinkUnregisteredLoopRefusal
  let controlOk ← runSinkRefusalValidControl
  pure (stoppedOk && nonOwnerOk && unregisteredOk && controlOk)

def sinkContainHandler (controlResponse : Http.Server.Response) :
    PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == r8ThrowTarget then
      throw containHandlerError
    else if target == r8ControlTarget then
      pure (.finite controlResponse)
    else if target == r8StreamFailTarget then
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink ("partial".toUTF8)
        throw r8StreamError
      pure (.streaming head { trailers := #[], produce := producer })
    else
      pure (.finite { status := { code := 404 } })

def sinkContainmentClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
  let throwWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest r8ThrowTarget)
  let controlWire1 ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest r8ControlTarget)
  let streamWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest r8StreamFailTarget)
  let controlWire2 ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest r8ControlTarget)
  pure (throwWire, controlWire1, streamWire, controlWire2)

def runSinkContainment : IO Bool := do
  let label := "R8 streaming-sink-route containment"
  try
    let mut ok := true
    let controlResponse ← responseWithLength 200 r8ControlBody
    let runA ← withStreamingSinkRoute 4 (sinkContainHandler controlResponse)
      sinkContainmentClient
    ok := (← checkRouteOkRecorded
      s!"{label}: the count-bounded route returns .ok () after contained failures"
      runA.routeOutcome? runA.outerError?) && ok
    let failuresCountOk ← checkEq
      s!"{label}: onBodyFailure receives one entry per contained failure" 2 runA.failures.size
    let failuresPayloadOk :=
      match runA.failures[0]?, runA.failures[1]? with
      | some first, some second =>
          sameError containHandlerError first && sameError r8StreamError second
      | _, _ => false
    ok := failuresCountOk && ok
    ok := (← checkThat
      s!"{label}: onBodyFailure receives the exact handler error then the exact stream error"
      s!"observed {describeErrors runA.failures}" failuresPayloadOk) && ok
    match runA.clientResult with
    | .error error => do
        reportFailure s!"{label}: the throwing, stream-failure and control connections complete"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok (throwWire, controlWire1, streamWire, controlWire2) => do
        ok := (← checkEqBytes
          s!"{label}: the throwing handler connection closes with zero response bytes"
          ByteArray.empty throwWire) && ok
        ok := (← checkWireResponse
          s!"{label} control after the throwing handler" controlWire1
          200 r8ControlBody (some false)) && ok
        match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) streamWire with
        | .error error => do
            reportFailure s!"{label}: the failing producer leaves its committed head prefix"
              (reprStr error)
            ok := false
        | .ok (head, rest) => do
            ok := (← checkEq
              s!"{label}: the failing producer committed the plan head status"
              200 head.status.code) && ok
            ok := (← checkEqBytes
              s!"{label}: the failing producer leaves only its first piece chunk after the head"
              ("7\r\npartial\r\n".toUTF8) rest) && ok
            ok := (← checkThat
              s!"{label}: the failing stream is not a complete response"
              "a complete response parsed for the failing stream"
              (match parseWireResponse streamWire with
               | .ok _ => false
               | .error _ => true)) && ok
        ok := (← checkWireResponse
          s!"{label} control after the failing producer" controlWire2
          200 r8ControlBody (some false)) && ok
    -- A throwing onBodyFailure becomes the route's typed failure.
    let callbackSeen ← Std.Mutex.new (#[] : Array IO.Error)
    let onFailureB : IO.Error → IO Unit := fun error => do
      mutexPush callbackSeen error
      throw containCallbackError
    let runB ← withStreamingSinkRoute 1 (sinkContainHandler controlResponse)
      (fun port => singleCloseResponseClient port r8ThrowTarget)
      (onBodyFailure? := some onFailureB)
    ok := (← checkRouteFailed
      s!"{label}: a throwing onBodyFailure becomes the route's exact failed callback error"
      containCallbackError runB.routeOutcome? runB.outerError?) && ok
    let callbackRegister ← mutexRead callbackSeen
    ok := (← checkOneFailure
      s!"{label}: the throwing callback register shows the exact handler error once"
      containHandlerError callbackRegister) && ok
    match runB.clientResult with
    | .error error => do
        reportFailure s!"{label}: the callback-error connection closes with zero response bytes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkEqBytes
          s!"{label}: the callback-error connection closes with zero response bytes"
          ByteArray.empty wire) && ok
    -- A throwing onAccepted? becomes the route's typed failure with no contained callback.
    let runC ← withStreamingSinkRoute 1 (sinkCountHandler (← IO.mkRef (0 : Nat)) controlResponse)
      (fun port => withClient port fun client => do
        let _ : Except IO.Error Unit ← try
            LeanIn.Net.Tcp.send client (h1CloseRequest r8ControlTarget)
            pure (.ok ())
          catch error => pure (.error error)
        readToEndBestEffort client ByteArray.empty)
      (observe? := some (fun _ => throw containObserveError))
    ok := (← checkRouteFailed
      s!"{label}: a throwing onAccepted? observation becomes the route's exact failed error"
      containObserveError runC.routeOutcome? runC.outerError?) && ok
    ok := (← checkNoFailures
      s!"{label}: a throwing onAccepted? observation does not invoke the contained onBodyFailure"
      runC.failures) && ok
    match runC.clientResult with
    | .error error => do
        reportFailure s!"{label}: the observe-error connection closes with zero response bytes"
          s!"the client failed: {errorTag error}"
        ok := false
    | .ok wire =>
        ok := (← checkEqBytes
          s!"{label}: the observe-error connection closes with zero response bytes"
          ByteArray.empty wire) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

def r8StopTarget : String := "/h1-single-pinned-sink/r8/stop-drain"

structure SinkStopRecord where
  producerStarted : Bool := false
  producerProceeded : Bool := false
  endStatus? : Option ResponseSinkStatus := none

def runSinkStopDrain : IO Bool := do
  let label := "R8 streaming-sink-route stop-drain"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let releaseGate ← ChannelGate.new
  let producerStartedGate ← Gate.new
  let routeDoneGate ← Gate.new
  let stopRecordRef ← IO.mkRef ({} : SinkStopRecord)
  let failures ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let routeDoneUnreleasedRef ← IO.mkRef (false : Bool)
  let handler : PinnedResponsePlanHandler Unit := fun () _ => do
    let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
      pinnedIO (stopRecordRef.modify fun r => { r with producerStarted := true })
      pinnedIO producerStartedGate.release
      ChannelGate.waitPinned releaseGate
      pinnedIO (stopRecordRef.modify fun r => { r with producerProceeded := true })
      let ended ← ResponseSink.end sink
      pinnedIO (stopRecordRef.modify fun r => { r with endStatus? := some ended })
    pure (.streaming head { trailers := #[], produce := producer })
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
          serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0) handler
            (count? := some 1)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := fun error => mutexPush failures error)
        routeOutcomeRef.set (some result)
        routeDoneUnreleasedRef.set (!(← ChannelGate.isSet releaseGate))
        routeDoneGate.release
      catch error =>
        routeDoneGate.release
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      reportFailure s!"{label}: the route publishes its loopback address"
        (describeErrorText error)
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure false
  | .ok address => do
      let mut ok := true
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        (some address)) && ok
      let port := portOfAddress address
      let controller : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
          producerStartedGate.wait
          executor.stop
          routeDoneGate.wait
          releaseGate.release)
        _root_.Task.Priority.dedicated
      let clientResult : Except IO.Error ByteArray ←
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let executorClient ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          let result : Except IO.Error ByteArray ← try
              LeanIn.Runtime.runOn loop executorClient (withClient port fun client =>
                sendCloseRequestReadAll client (h1CloseRequest r8StopTarget))
            catch error => pure (.error error)
          executorClient.stop
          pure result
      let _ ← IO.wait controller
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let failuresSnapshot ← mutexRead failures
      let stopRecord ← stopRecordRef.get
      let routeDoneUnreleased ← routeDoneUnreleasedRef.get
      try executor.stop catch _error => pure ()
      LeanIn.Runtime.Io.stop
      ok := (← checkThat
        s!"{label}: the route completed without waiting for the gated producer"
        "the route completed only after the producer gate was released"
        routeDoneUnreleased) && ok
      ok := (← checkThat
        s!"{label}: the gated producer did not proceed"
        "the producer proceeded past its gate during stop-drain"
        (stopRecord.producerStarted && !stopRecord.producerProceeded)) && ok
      ok := (← checkRouteOkRecorded
        s!"{label}: the route returns .ok () after stop-drain"
        routeOutcome?) && ok
      ok := (← checkOneFailure
        s!"{label}: onBodyFailure receives the exact closed-settlement error once"
        (IO.userError LeanIn.Runtime.pinnedClosedMessage) failuresSnapshot) && ok
      match clientResult with
      | .error error => do
          reportFailure s!"{label}: the stop-drain client reads the committed head to its end"
            s!"the client failed: {errorTag error}"
          ok := false
      | .ok wire => do
          ok := (← checkEqBytes
            s!"{label}: the stop-drain client observes the exact chunked-200 head with no body bytes or terminal chunk"
            stopDrainExpectedWire wire) && ok
      pure ok

def runStreamingSinkRouteRow : IO Bool := do
  let affinityOk ← runSinkOwnerLaneAffinity
  let refusalsOk ← runSinkTypedRefusals
  let containmentOk ← runSinkContainment
  let stopDrainOk ← runSinkStopDrain
  pure (affinityOk && refusalsOk && containmentOk && stopDrainOk)

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def main : IO UInt32 := do
  let r1 ← runSafe "R1 single-acceptor-owner-lane-affinity" runSingleAcceptorOwnerLaneAffinity
  let r2 ← runSafe "R2 streaming-request-body-incremental" runStreamingRequestBodyIncremental
  let r3 ← runSafe "R3 streamed-response-and-owner-lane-responsiveness"
    runStreamedResponseAndResponsiveness
  let r4 ← runSafe "R4 handler-exchange-refusals-and-limits" runHandlerExchangeRefusalsAndLimits
  let r5 ← runSafe "R5 containment-and-callback-error" runContainmentAndCallbackError
  let r6 ← runSafe "R6 controls-count-announce-observe-readcontrols"
    runControlsCountAnnounceObserveReadControls
  let r7 ← runSafe "R7 typed-refusals-and-stop-drain" runTypedRefusalsAndStopDrain
  let r8 ← runSafe
    "R8 streaming-sink-route-owner-lane-refusals-containment-stop-drain"
    runStreamingSinkRouteRow
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  let ok := r1 && r2 && r3 && r4 && r5 && r6 && r7 && r8 && failures == 0
  IO.println s!"H1 single-acceptor pinned streaming contract: {passes} PASS, {failures} FAIL"
  if ok then do
    IO.println "H1 single-acceptor pinned streaming contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 single-acceptor pinned streaming contract: at least one assertion failed"
    pure 1

end H1SinglePinnedStreamingContract

def main : IO UInt32 := H1SinglePinnedStreamingContract.main
