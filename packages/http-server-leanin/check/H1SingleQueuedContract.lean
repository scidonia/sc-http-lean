/-
  H1 single-acceptor queued buffered contract: the public
  `HttpServerLeanin.serveH1SingleQueuedBuffered` route serves buffered HTTP/1.1 with one dedicated
  acceptor on the caller-owned carrier loop and `n` queued pool workers on the caller's executor.

  Model: topology = single with one dedicated acceptor on the caller-owned loop (the loop's owner
  thread) and `n` queued pool workers on the caller's executor; placement = queued with rehome
  (each accepted fresh connection is rehomed round-robin to a chosen pool carrier's loop and its
  buffered body runs inline on that target carrier's owner lane with the delivery route installed
  there); handler contract = buffered (`BufferedHandler Context`, complete request body before
  dispatch, response body drained before the head declares its size); protocol = h1. The acceptor
  is not one of the `n` pool workers: an accepted connection's handler thread id is a pool carrier
  thread id, never the caller loop thread id.

  Actor: a consumer of `http-server-leanin` that creates a pool executor (`Executor.new
  LeanIn.Task.Item 256 n`), enters `Runtime.withCarrierLoop` on its server thread, calls the
  public `serveH1SingleQueuedBuffered` route over loopback with a check-owned `BufferedHandler Unit`, a
  required `onBodyFailure`, optional `onAccepted?`, and check-owned raw TCP clients driven from a
  separate client loop.

  Boundary: the public `serveH1SingleQueuedBuffered` route entry, its announced loopback
  listener/port, raw HTTP/1.1 wire bytes on `127.0.0.1`, the handler/`onBodyFailure`/`onAccepted?`
  callbacks, `RequestLimits`, `count?`/`announce`, and the returned `(Carriers cap × Except
  IO.Error Unit)` observed through public `Carriers.count`/`Carriers.tids`/
  `Carriers.loopObservations`/`Carriers.stop`/`Carriers.join`, `Conn.acceptedLoopId?`,
  `CarrierLoop.ownerTid?`, and handler `IO.getTID`. Nothing inside the route helpers, connection
  machine, acceptor executor, or runtime internals is reached.

  No mock or fake exists: every row uses the real public route over loopback with check-owned
  clients and handler/callback values, and no assertion reads elapsed time, calls `IO.sleep`, or
  reads a clock.

  Rows:
    1. `single-acceptor-dedicated-pool-p2` — n=2 route announces IPv4 loopback with a nonzero port
       once, returns two pool carriers on distinct threads with loop observations [0,1], records
       the caller loop owner TID, serves two close requests an exact fixed 200 response with an
       explicit Content-Length, observes each accepted connection's loop id as the caller loop
       TID (never a pool carrier TID), and every handler `IO.getTID` is a pool carrier TID (never
       the caller loop TID).
    2. `queued-pool-distribution-p2` — n=2 route admits two connections whose handlers enter a
       check-owned mutex barrier and spin in plain IO until both have entered, the client sends
       both requests before awaiting responses, both exact scripted 200 responses arrive, and the
       two recorded handler TIDs are distinct members of the pool carriers and never the caller
       loop TID.
    3. `buffered-handler-exchange-p2` — n=2 route reuses one keep-alive connection across
       bodyless, fixed, chunked-with-trailer, second bodyless, and close requests bound to their
       scripted responses and exact request body bytes/reader end, refuses an informational 101
       before any response byte and reports that refusal once as the one contained failure to
       `onBodyFailure` while a same-run 200 control parses as one complete response with no
       trailing bytes, and serves no follow-up after close.
    4. `refusal-paths-and-limits-p2` — n=2 route with configured `RequestLimits` refuses an
       over-cap head (431), duplicate Content-Length (400), over-cap fixed body (413), and
       over-cap chunked trailer (431), each closing without invoking the handler, then serves a
       valid 200 control whose handler register contains only that control.
    5. `containment-and-callback-error-p2` — n=2 route contains a throwing handler to its
       connection with zero response bytes and reports its exact error once to `onBodyFailure`,
       keeps serving a following 200 control with route result `.ok ()`; a fresh route whose
       `onBodyFailure` throws reports that exact callback error as the route's inner `.error`
       while the callback register shows the exact handler error once and the connection closes
       with zero bytes.
    6. `n1-degenerate-single-pool-worker` — n=1 route returns one carrier with loop observations
       [0]; the accepted loop id is the caller loop TID and differs from the single pool carrier
       TID; handler `IO.getTID` equals the single pool carrier TID and differs from the caller
       TID; serves a keep-alive response and contains a throwing handler with a following 200
       control.
    7. `controls-count-announce-observe-and-validation` — `count? = some 2` admits exactly two
       close connections, announces once and returns `.ok ()`; `onAccepted? := some observe`
       records two entries each the caller loop TID while `onAccepted? := none` records none and
       serves the same responses; `n=0`, `n > workerCount`, and calling on a thread owning no
       carrier loop reject with their exact named `IO.userError`s before bind/announce/carrier
       start with announce count 0; a valid n=1 control serves its fixed 200 response and its
       returned carriers stop and join idempotently.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-single-queued-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-single-queued-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open Http.Server

namespace H1SingleQueuedContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkValueEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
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
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def describeErrors (errors : Array IO.Error) : String :=
  if errors.isEmpty then "none"
  else String.intercalate "; " (errors.toList.map errorTag)

def describeRouteOutcome : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => "error:" ++ errorTag error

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
  let payloadOk : Bool :=
    match failures[0]? with
    | some actual => sameError expected actual
    | none => false
  match payloadOk with
  | true => pure countOk
  | false => do
      reportFailure s!"{label}: exact payload {errorTag expected}"
        (describeErrors failures)
      pure false

def checkExactError (label : String) (expected : IO.Error)
    (actual? : Option IO.Error) : IO Bool :=
  match actual? with
  | some actual =>
      if sameError expected actual then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected {errorTag expected}, got {errorTag actual}"
        pure false
  | none => do
      reportFailure label s!"expected {errorTag expected}, got no error"
      pure false

def checkRouteOk (label : String) (route : Except IO.Error Unit) : IO Bool :=
  checkThat label (describeRouteOutcome route)
    (match route with | .ok () => true | .error _ => false)

def checkRouteOkRecorded (label : String) (route? : Option (Except IO.Error Unit)) : IO Bool :=
  match route? with
  | some route => checkRouteOk label route
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkRouteErrorRecorded (label : String) (expected : IO.Error)
    (route? : Option (Except IO.Error Unit)) : IO Bool :=
  match route? with
  | some (.error actual) =>
      if sameError expected actual then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected {errorTag expected}, got {errorTag actual}"
        pure false
  | some (.ok ()) => do
      reportFailure label s!"expected {errorTag expected}, got ok"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkCarrierTeardown (label : String) (teardown : Except IO.Error Unit) : IO Bool :=
  checkThat label (describeRouteOutcome teardown)
    (match teardown with | .ok () => true | .error _ => false)

def listDistinct {α : Type} [BEq α] (values : List α) : Bool :=
  match values with
  | [] => true
  | value :: rest => (!rest.any fun other => other == value) && listDistinct rest

/-! ## Mutex-backed check registers -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

def mutexIncrement (m : Std.Mutex Nat) : IO Unit :=
  m.atomically do
    set ((← get) + 1)

partial def waitBarrierReached (barrier : Std.Mutex Nat) (target : Nat) : IO Unit := do
  let arrived ← mutexRead barrier
  if arrived >= target then
    pure ()
  else
    waitBarrierReached barrier target

def barrierArriveAndWait (barrier : Std.Mutex Nat) (target : Nat) : IO Unit := do
  barrier.atomically do
    set ((← get) + 1)
  waitBarrierReached barrier target

/-! ## In-memory body sources -/

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

def responseWithLength (status : Nat) (body : ByteArray) : IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString body.size) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header], body := some (finiteSource body) }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

/-! ## The wire response -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

def parseWireResponse (method : Method := .get) (wire : ByteArray) :
    Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor method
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

/-! ## Reading one response from an open connection -/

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

/-! ## Header assertions -/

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
    IO.println s!"PASS {label}"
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
          IO.println s!"PASS {label}"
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
        reportFailure s!"{label}: declares Content-Length {expected}"
          "no Content-Length field was served"
        pure false
  pure (countOk && valueOk)

/-! ## Response assertions -/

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
  match parseWireResponse .get wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed =>
      match keepAlive? with
      | some keepAlive => checkParsedComplete label parsed expectedStatus expectedBody keepAlive
      | none => checkParsedStatusBodyLength label parsed expectedStatus expectedBody

/-! ## Loopback client helpers -/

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

def withTwoClients {α : Type} (port : Nat)
    (action : LeanIn.Net.Tcp.Client → LeanIn.Net.Tcp.Client →
      LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let first ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let second ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let result : Except IO.Error α ← try
      let value ← action first second
      pure (.ok value)
    catch error =>
      pure (.error error)
  let firstClosed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close first
      pure (.ok ())
    catch error =>
      pure (.error error)
  let secondClosed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close second
      pure (.ok ())
    catch error =>
      pure (.error error)
  match result with
  | .error error => throw error
  | .ok value =>
      match firstClosed with
      | .error error => throw error
      | .ok () =>
          match secondClosed with
          | .error error => throw error
          | .ok () => pure value

/-! ## The single-acceptor queued route runner -/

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
      | .ok () => Announce.fail announce (.userError "the route terminated before publishing its bound address")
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

def carrierTeardownOf (carriers? : Option (LeanIn.Runtime.Carriers 256)) :
    IO (Except IO.Error Unit) := do
  match carriers? with
  | none => pure (.ok ())
  | some carriers => do
      try
        LeanIn.Runtime.Carriers.stop carriers
        LeanIn.Runtime.Carriers.join carriers
        pure (.ok ())
      catch error => pure (.error error)

structure SingleRun (α : Type) where
  callerTid? : Option Nat
  callerLoopTid? : Option Nat
  carriers? : Option (LeanIn.Runtime.Carriers 256)
  announced? : Option Std.Net.SocketAddress
  announceCount : Nat
  accepted : Array (Option Nat)
  failures : Array IO.Error
  carrierTeardown : Except IO.Error Unit
  routeOutcome? : Option (Except IO.Error Unit)
  outerError? : Option IO.Error
  clientResult : Except IO.Error α

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def withSingleQueuedRoute {α : Type} (n connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : HttpServerLeanin.RequestLimits := {})
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none) :
    IO (SingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 n
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announceCount ← Std.Mutex.new (0 : Nat)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let callerTidRef ← IO.mkRef (none : Option Nat)
  let callerLoopTidRef ← IO.mkRef (none : Option Nat)
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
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
          let (carriers, outcome) ←
            HttpServerLeanin.serveH1SingleQueuedBuffered loop executor () n
              (LeanIn.Runtime.loopback 0) handler
              (requestLimits := requestLimits)
              (count? := some connections)
              (announce := fun address _ => do
                announceCount.atomically do set ((← get) + 1)
                announcedRef.set (some address)
                Announce.publish announce address)
              (onBodyFailure := onBodyFailure)
              (onAccepted? := onAccepted?)
          carriersRef.set (some carriers)
          routeOutcomeRef.set (some outcome)
      catch error =>
        outerErrorRef.set (some error)
        routeOutcomeRef.set (some (.error error))
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← routeOutcomeRef.get
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCountValue ← mutexRead announceCount
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let carrierTeardown ← carrierTeardownOf carriers?
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             carriers? := carriers?, announced? := announced?,
             announceCount := announceCountValue, accepted := accepted,
             failures := failures, carrierTeardown := carrierTeardown,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        match result with
        | .ok value => do
            clientExecutor.stop
            pure (.ok value)
        | .error error => do
            let retire : LeanIn.Task.EAsync IO.Error Unit := do
              for _ in List.range connections do
                let attempt : LeanIn.Task.EAsync IO.Error Unit := do
                  let probe ← liftNet
                    (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
                  LeanIn.Net.Tcp.close probe
                let _ : Except IO.Error Unit ← try
                    attempt
                    pure (.ok ())
                  catch _error => pure (.error (.userError "retire probe failed"))
                pure ()
            try
              let _ ← LeanIn.Runtime.runOn loop clientExecutor retire
              pure ()
            catch _error => pure ()
            clientExecutor.stop
            pure (.error error)
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← match ← routeOutcomeRef.get with
        | some recorded => pure (some recorded)
        | none => pure (some
            (.error (.userError "the single-queued route task ended without publishing an outcome")))
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCountValue ← mutexRead announceCount
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let carrierTeardown ← carrierTeardownOf carriers?
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             carriers? := carriers?, announced? := announced?,
             announceCount := announceCountValue, accepted := accepted,
             failures := failures, carrierTeardown := carrierTeardown,
             routeOutcome? := routeOutcome?, outerError? := outerError?,
             clientResult := outcome }

/-! ## Shared row assertions -/

def checkAnnouncedLoopback (label : String)
    (announced? : Option Std.Net.SocketAddress) : IO Bool :=
  match announced? with
  | some (.v4 bound) =>
      if bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0 then do
        IO.println s!"PASS {label}"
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
        IO.println s!"PASS {label}: the caller loop owner TID equals the calling thread TID"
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

def checkAcceptedCallerLoop (label : String) (accepted : Array (Option Nat))
    (callerTid : Option Nat) (tids : List UInt64) : IO Bool := do
  match callerTid with
  | none => do
      reportFailure
        s!"{label}: every accepted-connection observation is some caller loop TID"
        "the caller loop TID was not recorded"
      pure false
  | some callerTid => do
      let allMatch := accepted.all fun entry =>
        match entry with
        | some id => id == callerTid
        | none => false
      let matchOk ← checkThat
        s!"{label}: every accepted-connection observation is some caller loop TID"
        s!"caller loop TID {callerTid}, observed {reprStr accepted}" allMatch
      let notPool := accepted.all fun entry =>
        match entry with
        | some id => !tids.any fun tid => tid == UInt64.ofNat id
        | none => false
      let notPoolOk ← checkThat
        s!"{label}: no accepted loop TID is a pool carrier thread id"
        s!"observed {reprStr accepted}, pool carrier tids {reprStr tids}" notPool
      pure (matchOk && notPoolOk)

def checkHandlerTidsInCarriers (label : String) (entries : Array UInt64)
    (tids : List UInt64) (callerTid : Option Nat) : IO Bool := do
  let member := entries.all fun entryTid => tids.any fun tid => tid == entryTid
  let memberOk ← checkThat
    s!"{label}: every handler entry TID is a pool carrier thread id"
    s!"handler entry TIDs {reprStr entries}, pool carrier tids {reprStr tids}" member
  let notCallerOk ←
    match callerTid with
    | some caller => do
        checkThat
          s!"{label}: no handler entry TID equals the caller loop TID"
          s!"caller loop TID {caller}, handler entry TIDs {reprStr entries}"
          (entries.all fun entryTid => entryTid != UInt64.ofNat caller)
    | none => do
        reportFailure s!"{label}: no handler entry TID equals the caller loop TID"
          "the caller loop TID was not recorded"
        pure false
  pure (memberOk && notCallerOk)

def checkCarriersBounds (label : String) (carriers : LeanIn.Runtime.Carriers 256)
    (expectedCount : Nat) (expectedLoops : List Nat) : IO (List UInt64 × Bool) := do
  let countOk ← checkEq
    s!"{label}: the route returned {expectedCount} carrier(s)"
    expectedCount (LeanIn.Runtime.Carriers.count carriers)
  let tids ← LeanIn.Runtime.Carriers.tids carriers
  let tidsCountOk ← checkEq
    s!"{label}: {expectedCount} carrier thread id(s) were recorded"
    expectedCount tids.length
  let distinctOk ← checkThat
    s!"{label}: the carrier thread ids are distinct"
    s!"observed {reprStr tids}" (listDistinct tids)
  let loops ← LeanIn.Runtime.Carriers.loopObservations carriers
  let loopsOk ← checkValueEq
    s!"{label}: carrier loop observations name worker indices {reprStr expectedLoops}"
    expectedLoops (loops.map (·.workerIndex))
  pure (tids, countOk && tidsCountOk && distinctOk && loopsOk)

/-! ## Request bytes -/

def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

def h1CloseRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def fixedRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body)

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

partial def readRequestBodyAll (reader : Http.BodyReader) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let mut acc := ByteArray.empty
  let mut done := false
  let mut error? : Option String := none
  while !done do
    let read : Http.BodyRead ← (monadLift reader.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
    match read with
    | .piece piece => acc := acc ++ piece
    | .end => done := true
    | .error detail =>
        error? := some detail
        done := true
  match error? with
  | some detail => pure (.error detail)
  | none => pure (.ok acc)

def readClosedFollowEnded (label : String) (outcome : FollowUpOutcome) : IO Bool :=
  match outcome with
  | .ended _ => do
      IO.println s!"PASS {label}"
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

def sendCloseRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

def singleCloseResponseClient (port : Nat) (target : String) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => sendCloseRequestReadAll client (h1CloseRequest target)

def twoCloseResponsesClient (port : Nat) (firstTarget secondTarget : String) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let firstWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest firstTarget)
  let secondWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest secondTarget)
  pure (firstWire, secondWire)

/-! ## 1. Single acceptor, dedicated pool, n = 2 -/

def fixedBodySize : Nat := 200

def fixedBody : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < fixedBodySize do
      out := out.push ((i * 37 + 11) % 251).toUInt8
      i := i + 1
    return out

def r1Target : String := "/h1-single-queued/p2/listener"

def runSingleAcceptorDedicatedPoolP2 : IO Bool := do
  let fixedSource := finiteSource fixedBody
  let fixedResponse ← responseWithLength 200 fixedBody
  let expectedBody ← drainSource fixedSource
  let handlerTids ← Std.Mutex.new (#[] : Array UInt64)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () _request => do
    let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
    monadLift (mutexPush handlerTids entryTid : IO Unit)
    pure fixedResponse
  let run ← withSingleQueuedRoute 2 2 handler
    (fun port => twoCloseResponsesClient port r1Target r1Target)
    (observe? := some (fun _ => pure ()))
  let routeOk ← checkRouteOkRecorded
    "R1 single-acceptor-dedicated-pool-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R1 single-acceptor-dedicated-pool-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let announceCountOk ← checkEq
    "R1 single-acceptor-dedicated-pool-p2: the announce callback was invoked exactly once"
    1 run.announceCount
  let announcedOk ← checkAnnouncedLoopback
    "R1 single-acceptor-dedicated-pool-p2: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
    run.announced?
  let failuresOk ← checkNoFailures
    "R1 single-acceptor-dedicated-pool-p2: no connection body failed on the route" run.failures
  let clientOk ←
    match run.clientResult with
    | .error error => do
        reportFailure
          "R1 single-acceptor-dedicated-pool-p2: both clients complete against the single announced port"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (firstWire, secondWire) => do
        let firstOk ← checkWireResponse
          "R1 single-acceptor-dedicated-pool-p2 client 1" firstWire 200 expectedBody
        let secondOk ← checkWireResponse
          "R1 single-acceptor-dedicated-pool-p2 client 2" secondWire 200 expectedBody
        pure (firstOk && secondOk)
  let callerTid? ← checkCallerTidPair
    "R1 single-acceptor-dedicated-pool-p2" run.callerTid? run.callerLoopTid?
  let carriersOk ←
    match run.carriers? with
    | none => do
        reportFailure
          "R1 single-acceptor-dedicated-pool-p2: the route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let (tids, boundsOk) ← checkCarriersBounds
          "R1 single-acceptor-dedicated-pool-p2" carriers 2 [0, 1]
        let observedCountOk ← checkEq
          "R1 single-acceptor-dedicated-pool-p2: onAccepted? recorded one entry per accepted connection"
          2 run.accepted.size
        let acceptedOk ← checkAcceptedCallerLoop
          "R1 single-acceptor-dedicated-pool-p2" run.accepted callerTid? tids
        let entries ← mutexRead handlerTids
        let entryCountOk ← checkEq
          "R1 single-acceptor-dedicated-pool-p2: the handler entered once per request"
          2 entries.size
        let entriesOk ← checkHandlerTidsInCarriers
          "R1 single-acceptor-dedicated-pool-p2" entries tids callerTid?
        pure (boundsOk && observedCountOk && acceptedOk && entryCountOk && entriesOk)
  pure (routeOk && teardownOk && announceCountOk && announcedOk && failuresOk && clientOk &&
    carriersOk)

/-! ## 2. Queued pool distribution across the n = 2 pool -/

def r2FirstTarget : String := "/h1-single-queued/r2/first"
def r2SecondTarget : String := "/h1-single-queued/r2/second"

def r2FirstBody : ByteArray := "H1SingleQueued-r2-first-response".toUTF8
def r2SecondBody : ByteArray := "H1SingleQueued-r2-second-response".toUTF8

def r2FirstRequest : ByteArray := h1CloseRequest r2FirstTarget
def r2SecondRequest : ByteArray := h1CloseRequest r2SecondTarget

def r2Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) :=
  withTwoClients port fun first second => do
    let _ ← (LeanIn.Net.Tcp.send first r2FirstRequest : LeanIn.Task.EAsync IO.Error Unit)
    let _ ← (LeanIn.Net.Tcp.send second r2SecondRequest : LeanIn.Task.EAsync IO.Error Unit)
    let firstWire ← readToEnd first
    let secondWire ← readToEnd second
    pure (firstWire, secondWire)

def runQueuedPoolDistributionP2 : IO Bool := do
  let firstSource := finiteSource r2FirstBody
  let secondSource := finiteSource r2SecondBody
  let expectedFirst ← drainSource firstSource
  let expectedSecond ← drainSource secondSource
  let barrier ← Std.Mutex.new (0 : Nat)
  let handlerTids ← Std.Mutex.new (#[] : Array UInt64)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
    monadLift (mutexPush handlerTids entryTid : IO Unit)
    monadLift (barrierArriveAndWait barrier 2 : IO Unit)
    if request.head.target == r2FirstTarget then
      pure { status := { code := 200 }, body := some firstSource }
    else if request.head.target == r2SecondTarget then
      pure { status := { code := 200 }, body := some secondSource }
    else
      pure { status := { code := 404 } }
  let run ← withSingleQueuedRoute 2 2 handler r2Client
    (observe? := some (fun _ => pure ()))
  let routeOk ← checkRouteOkRecorded
    "R2 queued-pool-distribution-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R2 queued-pool-distribution-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let failuresOk ← checkNoFailures
    "R2 queued-pool-distribution-p2: no connection body failed on the route" run.failures
  let clientOk ←
    match run.clientResult with
    | .error error => do
        reportFailure
          "R2 queued-pool-distribution-p2: both queued connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (firstWire, secondWire) => do
        let firstOk ← checkWireResponse
          "R2 queued-pool-distribution-p2 first client" firstWire 200 expectedFirst
        let secondOk ← checkWireResponse
          "R2 queued-pool-distribution-p2 second client" secondWire 200 expectedSecond
        pure (firstOk && secondOk)
  let callerTid? ← checkCallerTidPair
    "R2 queued-pool-distribution-p2" run.callerTid? run.callerLoopTid?
  let carriersOk ←
    match run.carriers? with
    | none => do
        reportFailure
          "R2 queued-pool-distribution-p2: the route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let (tids, boundsOk) ← checkCarriersBounds
          "R2 queued-pool-distribution-p2" carriers 2 [0, 1]
        let entries ← mutexRead handlerTids
        let entryCountOk ← checkEq
          "R2 queued-pool-distribution-p2: the handler entered twice"
          2 entries.size
        let distinctOk ← checkThat
          "R2 queued-pool-distribution-p2: the two handler entry thread ids are distinct"
          s!"observed handler entry TIDs {reprStr entries}"
          (listDistinct entries.toList)
        let entriesOk ← checkHandlerTidsInCarriers
          "R2 queued-pool-distribution-p2" entries tids callerTid?
        pure (boundsOk && entryCountOk && distinctOk && entriesOk)
  pure (routeOk && teardownOk && failuresOk && clientOk && carriersOk)

/-! ## 3. Buffered handler exchange on one keep-alive connection (p = 2) -/

def exchangeGet1Target : String := "/h1-single-queued/exchange/get1"
def exchangeFixedTarget : String := "/h1-single-queued/exchange/post-fixed"
def exchangeChunkedTarget : String := "/h1-single-queued/exchange/post-chunked"
def exchangeGet2Target : String := "/h1-single-queued/exchange/get2"
def exchangeCloseTarget : String := "/h1-single-queued/exchange/close"
def finalInfoTarget : String := "/h1-single-queued/final/informational"
def finalControlTarget : String := "/h1-single-queued/final/control"

def exchangeGet1Body : ByteArray := "H1SingleQueued-get1-response".toUTF8
def exchangeFixedBody : ByteArray := "H1SingleQueued-post-fixed-response".toUTF8
def exchangeChunkedBody : ByteArray := "H1SingleQueued-post-chunked-response".toUTF8
def exchangeGet2Body : ByteArray := "H1SingleQueued-get2-response".toUTF8
def exchangeCloseBody : ByteArray := "H1SingleQueued-close-response".toUTF8
def finalControlBody : ByteArray := "H1SingleQueued-final-control-body".toUTF8

def exchangeFixedRequestBytes : ByteArray := "H1SingleQueued-fixed-request".toUTF8
def exchangeChunkedPieces : List ByteArray := ["abc".toUTF8, "defgh".toUTF8]
def exchangeChunkedTrailerFields : List String := ["X-Check-Trailer: done"]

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

def exchangeGet1Request : ByteArray := h1Request exchangeGet1Target ""
def exchangePostFixedRequest : ByteArray := fixedRequest exchangeFixedTarget exchangeFixedRequestBytes
def exchangePostChunkedRequest : ByteArray :=
  chunkedTrailerRequest exchangeChunkedTarget exchangeChunkedPieces exchangeChunkedTrailerFields
def exchangeGet2Request : ByteArray := h1Request exchangeGet2Target ""
def exchangeCloseRequest : ByteArray := h1CloseRequest exchangeCloseTarget
def finalInfoRequest : ByteArray := h1CloseRequest finalInfoTarget
def finalControlRequest : ByteArray := h1CloseRequest finalControlTarget

def finalInformationalError : IO.Error :=
  .userError
    "the response status 101 is informational; this route writes one final response"

def exchangeClient (port : Nat) : LeanIn.Task.EAsync IO.Error ExchangeOutcomes := do
  let loop ← withClient port fun client => do
    let get1 ← sendThenRead client exchangeGet1Request
    let postFixed ← sendThenRead client exchangePostFixedRequest
    let postChunked ← sendThenRead client exchangePostChunkedRequest
    let get2 ← sendThenRead client exchangeGet2Request
    let closeWire ← sendCloseRequestReadAll client exchangeCloseRequest
    let closedFollow ← readCloseFollowUp client exchangeGet1Request
    pure ({ get1 := get1, postFixed := postFixed, postChunked := postChunked,
            get2 := get2, closeWire := closeWire, closedFollow := closedFollow } :
          ExchangeLoopOutcomes)
  let infoWire ← withClient port fun client =>
    sendCloseRequestReadAll client finalInfoRequest
  let controlWire ← withClient port fun client =>
    sendCloseRequestReadAll client finalControlRequest
  pure { loop := loop, infoWire := infoWire, controlWire := controlWire }

structure BodyObservation where
  bytes : ByteArray
  terminal : String

def runBufferedHandlerExchangeP2 : IO Bool := do
  let get1Source := finiteSource exchangeGet1Body
  let fixedSource := finiteSource exchangeFixedBody
  let chunkedSource := finiteSource exchangeChunkedBody
  let get2Source := finiteSource exchangeGet2Body
  let closeSource := finiteSource exchangeCloseBody
  let controlSource := finiteSource finalControlBody
  let expectedGet1 ← drainSource get1Source
  let expectedFixed ← drainSource fixedSource
  let expectedChunked ← drainSource chunkedSource
  let expectedGet2 ← drainSource get2Source
  let expectedClose ← drainSource closeSource
  let expectedControl ← drainSource controlSource
  let expectedChunkedRequest :=
    exchangeChunkedPieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  let invoked ← Std.Mutex.new (#[] : Array String)
  let bodylessLog ← Std.Mutex.new (#[] : Array String)
  let postFixedSeen ← IO.mkRef (none : Option BodyObservation)
  let postChunkedSeen ← IO.mkRef (none : Option BodyObservation)
  let bodyError ← IO.mkRef (none : Option String)
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      let target := request.head.target
      monadLift (mutexPush invoked target : IO Unit)
      if target == exchangeGet1Target then do
        let read ← (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
        let tag :=
          match read with
          | .end => "end"
          | .piece piece => s!"piece:{piece.size}"
          | .error detail => s!"error:{detail}"
        monadLift (mutexPush bodylessLog s!"{target}:{tag}" : IO Unit)
        pure { status := { code := 200 }, body := some get1Source }
      else if target == exchangeGet2Target then do
        let read ← (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
        let tag :=
          match read with
          | .end => "end"
          | .piece piece => s!"piece:{piece.size}"
          | .error detail => s!"error:{detail}"
        monadLift (mutexPush bodylessLog s!"{target}:{tag}" : IO Unit)
        pure { status := { code := 203 }, body := some get2Source }
      else if target == exchangeFixedTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes =>
            monadLift (postFixedSeen.set
              (some ({ bytes := bytes, terminal := "end" } : BodyObservation)) : IO Unit)
        | .error detail => monadLift (bodyError.set (some detail) : IO Unit)
        pure { status := { code := 201 }, body := some fixedSource }
      else if target == exchangeChunkedTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes =>
            monadLift (postChunkedSeen.set
              (some ({ bytes := bytes, terminal := "end" } : BodyObservation)) : IO Unit)
        | .error detail => monadLift (bodyError.set (some detail) : IO Unit)
        pure { status := { code := 202 }, body := some chunkedSource }
      else if target == exchangeCloseTarget then
        pure { status := { code := 207 }, body := some closeSource }
      else if target == finalInfoTarget then
        pure { status := { code := 101 } }
      else if target == finalControlTarget then
        pure { status := { code := 200 }, body := some controlSource }
      else
        pure { status := { code := 404 } }
  let run ← withSingleQueuedRoute 2 3 handler exchangeClient
  let routeOk ← checkRouteOkRecorded
    "R3 buffered-handler-exchange-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R3 buffered-handler-exchange-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let failuresOk ← checkOneFailure
    "R3 buffered-handler-exchange-p2: the informational 101 refusal is the one contained failure reported to onBodyFailure"
    finalInformationalError run.failures
  match run.clientResult with
  | .error error => do
      reportFailure
        "R3 buffered-handler-exchange-p2: the keep-alive, informational and control connections complete"
        s!"the client failed: {errorTag error}"
      pure false
  | .ok outcomes => do
      let get1Ok ← checkCompleteResponse "R3 exchange GET 1" outcomes.loop.get1
        200 expectedGet1 true
      let fixedOk ← checkCompleteResponse "R3 exchange fixed POST" outcomes.loop.postFixed
        201 expectedFixed true
      let chunkedOk ← checkCompleteResponse "R3 exchange chunked POST" outcomes.loop.postChunked
        202 expectedChunked true
      let get2Ok ← checkCompleteResponse "R3 exchange GET 2" outcomes.loop.get2
        203 expectedGet2 true
      let closeOk ← checkWireResponse "R3 exchange close GET" outcomes.loop.closeWire
        207 expectedClose (some false)
      let followOk ← readClosedFollowEnded
        "R3 buffered-handler-exchange-p2: the Connection: close request closes instead of serving a follow-up"
        outcomes.loop.closedFollow
      let bodylessSeen ← mutexRead bodylessLog
      let expectedBodyless :=
        #[s!"{exchangeGet1Target}:end", s!"{exchangeGet2Target}:end"]
      let bodylessOk ← checkValueEq
        "R3 buffered-handler-exchange-p2: each bodyless GET handler's first reader pull is the end"
        expectedBodyless bodylessSeen
      let fixedSeen? ← postFixedSeen.get
      let fixedBodyOk ←
        match fixedSeen? with
        | some observation => do
            let bytesOk ← checkEqBytes
              "R3 buffered-handler-exchange-p2: the fixed POST handler observes its exact request body bytes"
              exchangeFixedRequestBytes observation.bytes
            let terminalOk ← checkValueEq
              "R3 buffered-handler-exchange-p2: the fixed POST handler's body reader reaches end"
              "end" observation.terminal
            pure (bytesOk && terminalOk)
        | none => do
            reportFailure
              "R3 buffered-handler-exchange-p2: the fixed POST handler observes its exact request body bytes"
              "the handler never recorded the fixed POST body"
            pure false
      let chunkedSeen? ← postChunkedSeen.get
      let chunkedBodyOk ←
        match chunkedSeen? with
        | some observation => do
            let bytesOk ← checkEqBytes
              "R3 buffered-handler-exchange-p2: the chunked POST handler observes its exact decoded request bytes outside its trailer"
              expectedChunkedRequest observation.bytes
            let terminalOk ← checkValueEq
              "R3 buffered-handler-exchange-p2: the chunked POST handler's body reader reaches end after the trailer"
              "end" observation.terminal
            pure (bytesOk && terminalOk)
        | none => do
            reportFailure
              "R3 buffered-handler-exchange-p2: the chunked POST handler observes its exact decoded request bytes outside its trailer"
              "the handler never recorded the chunked POST body"
            pure false
      let bodyErrorSeen? ← bodyError.get
      let bodyErrorOk ←
        match bodyErrorSeen? with
        | none => do
            IO.println "PASS R3 buffered-handler-exchange-p2: no request body reader reported an error"
            pure true
        | some detail => do
            reportFailure
              "R3 buffered-handler-exchange-p2: no request body reader reported an error" detail
            pure false
      let invokedSeen ← mutexRead invoked
      let expectedInvoked :=
        #[exchangeGet1Target, exchangeFixedTarget, exchangeChunkedTarget,
          exchangeGet2Target, exchangeCloseTarget, finalInfoTarget, finalControlTarget]
      let invokedOk ← checkValueEq
        "R3 buffered-handler-exchange-p2: the handler was invoked exactly for the five keep-alive requests and the two final-response connections in order"
        expectedInvoked invokedSeen
      let infoOk ← checkEqBytes
        "R3 final-response: the informational 101 handler result commits zero response bytes"
        ByteArray.empty outcomes.infoWire
      let controlPresentOk ← checkThat
        "R3 final-response: the same-run 200 control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.controlWire.size > 0)
      let controlOk ← checkWireResponse "R3 final-response 200 control"
        outcomes.controlWire 200 expectedControl (some false)
      pure (routeOk && teardownOk && failuresOk && get1Ok && fixedOk && chunkedOk && get2Ok &&
        closeOk && followOk && bodylessOk && fixedBodyOk && chunkedBodyOk && bodyErrorOk &&
        invokedOk && infoOk && controlPresentOk && controlOk)

/-! ## 4. Refusal paths and configured request limits (p = 2) -/

def refusalHeadCap : Nat := 512
def refusalLimits : HttpServerLeanin.RequestLimits :=
  { maxHeadBytes := refusalHeadCap, maxHeaderFields := 4, maxBodyBytes := some 4 }

def refusalHeadOverTarget : String := "/h1-single-queued/refuse/head-over"
def refusalDuplicateTarget : String := "/h1-single-queued/refuse/duplicate-cl"
def refusalBodyOverTarget : String := "/h1-single-queued/refuse/body-over"
def refusalTrailerOverTarget : String := "/h1-single-queued/refuse/trailer-over"
def refusalControlTarget : String := "/h1-single-queued/refuse/control"

def refusalControlBody : ByteArray := "H1SingleQueued-refusal-control-body".toUTF8
def refusalControlSource : BodySource := finiteSource refusalControlBody

def refusalHeadOverRequest : ByteArray :=
  paddedRequest refusalHeadOverTarget (refusalHeadCap + 1)

def refusalDuplicateRequest : ByteArray :=
  h1Request refusalDuplicateTarget "Content-Length: 0\r\nContent-Length: 1\r\n"

def refusalBodyOverRequest : ByteArray :=
  fixedRequest refusalBodyOverTarget (String.ofList (List.replicate 5 'a')).toUTF8

def refusalTrailerRequest : ByteArray :=
  trailerRequest refusalTrailerOverTarget
    ["X-T1: a", "X-T2: b", "X-T3: c", "X-T4: d", "X-T5: e"]

def refusalControlRequest : ByteArray := h1CloseRequest refusalControlTarget
def refusalFollowRequest : ByteArray := h1Request "/h1-single-queued/refuse/follow-up" ""

structure RefusalPair where
  response : ReadOutcome
  follow : FollowUpOutcome

structure RefusalOutcomes where
  headOver : RefusalPair
  duplicate : RefusalPair
  bodyOver : RefusalPair
  trailerOver : RefusalPair
  controlWire : ByteArray

def refusalClient (port : Nat) : LeanIn.Task.EAsync IO.Error RefusalOutcomes := do
  let headOver ← withClient port fun client => do
    let response ← sendThenRead client refusalHeadOverRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let duplicate ← withClient port fun client => do
    let response ← sendThenRead client refusalDuplicateRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let bodyOver ← withClient port fun client => do
    let response ← sendThenRead client refusalBodyOverRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let trailerOver ← withClient port fun client => do
    let response ← sendThenRead client refusalTrailerRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let controlWire ← withClient port fun client =>
    sendCloseRequestReadAll client refusalControlRequest
  pure { headOver := headOver, duplicate := duplicate, bodyOver := bodyOver,
         trailerOver := trailerOver, controlWire := controlWire }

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

def runRefusalPathsP2 : IO Bool := do
  let expectedControlBody ← drainSource refusalControlSource
  let controlSource := finiteSource refusalControlBody
  let seen ← Std.Mutex.new (#[] : Array String)
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      monadLift (mutexPush seen request.head.target : IO Unit)
      if request.head.target == refusalControlTarget then
        pure { status := { code := 200 }, body := some controlSource }
      else
        pure { status := { code := 500 } }
  let run ← withSingleQueuedRoute 2 5 handler refusalClient
    (requestLimits := refusalLimits)
  let routeOk ← checkRouteOkRecorded
    "R4 refusal-paths-and-limits-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R4 refusal-paths-and-limits-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let failuresOk ← checkNoFailures
    "R4 refusal-paths-and-limits-p2: no refusal produced a contained connection failure" run.failures
  match run.clientResult with
  | .error error => do
      reportFailure
        "R4 refusal-paths-and-limits-p2: the five refusal-path connections complete"
        s!"the client failed: {errorTag error}"
      pure false
  | .ok outcomes => do
      let headOk ← checkRefusalPair "R4 over-cap head" 431 outcomes.headOver
      let duplicateOk ← checkRefusalPair
        "R4 duplicate Content-Length head" 400 outcomes.duplicate
      let bodyOk ← checkRefusalPair
        "R4 fixed body over maxBodyBytes" 413 outcomes.bodyOver
      let trailerOk ← checkRefusalPair
        "R4 chunked trailer over the field cap" 431 outcomes.trailerOver
      let controlPresentOk ← checkThat
        "R4 refusal-paths-and-limits-p2: the same-run valid control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.controlWire.size > 0)
      let controlOk ← checkWireResponse "R4 valid control" outcomes.controlWire
        200 expectedControlBody (some false)
      let seenTargets ← mutexRead seen
      let registerOk ← checkValueEq
        "R4 refusal-paths-and-limits-p2: only the valid control reaches the handler"
        (#[refusalControlTarget] : Array String) seenTargets
      pure (routeOk && teardownOk && failuresOk && headOk && duplicateOk && bodyOk &&
        trailerOk && controlPresentOk && controlOk && registerOk)

/-! ## 5. Failure containment and callback error propagation (p = 2) -/

def containThrowTarget : String := "/h1-single-queued/contain/throw"
def containControlTarget : String := "/h1-single-queued/contain/control"

def containControlBody : ByteArray := "H1SingleQueued-containment-control-body".toUTF8

def containHandlerError : IO.Error :=
  IO.userError "H1SingleQueued-handler-failure"
def containCallbackError : IO.Error :=
  IO.userError "H1SingleQueued-onBodyFailure-failure"

def containThrowRequest : ByteArray := h1CloseRequest containThrowTarget
def containControlRequest : ByteArray := h1CloseRequest containControlTarget

def containHandler (controlSource : BodySource) :
    HttpServerLeanin.BufferedHandler Unit :=
  fun () request => do
    if request.head.target == containThrowTarget then
      throw containHandlerError
    else if request.head.target == containControlTarget then
      pure { status := { code := 200 }, body := some controlSource }
    else
      pure { status := { code := 404 } }

def containmentClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let throwWire ← withClient port fun client =>
    sendCloseRequestReadAll client containThrowRequest
  let controlWire ← withClient port fun client =>
    sendCloseRequestReadAll client containControlRequest
  pure (throwWire, controlWire)

def runContainmentAndCallbackErrorP2 : IO Bool := do
  let controlSource := finiteSource containControlBody
  let expectedControlBody ← drainSource controlSource
  let runA ← withSingleQueuedRoute 2 2 (containHandler controlSource) containmentClient
  let routeOkA ← checkRouteOkRecorded
    "R5 containment-and-callback-error-p2: the count-bounded route returns .ok () after a contained failure"
    runA.routeOutcome?
  let teardownOkA ← checkCarrierTeardown
    "R5 containment-and-callback-error-p2: the returned carriers stop and join cleanly after a contained failure"
    runA.carrierTeardown
  let failuresOkA ← checkOneFailure
    "R5 containment-and-callback-error-p2: onBodyFailure receives the exact thrown handler error once"
    containHandlerError runA.failures
  let clientOkA ←
    match runA.clientResult with
    | .error error => do
        reportFailure
          "R5 containment-and-callback-error-p2: the throwing and control connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (throwWire, controlWire) => do
        let throwAbsent ← checkEqBytes
          "R5 containment-and-callback-error-p2: the throwing connection closes with zero response bytes"
          ByteArray.empty throwWire
        let controlPresent ← checkThat
          "R5 containment-and-callback-error-p2: the same-run 200 control carries response wire bytes"
          "no response bytes arrived"
          (controlWire.size > 0)
        let controlOk ← checkWireResponse
          "R5 containment-and-callback-error-p2 control" controlWire
          200 expectedControlBody (some false)
        pure (throwAbsent && controlPresent && controlOk)
  let callbackSeen ← Std.Mutex.new (#[] : Array IO.Error)
  let onFailureB : IO.Error → IO Unit := fun error => do
    mutexPush callbackSeen error
    throw containCallbackError
  let runB ← withSingleQueuedRoute 2 1 (containHandler controlSource)
    (fun port => singleCloseResponseClient port containThrowTarget)
    (onBodyFailure? := some onFailureB)
  let callbackRouteOk ← checkRouteErrorRecorded
    "R5 containment-and-callback-error-p2: a throwing onBodyFailure becomes the route's exact error"
    containCallbackError runB.routeOutcome?
  let callbackRegister ← mutexRead callbackSeen
  let callbackRegisterOk ← checkOneFailure
    "R5 containment-and-callback-error-p2: the throwing callback register shows the exact handler error once with no extra callbacks"
    containHandlerError callbackRegister
  let callbackClientOk ←
    match runB.clientResult with
    | .error error => do
        reportFailure
          "R5 containment-and-callback-error-p2: the callback-error connection closes with zero response bytes"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok wire =>
        checkEqBytes
          "R5 containment-and-callback-error-p2: the callback-error connection closes with zero response bytes"
          ByteArray.empty wire
  let callbackTeardownOk ← checkCarrierTeardown
    "R5 containment-and-callback-error-p2: the returned carriers stop and join cleanly after the callback-error route"
    runB.carrierTeardown
  pure (routeOkA && teardownOkA && failuresOkA && clientOkA && callbackRouteOk &&
    callbackRegisterOk && callbackClientOk && callbackTeardownOk)

/-! ## 6. The n = 1 degenerate single pool worker -/

def r6FirstTarget : String := "/h1-single-queued/r6/first"
def r6SecondTarget : String := "/h1-single-queued/r6/second"
def r6ThrowTarget : String := "/h1-single-queued/r6/throw"
def r6ControlTarget : String := "/h1-single-queued/r6/control"

def r6FirstBody : ByteArray := "H1SingleQueued-r6-first-response".toUTF8
def r6SecondBody : ByteArray := "H1SingleQueued-r6-second-response".toUTF8
def r6ControlBody : ByteArray := "H1SingleQueued-r6-control-response".toUTF8

structure R6Outcomes where
  first : ReadOutcome
  second : ReadOutcome
  throwWire : ByteArray
  controlWire : ByteArray

def r6FirstRequest : ByteArray := h1Request r6FirstTarget ""
def r6SecondRequest : ByteArray := h1CloseRequest r6SecondTarget
def r6ThrowRequest : ByteArray := h1CloseRequest r6ThrowTarget
def r6ControlRequest : ByteArray := h1CloseRequest r6ControlTarget

def r6Client (port : Nat) : LeanIn.Task.EAsync IO.Error R6Outcomes := do
  let (first, second) ← withClient port fun client => do
    let first ← sendThenRead client r6FirstRequest
    let second ← sendThenRead client r6SecondRequest
    pure (first, second)
  let throwWire ← withClient port fun client =>
    sendCloseRequestReadAll client r6ThrowRequest
  let controlWire ← withClient port fun client =>
    sendCloseRequestReadAll client r6ControlRequest
  pure { first := first, second := second, throwWire := throwWire,
         controlWire := controlWire }

def runN1DegenerateSinglePoolWorker : IO Bool := do
  let firstSource := finiteSource r6FirstBody
  let secondSource := finiteSource r6SecondBody
  let controlSource := finiteSource r6ControlBody
  let expectedFirst ← drainSource firstSource
  let expectedSecond ← drainSource secondSource
  let expectedControl ← drainSource controlSource
  let entriesMutex ← Std.Mutex.new (#[] : Array (String × UInt64))
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
      monadLift (mutexPush entriesMutex (request.head.target, entryTid) : IO Unit)
      if request.head.target == r6FirstTarget then
        pure { status := { code := 200 }, body := some firstSource }
      else if request.head.target == r6SecondTarget then
        pure { status := { code := 201 }, body := some secondSource }
      else if request.head.target == r6ThrowTarget then
        throw containHandlerError
      else if request.head.target == r6ControlTarget then
        pure { status := { code := 200 }, body := some controlSource }
      else
        pure { status := { code := 404 } }
  let run ← withSingleQueuedRoute 1 3 handler r6Client
    (observe? := some (fun _ => pure ()))
  let routeOk ← checkRouteOkRecorded
    "R6 n1-degenerate-single-pool-worker: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R6 n1-degenerate-single-pool-worker: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let announceCountOk ← checkEq
    "R6 n1-degenerate-single-pool-worker: the announce callback was invoked exactly once"
    1 run.announceCount
  let failuresOk ← checkOneFailure
    "R6 n1-degenerate-single-pool-worker: onBodyFailure receives the exact thrown handler error once"
    containHandlerError run.failures
  let callerTid? ← checkCallerTidPair
    "R6 n1-degenerate-single-pool-worker" run.callerTid? run.callerLoopTid?
  let clientOk ←
    match run.clientResult with
    | .error error => do
        reportFailure
          "R6 n1-degenerate-single-pool-worker: the keep-alive, throwing and control connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok outcomes => do
        let firstOk ← checkCompleteResponse
          "R6 n1-degenerate-single-pool-worker first response" outcomes.first
          200 expectedFirst true
        let secondOk ← checkCompleteResponse
          "R6 n1-degenerate-single-pool-worker second response" outcomes.second
          201 expectedSecond false
        let throwAbsent ← checkEqBytes
          "R6 n1-degenerate-single-pool-worker: the throwing connection closes with zero response bytes"
          ByteArray.empty outcomes.throwWire
        let controlPresent ← checkThat
          "R6 n1-degenerate-single-pool-worker: the same-run 200 control carries response wire bytes"
          "no response bytes arrived"
          (outcomes.controlWire.size > 0)
        let controlOk ← checkWireResponse
          "R6 n1-degenerate-single-pool-worker control" outcomes.controlWire
          200 expectedControl
        pure (firstOk && secondOk && throwAbsent && controlPresent && controlOk)
  let carriersOk ←
    match run.carriers? with
    | none => do
        reportFailure
          "R6 n1-degenerate-single-pool-worker: the route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let (tids, boundsOk) ← checkCarriersBounds
          "R6 n1-degenerate-single-pool-worker" carriers 1 [0]
        let singleTid? := tids.head?
        let acceptedCountOk ← checkEq
          "R6 n1-degenerate-single-pool-worker: onAccepted? recorded one entry per accepted connection"
          3 run.accepted.size
        let acceptedCallerOk ← checkAcceptedCallerLoop
          "R6 n1-degenerate-single-pool-worker" run.accepted callerTid? tids
        let entries ← mutexRead entriesMutex
        let entryCountOk ← checkEq
          "R6 n1-degenerate-single-pool-worker: the handler entered once per request"
          4 entries.size
        let targetsOk ← checkValueEq
          "R6 n1-degenerate-single-pool-worker: the handler entered for the four requests in order"
          (#[r6FirstTarget, r6SecondTarget, r6ThrowTarget, r6ControlTarget] : Array String)
          (entries.map Prod.fst)
        let tidsOfEntries := entries.map Prod.snd
        let singleCarrierOk ←
          match singleTid? with
          | some carrierTid => do
              checkThat
                "R6 n1-degenerate-single-pool-worker: every handler entry TID equals the single pool carrier TID"
                s!"pool carrier TID {carrierTid}, handler entry TIDs {reprStr tidsOfEntries}"
                (tidsOfEntries.all fun tid => tid == carrierTid)
          | none => do
              reportFailure
                "R6 n1-degenerate-single-pool-worker: every handler entry TID equals the single pool carrier TID"
                "the route returned no carrier thread id"
              pure false
        let entriesOk ← checkHandlerTidsInCarriers
          "R6 n1-degenerate-single-pool-worker" tidsOfEntries tids callerTid?
        pure (boundsOk && acceptedCountOk && acceptedCallerOk && entryCountOk && targetsOk &&
          singleCarrierOk && entriesOk)
  pure (routeOk && teardownOk && announceCountOk && failuresOk && clientOk && carriersOk)

/-! ## 7. Controls, count, announce, observation and validation -/

def r7Target : String := "/h1-single-queued/r7/response"
def r7Body : ByteArray := "H1SingleQueued-r7-response-body".toUTF8

def zeroWorkerMessage : String :=
  "serveSingleQueuedBuffered: at least one queued pool worker is required; pass n >= 1"

def exceedWorkersMessage : String :=
  "serveSingleQueuedBuffered: 2 queued pool workers exceed the executor's 1 workers; pass n at most the executor's worker count or use an executor with 2 workers"

def noCarrierLoopMessage : String :=
  "serveSingleQueuedBuffered: the calling thread owns no carrier loop; call this route on the loop's owner thread inside Runtime.withCarrierLoop"

structure ValidationRun where
  error? : Option IO.Error
  announceCount : Nat
  returnedCarriers : Bool

def validationWithLoop (executor : LeanIn.Runtime.Executor 256)
    (loop : LeanIn.Runtime.Io.CarrierLoop) (n : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (announceCount : Std.Mutex Nat) : IO ValidationRun := do
  try
    let (carriers, _) ←
      HttpServerLeanin.serveH1SingleQueuedBuffered loop executor () n
        (LeanIn.Runtime.loopback 0) handler
        (count? := some 0)
        (announce := fun _ _ => mutexIncrement announceCount)
        (onBodyFailure := fun _ => pure ())
    try LeanIn.Runtime.Carriers.stop carriers catch _error => pure ()
    try LeanIn.Runtime.Carriers.join carriers catch _error => pure ()
    let count ← mutexRead announceCount
    pure { error? := none, announceCount := count, returnedCarriers := true }
  catch error =>
    let count ← mutexRead announceCount
    pure { error? := some error, announceCount := count, returnedCarriers := false }

def validationOnForeignThread (executor : LeanIn.Runtime.Executor 256)
    (loop : LeanIn.Runtime.Io.CarrierLoop) (n : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (announceCount : Std.Mutex Nat) : IO ValidationRun := do
  let task : _root_.Task (Except IO.Error Bool) ← IO.asTask (do
      let (carriers, _) ←
        HttpServerLeanin.serveH1SingleQueuedBuffered loop executor () n
          (LeanIn.Runtime.loopback 0) handler
          (count? := some 0)
          (announce := fun _ _ => mutexIncrement announceCount)
          (onBodyFailure := fun _ => pure ())
      try LeanIn.Runtime.Carriers.stop carriers catch _error => pure ()
      try LeanIn.Runtime.Carriers.join carriers catch _error => pure ()
      pure true)
    _root_.Task.Priority.dedicated
  match ← IO.wait task with
  | .ok _ => do
      let count ← mutexRead announceCount
      pure { error? := none, announceCount := count, returnedCarriers := true }
  | .error error => do
      let count ← mutexRead announceCount
      pure { error? := some error, announceCount := count, returnedCarriers := false }

def runControlsCountAnnounceObserveAndValidation : IO Bool := do
  let r7Source := finiteSource r7Body
  let expectedR7 ← drainSource r7Source
  let r7Response ← responseWithLength 200 r7Body
  let observeEntries ← Std.Mutex.new (#[] : Array (String × UInt64))
  let observedHandler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
      monadLift (mutexPush observeEntries (request.head.target, entryTid) : IO Unit)
      pure r7Response
  let observedRun ← withSingleQueuedRoute 2 2 observedHandler
    (fun port => twoCloseResponsesClient port r7Target r7Target)
    (observe? := some (fun _ => pure ()))
  let observedRouteOk ← checkRouteOkRecorded
    "R7 controls: the count-bounded observed route returns .ok ()" observedRun.routeOutcome?
  let observedTeardownOk ← checkCarrierTeardown
    "R7 controls: the count-bounded observed route's carriers stop and join cleanly"
    observedRun.carrierTeardown
  let observedAnnounceOk ← checkEq
    "R7 controls: the count-bounded observed route announces exactly once"
    1 observedRun.announceCount
  let observedAnnouncedOk ← checkAnnouncedLoopback
    "R7 controls: the count-bounded observed route announces IPv4 loopback with a nonzero port"
    observedRun.announced?
  let observedFailuresOk ← checkNoFailures
    "R7 controls: no connection body failed on the observed route" observedRun.failures
  let observedClientOk ←
    match observedRun.clientResult with
    | .error error => do
        reportFailure
          "R7 controls: both count-bounded observed close connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (firstWire, secondWire) => do
        let firstOk ← checkWireResponse "R7 observed client 1" firstWire 200 expectedR7
        let secondOk ← checkWireResponse "R7 observed client 2" secondWire 200 expectedR7
        pure (firstOk && secondOk)
  let observedCallerTid? ← checkCallerTidPair
    "R7 controls observed route" observedRun.callerTid? observedRun.callerLoopTid?
  let observedCarriersOk ←
    match observedRun.carriers? with
    | none => do
        reportFailure
          "R7 controls: the observed route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let (tids, boundsOk) ← checkCarriersBounds
          "R7 controls observed route" carriers 2 [0, 1]
        let acceptedCountOk ← checkEq
          "R7 controls: onAccepted? records one entry per accepted connection"
          2 observedRun.accepted.size
        let acceptedOk ← checkAcceptedCallerLoop
          "R7 controls" observedRun.accepted observedCallerTid? tids
        let entries ← mutexRead observeEntries
        let entryCountOk ← checkEq
          "R7 controls: the handler entered twice on the observed route"
          2 entries.size
        let entriesOk ← checkHandlerTidsInCarriers
          "R7 controls" (entries.map Prod.snd) tids observedCallerTid?
        pure (boundsOk && acceptedCountOk && acceptedOk && entryCountOk && entriesOk)
  let controlResponse ← responseWithLength 200 r7Body
  let controlHandler : HttpServerLeanin.BufferedHandler Unit :=
    fun () _request => pure controlResponse
  let controlRun ← withSingleQueuedRoute 2 2 controlHandler
    (fun port => twoCloseResponsesClient port r7Target r7Target)
  let controlRouteOk ← checkRouteOkRecorded
    "R7 controls: the onAccepted? := none control route returns .ok ()"
    controlRun.routeOutcome?
  let controlTeardownOk ← checkCarrierTeardown
    "R7 controls: the onAccepted? := none control route's carriers stop and join cleanly"
    controlRun.carrierTeardown
  let controlAnnounceOk ← checkEq
    "R7 controls: the onAccepted? := none control route announces exactly once"
    1 controlRun.announceCount
  let controlFailuresOk ← checkNoFailures
    "R7 controls: no connection body failed on the onAccepted? := none control route"
    controlRun.failures
  let controlClientOk ←
    match controlRun.clientResult with
    | .error error => do
        reportFailure
          "R7 controls: both onAccepted? := none control close connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (firstWire, secondWire) => do
        let firstOk ← checkWireResponse
          "R7 control client 1" firstWire 200 expectedR7
        let secondOk ← checkWireResponse
          "R7 control client 2" secondWire 200 expectedR7
        pure (firstOk && secondOk)
  let controlObservationOk ← checkEq
    "R7 controls: onAccepted? := none records zero observation calls"
    0 controlRun.accepted.size
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let dummyHandler : HttpServerLeanin.BufferedHandler Unit :=
    fun () _request => pure { status := { code := 200 }, body := none }
  let zeroAnnounce ← Std.Mutex.new (0 : Nat)
  let zeroRun ← LeanIn.Runtime.withCarrierLoop fun loop =>
    validationWithLoop executor loop 0 dummyHandler zeroAnnounce
  let zeroErrorOk ← checkExactError
    "R7 validation: n = 0 rejects with the exact named worker error"
    (IO.userError zeroWorkerMessage) zeroRun.error?
  let zeroAnnounceOk ← checkEq
    "R7 validation: n = 0 does not announce" 0 zeroRun.announceCount
  let zeroNoCarriersOk ← checkThat
    "R7 validation: n = 0 returns no carrier capability"
    "the route returned a carrier capability" (!zeroRun.returnedCarriers)
  let exceedAnnounce ← Std.Mutex.new (0 : Nat)
  let exceedRun ← LeanIn.Runtime.withCarrierLoop fun loop =>
    validationWithLoop executor loop 2 dummyHandler exceedAnnounce
  let exceedErrorOk ← checkExactError
    "R7 validation: n = 2 on a one-worker executor rejects with the exact named excess-worker error"
    (IO.userError exceedWorkersMessage) exceedRun.error?
  let exceedAnnounceOk ← checkEq
    "R7 validation: n = 2 on a one-worker executor does not announce"
    0 exceedRun.announceCount
  let exceedNoCarriersOk ← checkThat
    "R7 validation: n = 2 on a one-worker executor returns no carrier capability"
    "the route returned a carrier capability" (!exceedRun.returnedCarriers)
  let foreignAnnounce ← Std.Mutex.new (0 : Nat)
  let foreignRun ← LeanIn.Runtime.withCarrierLoop fun loop =>
    validationOnForeignThread executor loop 1 dummyHandler foreignAnnounce
  let foreignErrorOk ← checkExactError
    "R7 validation: calling on a thread owning no carrier loop rejects with the exact named loop error"
    (IO.userError noCarrierLoopMessage) foreignRun.error?
  let foreignAnnounceOk ← checkEq
    "R7 validation: calling on a thread owning no carrier loop does not announce"
    0 foreignRun.announceCount
  let foreignNoCarriersOk ← checkThat
    "R7 validation: calling on a thread owning no carrier loop returns no carrier capability"
    "the route returned a carrier capability" (!foreignRun.returnedCarriers)
  try executor.stop catch _error => pure ()
  let validResponse ← responseWithLength 200 r7Body
  let validHandler : HttpServerLeanin.BufferedHandler Unit :=
    fun () _request => pure validResponse
  let validRun ← withSingleQueuedRoute 1 1 validHandler
    (fun port => singleCloseResponseClient port r7Target)
  let validRouteOk ← checkRouteOkRecorded
    "R7 validation: the same-run valid n = 1 control route returns .ok ()"
    validRun.routeOutcome?
  let validTeardownOk ← checkCarrierTeardown
    "R7 validation: the valid n = 1 control route's carriers stop and join cleanly"
    validRun.carrierTeardown
  let validAnnounceOk ← checkEq
    "R7 validation: the valid n = 1 control route announces exactly once"
    1 validRun.announceCount
  let validFailuresOk ← checkNoFailures
    "R7 validation: no connection body failed on the valid n = 1 control route"
    validRun.failures
  let validClientOk ←
    match validRun.clientResult with
    | .error error => do
        reportFailure
          "R7 validation: the valid n = 1 control serves its fixed 200 response"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok wire =>
        checkWireResponse "R7 valid n = 1 control response" wire 200 expectedR7
  let idempotentOk ←
    match validRun.carriers? with
    | none => do
        reportFailure
          "R7 validation: the returned carriers stop and join idempotently"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let again : Except IO.Error Unit ← try
            LeanIn.Runtime.Carriers.stop carriers
            LeanIn.Runtime.Carriers.join carriers
            LeanIn.Runtime.Carriers.stop carriers
            LeanIn.Runtime.Carriers.join carriers
            pure (.ok ())
          catch error => pure (.error error)
        checkCarrierTeardown
          "R7 validation: the returned carriers stop and join idempotently" again
  pure (observedRouteOk && observedTeardownOk && observedAnnounceOk &&
    observedAnnouncedOk && observedFailuresOk && observedClientOk && observedCarriersOk &&
    controlRouteOk && controlTeardownOk && controlAnnounceOk && controlFailuresOk &&
    controlClientOk && controlObservationOk && zeroErrorOk && zeroAnnounceOk &&
    zeroNoCarriersOk && exceedErrorOk && exceedAnnounceOk && exceedNoCarriersOk &&
    foreignErrorOk && foreignAnnounceOk && foreignNoCarriersOk && validRouteOk &&
    validTeardownOk && validAnnounceOk && validFailuresOk && validClientOk && idempotentOk)

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def main : IO UInt32 := do
  let mut ok := true
  ok := (← runSafe "R1 single-acceptor-dedicated-pool-p2"
    runSingleAcceptorDedicatedPoolP2) && ok
  ok := (← runSafe "R2 queued-pool-distribution-p2" runQueuedPoolDistributionP2) && ok
  ok := (← runSafe "R3 buffered-handler-exchange-p2" runBufferedHandlerExchangeP2) && ok
  ok := (← runSafe "R4 refusal-paths-and-limits-p2" runRefusalPathsP2) && ok
  ok := (← runSafe "R5 containment-and-callback-error-p2"
    runContainmentAndCallbackErrorP2) && ok
  ok := (← runSafe "R6 n1-degenerate-single-pool-worker"
    runN1DegenerateSinglePoolWorker) && ok
  ok := (← runSafe "R7 controls-count-announce-observe-and-validation"
    runControlsCountAnnounceObserveAndValidation) && ok
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "H1 single-acceptor queued buffered contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 single-acceptor queued buffered contract: at least one assertion failed"
    pure 1

end H1SingleQueuedContract

def main : IO UInt32 := H1SingleQueuedContract.main
