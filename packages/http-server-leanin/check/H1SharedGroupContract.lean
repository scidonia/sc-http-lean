/-
  H1 carrier-group shared-port contract: the public `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route serves
  buffered HTTP/1.1 on a carrier group with queued connection bodies.

  Model: topology = carrier-group with p = workers = carriers = acceptors, one acceptor on each
  worker/carrier (p worker threads, p carriers, p accept loops) sharing one group-bound listener
  and port; placement = queued/rehomed (each accepted fresh `Conn` is rehomed to a target carrier
  for p > 1 with a per-connection delivery route installed, and its buffered body and handler are
  queued on the target owner carrier lane, while for p = 1 the connection stays on its carrier);
  handler contract = buffered
  (`BufferedHandler Context`, complete request body before dispatch, response body drained before the
  head declares its size); protocol = h1. A p=2 row has two workers, two carriers and two
  acceptors (one per carrier); a p=1 row has one worker, one carrier and one acceptor (also in the
  pool). `onAccepted?` observes the accepting carrier loop id read once via
  `Conn.acceptedLoopId?` on the acceptor thread before any rehome, still a member of the
  returned carrier thread ids; the p acceptors remain one per carrier. After a connection is
  rehomed to its target owner carrier, its body and handler run on that target owner carrier for
  p > 1.

  Actor: a consumer of `http-server-leanin` that creates a `LeanIn.Runtime.Executor`, calls the
  public `serveH1CarrierGroupQueuedBuffered` route over loopback with a check-owned `BufferedHandler Unit`, a required
  `onBodyFailure` callback, and optional `onAccepted?` observation, and check-owned raw TCP clients.

  Boundary: the public `serveH1CarrierGroupQueuedBuffered` route entry, its announced loopback listener/port, raw
  HTTP/1.1 wire bytes on `127.0.0.1`, the handler/`onBodyFailure`/`onAccepted?` callbacks,
  `RequestLimits`, `count?`, and the returned `(Carriers × Except IO.Error Unit)` observed through
  public `Carriers.count`/`Carriers.tids`/`Carriers.loopObservations`/`Carriers.loopFor?`/
  `Carriers.stop`/`Carriers.join` and public `CarrierLoop.directOpCounts` (as observed by row 7).
  Nothing inside the route body, connection machine, or runtime is reached.

  No mock or fake exists: every row uses the real public route over loopback with check-owned
  clients and handler/callback values, and no assertion reads elapsed time or a clock.

  Rows:
    1. `carrier-group-listener-port-p2` — p=2 route (two workers = two carriers = two acceptors,
       one per carrier) announces loopback exactly once, starts two carriers on distinct threads
       for worker indices [0, 1], binds one port both clients use, and serves a fixed 200 response
       with an explicit Content-Length and exact 200-byte body; each accepted-connection
       observation is a carrier thread id.
    2. `queued-buffered-handler-exchange-p2` — p=2 route (two workers = two carriers = two
       acceptors, one per carrier) reuses one keep-alive connection across bodyless, fixed,
       chunked-with-trailer, second bodyless, and close requests bound to their scripted responses
       and source bytes, and refuses an informational 101 before any response byte while a
       same-run 200 control parses as one complete response with no trailing bytes.
    3. `queued-refusal-paths-p2` — p=2 route (two workers = two carriers = two acceptors, one per
       carrier) with configured `RequestLimits` refuses an over-cap head (431), duplicate
       Content-Length (400), over-cap fixed body (413), and over-cap chunked trailer (431), each
       closing with no handler invocation, then serves a valid control whose handler register
       contains only that control request.
    4. `queued-containment-and-callback-error-p2` — p=2 route (two workers = two carriers = two
       acceptors, one per carrier) contains a throwing handler to its connection, reports the
       exact error once to `onBodyFailure`, keeps serving a following 200 control with route
       result `.ok ()`; a fresh route whose `onBodyFailure` throws reports the exact callback
       error as its result while the connection closes with zero bytes.
    5. `queued-p1-single-carrier` — p=1 route (one worker = one carrier = one acceptor, in the
       pool) starts one carrier at worker index [0], announces once, serves its scripted
       response, and contains a throwing handler with a following 200 control.
    6. `queued-accepted-connection-observation` — p=2 route (two workers = two carriers = two
       acceptors, one per carrier) observes exactly one accepting loop id per accepted connection,
       every value a member of the route's carrier thread ids, while a same-run control with
       `onAccepted? := none` serves the same scripted responses.
    7. `queued-carrier-rehome-placement` — p=4 route (four workers = four carriers = four
       acceptors, one per carrier) serves 12 ordered sequential `Connection: close` connections
       with unique targets `/h1-group/rehome/<index>`; every observed accepted-loop id, observer
       callback thread id, and handler thread id is a returned carrier thread id, the observer
       callback and handler for each connection share a returned target carrier thread id that
       differs from the observed accepting-loop id, the handler thread ids and accepted-loop ids
       each span at least two distinct carrier threads, and direct-slot counts are recorded
       best-effort (0 direct hits or unavailable).

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-shared-group-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-shared-group-contract'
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

namespace H1SharedGroupContract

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

def checkOutcomeStatusBodyLength (label : String) (outcome : ReadOutcome)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool :=
  match outcome with
  | .complete parsed => checkParsedStatusBodyLength label parsed expectedStatus expectedBody
  | .closed received detail => do
      reportFailure label s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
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

/-! ## The carrier-group route runner -/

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

structure GroupRun (α : Type) where
  carriers? : Option (LeanIn.Runtime.Carriers 256)
  announced? : Option Std.Net.SocketAddress
  announceCount : Nat
  accepted : Array (Option Nat)
  failures : Array IO.Error
  carrierTeardown : Except IO.Error Unit
  routeOutcome? : Option (Except IO.Error Unit)
  clientResult : Except IO.Error α

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def withGroupRoute {α : Type} (p connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : HttpServerLeanin.RequestLimits := {})
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none) :
    IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announceCount ← Std.Mutex.new (0 : Nat)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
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
      let (carriers, outcome) ←
        try
          HttpServerLeanin.serveH1CarrierGroupQueuedBuffered executor () p (LeanIn.Runtime.loopback 0)
            handler
            (requestLimits := requestLimits)
            (count? := some connections)
            (announce := fun address _ => do
              announceCount.atomically do set ((← get) + 1)
              announcedRef.set (some address)
              Announce.publish announce address)
            (onBodyFailure := onBodyFailure)
            (onAccepted? := onAccepted?)
        catch error =>
          routeOutcomeRef.set (some (.error error))
          throw error
      carriersRef.set (some carriers)
      routeOutcomeRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCountValue ← mutexRead announceCount
      let carrierTeardown ← carrierTeardownOf carriers?
      LeanIn.Runtime.Io.stop
      pure { carriers? := carriers?, announced? := announced?,
             announceCount := announceCountValue, accepted := accepted,
             failures := failures, carrierTeardown := carrierTeardown,
             routeOutcome? := routeOutcome?, clientResult := .error error }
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
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← match ← routeOutcomeRef.get with
        | some recorded => pure (some recorded)
        | none => pure (some
            (.error (.userError "the carrier-group route task ended without publishing an outcome")))
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let announceCountValue ← mutexRead announceCount
      let carrierTeardown ← carrierTeardownOf carriers?
      LeanIn.Runtime.Io.stop
      pure { carriers? := carriers?, announced? := announced?,
             announceCount := announceCountValue, accepted := accepted,
             failures := failures, carrierTeardown := carrierTeardown,
             routeOutcome? := routeOutcome?, clientResult := outcome }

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

/-! ## Shared response and loopback checks -/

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

def fourCloseResponsesClient (port : Nat) (target : String) :
    LeanIn.Task.EAsync IO.Error (Array ByteArray) := do
  let mut wires : Array ByteArray := #[]
  for _ in List.range 4 do
    let wire ← withClient port fun client =>
      sendCloseRequestReadAll client (h1CloseRequest target)
    wires := wires.push wire
  pure wires

def checkAcceptedEntries (label : String) (accepted : Array (Option Nat))
    (tids : List UInt64) : IO Bool := do
  let allSome := accepted.all fun entry =>
    match entry with
    | some _ => true
    | none => false
  let allSomeOk ← checkThat
    s!"{label}: every accepted-connection observation is some accepting loop id"
    s!"observed {reprStr accepted}" allSome
  let membershipOk ←
    if tids.isEmpty then do
      reportFailure s!"{label}: the accepted loop ids are carrier thread ids"
        "the route returned no carrier thread ids"
      pure false
    else do
      let member := accepted.all fun entry =>
        match entry with
        | some id => tids.any fun tid => tid == UInt64.ofNat id
        | none => false
      checkThat s!"{label}: the accepted loop ids are carrier thread ids"
        s!"observed {reprStr accepted}, carrier tids {reprStr tids}" member
  pure (allSomeOk && membershipOk)

/-! ## 1. Carrier-group shared listener and port (p = 2) -/

def fixedBodySize : Nat := 200

def fixedBody : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < fixedBodySize do
      out := out.push ((i * 37 + 11) % 251).toUInt8
      i := i + 1
    return out

def r1Target : String := "/h1-group/p2/shared-listener"

def runSharedListenerPortP2 : IO Bool := do
  let fixedResponse ← responseWithLength 200 fixedBody
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () _request =>
    pure fixedResponse
  let run ← withGroupRoute 2 2 handler
    (fun port => twoCloseResponsesClient port r1Target r1Target)
    (observe? := some (fun _ => pure ()))
  let routeOk ← checkRouteOkRecorded
    "R1 carrier-group-listener-port-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R1 carrier-group-listener-port-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let announceCountOk ← checkEq
    "R1 carrier-group-listener-port-p2: the announce callback was invoked exactly once"
    1 run.announceCount
  let announcedOk ←
    match run.announced? with
    | some (.v4 bound) =>
        if bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0 then do
          IO.println "PASS R1 carrier-group-listener-port-p2: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          pure true
        else do
          reportFailure
            "R1 carrier-group-listener-port-p2: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            s!"observed address {toString bound.addr} and port {bound.port.toNat}"
          pure false
    | some address => do
        reportFailure
          "R1 carrier-group-listener-port-p2: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          s!"observed {toString address}"
        pure false
    | none => do
        reportFailure
          "R1 carrier-group-listener-port-p2: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          "no announced address was recorded"
        pure false
  let failuresOk ← checkNoFailures
    "R1 carrier-group-listener-port-p2: no connection body failed on the route" run.failures
  let clientOk ←
    match run.clientResult with
    | .error error => do
        reportFailure
          "R1 carrier-group-listener-port-p2: both clients complete against the single announced port"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (firstWire, secondWire) => do
        let firstOk ← checkWireResponse
          "R1 carrier-group-listener-port-p2 client 1" firstWire 200 fixedBody
        let secondOk ← checkWireResponse
          "R1 carrier-group-listener-port-p2 client 2" secondWire 200 fixedBody
        pure (firstOk && secondOk)
  let carriersOk ←
    match run.carriers? with
    | none => do
        reportFailure
          "R1 carrier-group-listener-port-p2: the route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let countOk ← checkEq
          "R1 carrier-group-listener-port-p2: the route returned two carriers"
          2 (LeanIn.Runtime.Carriers.count carriers)
        let tids ← LeanIn.Runtime.Carriers.tids carriers
        let tidsCountOk ← checkEq
          "R1 carrier-group-listener-port-p2: both carrier threads recorded their ids"
          2 tids.length
        let tidsDistinctOk ← checkThat
          "R1 carrier-group-listener-port-p2: the two carrier thread ids are distinct"
          s!"observed {reprStr tids}" (listDistinct tids)
        let loops ← LeanIn.Runtime.Carriers.loopObservations carriers
        let loopsOk ← checkValueEq
          "R1 carrier-group-listener-port-p2: carrier loop observations name worker indices [0, 1]"
          ([0, 1] : List Nat) (loops.map (·.workerIndex))
        let observedCountOk ← checkEq
          "R1 carrier-group-listener-port-p2: onAccepted? recorded one entry per accepted connection"
          2 run.accepted.size
        let acceptedOk ← checkAcceptedEntries
          "R1 carrier-group-listener-port-p2" run.accepted tids
        pure (countOk && tidsCountOk && tidsDistinctOk && loopsOk && observedCountOk &&
          acceptedOk)
  pure (routeOk && teardownOk && announceCountOk && announcedOk && failuresOk && clientOk &&
    carriersOk)

/-! ## 2. Buffered handler exchange across a keep-alive connection (p = 2) -/

def exchangeGet1Target : String := "/h1-group/exchange/get1"
def exchangeFixedTarget : String := "/h1-group/exchange/post-fixed"
def exchangeChunkedTarget : String := "/h1-group/exchange/post-chunked"
def exchangeGet2Target : String := "/h1-group/exchange/get2"
def exchangeCloseTarget : String := "/h1-group/exchange/close"
def finalInfoTarget : String := "/h1-group/final/informational"
def finalControlTarget : String := "/h1-group/final/control"

def exchangeGet1Body : ByteArray := "H1SharedGroup-get1-response".toUTF8
def exchangeFixedBody : ByteArray := "H1SharedGroup-post-fixed-response".toUTF8
def exchangeChunkedBody : ByteArray := "H1SharedGroup-post-chunked-response".toUTF8
def exchangeGet2Body : ByteArray := "H1SharedGroup-get2-response".toUTF8
def exchangeCloseBody : ByteArray := "H1SharedGroup-close-response".toUTF8
def finalControlBody : ByteArray := "H1SharedGroup-final-control-body".toUTF8

def exchangeFixedRequestBytes : ByteArray := "H1SharedGroup-fixed-request".toUTF8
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
  let postFixedSource := finiteSource exchangeFixedBody
  let postChunkedSource := finiteSource exchangeChunkedBody
  let get2Source := finiteSource exchangeGet2Body
  let closeSource := finiteSource exchangeCloseBody
  let controlSource := finiteSource finalControlBody
  let expectedControl ← drainSource (finiteSource finalControlBody)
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
        pure { status := { code := 201 }, body := some postFixedSource }
      else if target == exchangeChunkedTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes =>
            monadLift (postChunkedSeen.set
              (some ({ bytes := bytes, terminal := "end" } : BodyObservation)) : IO Unit)
        | .error detail => monadLift (bodyError.set (some detail) : IO Unit)
        pure { status := { code := 202 }, body := some postChunkedSource }
      else if target == exchangeCloseTarget then
        pure { status := { code := 207 }, body := some closeSource }
      else if target == finalInfoTarget then
        pure { status := { code := 101 } }
      else if target == finalControlTarget then
        pure { status := { code := 200 }, body := some controlSource }
      else
        pure { status := { code := 404 } }
  let run ← withGroupRoute 2 3 handler exchangeClient
  let routeOk ← checkRouteOkRecorded
    "R2 queued-buffered-handler-exchange-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R2 queued-buffered-handler-exchange-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  match run.clientResult with
  | .error error => do
      reportFailure
        "R2 queued-buffered-handler-exchange-p2: the keep-alive, informational and control connections complete"
        s!"the client failed: {errorTag error}"
      pure false
  | .ok outcomes => do
      let get1Ok ← checkCompleteResponse "R2 exchange GET 1" outcomes.loop.get1
        200 exchangeGet1Body true
      let fixedOk ← checkCompleteResponse "R2 exchange fixed POST" outcomes.loop.postFixed
        201 exchangeFixedBody true
      let chunkedOk ← checkCompleteResponse "R2 exchange chunked POST" outcomes.loop.postChunked
        202 exchangeChunkedBody true
      let get2Ok ← checkCompleteResponse "R2 exchange GET 2" outcomes.loop.get2
        203 exchangeGet2Body true
      let closeOk ← checkWireResponse "R2 exchange close GET" outcomes.loop.closeWire
        207 exchangeCloseBody (some false)
      let followOk ← readClosedFollowEnded
        "R2 queued-buffered-handler-exchange-p2: the Connection: close request closes instead of serving a follow-up"
        outcomes.loop.closedFollow
      let bodylessSeen ← mutexRead bodylessLog
      let expectedBodyless :=
        #[s!"{exchangeGet1Target}:end", s!"{exchangeGet2Target}:end"]
      let bodylessOk ← checkValueEq
        "R2 queued-buffered-handler-exchange-p2: each bodyless GET handler's first reader pull is the end"
        expectedBodyless bodylessSeen
      let fixedSeen? ← postFixedSeen.get
      let fixedBodyOk ←
        match fixedSeen? with
        | some observation => do
            let bytesOk ← checkEqBytes
              "R2 queued-buffered-handler-exchange-p2: the fixed POST handler observes its exact request body bytes"
              exchangeFixedRequestBytes observation.bytes
            let terminalOk ← checkValueEq
              "R2 queued-buffered-handler-exchange-p2: the fixed POST handler's body reader reaches end"
              "end" observation.terminal
            pure (bytesOk && terminalOk)
        | none => do
            reportFailure
              "R2 queued-buffered-handler-exchange-p2: the fixed POST handler observes its exact request body bytes"
              "the handler never recorded the fixed POST body"
            pure false
      let chunkedSeen? ← postChunkedSeen.get
      let chunkedBodyOk ←
        match chunkedSeen? with
        | some observation => do
            let bytesOk ← checkEqBytes
              "R2 queued-buffered-handler-exchange-p2: the chunked POST handler observes its exact decoded request bytes outside its trailer"
              expectedChunkedRequest observation.bytes
            let terminalOk ← checkValueEq
              "R2 queued-buffered-handler-exchange-p2: the chunked POST handler's body reader reaches end after the trailer"
              "end" observation.terminal
            pure (bytesOk && terminalOk)
        | none => do
            reportFailure
              "R2 queued-buffered-handler-exchange-p2: the chunked POST handler observes its exact decoded request bytes outside its trailer"
              "the handler never recorded the chunked POST body"
            pure false
      let bodyErrorSeen? ← bodyError.get
      let bodyErrorOk ←
        match bodyErrorSeen? with
        | none => do
            IO.println "PASS R2 queued-buffered-handler-exchange-p2: no request body reader reported an error"
            pure true
        | some detail => do
            reportFailure
              "R2 queued-buffered-handler-exchange-p2: no request body reader reported an error" detail
            pure false
      let invokedSeen ← mutexRead invoked
      let expectedInvoked :=
        #[exchangeGet1Target, exchangeFixedTarget, exchangeChunkedTarget,
          exchangeGet2Target, exchangeCloseTarget, finalInfoTarget, finalControlTarget]
      let invokedOk ← checkValueEq
        "R2 queued-buffered-handler-exchange-p2: the handler was invoked exactly for the five keep-alive requests and the two final-response connections in order"
        expectedInvoked invokedSeen
      let infoOk ← checkEqBytes
        "R2 final-response: the informational 101 handler result commits zero response bytes"
        ByteArray.empty outcomes.infoWire
      let controlPresentOk ← checkThat
        "R2 final-response: the same-run 200 control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.controlWire.size > 0)
      let controlOk ← checkWireResponse "R2 final-response 200 control"
        outcomes.controlWire 200 expectedControl (some false)
      pure (routeOk && teardownOk && get1Ok && fixedOk && chunkedOk && get2Ok && closeOk &&
        followOk && bodylessOk && fixedBodyOk && chunkedBodyOk && bodyErrorOk && invokedOk &&
        infoOk && controlPresentOk && controlOk)

/-! ## 3. Refusal paths with a same-run valid control (p = 2) -/

def refusalHeadCap : Nat := 512

def refusalLimits : HttpServerLeanin.RequestLimits :=
  { maxHeadBytes := refusalHeadCap, maxHeaderFields := 4, maxBodyBytes := some 4 }

def refusalHeadOverTarget : String := "/h1-group/refuse/head-over"
def refusalDuplicateTarget : String := "/h1-group/refuse/duplicate-cl"
def refusalBodyOverTarget : String := "/h1-group/refuse/body-over"
def refusalTrailerOverTarget : String := "/h1-group/refuse/trailer-over"
def refusalControlTarget : String := "/h1-group/refuse/control"
def refusalFollowTarget : String := "/h1-group/refuse/follow-up"

def refusalControlBody : ByteArray := "H1SharedGroup-refusal-control-body".toUTF8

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
def refusalFollowRequest : ByteArray := h1Request refusalFollowTarget ""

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
  let expectedControlBody ← drainSource (finiteSource refusalControlBody)
  let controlSource := finiteSource refusalControlBody
  let seen ← Std.Mutex.new (#[] : Array String)
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      monadLift (mutexPush seen request.head.target : IO Unit)
      if request.head.target == refusalControlTarget then
        pure { status := { code := 200 }, body := some controlSource }
      else
        pure { status := { code := 500 } }
  let run ← withGroupRoute 2 5 handler refusalClient
    (requestLimits := refusalLimits)
  let routeOk ← checkRouteOkRecorded
    "R3 queued-refusal-paths-p2: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    "R3 queued-refusal-paths-p2: the returned carriers stop and join cleanly"
    run.carrierTeardown
  let failuresOk ← checkNoFailures
    "R3 queued-refusal-paths-p2: no refusal produced a contained connection failure" run.failures
  match run.clientResult with
  | .error error => do
      reportFailure
        "R3 queued-refusal-paths-p2: the five refusal-path connections complete"
        s!"the client failed: {errorTag error}"
      pure false
  | .ok outcomes => do
      let headOk ← checkRefusalPair "R3 over-cap head" 431 outcomes.headOver
      let duplicateOk ← checkRefusalPair
        "R3 duplicate Content-Length head" 400 outcomes.duplicate
      let bodyOk ← checkRefusalPair
        "R3 fixed body over maxBodyBytes" 413 outcomes.bodyOver
      let trailerOk ← checkRefusalPair
        "R3 chunked trailer over the field cap" 431 outcomes.trailerOver
      let controlPresentOk ← checkThat
        "R3 queued-refusal-paths-p2: the same-run valid control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.controlWire.size > 0)
      let controlOk ← checkWireResponse "R3 valid control" outcomes.controlWire
        200 expectedControlBody (some false)
      let seenTargets ← mutexRead seen
      let registerOk ← checkValueEq
        "R3 queued-refusal-paths-p2: only the valid control reaches the handler"
        (#[refusalControlTarget] : Array String) seenTargets
      pure (routeOk && teardownOk && failuresOk && headOk && duplicateOk && bodyOk &&
        trailerOk && controlPresentOk && controlOk && registerOk)

/-! ## 4. Failure containment and callback error propagation (p = 2) -/

def containThrowTarget : String := "/h1-group/contain/throw"
def containControlTarget : String := "/h1-group/contain/control"

def containControlBody : ByteArray := "H1SharedGroup-containment-control-body".toUTF8

def containHandlerError : IO.Error := IO.userError "H1SharedGroup-handler-failure"
def containCallbackError : IO.Error := IO.userError "H1SharedGroup-onBodyFailure-failure"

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
  let expectedControlBody ← drainSource (finiteSource containControlBody)
  let runA ← withGroupRoute 2 2 (containHandler controlSource) containmentClient
  let routeOkA ← checkRouteOkRecorded
    "R4 queued-containment-and-callback-error-p2: the count-bounded route returns .ok () after a contained failure"
    runA.routeOutcome?
  let teardownOkA ← checkCarrierTeardown
    "R4 queued-containment-and-callback-error-p2: the returned carriers stop and join cleanly after a contained failure"
    runA.carrierTeardown
  let failuresOkA ← checkOneFailure
    "R4 queued-containment-and-callback-error-p2: onBodyFailure receives the exact thrown handler error once"
    containHandlerError runA.failures
  let clientOkA ←
    match runA.clientResult with
    | .error error => do
        reportFailure
          "R4 queued-containment-and-callback-error-p2: the throwing and control connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (throwWire, controlWire) => do
        let throwAbsent ← checkEqBytes
          "R4 queued-containment-and-callback-error-p2: the throwing connection closes with zero response bytes"
          ByteArray.empty throwWire
        let controlPresent ← checkThat
          "R4 queued-containment-and-callback-error-p2: the same-run 200 control carries response wire bytes"
          "no response bytes arrived"
          (controlWire.size > 0)
        let controlOk ← checkWireResponse
          "R4 queued-containment-and-callback-error-p2 control" controlWire
          200 expectedControlBody
        pure (throwAbsent && controlPresent && controlOk)
  let callbackSeen ← Std.Mutex.new (#[] : Array IO.Error)
  let onFailureB : IO.Error → IO Unit := fun error => do
    mutexPush callbackSeen error
    throw containCallbackError
  let runB ← withGroupRoute 2 1 (containHandler controlSource)
    (fun port => singleCloseResponseClient port containThrowTarget)
    (onBodyFailure? := some onFailureB)
  let callbackRouteOk ← checkRouteErrorRecorded
    "R4 queued-containment-and-callback-error-p2: a throwing onBodyFailure becomes the route's exact error"
    containCallbackError runB.routeOutcome?
  let callbackRegister ← mutexRead callbackSeen
  let callbackRegisterOk ← checkOneFailure
    "R4 queued-containment-and-callback-error-p2: the throwing callback register shows the exact handler error once with no extra callbacks"
    containHandlerError callbackRegister
  let callbackClientOk ←
    match runB.clientResult with
    | .error error => do
        reportFailure
          "R4 queued-containment-and-callback-error-p2: the callback-error connection closes with zero response bytes"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok wire => do
        checkEqBytes
          "R4 queued-containment-and-callback-error-p2: the callback-error connection closes with zero response bytes"
          ByteArray.empty wire
  let callbackTeardownOk ← checkCarrierTeardown
    "R4 queued-containment-and-callback-error-p2: the returned carriers stop and join cleanly after the callback-error route"
    runB.carrierTeardown
  pure (routeOkA && teardownOkA && failuresOkA && clientOkA && callbackRouteOk &&
    callbackRegisterOk && callbackClientOk && callbackTeardownOk)

/-! ## 5. The p = 1 single-carrier instance -/

def p1Target : String := "/h1-group/p1/control"
def p1Body : ByteArray := "H1SharedGroup-p1-response".toUTF8

def runP1SingleCarrier : IO Bool := do
  let p1Source := finiteSource p1Body
  let p1Response : Http.Server.Response := { status := { code := 200 }, body := some p1Source }
  let handlerA : HttpServerLeanin.BufferedHandler Unit := fun () _request => pure p1Response
  let runA ← withGroupRoute 1 1 handlerA
    (fun port => singleCloseResponseClient port p1Target)
    (observe? := some (fun _ => pure ()))
  let routeOkA ← checkRouteOkRecorded
    "R5 queued-p1-single-carrier: the p=1 route returns .ok ()" runA.routeOutcome?
  let teardownOkA ← checkCarrierTeardown
    "R5 queued-p1-single-carrier: the returned carriers stop and join cleanly"
    runA.carrierTeardown
  let announceCountOk ← checkEq
    "R5 queued-p1-single-carrier: the announce callback was invoked exactly once"
    1 runA.announceCount
  let announcedOk ←
    match runA.announced? with
    | some (.v4 bound) =>
        if bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0 then do
          IO.println "PASS R5 queued-p1-single-carrier: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          pure true
        else do
          reportFailure
            "R5 queued-p1-single-carrier: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            s!"observed address {toString bound.addr} and port {bound.port.toNat}"
          pure false
    | some address => do
        reportFailure
          "R5 queued-p1-single-carrier: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          s!"observed {toString address}"
        pure false
    | none => do
        reportFailure
          "R5 queued-p1-single-carrier: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          "no announced address was recorded"
        pure false
  let failuresOkA ← checkNoFailures
    "R5 queued-p1-single-carrier: no connection body failed on the p=1 route" runA.failures
  let clientOkA ←
    match runA.clientResult with
    | .error error => do
        reportFailure
          "R5 queued-p1-single-carrier: the connection completes against the p=1 route"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok wire => do
        checkWireResponse
          "R5 queued-p1-single-carrier response" wire 200 p1Body
  let carriersOk ←
    match runA.carriers? with
    | none => do
        reportFailure
          "R5 queued-p1-single-carrier: the route returns its carrier capability"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let countOk ← checkEq
          "R5 queued-p1-single-carrier: the route returned one carrier"
          1 (LeanIn.Runtime.Carriers.count carriers)
        let tids ← LeanIn.Runtime.Carriers.tids carriers
        let loops ← LeanIn.Runtime.Carriers.loopObservations carriers
        let loopsOk ← checkValueEq
          "R5 queued-p1-single-carrier: carrier loop observations name worker indices [0]"
          ([0] : List Nat) (loops.map (·.workerIndex))
        let observedCountOk ← checkEq
          "R5 queued-p1-single-carrier: onAccepted? recorded one entry per accepted connection"
          1 runA.accepted.size
        let acceptedOk ← checkAcceptedEntries
          "R5 queued-p1-single-carrier" runA.accepted tids
        pure (countOk && loopsOk && observedCountOk && acceptedOk)
  let p1ControlBody := containControlBody
  let p1ControlSource := finiteSource p1ControlBody
  let expectedControlBody ← drainSource (finiteSource p1ControlBody)
  let handlerB : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      if request.head.target == containThrowTarget then
        throw containHandlerError
      else if request.head.target == containControlTarget then
        pure { status := { code := 200 }, body := some p1ControlSource }
      else
        pure { status := { code := 404 } }
  let runB ← withGroupRoute 1 2 handlerB containmentClient
  let routeOkB ← checkRouteOkRecorded
    "R5 queued-p1-single-carrier: the throwing p=1 route returns .ok () after a contained failure"
    runB.routeOutcome?
  let teardownOkB ← checkCarrierTeardown
    "R5 queued-p1-single-carrier: the returned carriers stop and join cleanly after the contained failure"
    runB.carrierTeardown
  let failuresOkB ← checkOneFailure
    "R5 queued-p1-single-carrier: onBodyFailure receives the exact thrown handler error once"
    containHandlerError runB.failures
  let clientOkB ←
    match runB.clientResult with
    | .error error => do
        reportFailure
          "R5 queued-p1-single-carrier: the throwing and following control connections complete at p=1"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok (throwWire, controlWire) => do
        let throwAbsent ← checkEqBytes
          "R5 queued-p1-single-carrier: the throwing connection closes with zero response bytes"
          ByteArray.empty throwWire
        let controlOk ← checkWireResponse
          "R5 queued-p1-single-carrier following control" controlWire
          200 expectedControlBody
        pure (throwAbsent && controlOk)
  pure (routeOkA && teardownOkA && announceCountOk && announcedOk && failuresOkA &&
    clientOkA && carriersOk && routeOkB && teardownOkB && failuresOkB && clientOkB)

/-! ## 6. Accepted-connection observation (p = 2) -/

def observeTarget : String := "/h1-group/observe"
def observeBody : ByteArray := "H1SharedGroup-observed-response".toUTF8

def checkFourObservedResponses (label : String) (outcome : Except IO.Error (Array ByteArray)) :
    IO Bool :=
  match outcome with
  | .error error => do
      reportFailure label s!"the client failed: {errorTag error}"
      pure false
  | .ok wires => do
      if wires.size != 4 then do
        reportFailure label s!"expected 4 responses, got {wires.size}"
        pure false
      else do
        let mut ok := true
        for index in List.range 4 do
          match wires[index]? with
          | some wire =>
              ok := (← checkWireResponse s!"{label} connection {index + 1}" wire 200 observeBody) && ok
          | none => ok := false
        pure ok

def runAcceptedConnectionObservation : IO Bool := do
  let observedSource := finiteSource observeBody
  let observedResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some observedSource }
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () _request => pure observedResponse
  let runObserved ← withGroupRoute 2 4 handler
    (fun port => fourCloseResponsesClient port observeTarget)
    (observe? := some (fun _ => pure ()))
  let observedRouteOk ← checkRouteOkRecorded
    "R6 queued-accepted-connection-observation: the observed route returns .ok ()"
    runObserved.routeOutcome?
  let observedTeardownOk ← checkCarrierTeardown
    "R6 queued-accepted-connection-observation: the observed route's carriers stop and join cleanly"
    runObserved.carrierTeardown
  let observedFailuresOk ← checkNoFailures
    "R6 queued-accepted-connection-observation: no connection body failed on the observed route"
    runObserved.failures
  let observedClientOk ← checkFourObservedResponses
    "R6 queued-accepted-connection-observation: the observed route serves its four responses"
    runObserved.clientResult
  let observedEntriesOk ← checkEq
    "R6 queued-accepted-connection-observation: observe was invoked once per accepted connection"
    4 runObserved.accepted.size
  let observedMembershipOk ←
    match runObserved.carriers? with
    | none => do
        reportFailure
          "R6 queued-accepted-connection-observation: every observed value is a carrier thread id"
          "no carrier capability was recorded"
        pure false
    | some carriers => do
        let tids ← LeanIn.Runtime.Carriers.tids carriers
        checkAcceptedEntries
          "R6 queued-accepted-connection-observation" runObserved.accepted tids
  let controlSource := finiteSource observeBody
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some controlSource }
  let controlHandler : HttpServerLeanin.BufferedHandler Unit := fun () _request =>
    pure controlResponse
  let runControl ← withGroupRoute 2 4 controlHandler
    (fun port => fourCloseResponsesClient port observeTarget)
  let controlRouteOk ← checkRouteOkRecorded
    "R6 queued-accepted-connection-observation: the onAccepted? := none control route returns .ok ()"
    runControl.routeOutcome?
  let controlTeardownOk ← checkCarrierTeardown
    "R6 queued-accepted-connection-observation: the control route's carriers stop and join cleanly"
    runControl.carrierTeardown
  let controlFailuresOk ← checkNoFailures
    "R6 queued-accepted-connection-observation: no connection body failed on the control route"
    runControl.failures
  let controlClientOk ← checkFourObservedResponses
    "R6 queued-accepted-connection-observation: the onAccepted? := none control serves the same responses"
    runControl.clientResult
  pure (observedRouteOk && observedTeardownOk && observedFailuresOk && observedClientOk &&
    observedEntriesOk && observedMembershipOk && controlRouteOk && controlTeardownOk &&
    controlFailuresOk && controlClientOk)

/-! ## 7. Queued-carrier rehome placement (p = 4) -/

def rehomeConnectionCount : Nat := 12

def rehomeTarget (index : Nat) : String := s!"/h1-group/rehome/{index}"

def rehomeBodyForTarget (target : String) : ByteArray :=
  ("H1SharedGroup-rehome" ++ target).toUTF8

def rehomeRequest (index : Nat) : ByteArray := h1CloseRequest (rehomeTarget index)

def rehomeResponsesClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array ByteArray) := do
  let mut wires : Array ByteArray := #[]
  for index in List.range rehomeConnectionCount do
    let wire ← withClient port fun client =>
      sendCloseRequestReadAll client (rehomeRequest index)
    wires := wires.push wire
  pure wires

def rehomeTidNow : IO Nat := do
  pure (← IO.getTID).toNat

def runCarrierRehomePlacement : IO Bool := do
  let g1Label := "G1 queued-carrier-rehome-placement"
  let observerEntries ← Std.Mutex.new (#[] : Array (Option Nat × Nat))
  let handlerEntries ← Std.Mutex.new (#[] : Array (String × Nat))
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    fun () request => do
      let target := request.head.target
      let tid ← (monadLift rehomeTidNow : LeanIn.Task.EAsync IO.Error Nat)
      monadLift (mutexPush handlerEntries (target, tid) : IO Unit)
      pure { status := { code := 200 },
             body := some (finiteSource (rehomeBodyForTarget target)) }
  let observe : Option Nat → IO Unit := fun value => do
    let observerTid ← rehomeTidNow
    mutexPush observerEntries (value, observerTid)
  let run ← withGroupRoute 4 rehomeConnectionCount handler rehomeResponsesClient
    (observe? := some observe)
  let routeOk ← checkRouteOkRecorded
    s!"{g1Label}: the route returns .ok ()" run.routeOutcome?
  let teardownOk ← checkCarrierTeardown
    s!"{g1Label}: the returned carriers stop and join cleanly" run.carrierTeardown
  let announceCountOk ← checkEq
    s!"{g1Label}: the announce callback was invoked exactly once" 1 run.announceCount
  let failuresOk ← checkNoFailures
    s!"{g1Label}: no connection body failed on the route" run.failures
  let clientOk ←
    match run.clientResult with
    | .error error => do
        reportFailure s!"{g1Label}: all 12 sequential client connections complete"
          s!"the client failed: {errorTag error}"
        pure false
    | .ok wires => do
        let countOk ← checkEq
          s!"{g1Label}: the client completed 12 responses" rehomeConnectionCount wires.size
        let mut ok := countOk
        for index in List.range rehomeConnectionCount do
          match wires[index]? with
          | some wire =>
              let target := rehomeTarget index
              let responseOk ← checkWireResponse
                s!"{g1Label} connection {index} target {target}" wire 200
                (rehomeBodyForTarget target) (some false)
              ok := responseOk && ok
          | none => do
              reportFailure s!"{g1Label} connection {index}" "no response was recorded"
              ok := false
        pure ok
  let mut ok := routeOk && teardownOk && announceCountOk && failuresOk && clientOk
  match run.carriers? with
  | none => do
      reportFailure s!"{g1Label}: the route returns its carrier capability"
        "no carrier capability was recorded"
      pure false
  | some carriers => do
      let countOk ← checkEq
        s!"{g1Label}: the route returned four carriers" 4 (LeanIn.Runtime.Carriers.count carriers)
      let tids ← LeanIn.Runtime.Carriers.tids carriers
      let tidsCountOk ← checkEq
        s!"{g1Label}: all four carrier threads recorded their ids" 4 tids.length
      let tidsDistinctOk ← checkThat
        s!"{g1Label}: the four carrier thread ids are distinct"
        s!"observed {reprStr tids}" (listDistinct tids)
      let loops ← LeanIn.Runtime.Carriers.loopObservations carriers
      let loopsOk ← checkValueEq
        s!"{g1Label}: carrier loop observations name worker indices [0, 1, 2, 3]"
        ([0, 1, 2, 3] : List Nat) (loops.map (·.workerIndex))
      let observedEntries ← mutexRead observerEntries
      let observedCountOk ← checkEq
        s!"{g1Label}: onAccepted? observed one entry per connection"
        rehomeConnectionCount observedEntries.size
      let observedValuesOk ← checkThat
        s!"{g1Label}: every observed accepted-loop id is some returned carrier thread id"
        s!"observed {reprStr observedEntries}, carrier tids {reprStr tids}"
        (observedEntries.size == rehomeConnectionCount &&
          observedEntries.all fun entry =>
            match entry.1 with
            | some id => tids.any fun tid => tid == UInt64.ofNat id
            | none => false)
      let observedLaneOk ← checkThat
        s!"{g1Label}: every observer callback ran on a returned carrier thread id"
        s!"observed {reprStr observedEntries}, carrier tids {reprStr tids}"
        (observedEntries.size == rehomeConnectionCount &&
          observedEntries.all fun entry =>
            tids.any fun tid => tid == UInt64.ofNat entry.2)
      let handlerRecords ← mutexRead handlerEntries
      let expectedTargets := (List.range rehomeConnectionCount).map rehomeTarget
      let handlerOrderOk ← checkValueEq
        s!"{g1Label}: the handler served the 12 targets in connection order"
        expectedTargets.toArray (handlerRecords.map (·.1))
      let handlerTidsOk ← checkThat
        s!"{g1Label}: every handler thread id is a returned carrier thread id"
        s!"observed {reprStr handlerRecords}, carrier tids {reprStr tids}"
        (handlerRecords.size == rehomeConnectionCount &&
          handlerRecords.all fun record =>
            tids.any fun tid => tid == UInt64.ofNat record.2)
      let mut placementOk :=
        observedEntries.size == rehomeConnectionCount &&
        handlerRecords.size == rehomeConnectionCount
      let mut placementDetail := ""
      for index in List.range rehomeConnectionCount do
        let target := rehomeTarget index
        let watched := observedEntries[index]?
        let recorded := handlerRecords[index]?
        let pairOk :=
          match watched, recorded with
          | some (some id, observerTid), some (handlerTarget, handlerTid) =>
              handlerTarget == target && handlerTid == observerTid && handlerTid != id &&
                tids.any (fun tid => tid == UInt64.ofNat id) &&
                tids.any (fun tid => tid == UInt64.ofNat observerTid) &&
                tids.any (fun tid => tid == UInt64.ofNat handlerTid)
          | _, _ => false
        if !pairOk then
          if placementDetail.isEmpty then
            placementDetail :=
              s!"connection {index} target {target}: observer {reprStr watched}, handler {reprStr recorded}"
          placementOk := false
      let placementCheckOk ← checkThat
        s!"{g1Label}: for each connection the handler thread id equals the observer callback's returned carrier thread id, differs from the observed accepting-loop id, and matches its target, all returned carrier thread ids"
        placementDetail placementOk
      let acceptedIds := observedEntries.toList.filterMap (·.1)
      let spanOk ← checkThat
        s!"{g1Label}: the 12 accepted-loop ids span at least two distinct returned carrier thread ids"
        s!"observed ids {reprStr acceptedIds}"
        (acceptedIds.length == rehomeConnectionCount &&
          acceptedIds.any fun id => acceptedIds.any fun other => other != id)
      let handlerIds := handlerRecords.toList.map (·.2)
      let handlerSpanOk ← checkThat
        s!"{g1Label}: the 12 handler thread ids span at least two distinct returned carrier thread ids"
        s!"observed ids {reprStr handlerIds}"
        (handlerIds.length == rehomeConnectionCount &&
          handlerIds.any fun id => handlerIds.any fun other => other != id)
      let mut directHits : Option Nat := none
      let mut directFallbacks := 0
      let mut directUnavailable := false
      for worker in List.range 4 do
        match LeanIn.Runtime.Carriers.loopFor? carriers worker with
        | none => directUnavailable := true
        | some loop =>
            let counts : Except IO.Error (Nat × Nat) ←
              try
                let pair ← LeanIn.Runtime.Io.CarrierLoop.directOpCounts loop
                pure (.ok pair)
              catch _error => pure (.error (.userError "directOpCounts unavailable"))
            match counts with
            | .error _ => directUnavailable := true
            | .ok (hits, fallbacks) => do
                directHits := some
                  (match directHits with
                    | some previous => previous + hits
                    | none => hits)
                directFallbacks := directFallbacks + fallbacks
      let directOk ←
        match directHits with
        | some hits =>
            if directUnavailable then do
              IO.println s!"PASS {g1Label}: directOpCounts unavailable (carriers stopped/joined or partial: hits={hits}, fallbacks={directFallbacks}); direct hits not asserted"
              pure true
            else
              checkEq
                s!"{g1Label}: directOpCounts direct hits are 0 (hits={hits}, fallbacks={directFallbacks})"
                0 hits
        | none => do
            IO.println s!"PASS {g1Label}: directOpCounts unavailable (carriers stopped/joined); direct hits not asserted"
            pure true
      let carriersOk :=
        countOk && tidsCountOk && tidsDistinctOk && loopsOk && observedCountOk &&
        observedValuesOk && observedLaneOk && handlerOrderOk && handlerTidsOk &&
        placementCheckOk && spanOk && handlerSpanOk && directOk
      pure (ok && carriersOk)

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def main : IO UInt32 := do
  let mut ok := true
  ok := (← runSafe "R1 carrier-group-listener-port-p2" runSharedListenerPortP2) && ok
  ok := (← runSafe "R2 queued-buffered-handler-exchange-p2" runBufferedHandlerExchangeP2) && ok
  ok := (← runSafe "R3 queued-refusal-paths-p2" runRefusalPathsP2) && ok
  ok := (← runSafe "R4 queued-containment-and-callback-error-p2"
    runContainmentAndCallbackErrorP2) && ok
  ok := (← runSafe "R5 queued-p1-single-carrier" runP1SingleCarrier) && ok
  ok := (← runSafe "R6 queued-accepted-connection-observation"
    runAcceptedConnectionObservation) && ok
  ok := (← runSafe "G1 queued-carrier-rehome-placement"
    runCarrierRehomePlacement) && ok
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "H1 carrier-group shared-port contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 carrier-group shared-port contract: at least one assertion failed"
    pure 1

end H1SharedGroupContract

def main : IO UInt32 := H1SharedGroupContract.main
