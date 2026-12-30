/-
  Unix-domain H1 streaming-sink contract: the public
  `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route serves H1 response plans over a
  filesystem Unix-domain socket path with the shared parser, limits, keep-alive, streaming sink,
  owner-lane placement and callback containment of the IP sibling route, plus pre-parse connection
  admission (peer-credential read, `Admission.ConnectionFacts`, optional per-connection context
  factory) and fail-closed connection admission.

  Actor: a consumer of `http-server-leanin` that creates an executor (`Executor.new
  LeanIn.Task.Item 256 1`), enters `LeanIn.Runtime.withCarrierLoop` on its server thread, calls
  the public `serveH1SinglePinnedStreamingSinkUnix` route on a fresh check-owned temporary Unix
  socket path with check-owned `PinnedResponsePlanHandler` values and callbacks, and drives
  check-owned raw HTTP/1.1 clients over real AF_UNIX socket connections through the public
  `LeanIn.Net.Unix.connector` and `Runtime.Io` connection operations from a separate client loop.

  Boundary: the public route entry, its announced exact bound path `ByteArray` and
  `LeanIn.Runtime.ListenerRoute`, raw HTTP/1.1 bytes on a real AF_UNIX socket in a check-owned
  temporary directory, the route's callbacks (`connectionContext?`, `onAccepted?`, `onBodyFailure`,
  `onConnectionFailure`, `credentialReader?` seam), `RequestLimits`, `count?`, `readControls`,
  `telemetry?`, the real kernel `SO_PEERCRED` snapshot on a check-owned accepted AF_UNIX
  connection, the handler's body cursor and streamed `ResponseSink`, and the returned
  `Except LeanIn.Runtime.PinnedServeFailure Unit`. No private route helper, connection machine,
  blocking pool or runtime internal state is reached.

  Mock/fake shape: no external system is reached. Clients are real AF_UNIX connections; gates and
  latches are check-owned mutex/condition/channel values; no assertion reads a wall clock, calls
  `IO.sleep`, or measures elapsed time. The only injected value is the optional `credentialReader?`
  function supplied by the fail-closed rows to return a fixed `Except PeerCredentialsError
  PeerCredentials` without touching a real socket; the default path uses the real kernel snapshot.

  Rows:
    R1 `fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup` — fixed-length and chunked
       requests with chunked trailers and keep-alive multi-request reuse serve exact response
       wire status/body/framing and exact handler-observed request bodies/trailers; Host header
       acceptance and missing/malformed Host and authority-form handling match the IP sibling
       route byte-for-byte beside valid and malformed controls; announce receives the exact bound
       path bytes and route `exclusive` exactly once with no fabricated address/port; telemetry
       records one exact `ServerStart`/`ServerComplete` pair with the fixed field set (no
       address or port); after the count-bounded run returns `.ok ()` the bound path is unlinked
       and immediately rebindable by a fresh route with no cleanup error.
    R2 `streaming-sink-owner-lane-backpressure-sibling` — the committed head is readable while the
       producer is gated; ordered ready/write/end pieces and trailers arrive under per-piece gates;
       a blocked producer does not block a sibling connection; handler and producer thread ids
       equal the route-call thread's owner-lane thread id.
    R3 `half-close-finite-and-streaming` — a client that shuts down its write half after a complete
       request still receives the complete finite response and the complete streamed response.
    R4 `abort-before-first-byte-and-midstream` — a connection that closes before sending a request
       invokes no handler and receives no response; a client aborting mid-request-body is
       contained to that connection with the handler observing the exact body framing refusal
       `request body framing refused: {reprStr (Http.Wire.WireError.bodyTooShort 13)}` and
       `onBodyFailure` receiving that exact `IO.Error` once; a client aborting mid-response reads
       only the committed head and first piece with no terminal chunk and its producer is
       cancelled without proceeding past its gate; a following connection serves an exact control
       response.
    R5 `peer-credential-success-and-static-context` — the default accessor yields
       `ConnectionFacts.peerCredentials` equal to a same-run reference `PeerCredentials` snapshot
       on a check-owned accepted AF_UNIX connection, and `facts.path` equals the announced bound
       path bytes; a call-counting injected `credentialReader?` returning that same real snapshot
       is called exactly once per connection at connection-body entry on the route-call owner-lane
       TID before the factory, `onAccepted?` and handler, and its returned credentials reach
       `ConnectionFacts` unchanged; identical path/credentials compare equal under `BEq` and
       `DecidableEq`, a differing path compares unequal, and the custom `Repr` renders; a
       `connectionContext? = none` control keeps the static context unchanged.
    R6 `factory-once-before-head-and-accepted` — the connection context factory is called once
       per connection after the credential read and before `onAccepted?` and before handler
       dispatch, proved with a gate holding the factory while the client request is already sent
       and with the exact callback order log; every keep-alive request observes the derived
       immutable context.
    R7 `fail-closed-credential-error-with-limits-control` — injected `.unsupported` and
       `.unavailable cause` reader errors each yield zero response bytes/EOF, no handler, no
       `onAccepted?`, no `onBodyFailure`, no request lifecycle, one exact mapped
       `onConnectionFailure` error matching the public mapping literals, and a following
       connection on the same listener still serves an exact control; an identical configured
       `RequestLimits` over-cap request receives a refusal byte-identical to a fresh control.
    R8 `fail-closed-factory-error-and-callback-error` — a throwing factory yields zero response
       bytes/EOF, no handler/onAccepted/onBodyFailure, no request lifecycle, the exact thrown error
       once to `onConnectionFailure`, and a following control; a route whose `onConnectionFailure`
       itself throws returns `.error (.failed callbackError)` with the exact callback error.
    R9 `request-limit-lifecycle-independence` — configured head/field/fixed-body/chunked-body/
       trailer refusals behave as the existing sink route beside same-run valid controls.
    R10 `stop-drain-and-listener-cleanup` — `executor.stop` while a streamed producer is
       gated drains the admitted connection to its actual terminal without releasing the producer
       gate, returns `.error (.refused .stoppedLane)`, closes the listener once and unlinks the
       path; a post-stop connection closes with zero response bytes and no handler invocation.
    R11 `prestart-refusals-bind-nothing` — a direct route call with a stopped executor, a
       non-owner calling thread passing a live loop, and an owning thread holding a raw
       unregistered `CarrierLoop.new` each return the exact `.error (.refused .stoppedLane)`,
       `.error (.refused .nonOwner)` and `.error (.refused .unregisteredThread)` respectively,
       with zero announce calls, zero handler invocations and the target Unix path absent before
       and after; each has a valid fresh-loop control that binds its path, announces it once and
       serves an exact 200 response.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Net.Unix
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

namespace UnixStreamingSinkContract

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
          s!"expected .error (.failed ({errorTag expected})), observed .error (.failed ({describeErrorText cause}))"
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

/-! ## Mutex registers, gates and signals -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

def mutexIncrement (m : Std.Mutex Nat) : IO Unit :=
  m.atomically do
    set ((← get) + 1)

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

def ChannelGate.wait (gate : ChannelGate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do return (← get)) (k := pure ())

def ChannelGate.waitPinned (gate : ChannelGate) : LeanIn.Runtime.Pinned Unit := do
  match ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Sync.Channel.recv gate.channel) with
  | .value _ => pure ()
  | .closed => pure ()
  | .empty => throw (.userError "the check channel gate reported empty")

def ChannelGate.waitE (gate : ChannelGate) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.channel) with
  | .value _ => pure ()
  | .closed => pure ()
  | .empty => throw (.userError "the check channel gate reported empty")

structure Signal (α : Type) where
  channel : LeanIn.Task.Sync.Channel α

def Signal.new (α : Type) (cap : Nat := 64) : IO (Signal α) := do
  let channel ← LeanIn.Task.Sync.Channel.new α cap
  pure { channel := channel }

def Signal.sendPinned {α : Type} (signal : Signal α) (value : α) :
    LeanIn.Runtime.Pinned Unit := do
  match ← LeanIn.Runtime.Pinned.awaitTask
      (LeanIn.Task.Sync.Channel.send signal.channel value) with
  | .sent => pure ()
  | .closed => throw (.userError "the check signal channel closed before send")
  | .full => throw (.userError "the check signal channel was full")

def Signal.awaitE {α : Type} (signal : Signal α) : LeanIn.Task.EAsync IO.Error α := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv signal.channel) with
  | .value value => pure value
  | .closed => throw (.userError "the check signal channel closed before a value arrived")
  | .empty => throw (.userError "the check signal channel reported empty")

def tidNow : IO Nat := do
  pure (← IO.getTID).toNat

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-! ## Bodies, headers and wire decoding -/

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

def mkHeader (name value : String) : IO Http.Header := do
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check header {name}: {value} is invalid: {reprStr error}")

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hexDigits (n : Nat) : String :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else go (n / 16) (hexDigit (n % 16) :: acc)
  String.ofList (go n [])

def chunkFrame (piece : ByteArray) : ByteArray :=
  (hexDigits piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8

def lastChunkBytes : ByteArray := "0\r\n\r\n".toUTF8

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray
  trailers : Array Header

def decodeResponse (wire : ByteArray) (method : Method := .get) :
    Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor method
  match Http.Wire.Decoder.step ({} : Http.Wire.Limits) start wire with
  | .error error =>
      throw s!"the served response does not parse: {reprStr error}"
  | .terminal _ =>
      throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .needMore _ =>
      throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .data body next =>
      match next.head? with
      | none => throw "the served response did not deliver a parsed head"
      | some head =>
          match Http.Wire.Decoder.endOfInput next with
          | .terminal trailers =>
              pure { version := head.version, statusCode := head.status.code,
                     headers := head.headers, body := body, trailers := trailers }
          | .error error =>
              throw s!"the served response body does not complete: {reprStr error}"
          | _ => throw "the served response body did not reach its terminal state"

def headerValues (headers : Array Header) (name : String) : Array String :=
  (headers.filter fun header => header.nameEq name).map fun header => header.value

def checkParsed (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (expectedTrailers : Array Header := #[]) : IO Bool := do
  let statusOk ← checkEq
    s!"{label}: status is the handler's status" expectedStatus parsed.statusCode
  let bodyOk ← checkEqBytes
    s!"{label}: body is the exact response octets" expectedBody parsed.body
  let trailerOk ← checkEq
    s!"{label}: trailers equal the declared fields" expectedTrailers parsed.trailers
  pure (statusOk && bodyOk && trailerOk)

def checkWireResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (keepAlive : Bool := true) (method : Method := .get) : IO Bool := do
  match decodeResponse wire method with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      let baseOk ← checkParsed label parsed expectedStatus expectedBody
      let closeFields := headerValues parsed.headers "connection"
      let connectionOk ←
        if keepAlive then
          checkEq s!"{label}: the reusable response carries no Connection field"
            (#[] : Array String) closeFields
        else
          checkEq s!"{label}: the closing response carries exactly Connection: close"
            (#["close"] : Array String) closeFields
      pure (baseOk && connectionOk)

def checkStreamingWireResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (expectedTrailers : Array Header := #[]) : IO Bool := do
  match decodeResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      let baseOk ← checkParsed label parsed expectedStatus expectedBody expectedTrailers
      let encodings := headerValues parsed.headers "transfer-encoding"
      let encodingOk ← checkEq
        s!"{label}: carries exactly one Transfer-Encoding: chunked field"
        (#["chunked"] : Array String) encodings
      pure (baseOk && encodingOk)

def expectedMalformed400 : ByteArray :=
  "HTTP/1.1 400 \r\nContent-Length: 0\r\nConnection: close\r\n\r\n".toUTF8

def isRecognizedCloseError (error : IO.Error) : Bool :=
  match error with
  | .userError message =>
      message == "the connection is closed"
        || message.contains "ECONNRESET"
        || message.contains "EPIPE"
        || message.contains "Broken pipe"
  | _ => false

partial def unixReadToEndBestEffort (client : LeanIn.Runtime.Conn) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Runtime.Io.recv client 65536
      pure (.ok bytes?)
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      if isRecognizedCloseError error then pure acc else throw error
  | .ok none => pure acc
  | .ok (some bytes) => unixReadToEndBestEffort client (acc ++ bytes)

def stopDrainExpectedWire : ByteArray :=
  "HTTP/1.1 200 \r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".toUTF8

/-! ## Requests -/

def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: unix-check\r\n" ++ fields ++ "\r\n").toUTF8

def h1RequestNoHost (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\n" ++ fields ++ "\r\n").toUTF8

def h1CloseRequest (target : String) : ByteArray :=
  h1Request target "Connection: close\r\n"

def h1CloseRequestNoHost (target : String) : ByteArray :=
  h1RequestNoHost target "Connection: close\r\n"

def fixedRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: unix-check\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body)

def fixedCloseRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: unix-check\r\nContent-Length: "
    ++ toString body.size ++ "\r\nConnection: close\r\n\r\n").toUTF8 ++ body)

def chunkedRequest (target : String) (pieces : List ByteArray) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: unix-check\r\nTransfer-Encoding: chunked\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  (head.toUTF8 ++ encoded) ++ "0\r\n\r\n".toUTF8

def chunkedCloseRequest (target : String) (pieces : List ByteArray) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: unix-check\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  (head.toUTF8 ++ encoded) ++ "0\r\n\r\n".toUTF8

def chunkedTrailerRequest (target : String) (pieces : List ByteArray)
    (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: unix-check\r\nTransfer-Encoding: chunked\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head.toUTF8 ++ encoded) ++ ("0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

def trailerRequest (target : String) (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: unix-check\r\nTransfer-Encoding: chunked\r\n\r\n"
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head ++ "3\r\nabc\r\n0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

def paddedRequest (target : String) (totalBytes : Nat) : ByteArray :=
  let padPrefix := "GET " ++ target ++ " HTTP/1.1\r\nHost: unix-check\r\nX-Pad: "
  let padSuffix := "\r\n\r\n"
  let fixed := (padPrefix ++ padSuffix).toUTF8.size
  let pad := totalBytes - fixed
  (padPrefix ++ String.ofList (List.replicate pad 'a') ++ padSuffix).toUTF8

/-! ## Unix client helpers over the public connector and Runtime.Io -/

def liftCredentialOutcome {α : Type}
    (action : LeanIn.Task.EAsync LeanIn.Net.Unix.PeerCredentialsError α) :
    LeanIn.Task.EAsync IO.Error (Except LeanIn.Net.Unix.PeerCredentialsError α) :=
  ⟨fun k ctx => action.step (fun r ctx' =>
    k (.ok (match r with
      | .ok value => .ok value
      | .error error => .error error)) ctx') ctx⟩

def withUnixClient {α : Type} (path : ByteArray)
    (action : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← LeanIn.Net.Unix.connector.connect path
  let result : Except IO.Error α ← try
      let value ← action client
      pure (.ok value)
    catch error => pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Runtime.Io.closeWait client
      pure (.ok ())
    catch error => pure (.error error)
  match result with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

def unixBestEffortExchange (path : ByteArray) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withUnixClient path fun client => do
    let sent : Except IO.Error Unit ← try
        let _ ← (LeanIn.Runtime.Io.send client request : LeanIn.Task.EAsync IO.Error Unit)
        pure (.ok ())
      catch error => pure (.error error)
    match sent with
    | .error _ => pure ByteArray.empty
    | .ok () => unixReadToEndBestEffort client ByteArray.empty

partial def unixReadToEnd (client : LeanIn.Runtime.Conn) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Runtime.Io.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

partial def readDecodedResponseUnix (client : LeanIn.Runtime.Conn) (method : Method)
    (state : Http.Wire.DecoderState) (head? : Option Http.Wire.ResponseHead)
    (body : ByteArray) : LeanIn.Task.EAsync IO.Error ParsedResponse := do
  match ← LeanIn.Runtime.Io.recv client 65536 with
  | none => throw (.userError "the peer closed before a complete response arrived")
  | some bytes =>
      match Http.Wire.Decoder.step ({} : Http.Wire.Limits) state bytes with
      | .error error =>
          throw (.userError s!"the served response does not parse: {reprStr error}")
      | .terminal trailers =>
          match head? with
          | some head =>
              pure { version := head.version, statusCode := head.status.code,
                     headers := head.headers, body := body, trailers := trailers }
          | none => throw (.userError "the served response ended before a status line")
      | .needMore next =>
          let head?' :=
            match next.head? with
            | some head => some head
            | none => head?
          readDecodedResponseUnix client method next head?' body
      | .data chunk next =>
          let head?' :=
            match next.head? with
            | some head => some head
            | none => head?
          let body' := body ++ chunk
          match next.phase with
          | .complete =>
              match Http.Wire.Decoder.endOfInput next with
              | .terminal trailers =>
                  match head?' with
                  | some head =>
                      pure { version := head.version, statusCode := head.status.code,
                             headers := head.headers, body := body', trailers := trailers }
                  | none => throw (.userError "the served response ended before a status line")
              | .error error =>
                  throw (.userError s!"the served response body does not complete: {reprStr error}")
              | _ => throw (.userError "the served response body did not reach its terminal state")
          | _ =>
              readDecodedResponseUnix client method next head?' body'

def unixSendThenRead (client : LeanIn.Runtime.Conn) (request : ByteArray)
    (method : Method := .get) : LeanIn.Task.EAsync IO.Error ParsedResponse := do
  let _ ← (LeanIn.Runtime.Io.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readDecodedResponseUnix client method (Http.Wire.DecoderState.initialFor method) none
    ByteArray.empty

def unixSendCloseReadAll (client : LeanIn.Runtime.Conn) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Runtime.Io.send client request : LeanIn.Task.EAsync IO.Error Unit)
  unixReadToEnd client

def unixSendShutdownReadAll (client : LeanIn.Runtime.Conn) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Runtime.Io.send client request : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← (LeanIn.Runtime.Io.shutdown client : LeanIn.Task.EAsync IO.Error Unit)
  unixReadToEnd client

partial def readAtLeastBytesUnix (client : LeanIn.Runtime.Conn) (needed : Nat)
    (acc : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  if acc.size >= needed then
    pure acc
  else
    match ← LeanIn.Runtime.Io.recv client 65536 with
    | none =>
        throw (.userError
          s!"the peer closed after {acc.size} of {needed} required response bytes")
    | some bytes => readAtLeastBytesUnix client needed (acc ++ bytes)

partial def readHeadPrefixUnix (client : LeanIn.Runtime.Conn) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Http.Wire.ResponseHead × ByteArray) := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) acc with
  | .ok (head, rest) => pure (acc, head, rest)
  | .error .headIncomplete =>
      match ← LeanIn.Runtime.Io.recv client 65536 with
      | none => throw (.userError "the peer closed before a complete response head arrived")
      | some bytes => readHeadPrefixUnix client (acc ++ bytes)
  | .error error =>
      throw (.userError s!"the served response head does not parse: {reprStr error}")

def unixExpectClosed (client : LeanIn.Runtime.Conn) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match ← LeanIn.Runtime.Io.recv client 65536 with
  | none => pure none
  | some bytes => pure (some bytes)

def unixAbortClient (path : ByteArray) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let client ← LeanIn.Net.Unix.connector.connect path
  if !request.isEmpty then
    let _ ← (LeanIn.Runtime.Io.send client request : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← LeanIn.Runtime.Io.closeWait client
  pure ()

/-! ## Temporary path and announced path -/

def withTempSocketPath {α : Type} (action : ByteArray → IO α) : IO α := do
  let dir ← IO.FS.createTempDir
  let path := ((dir / "h1.sock").toString).toUTF8
  try
    action path
  finally
    try IO.FS.removeDirAll dir catch _ => pure ()

def pathAbsent (path : ByteArray) : IO Bool := do
  match String.fromUTF8? path with
  | some text => do
      let present ← (System.FilePath.mk text).pathExists
      pure (!present)
  | none => pure false

def checkPathAbsentAndRebindable (label : String) (path : ByteArray) : IO Bool := do
  let absentBefore ← pathAbsent path
  let mut ok := (← checkTrue
    s!"{label}: the bound socket path is absent after the count-bounded run" absentBefore)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let rebind : Except IO.Error ByteArray ←
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let action : LeanIn.Task.EAsync IO.Error ByteArray := do
        let listener ← LeanIn.Net.Unix.listener.bind path
        let bound ← LeanIn.Net.Unix.listener.sockName listener
        let _ ← LeanIn.Net.Unix.listener.close listener
        pure bound
      let result : Except IO.Error ByteArray ← try
          LeanIn.Runtime.runOn loop executor action
        catch error => pure (.error error)
      try executor.stop catch _error => pure ()
      pure result
  try executor.stop catch _error => pure ()
  match rebind with
  | .error error => do
      reportFailure s!"{label}: the same path is rebindable after return" (errorTag error)
      ok := false
  | .ok bound => do
      ok := (← checkEqBytes s!"{label}: rebinding the same path reports the exact path bytes"
        path bound) && ok
      let absentAfter ← pathAbsent path
      ok := (← checkTrue s!"{label}: the rebind's close unlinks the path again" absentAfter) && ok
  pure ok

def referencePeerCredentials :
    IO (Except IO.Error LeanIn.Net.Unix.PeerCredentials) := do
  let dir ← IO.FS.createTempDir
  let refPath := ((dir / "ref.sock").toString).toUTF8
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error LeanIn.Net.Unix.PeerCredentials ←
      LeanIn.Runtime.withCarrierLoop fun loop => do
        let action : LeanIn.Task.EAsync IO.Error LeanIn.Net.Unix.PeerCredentials := do
          let listener ← LeanIn.Net.Unix.listener.bind refPath
          let client ← LeanIn.Net.Unix.connector.connect refPath
          let accepted ← LeanIn.Net.Unix.listener.accept listener
          let cred ← liftCredentialOutcome (LeanIn.Net.Unix.peerCredentials accepted)
          let _ ← LeanIn.Net.Unix.listener.close listener
          let _ ← (LeanIn.Runtime.Io.closeWait client : LeanIn.Task.EAsync IO.Error Unit)
          let _ ← (LeanIn.Runtime.Io.closeWait accepted : LeanIn.Task.EAsync IO.Error Unit)
          match cred with
          | .ok value => pure value
          | .error error =>
              throw (IO.userError s!"the reference credential query failed: {reprStr error}")
        let result : Except IO.Error LeanIn.Net.Unix.PeerCredentials ← try
            LeanIn.Runtime.runOn loop executor action
          catch error => pure (.error error)
        try executor.stop catch _error => pure ()
        pure result
    try executor.stop catch _error => pure ()
    pure outcome
  finally
    try IO.FS.removeDirAll dir catch _ => pure ()

/-! ## Route runner -/

structure PathAnnounce where
  state : Std.Mutex (Option (Except IO.Error ByteArray))
  cv : Std.Condvar

def PathAnnounce.new : IO PathAnnounce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def PathAnnounce.publish (announce : PathAnnounce) (path : ByteArray) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok path) : Option (Except IO.Error ByteArray))
    announce.cv.notifyAll

def PathAnnounce.fail (announce : PathAnnounce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error ByteArray))
    announce.cv.notifyAll

def PathAnnounce.watch (announce : PathAnnounce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          PathAnnounce.fail announce
            (IO.userError "the Unix route terminated before publishing its bound path")
      | .error error => PathAnnounce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def PathAnnounce.wait (announce : PathAnnounce) : IO (Except IO.Error ByteArray) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
          return (Except.error (.userError "the route startup wait woke without a state")))

structure UnixRouteRun (α : Type) where
  callerTid? : Option Nat
  callerLoopTid? : Option Nat
  announcedPath? : Option ByteArray
  announcedRoute? : Option LeanIn.Runtime.ListenerRoute
  announceCount : Nat
  accepted : Array (Option Nat)
  failures : Array IO.Error
  connectionFailures : Array IO.Error
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  clientResult : Except IO.Error α

def withUnixRoute {α Context : Type} (count? : Option Nat)
    (path : ByteArray) (handlerContext : Context)
    (handler : PinnedResponsePlanHandler Context)
    (client : ByteArray → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none)
    (connectionContext? : Option
      (HttpServerLeanin.Admission.ConnectionFacts → Context → IO Context) := none)
    (onConnectionFailure? : Option (IO.Error → IO Unit) := none)
    (telemetry? : Option ServerTelemetry := none)
    (credentialReader? : Option (LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
      (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials)) := none)
    (readControls : ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (UnixRouteRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← PathAnnounce.new
  let announcedPathRef ← IO.mkRef (none : Option ByteArray)
  let announcedRouteRef ← IO.mkRef (none : Option LeanIn.Runtime.ListenerRoute)
  let announceCountM ← Std.Mutex.new (0 : Nat)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let connectionFailuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let callerTidRef ← IO.mkRef (none : Option Nat)
  let callerLoopTidRef ← IO.mkRef (none : Option Nat)
  let onBodyFailure : IO.Error → IO Unit :=
    match onBodyFailure? with
    | some handle => handle
    | none => fun error => mutexPush failuresMutex error
  let onConnectionFailure : IO.Error → IO Unit :=
    match onConnectionFailure? with
    | some handle => handle
    | none => fun error => mutexPush connectionFailuresMutex error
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
          let result ← serveH1SinglePinnedStreamingSinkUnix loop executor handlerContext path
            handler
            (requestLimits := requestLimits)
            (count? := count?)
            (announce := fun boundPath route => do
              mutexIncrement announceCountM
              announcedPathRef.set (some boundPath)
              announcedRouteRef.set (some route)
              PathAnnounce.publish announce boundPath)
            (onBodyFailure := onBodyFailure)
            (onAccepted? := onAccepted?)
            (readControls := readControls)
            (connectionContext? := connectionContext?)
            (onConnectionFailure := onConnectionFailure)
            (telemetry? := telemetry?)
            (credentialReader? := credentialReader?)
          routeOutcomeRef.set (some result)
      catch error =>
        outerErrorRef.set (some error)
        PathAnnounce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  PathAnnounce.watch announce server
  match ← PathAnnounce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let connectionFailures ← mutexRead connectionFailuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announcedPath? ← announcedPathRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announcedPath? := announcedPath?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             connectionFailures := connectionFailures, routeOutcome? := routeOutcome?,
             outerError? := outerError?, clientResult := .error error }
  | .ok boundPath => do
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client boundPath)
          catch error => pure (.error error)
        try clientExecutor.stop catch _error => pure ()
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← routeOutcomeRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let connectionFailures ← mutexRead connectionFailuresMutex
      let announceCount ← mutexRead announceCountM
      let callerTid? ← callerTidRef.get
      let callerLoopTid? ← callerLoopTidRef.get
      let outerError? ← outerErrorRef.get
      let announcedPath? ← announcedPathRef.get
      let announcedRoute? ← announcedRouteRef.get
      LeanIn.Runtime.Io.stop
      pure { callerTid? := callerTid?, callerLoopTid? := callerLoopTid?,
             announcedPath? := announcedPath?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, accepted := accepted, failures := failures,
             connectionFailures := connectionFailures, routeOutcome? := routeOutcome?,
             outerError? := outerError?, clientResult := outcome }

/-! ## Body observation and callback/TID checks -/

structure BodyObs where
  bytes : ByteArray := ByteArray.empty
  trailers : Array Header := #[]
  sawTrailers : Bool := false
  sawEnd : Bool := false
  error? : Option String := none

partial def pinnedObserveBody (reader : PinnedStreamingBodyReader)
    (acc : BodyObs := {}) : LeanIn.Runtime.Pinned BodyObs := do
  match ← reader.next with
  | .piece bytes => pinnedObserveBody reader { acc with bytes := acc.bytes ++ bytes }
  | .trailers trailers =>
      pinnedObserveBody reader { acc with trailers := trailers, sawTrailers := true }
  | .end => pure { acc with sawEnd := true }
  | .error detail => pure { acc with error? := some detail }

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
      checkThat label
        s!"expected every entry to be some {routeTid}, observed {reprStr accepted}"
        (accepted.all fun entry => entry == some routeTid)

def checkHandlerTids (label : String) (entries : Array Nat)
    (routeTid? : Option Nat) : IO Bool := do
  match routeTid? with
  | none => do
      reportFailure label "the route-call thread TID was not recorded"
      pure false
  | some routeTid =>
      checkThat label
        s!"expected every handler TID to equal {routeTid}, observed {reprStr entries}"
        (entries.all fun tid => tid == routeTid)

def checkAnnouncePath {α : Type} (label : String) (input : ByteArray)
    (run : UnixRouteRun α) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: announce was invoked exactly once" 1 run.announceCount) && ok
  ok := (← checkEq s!"{label}: the announced listener route is exclusive"
    (some LeanIn.Runtime.ListenerRoute.exclusive) run.announcedRoute?) && ok
  match run.announcedPath? with
  | some announced => do
      ok := (← checkEqBytes
        s!"{label}: announce received the exact bound path bytes" input announced) && ok
  | none => do
      reportFailure s!"{label}: announce received the bound path bytes" "no path was announced"
      ok := false
  pure ok

/-! ## R1: fixed/chunked/keep-alive/announce/cleanup/Host parity/telemetry -/

def r1Get1Target : String := "/unix/r1/get1"
def r1FixedTarget : String := "/unix/r1/fixed"
def r1ChunkedTarget : String := "/unix/r1/chunked"
def r1Get2Target : String := "/unix/r1/get2"
def r1CloseTarget : String := "/unix/r1/close"
def r1ParityValidTarget : String := "/unix/r1/host-valid"
def r1ParityMissingTarget : String := "/unix/r1/host-missing"
def r1ParityMalformedHostTarget : String := "/unix/r1/host-malformed"
def r1ParityMalformedAuthorityTarget : String := "/unix/r1/host-authority"

def r1FixedRequestBody : ByteArray := "r1-fixed-request-body".toUTF8
def r1ChunkedPieces : List ByteArray := ["chunk-a".toUTF8, "chunk-b".toUTF8]
def r1TrailerFields : List String := ["X-Check-Trailer: done", "X-Check-Trailer-2: two"]

def r1ResponseForTarget (target : String) : IO Http.Server.Response := do
  if target == r1Get1Target then responseWithLength 200 "r1-get1-response".toUTF8
  else if target == r1FixedTarget then responseWithLength 201 "r1-fixed-response".toUTF8
  else if target == r1ChunkedTarget then responseWithLength 202 "r1-chunked-response".toUTF8
  else if target == r1Get2Target then responseWithLength 203 "r1-get2-response".toUTF8
  else if target == r1CloseTarget then responseWithLength 207 "r1-close-response".toUTF8
  else if target == r1ParityValidTarget || target == r1ParityMissingTarget then
    responseWithLength 200 "r1-host-parity-response".toUTF8
  else
    responseWithLength 404 "r1-unknown".toUTF8

def r1Handler (observations : Std.Mutex (Array (String × BodyObs))) :
    PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    let observation ← pinnedObserveBody request.body
    pinnedIO (mutexPush observations (target, observation))
    let response ← pinnedIO (r1ResponseForTarget target)
    pure (.finite response)

def r1KeepAliveClient (path : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ParsedResponse × ParsedResponse × ParsedResponse ×
      ParsedResponse × ByteArray) :=
  withUnixClient path fun client => do
    let get1 ← unixSendThenRead client (h1Request r1Get1Target "") .get
    let fixedReq ← pure (fixedRequest r1FixedTarget r1FixedRequestBody)
    let fixedResp ← unixSendThenRead client fixedReq .post
    let chunkedResp ← unixSendThenRead client
      (chunkedTrailerRequest r1ChunkedTarget r1ChunkedPieces r1TrailerFields) .post
    let get2 ← unixSendThenRead client (h1RequestNoHost r1Get2Target "") .get
    let closeWire ← unixSendCloseReadAll client (h1CloseRequest r1CloseTarget)
    pure (get1, fixedResp, chunkedResp, get2, closeWire)

structure HostParityOutcome where
  validWire : ByteArray
  missingWire : ByteArray
  malformedHostWire : ByteArray
  malformedAuthorityWire : ByteArray

def hostParityUnixClient (path : ByteArray) :
    LeanIn.Task.EAsync IO.Error HostParityOutcome := do
  let validWire ← withUnixClient path fun client =>
    unixSendCloseReadAll client (h1CloseRequest r1ParityValidTarget)
  let missingWire ← withUnixClient path fun client =>
    unixSendCloseReadAll client (h1CloseRequestNoHost r1ParityMissingTarget)
  let malformedHostWire ← withUnixClient path fun client =>
    unixSendCloseReadAll client
      ("GET " ++ r1ParityMalformedHostTarget ++ " HTTP/1.1\r\nHost : unix-check\r\nConnection: close\r\n\r\n").toUTF8
  let malformedAuthorityWire ← withUnixClient path fun client =>
    unixSendCloseReadAll client
      ("GET http://unix-check/ HTTP/1.1\r\nHost: unix-check\r\nConnection: close\r\n\r\n").toUTF8
  pure { validWire := validWire, missingWire := missingWire,
         malformedHostWire := malformedHostWire,
         malformedAuthorityWire := malformedAuthorityWire }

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

def tcpSendReadAll (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  LeanIn.Net.Tcp.close client
  pure wire

def hostParityIpClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error HostParityOutcome := do
  let validWire ← tcpSendReadAll port (h1CloseRequest r1ParityValidTarget)
  let missingWire ← tcpSendReadAll port (h1CloseRequestNoHost r1ParityMissingTarget)
  let malformedHostWire ← tcpSendReadAll port
    ("GET " ++ r1ParityMalformedHostTarget ++ " HTTP/1.1\r\nHost : unix-check\r\nConnection: close\r\n\r\n").toUTF8
  let malformedAuthorityWire ← tcpSendReadAll port
    ("GET http://unix-check/ HTTP/1.1\r\nHost: unix-check\r\nConnection: close\r\n\r\n").toUTF8
  pure { validWire := validWire, missingWire := missingWire,
         malformedHostWire := malformedHostWire,
         malformedAuthorityWire := malformedAuthorityWire }

def withIpParityRoute (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error HostParityOutcome) :
    IO (Except IO.Error HostParityOutcome) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let stateM ← Std.Mutex.new (none : Option (Except IO.Error Std.Net.SocketAddress))
  let cv ← Std.Condvar.new
  let publish (address : Std.Net.SocketAddress) : IO Unit := do
    stateM.atomically do
      if (← get).isNone then
        set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
      cv.notifyAll
  let fail (error : IO.Error) : IO Unit := do
    stateM.atomically do
      if (← get).isNone then
        set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
      cv.notifyAll
  let server ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let _ ← serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (count? := some connections)
            (announce := fun address _ => publish address)
            (onBodyFailure := fun _ => pure ())
      catch error =>
        fail error
        throw error)
    _root_.Task.Priority.dedicated
  let waitState : IO (Except IO.Error Std.Net.SocketAddress) :=
    stateM.atomicallyOnce cv (pred := do return (← get).isSome) (k := do
      match ← get with
      | some outcome => return outcome
      | none => return Except.error (.userError "IP parity route woke without a state"))
  match ← waitState with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := match address with
        | .v4 bound => bound.port.toNat
        | .v6 bound => bound.port.toNat
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error HostParityOutcome ←
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let result : Except IO.Error HostParityOutcome ← try
              LeanIn.Runtime.runOn loop clientExecutor (client port)
            catch error => pure (.error error)
          try clientExecutor.stop catch _error => pure ()
          pure result
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      LeanIn.Runtime.Io.stop
      pure outcome

structure TelemetryRec where
  starts : IO.Ref (Array ServerStart)
  completes : IO.Ref (Array ServerComplete)
  ticks : IO.Ref Nat

def TelemetryRec.new : IO TelemetryRec := do
  let starts ← IO.mkRef (#[] : Array ServerStart)
  let completes ← IO.mkRef (#[] : Array ServerComplete)
  let ticks ← IO.mkRef (0 : Nat)
  pure { starts := starts, completes := completes, ticks := ticks }

def TelemetryRec.telemetry (rec : TelemetryRec) : ServerTelemetry :=
  { onStart := fun start => rec.starts.modify fun xs => xs.push start
    onComplete := fun complete => rec.completes.modify fun xs => xs.push complete
    nowMs := do
      let tick ← rec.ticks.get
      rec.ticks.set (tick + 1)
      pure (1000 + tick * 100) }

def runR1Telemetry : IO Bool := do
  let label := "R1 telemetry"
  let rec ← TelemetryRec.new
  let body : ByteArray := "unix-telemetry-body".toUTF8
  let handler : PinnedResponsePlanHandler Unit := fun () _ => do
    let response ← pinnedIO (responseWithLength 200 body)
    pure (.finite response)
  let mut ok := true
  let run ← withTempSocketPath fun path => do
    let run ← withUnixRoute (some 1) path () handler
      (fun boundPath => withUnixClient boundPath fun client =>
        unixSendCloseReadAll client (h1CloseRequest "/unix/r1/telemetry"))
      (telemetry? := some rec.telemetry)
    let pathOk ← checkPathAbsentAndRebindable label path
    pure (run, pathOk)
  let (run, pathOk) := run
  ok := pathOk && ok
  ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
    run.routeOutcome? run.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
  let starts ← rec.starts.get
  let completes ← rec.completes.get
  let expectedStart : ServerStart :=
    { requestId := 0
      parseRefusal := false
      method := some .get
      routeTemplate := none
      headers := #[("Host", "unix-check"), ("Connection", "close")] }
  let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .get
      routeTemplate := none
      outcome := .response { code := 200 }
      bytes := { requestBytes := 0, responseBytes := body.size }
      durationMs := some 100 }
  let expectedComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedLifecycle }
  ok := (← checkEq s!"{label}: one exact ServerStart is recorded with no address or port field"
    #[expectedStart] starts) && ok
  ok := (← checkEq s!"{label}: one exact ServerComplete pairs the start with the lifecycle"
    #[expectedComplete] completes) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client completes" (errorTag error)
      ok := false
  | .ok wire =>
      ok := (← checkWireResponse s!"{label} response" wire 200 body (keepAlive := false)) && ok
  pure ok

def runR1 : IO Bool := do
  let label := "R1 fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup"
  try
    let observations ← Std.Mutex.new (#[] : Array (String × BodyObs))
    let handler := r1Handler observations
    let run ← withTempSocketPath fun path => do
      let run ← withUnixRoute (some 5) path () handler
        (fun boundPath => do
          let keepalive ← r1KeepAliveClient boundPath
          let parity ← hostParityUnixClient boundPath
          pure (keepalive, parity))
        (observe? := some (fun _ => pure ()))
      let pathOk ← checkPathAbsentAndRebindable label path
      pure (run, pathOk, path)
    let (run, pathOk, path) := run
    let mut ok := true
    ok := pathOk && ok
    ok := (← checkRouteOkRecorded s!"{label}: the count-bounded route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
    ok := (← checkAnnouncePath label path run) && ok
    ok := (← checkEq s!"{label}: the route admitted exactly five connections"
      5 run.accepted.size) && ok
    -- The IP sibling route drives the same host-parity requests as the same-run control.
    let ipObservations ← Std.Mutex.new (#[] : Array (String × BodyObs))
    let ipResult ← withIpParityRoute 4 (r1Handler ipObservations) hostParityIpClient
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the Unix keep-alive and parity clients complete"
          (errorTag error)
        ok := false
    | .ok (keepalive, parity) => do
        let (get1, fixedResp, chunkedResp, get2, closeWire) := keepalive
        ok := (← checkParsed s!"{label} GET1" get1 200 "r1-get1-response".toUTF8) && ok
        ok := (← checkParsed s!"{label} fixed" fixedResp 201 "r1-fixed-response".toUTF8) && ok
        ok := (← checkParsed s!"{label} chunked" chunkedResp 202 "r1-chunked-response".toUTF8) && ok
        ok := (← checkParsed s!"{label} GET2" get2 203 "r1-get2-response".toUTF8) && ok
        ok := (← checkWireResponse s!"{label} close" closeWire 207 "r1-close-response".toUTF8
          (keepAlive := false)) && ok
        match ipResult with
        | .error error => do
            reportFailure s!"{label}: the IP parity control route completes" (errorTag error)
            ok := false
        | .ok ip => do
            ok := (← checkEqBytes
              s!"{label}: valid Host request wire equals the IP route's wire"
              ip.validWire parity.validWire) && ok
            ok := (← checkEqBytes
              s!"{label}: missing Host request wire equals the IP route's wire"
              ip.missingWire parity.missingWire) && ok
            ok := (← checkEqBytes
              s!"{label}: malformed Host field request wire equals the IP route's wire"
              ip.malformedHostWire parity.malformedHostWire) && ok
            ok := (← checkEqBytes
              s!"{label}: authority-form request wire equals the IP route's wire"
              ip.malformedAuthorityWire parity.malformedAuthorityWire) && ok
            ok := (← checkWireResponse s!"{label}: valid Host control is an exact 200"
              parity.validWire 200 "r1-host-parity-response".toUTF8 (keepAlive := false)) && ok
            ok := (← checkEqBytes s!"{label}: malformed Host field is the fixed 400 refusal"
              expectedMalformed400 parity.malformedHostWire) && ok
            ok := (← checkEqBytes s!"{label}: authority-form target is the fixed 400 refusal"
              expectedMalformed400 parity.malformedAuthorityWire) && ok
        let observed ← mutexRead observations
        let findObs (target : String) : Option BodyObs :=
          observed.findSome? fun entry => if entry.1 == target then some entry.2 else none
        match findObs r1FixedTarget, findObs r1ChunkedTarget with
        | some fixedObs, some chunkedObs => do
            ok := (← checkEqBytes s!"{label}: the fixed request handler observes its exact body"
              r1FixedRequestBody fixedObs.bytes) && ok
            ok := (← checkTrue s!"{label}: the fixed request body reaches end" fixedObs.sawEnd) && ok
            ok := (← checkEqBytes s!"{label}: the chunked request handler observes its exact body"
              ("chunk-achunk-b".toUTF8) chunkedObs.bytes) && ok
            ok := (← checkTrue s!"{label}: the chunked request body reaches end" chunkedObs.sawEnd) && ok
            let trailerA ← mkHeader "X-Check-Trailer" "done"
            let trailerB ← mkHeader "X-Check-Trailer-2" "two"
            ok := (← checkEq s!"{label}: the chunked request trailer fields equal the sent fields"
              #[trailerA, trailerB] chunkedObs.trailers) && ok
        | _, _ => do
            reportFailure s!"{label}: the handler observed the fixed and chunked request bodies"
              s!"observed targets {reprStr (observed.map Prod.fst)}"
            ok := false
    let telemetryOk ← runR1Telemetry
    pure (ok && telemetryOk)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R2: streaming sink, backpressure, sibling and owner lane -/

def r2StreamTarget : String := "/unix/r2/stream"
def r2SiblingTarget : String := "/unix/r2/sibling"
def r2Piece1 : ByteArray := "r2-first-piece".toUTF8
def r2Piece2 : ByteArray := "r2-second-piece".toUTF8
def r2SiblingBody : ByteArray := "r2-sibling-body".toUTF8

structure R2ProducerRecord where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  write2Status? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none
  statusAfterEnd? : Option ResponseSinkStatus := none

def runR2 : IO Bool := do
  let label := "R2 streaming-sink-owner-lane-backpressure-sibling"
  try
    let handlerTids ← Std.Mutex.new (#[] : Array Nat)
    let producerTids ← Std.Mutex.new (#[] : Array Nat)
    let producerRecordRef ← IO.mkRef ({} : R2ProducerRecord)
    let producerStarted ← ChannelGate.new
    let write1Gate ← ChannelGate.new
    let write2Gate ← ChannelGate.new
    let endGate ← ChannelGate.new
    let wrote1Signal ← Signal.new Unit
    let wrote2Signal ← Signal.new Unit
    let trailerA ← mkHeader "X-Resp-Trailer-A" "one"
    let trailerB ← mkHeader "X-Resp-Trailer-B" "two"
    let planHeader ← mkHeader "X-Plan" "unix-r2"
    let handler : PinnedResponsePlanHandler Unit := fun () request => do
      let tid ← pinnedIO tidNow
      pinnedIO (mutexPush handlerTids tid)
      let _ ← request.body.next
      if request.head.target == r2SiblingTarget then
        let response ← pinnedIO (responseWithLength 200 r2SiblingBody)
        pure (.finite response)
      else
        let head : StreamingResponseHead :=
          { version := Version.http11, status := { code := 200 }, headers := #[planHeader] }
        let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
          let ptid ← pinnedIO tidNow
          pinnedIO (mutexPush producerTids ptid)
          let ready ← ResponseSink.ready sink
          pinnedIO (producerRecordRef.modify fun r => { r with readyStatus? := some ready })
          pinnedIO producerStarted.release
          ChannelGate.waitPinned write1Gate
          let write1 ← ResponseSink.write sink r2Piece1
          pinnedIO (producerRecordRef.modify fun r => { r with write1Status? := some write1 })
          Signal.sendPinned wrote1Signal ()
          ChannelGate.waitPinned write2Gate
          let write2 ← ResponseSink.write sink r2Piece2
          pinnedIO (producerRecordRef.modify fun r => { r with write2Status? := some write2 })
          Signal.sendPinned wrote2Signal ()
          ChannelGate.waitPinned endGate
          let ended ← ResponseSink.end sink
          pinnedIO (producerRecordRef.modify fun r => { r with endStatus? := some ended })
          let statusAfter ← ResponseSink.status sink
          pinnedIO (producerRecordRef.modify fun r => { r with statusAfterEnd? := some statusAfter })
        pure (.streaming head { trailers := #[trailerA, trailerB], produce := producer })
    let client (path : ByteArray) :
        LeanIn.Task.EAsync IO.Error (ByteArray × Http.Wire.ResponseHead × ByteArray ×
          ByteArray × ByteArray × ByteArray) :=
      withUnixClient path fun client => do
        let _ ← (LeanIn.Runtime.Io.send client (h1CloseRequest r2StreamTarget) :
          LeanIn.Task.EAsync IO.Error Unit)
        let (headWire, head, headRest) ← readHeadPrefixUnix client ByteArray.empty
        -- The sibling connection is served while the stream producer is still gated.
        let siblingWire ← withUnixClient path fun sibling =>
          unixSendCloseReadAll sibling (h1CloseRequest r2SiblingTarget)
        monadLift (write1Gate.release : IO Unit)
        let chunk1 ← readAtLeastBytesUnix client (chunkFrame r2Piece1).size ByteArray.empty
        monadLift (write2Gate.release : IO Unit)
        let chunk2 ← readAtLeastBytesUnix client (chunkFrame r2Piece2).size ByteArray.empty
        monadLift (endGate.release : IO Unit)
        let tail ← unixReadToEnd client
        pure (headWire, head, headRest, siblingWire, chunk1, chunk2 ++ tail)
    -- Note: the gates above are released after the corresponding read, so the producer
    -- cannot write a piece before the client has read the previous one.
    let run ← withTempSocketPath fun path => withUnixRoute (some 2) path () handler client
      (observe? := some (fun _ => pure ()))
    let mut ok := true
    ok := (← checkRouteOkRecorded s!"{label}: the count-bounded route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
    let routeTid? ← checkCallerTidPair label run.callerTid? run.callerLoopTid?
    ok := (← checkEq s!"{label}: onAccepted? recorded both connections"
      2 run.accepted.size) && ok
    ok := (← checkAcceptedEntries s!"{label}: every accepted observation is some route-call TID"
      run.accepted routeTid?) && ok
    let handlerEntries ← mutexRead handlerTids
    ok := (← checkEq s!"{label}: the handler ran twice" 2 handlerEntries.size) && ok
    ok := (← checkHandlerTids s!"{label}: handler TIDs equal the route-call TID"
      handlerEntries routeTid?) && ok
    let producerEntries ← mutexRead producerTids
    ok := (← checkEq s!"{label}: the producer ran once" 1 producerEntries.size) && ok
    ok := (← checkHandlerTids s!"{label}: producer TIDs equal the route-call TID"
      producerEntries routeTid?) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the streaming and sibling clients complete" (errorTag error)
        ok := false
    | .ok (headWire, head, headRest, siblingWire, chunk1, tail) => do
        ok := (← checkEq s!"{label}: committed head status is the plan status"
          200 head.status.code) && ok
        ok := (← checkEq s!"{label}: committed head carries the plan header and chunked framing"
          (#["unix-r2", "chunked", "close"] : Array String)
          (headerValues head.headers "x-plan" ++ headerValues head.headers "transfer-encoding" ++
            headerValues head.headers "connection")) && ok
        ok := (← checkEqBytes s!"{label}: no body bytes arrived while the producer was gated"
          ByteArray.empty headRest) && ok
        ok := (← checkEqBytes s!"{label}: the sibling response is exactly its 200 body"
          r2SiblingBody
          (match decodeResponse siblingWire with
           | .ok parsed => parsed.body
           | .error _ => ByteArray.empty)) && ok
        ok := (← checkWireResponse s!"{label} sibling" siblingWire 200 r2SiblingBody
          (keepAlive := false)) && ok
        ok := (← checkEqBytes s!"{label}: the first chunk frame equals piece 1"
          (chunkFrame r2Piece1) chunk1) && ok
        let fullWire := headWire ++ chunk1 ++ tail
        ok := (← checkStreamingWireResponse s!"{label} full stream" fullWire 200
          (r2Piece1 ++ r2Piece2) #[trailerA, trailerB]) && ok
    let record ← producerRecordRef.get
    ok := (← checkEq s!"{label}: ready returns .ok" (some .ok) record.readyStatus?) && ok
    ok := (← checkEq s!"{label}: first write returns .ok" (some .ok) record.write1Status?) && ok
    ok := (← checkEq s!"{label}: second write returns .ok" (some .ok) record.write2Status?) && ok
    ok := (← checkEq s!"{label}: end returns .ok" (some .ok) record.endStatus?) && ok
    ok := (← checkEq s!"{label}: status after end returns .closed"
      (some .closed) record.statusAfterEnd?) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R3: half-close finite and streaming -/

def r3FiniteTarget : String := "/unix/r3/finite"
def r3StreamTarget : String := "/unix/r3/stream"
def r3FiniteBody : ByteArray := "r3-finite-half-close-body".toUTF8
def r3StreamPiece1 : ByteArray := "r3-stream-first".toUTF8
def r3StreamPiece2 : ByteArray := "r3-stream-second".toUTF8

def runR3 : IO Bool := do
  let label := "R3 half-close-finite-and-streaming"
  try
    let handler : PinnedResponsePlanHandler Unit := fun () request => do
      let _ ← request.body.next
      if request.head.target == r3FiniteTarget then
        let response ← pinnedIO (responseWithLength 200 r3FiniteBody)
        pure (.finite response)
      else
        let head : StreamingResponseHead :=
          { version := Version.http11, status := { code := 200 }, headers := #[] }
        let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
          let _ ← ResponseSink.write sink r3StreamPiece1
          let _ ← ResponseSink.write sink r3StreamPiece2
          let _ ← ResponseSink.end sink
          pure ()
        pure (.streaming head { trailers := #[], produce := producer })
    let client (path : ByteArray) :
        LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
      let finiteWire ← withUnixClient path fun client =>
        unixSendShutdownReadAll client (h1CloseRequest r3FiniteTarget)
      let streamWire ← withUnixClient path fun client =>
        unixSendShutdownReadAll client (h1CloseRequest r3StreamTarget)
      pure (finiteWire, streamWire)
    let run ← withTempSocketPath fun path => withUnixRoute (some 2) path () handler client
    let mut ok := true
    ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the half-close clients complete" (errorTag error)
        ok := false
    | .ok (finiteWire, streamWire) => do
        ok := (← checkWireResponse s!"{label}: finite half-close response"
          finiteWire 200 r3FiniteBody (keepAlive := false)) && ok
        ok := (← checkStreamingWireResponse s!"{label}: streaming half-close response"
          streamWire 200 (r3StreamPiece1 ++ r3StreamPiece2)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R4: abort before first byte and midstream -/

def r4ControlTarget : String := "/unix/r4/control"
def r4AbortBodyTarget : String := "/unix/r4/abort-body"
def r4AbortStreamTarget : String := "/unix/r4/abort-stream"
def r4ControlBody : ByteArray := "r4-control-body".toUTF8
def r4StreamPiece1 : ByteArray := "r4-stream-piece-one".toUTF8
def r4StreamPiece2 : ByteArray := "r4-stream-piece-two".toUTF8
def r4BodyClosedDetail : String :=
  s!"request body framing refused: {reprStr (Http.Wire.WireError.bodyTooShort 13)}"

structure R4HandlerLog where
  targets : Array String := #[]
  bodyError? : Option String := none
  abortStreamProceeded : Bool := false

def runR4 : IO Bool := do
  let label := "R4 abort-before-first-byte-and-midstream"
  try
    let handlerLog ← Std.Mutex.new ({} : R4HandlerLog)
    let piece1Signal ← Signal.new Unit
    let abortStreamGate ← ChannelGate.new
    let handler : PinnedResponsePlanHandler Unit := fun () request => do
      let target := request.head.target
      pinnedIO (handlerLog.atomically do
        set { (← get) with targets := (← get).targets.push target })
      if target == r4ControlTarget then
        let _ ← request.body.next
        let response ← pinnedIO (responseWithLength 200 r4ControlBody)
        pure (.finite response)
      else if target == r4AbortBodyTarget then
        let observation ← pinnedObserveBody request.body
        pinnedIO (handlerLog.atomically do
          set { (← get) with bodyError? := observation.error? })
        match observation.error? with
        | some detail => throw (.userError detail)
        | none => throw (.userError "the aborted body unexpectedly completed")
      else if target == r4AbortStreamTarget then
        let head : StreamingResponseHead :=
          { version := Version.http11, status := { code := 200 }, headers := #[] }
        let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
          let _ ← ResponseSink.write sink r4StreamPiece1
          Signal.sendPinned piece1Signal ()
          ChannelGate.waitPinned abortStreamGate
          pinnedIO (handlerLog.atomically do
            set { (← get) with abortStreamProceeded := true })
          let _ ← ResponseSink.write sink r4StreamPiece2
          let _ ← ResponseSink.end sink
          pure ()
        pure (.streaming head { trailers := #[], produce := producer })
      else
        let response ← pinnedIO (responseWithLength 200 r4ControlBody)
        pure (.finite response)
    let client (path : ByteArray) :
        LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
      -- Abort before first byte.
      unixAbortClient path ByteArray.empty
      -- Control following the pre-byte abort.
      let control1 ← withUnixClient path fun client =>
        unixSendCloseReadAll client (h1CloseRequest r4ControlTarget)
      -- Mid-request-body abort: send a partial fixed body and close.
      let partialRequest :=
        ("POST " ++ r4AbortBodyTarget ++ " HTTP/1.1\r\nHost: unix-check\r\nContent-Length: 16\r\n\r\n"
          ++ "abc").toUTF8
      unixAbortClient path partialRequest
      -- Mid-response abort: read the committed head and first piece, then close.
      let clientForAbort ← LeanIn.Net.Unix.connector.connect path
      let _ ← (LeanIn.Runtime.Io.send clientForAbort (h1CloseRequest r4AbortStreamTarget) :
        LeanIn.Task.EAsync IO.Error Unit)
      let (_, _head, _rest) ← readHeadPrefixUnix clientForAbort ByteArray.empty
      let _ ← Signal.awaitE piece1Signal
      let chunk1 ← readAtLeastBytesUnix clientForAbort (chunkFrame r4StreamPiece1).size
        ByteArray.empty
      let _ ← (LeanIn.Runtime.Io.closeWait clientForAbort : LeanIn.Task.EAsync IO.Error Unit)
      -- Control following the midstream aborts.
      let control2 ← withUnixClient path fun client =>
        unixSendCloseReadAll client (h1CloseRequest r4ControlTarget)
      pure (control1, chunk1, control2)
    let run ← withTempSocketPath fun path => withUnixRoute (some 5) path () handler client
    let mut ok := true
    ok := (← checkRouteOkRecorded s!"{label}: the count-bounded route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    let failuresOk ← checkEq s!"{label}: onBodyFailure receives exactly one contained failure"
      1 run.failures.size
    ok := failuresOk && ok
    ok := (← checkOneFailure
      s!"{label}: onBodyFailure receives the exact body framing refusal from the mid-body abort"
      (IO.userError r4BodyClosedDetail) run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the abort and control clients complete" (errorTag error)
        ok := false
    | .ok (control1, chunk1, control2) => do
        ok := (← checkWireResponse s!"{label}: control after pre-byte abort"
          control1 200 r4ControlBody (keepAlive := false)) && ok
        ok := (← checkEqBytes s!"{label}: mid-response abort reads the exact first piece chunk"
          (chunkFrame r4StreamPiece1) chunk1) && ok
        ok := (← checkWireResponse s!"{label}: control after midstream aborts"
          control2 200 r4ControlBody (keepAlive := false)) && ok
    let log ← mutexRead handlerLog
    ok := (← checkEq s!"{label}: the pre-byte abort invokes no handler and the others run in order"
      #[r4ControlTarget, r4AbortBodyTarget, r4AbortStreamTarget, r4ControlTarget]
      log.targets) && ok
    ok := (← checkEq s!"{label}: the mid-body abort handler observes the exact body framing refusal"
      (some r4BodyClosedDetail) log.bodyError?) && ok
    ok := (← checkTrue s!"{label}: the mid-response abort producer never proceeded past its gate"
      (!log.abortStreamProceeded)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R5: peer-credential success and static context -/

def r5TargetA : String := "/unix/r5/one"
def r5TargetB : String := "/unix/r5/two"
def r5BodyA : ByteArray := "r5-one-body".toUTF8
def r5BodyB : ByteArray := "r5-two-body".toUTF8

def r5Handler (contexts : Std.Mutex (Array Nat)) (staticContext : Nat) :
    PinnedResponsePlanHandler Nat :=
  fun context request => do
    pinnedIO (mutexPush contexts context)
    let _ ← request.body.next
    if request.head.target == r5TargetA then
      let response ← pinnedIO (responseWithLength 200 r5BodyA)
      pure (.finite response)
    else if request.head.target == r5TargetB then
      let response ← pinnedIO (responseWithLength 200 r5BodyB)
      pure (.finite response)
    else
      let response ← pinnedIO (responseWithLength 200 (toString staticContext).toUTF8)
      pure (.finite response)

def r5KeepAliveClient (path : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ParsedResponse × ParsedResponse) :=
  withUnixClient path fun client => do
    let first ← unixSendThenRead client (h1Request r5TargetA "") .get
    let second ← unixSendThenRead client (h1CloseRequest r5TargetB) .get
    pure (first, second)

def runR5 : IO Bool := do
  let label := "R5 peer-credential-success-and-static-context"
  try
    let mut ok := true
    let reference ← referencePeerCredentials
    let factoryFacts ← Std.Mutex.new (#[] : Array HttpServerLeanin.Admission.ConnectionFacts)
    let factoryStaticContexts ← Std.Mutex.new (#[] : Array Nat)
    let contexts ← Std.Mutex.new (#[] : Array Nat)
    let factory : HttpServerLeanin.Admission.ConnectionFacts → Nat → IO Nat :=
      fun facts staticContext => do
        mutexPush factoryFacts facts
        mutexPush factoryStaticContexts staticContext
        pure 42
    let run ← withTempSocketPath fun path => withUnixRoute (some 1) path 7
      (r5Handler contexts 7) r5KeepAliveClient
      (connectionContext? := some factory)
    ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
    ok := (← checkNoFailures s!"{label}: no connection admission failed"
      run.connectionFailures) && ok
    let announcedPath? ← match run.announcedPath? with
      | some path => pure (some path)
      | none => pure none
    let factsSeen ← mutexRead factoryFacts
    let staticSeen ← mutexRead factoryStaticContexts
    let contextsSeen ← mutexRead contexts
    ok := (← checkEq s!"{label}: the factory ran once for the connection"
      1 factsSeen.size) && ok
    ok := (← checkEq s!"{label}: the factory received the static handler context"
      #[7] staticSeen) && ok
    ok := (← checkEq s!"{label}: every keep-alive request observes the derived context"
      #[42, 42] contextsSeen) && ok
    match factsSeen[0]?, reference, announcedPath? with
    | some facts, .ok refCreds, some announcedPath => do
        ok := (← checkEqBytes s!"{label}: ConnectionFacts.path equals the announced bound path"
          announcedPath facts.path) && ok
        ok := (← checkEq s!"{label}: ConnectionFacts.peerCredentials equals the same-run reference"
          refCreds facts.peerCredentials) && ok
    | _, .error error, _ => do
        reportFailure s!"{label}: the reference peer-credential query succeeds" (errorTag error)
        ok := false
    | _, _, _ => do
        reportFailure s!"{label}: the factory facts and reference credentials were observed"
          "missing facts or announced path"
        ok := false
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the keep-alive client completes" (errorTag error)
        ok := false
    | .ok (first, second) => do
        ok := (← checkParsed s!"{label} first response" first 200 r5BodyA) && ok
        ok := (← checkParsed s!"{label} second response" second 200 r5BodyB) && ok
    -- Same-run `connectionContext? = none` control keeps the static context unchanged.
    let controlContexts ← Std.Mutex.new (#[] : Array Nat)
    let controlHandler : PinnedResponsePlanHandler Nat := fun context request => do
      pinnedIO (mutexPush controlContexts context)
      let _ ← request.body.next
      let response ← pinnedIO (responseWithLength 200 r5BodyA)
      pure (.finite response)
    let controlRun ← withTempSocketPath fun path => withUnixRoute (some 1) path 7
      controlHandler r5KeepAliveClient
    ok := (← checkRouteOkRecorded s!"{label}: the none-factory control route returns .ok ()"
      controlRun.routeOutcome? controlRun.outerError?) && ok
    let controlSeen ← mutexRead controlContexts
    ok := (← checkEq s!"{label}: connectionContext? = none keeps the static context unchanged"
      #[7, 7] controlSeen) && ok
    match controlRun.clientResult with
    | .error error => do
        reportFailure s!"{label}: the none-factory control client completes" (errorTag error)
        ok := false
    | .ok (first, second) => do
        ok := (← checkParsed s!"{label} none-control first" first 200 r5BodyA) && ok
        ok := (← checkParsed s!"{label} none-control second" second 200 r5BodyA) && ok
    -- ConnectionFacts value semantics: BEq, DecidableEq, differing path and custom Repr.
    match reference, announcedPath? with
    | .ok refCreds, some announcedPath => do
        let factsA : HttpServerLeanin.Admission.ConnectionFacts :=
          { path := announcedPath, peerCredentials := refCreds }
        let factsSame : HttpServerLeanin.Admission.ConnectionFacts :=
          { path := announcedPath, peerCredentials := refCreds }
        let factsOtherPath : HttpServerLeanin.Admission.ConnectionFacts :=
          { path := announcedPath ++ "x".toUTF8, peerCredentials := refCreds }
        ok := (← checkTrue
          s!"{label}: ConnectionFacts with identical path and credentials compare equal under BEq"
          (factsA == factsSame)) && ok
        ok := (← checkTrue
          s!"{label}: ConnectionFacts with identical path and credentials decide equal under DecidableEq"
          (decide (factsA = factsSame))) && ok
        ok := (← checkTrue
          s!"{label}: ConnectionFacts with a differing path compare unequal under BEq"
          (factsA != factsOtherPath)) && ok
        ok := (← checkTrue
          s!"{label}: ConnectionFacts with a differing path decide unequal under DecidableEq"
          (!(decide (factsA = factsOtherPath)))) && ok
        let rendered := reprStr factsA
        let reprOk := rendered.startsWith "ConnectionFacts(path := " &&
          rendered.contains "peerCredentials := " && rendered.contains (reprStr refCreds)
        ok := (← checkThat
          s!"{label}: ConnectionFacts renders through its custom Repr"
          s!"observed {reprStr rendered}" reprOk) && ok
    | _, _ => pure ()
    -- Injected call-counting credentialReader? returns the real reference snapshot:
    -- one call per connection at body entry, on the owner lane, before factory/onAccepted?/handler.
    match reference with
    | .ok refCreds => do
        let readerCalls ← IO.mkRef (0 : Nat)
        let readerTids ← Std.Mutex.new (#[] : Array Nat)
        let events ← Std.Mutex.new (#[] : Array String)
        let injectedFacts ←
          Std.Mutex.new (#[] : Array HttpServerLeanin.Admission.ConnectionFacts)
        let injectedStaticContexts ← Std.Mutex.new (#[] : Array Nat)
        let injectedContexts ← Std.Mutex.new (#[] : Array Nat)
        let reader : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
            (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials) :=
          fun _pc => do
            pinnedIO (readerCalls.modify fun n => n + 1)
            let tid ← pinnedIO tidNow
            pinnedIO (mutexPush readerTids tid)
            pinnedIO (mutexPush events "credential")
            pure (.ok refCreds)
        let injectedFactory : HttpServerLeanin.Admission.ConnectionFacts → Nat → IO Nat :=
          fun facts staticContext => do
            mutexPush events "factory"
            mutexPush injectedFacts facts
            mutexPush injectedStaticContexts staticContext
            pure 77
        let injectedHandler : PinnedResponsePlanHandler Nat := fun context request => do
          pinnedIO (mutexPush events "handler")
          pinnedIO (mutexPush injectedContexts context)
          let _ ← request.body.next
          if request.head.target == r5TargetA then
            let response ← pinnedIO (responseWithLength 200 r5BodyA)
            pure (.finite response)
          else if request.head.target == r5TargetB then
            let response ← pinnedIO (responseWithLength 200 r5BodyB)
            pure (.finite response)
          else
            let response ← pinnedIO (responseWithLength 404 "r5-unknown".toUTF8)
            pure (.finite response)
        let injectRun ← withTempSocketPath fun path =>
          withUnixRoute (some 1) path 7 injectedHandler r5KeepAliveClient
            (observe? := some (fun _ => mutexPush events "accepted"))
            (connectionContext? := some injectedFactory)
            (credentialReader? := some reader)
        let mut injectedOk := true
        injectedOk := (← checkRouteOkRecorded
          s!"{label}: the injected-reader route returns .ok ()"
          injectRun.routeOutcome? injectRun.outerError?) && injectedOk
        injectedOk := (← checkNoFailures
          s!"{label}: the injected-reader route reports no connection body failure"
          injectRun.failures) && injectedOk
        injectedOk := (← checkNoFailures
          s!"{label}: the injected-reader route reports no connection admission failure"
          injectRun.connectionFailures) && injectedOk
        injectedOk := (← checkEq
          s!"{label}: the injected credentialReader? ran exactly once for the keep-alive connection"
          1 (← readerCalls.get)) && injectedOk
        let readerRouteTid? ← checkCallerTidPair
          s!"{label} injected reader" injectRun.callerTid? injectRun.callerLoopTid?
        let readerTidsSeen ← mutexRead readerTids
        injectedOk := (← checkEq
          s!"{label}: the injected credentialReader? recorded one owner-lane TID"
          1 readerTidsSeen.size) && injectedOk
        injectedOk := (← checkHandlerTids
          s!"{label}: the injected credentialReader? ran on the route-call owner-lane TID"
          readerTidsSeen readerRouteTid?) && injectedOk
        let eventsSeen ← mutexRead events
        injectedOk := (← checkEq
          s!"{label}: callback order is credential, factory, accepted, handler, handler"
          #["credential", "factory", "accepted", "handler", "handler"] eventsSeen) && injectedOk
        let injectedFactsSeen ← mutexRead injectedFacts
        let injectedStaticSeen ← mutexRead injectedStaticContexts
        injectedOk := (← checkEq
          s!"{label}: the factory ran once with the injected-reader connection facts"
          1 injectedFactsSeen.size) && injectedOk
        injectedOk := (← checkEq
          s!"{label}: the injected-reader factory received the static handler context"
          #[7] injectedStaticSeen) && injectedOk
        match injectedFactsSeen[0]?, injectRun.announcedPath? with
        | some facts, some injectedPath => do
            injectedOk := (← checkEqBytes
              s!"{label}: injected-reader ConnectionFacts.path equals the announced bound path"
              injectedPath facts.path) && injectedOk
            injectedOk := (← checkEq
              s!"{label}: injected-reader ConnectionFacts.peerCredentials equals the returned snapshot unchanged"
              refCreds facts.peerCredentials) && injectedOk
        | _, _ => do
            reportFailure
              s!"{label}: injected-reader ConnectionFacts and announced path were observed"
              "missing facts or announced path"
            injectedOk := false
        let injectedContextsSeen ← mutexRead injectedContexts
        injectedOk := (← checkEq
          s!"{label}: every keep-alive request observes the injected factory's derived context"
          #[77, 77] injectedContextsSeen) && injectedOk
        match injectRun.clientResult with
        | .error error => do
            reportFailure s!"{label}: the injected-reader keep-alive client completes"
              (errorTag error)
            injectedOk := false
        | .ok (first, second) => do
            injectedOk := (← checkParsed
              s!"{label} injected-reader first response" first 200 r5BodyA) && injectedOk
            injectedOk := (← checkParsed
              s!"{label} injected-reader second response" second 200 r5BodyB) && injectedOk
        ok := injectedOk && ok
    | .error error => do
        reportFailure s!"{label}: the reference peer-credential query succeeds"
          (errorTag error)
        ok := false
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R6: factory ordering before head and accepted -/

def r6TargetA : String := "/unix/r6/one"
def r6TargetB : String := "/unix/r6/two"
def r6BodyA : ByteArray := "r6-one-body".toUTF8
def r6BodyB : ByteArray := "r6-two-body".toUTF8

def runR6 : IO Bool := do
  let label := "R6 factory-once-before-head-and-accepted"
  try
    let events ← Std.Mutex.new (#[] : Array String)
    let contexts ← Std.Mutex.new (#[] : Array Nat)
    let factoryEntered ← ChannelGate.new
    let factoryRelease ← ChannelGate.new
    let factoryCalls ← Std.Mutex.new (0 : Nat)
    let reference ← referencePeerCredentials
    let credentialReader : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
        (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials) :=
      fun pc => do
        pinnedIO (mutexPush events "credential")
        LeanIn.Net.Unix.pinnedPeerCredentials pc
    let factory : HttpServerLeanin.Admission.ConnectionFacts → Nat → IO Nat :=
      fun _facts _staticContext => do
        mutexIncrement factoryCalls
        mutexPush events "factory"
        factoryEntered.release
        factoryRelease.wait
        pure 55
    let observe : Option Nat → IO Unit := fun _ => mutexPush events "accepted"
    let handler : PinnedResponsePlanHandler Nat := fun context request => do
      pinnedIO (mutexPush events "handler")
      pinnedIO (mutexPush contexts context)
      let _ ← request.body.next
      if request.head.target == r6TargetA then
        let response ← pinnedIO (responseWithLength 200 r6BodyA)
        pure (.finite response)
      else
        let response ← pinnedIO (responseWithLength 200 r6BodyB)
        pure (.finite response)
    let client (path : ByteArray) :
        LeanIn.Task.EAsync IO.Error (ParsedResponse × ParsedResponse × Array String × Nat) :=
      withUnixClient path fun client => do
        -- The factory must enter before any request bytes exist: it is gated at connection
        -- body entry, and only after it enters does the client send its first request.
        let _ ← ChannelGate.waitE factoryEntered
        let _ ← (LeanIn.Runtime.Io.send client (h1Request r6TargetA "") :
          LeanIn.Task.EAsync IO.Error Unit)
        let eventsBeforeRelease ← monadLift (mutexRead events : IO (Array String))
        monadLift (factoryRelease.release : IO Unit)
        let first ← readDecodedResponseUnix client .get
          (Http.Wire.DecoderState.initialFor .get) none ByteArray.empty
        let second ← unixSendThenRead client (h1CloseRequest r6TargetB) .get
        let _ ← unixExpectClosed client
        let calls ← monadLift (mutexRead factoryCalls : IO Nat)
        pure (first, second, eventsBeforeRelease, calls)
    let run ← withTempSocketPath fun path => withUnixRoute (some 1) path 3 handler client
      (observe? := some observe)
      (connectionContext? := some factory)
      (credentialReader? := some credentialReader)
    let mut ok := true
    ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failed" run.failures) && ok
    ok := (← checkNoFailures s!"{label}: no connection admission failed"
      run.connectionFailures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the ordering client completes" (errorTag error)
        ok := false
    | .ok (first, second, eventsBeforeRelease, calls) => do
        ok := (← checkEq
          s!"{label}: while the factory is gated the credential read and factory have run and no accepted/handler has run"
          #["credential", "factory"] eventsBeforeRelease) && ok
        ok := (← checkEq s!"{label}: the factory was called exactly once" 1 calls) && ok
        ok := (← checkParsed s!"{label} first response" first 200 r6BodyA) && ok
        ok := (← checkParsed s!"{label} second response" second 200 r6BodyB) && ok
    let eventsSeen ← mutexRead events
    ok := (← checkEq s!"{label}: callback order is credential, factory, accepted, handler, handler"
      #["credential", "factory", "accepted", "handler", "handler"] eventsSeen) && ok
    let contextsSeen ← mutexRead contexts
    ok := (← checkEq s!"{label}: every keep-alive request observes the derived immutable context"
      #[55, 55] contextsSeen) && ok
    match reference with
    | .error error => do
        reportFailure s!"{label}: the reference credential query succeeds" (errorTag error)
        ok := false
    | .ok _ => pure ()
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R7: fail-closed credential failure with limits control -/

def r7Limits : RequestLimits :=
  { maxHeadBytes := 512, maxHeaderFields := 4, maxBodyBytes := some 4 }
def r7ControlBody : ByteArray := "r7-control".toUTF8
def r7HeadOverTarget : String := "/unix/r7/head-over"
def r7BodyOverTarget : String := "/unix/r7/body-over"
def r7ControlTarget : String := "/unix/r7/control"

def r7Handler (invocations : Std.Mutex (Array String)) :
    PinnedResponsePlanHandler Unit :=
  fun () request => do
    pinnedIO (mutexPush invocations request.head.target)
    let _ ← request.body.next
    let response ← pinnedIO (responseWithLength 200 r7ControlBody)
    pure (.finite response)

def r7Client (path : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let failedWire ← unixBestEffortExchange path (h1CloseRequest r7ControlTarget)
    let headOverWire ← withUnixClient path fun second => do
      let _ ← (LeanIn.Runtime.Io.send second (paddedRequest r7HeadOverTarget 513) :
        LeanIn.Task.EAsync IO.Error Unit)
      unixReadToEnd second
    let bodyOverWire ← withUnixClient path fun third =>
      unixSendCloseReadAll third (fixedCloseRequest r7BodyOverTarget ("abcde".toUTF8))
    let controlWire ← withUnixClient path fun fourth =>
      unixSendCloseReadAll fourth (fixedCloseRequest r7ControlTarget ("abcd".toUTF8))
    pure (failedWire, headOverWire, bodyOverWire, controlWire)

def checkFixedRefusal (label : String) (wire : ByteArray) (expectedStatus : Nat) : IO Bool := do
  match decodeResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      let statusOk ← checkEq s!"{label}: refusal status is {expectedStatus}"
        expectedStatus parsed.statusCode
      let bodyOk ← checkEqBytes s!"{label}: refusal carries no body"
        ByteArray.empty parsed.body
      let closeOk ← checkEq s!"{label}: refusal carries exactly Connection: close"
        (#["close"] : Array String) (headerValues parsed.headers "connection")
      pure (statusOk && bodyOk && closeOk)

def r7OverLimitClient (path : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let headOverWire ← withUnixClient path fun client => do
    let _ ← (LeanIn.Runtime.Io.send client (paddedRequest r7HeadOverTarget 513) :
      LeanIn.Task.EAsync IO.Error Unit)
    unixReadToEnd client
  let bodyOverWire ← withUnixClient path fun client =>
    unixSendCloseReadAll client (fixedCloseRequest r7BodyOverTarget ("abcde".toUTF8))
  pure (headOverWire, bodyOverWire)

def runR7Arm (label : String) (credentialError : LeanIn.Net.Unix.PeerCredentialsError)
    (expectedLiteral : String) : IO Bool := do
  let readerCalls ← IO.mkRef (0 : Nat)
  let reader : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
      (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials) :=
    fun pc => do
      let index ← pinnedIO (readerCalls.modifyGet fun n => (n, n + 1))
      if index == 0 then
        pure (.error credentialError)
      else
        LeanIn.Net.Unix.pinnedPeerCredentials pc
  let invocations ← Std.Mutex.new (#[] : Array String)
  let rec ← TelemetryRec.new
  let run ← withTempSocketPath fun path => withUnixRoute (some 4) path ()
    (r7Handler invocations) r7Client
    (requestLimits := r7Limits)
    (observe? := some (fun _ => pure ()))
    (telemetry? := some rec.telemetry)
    (credentialReader? := some reader)
  let mut ok := true
  ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
    run.routeOutcome? run.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: no connection body failure is reported" run.failures) && ok
  ok := (← checkOneFailure s!"{label}: onConnectionFailure receives the exact mapped IO.Error once"
    (IO.userError expectedLiteral) run.connectionFailures) && ok
  let mappingOk :=
    sameError (HttpServerLeanin.Admission.peerCredentialsError credentialError)
      (IO.userError expectedLiteral)
  ok := (← checkTrue s!"{label}: Admission.peerCredentialsError maps the typed error to that exact value"
    mappingOk) && ok
  let invoked ← mutexRead invocations
  ok := (← checkEq s!"{label}: only the following valid control reaches the handler"
    #[r7ControlTarget] invoked) && ok
  ok := (← checkEq s!"{label}: onAccepted? ran only for the three admitted connections"
    3 run.accepted.size) && ok
  let starts ← rec.starts.get
  ok := (← checkEq s!"{label}: the failed credential connection starts no request lifecycle"
    3 starts.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the fail-closed and following clients complete" (errorTag error)
      ok := false
  | .ok (failedWire, headOverWire, bodyOverWire, controlWire) => do
      ok := (← checkEqBytes s!"{label}: the failed credential connection observes zero response bytes (EOF)"
        ByteArray.empty failedWire) && ok
      ok := (← checkFixedRefusal s!"{label}: configured head limit still refuses identically"
        headOverWire 431) && ok
      ok := (← checkFixedRefusal s!"{label}: configured fixed-body limit still refuses identically"
        bodyOverWire 413) && ok
      ok := (← checkWireResponse s!"{label}: following connection serves an exact control response"
        controlWire 200 r7ControlBody (keepAlive := false)) && ok
      let freshInvocations ← Std.Mutex.new (#[] : Array String)
      let freshRun ← withTempSocketPath fun freshPath =>
        withUnixRoute (some 2) freshPath () (r7Handler freshInvocations) r7OverLimitClient
          (requestLimits := r7Limits)
      ok := (← checkRouteOkRecorded
        s!"{label}: the fresh same-limits control route returns .ok ()"
        freshRun.routeOutcome? freshRun.outerError?) && ok
      ok := (← checkNoFailures
        s!"{label}: the fresh same-limits control reports no connection body failure"
        freshRun.failures) && ok
      match freshRun.clientResult with
      | .error error => do
          reportFailure s!"{label}: the fresh same-limits over-cap control client completes"
            (errorTag error)
          ok := false
      | .ok (freshHeadOver, freshBodyOver) => do
          ok := (← checkEqBytes
            s!"{label}: configured head-limit refusal equals a fresh control's refusal byte-for-byte"
            freshHeadOver headOverWire) && ok
          ok := (← checkEqBytes
            s!"{label}: configured fixed-body-limit refusal equals a fresh control's refusal byte-for-byte"
            freshBodyOver bodyOverWire) && ok
      let freshInvoked ← mutexRead freshInvocations
      ok := (← checkEq
        s!"{label}: the fresh same-limits control invokes no handler" #[] freshInvoked) && ok
  pure ok

def runR7 : IO Bool := do
  let label := "R7 fail-closed-credential-error-with-limits-control"
  try
    let unsupportedOk ← runR7Arm (label ++ " unsupported") .unsupported
      "Unix peer credentials are unsupported on this host"
    let unavailableCause := "check-credential-unavailable"
    let unavailableOk ← runR7Arm (label ++ " unavailable")
      (.unavailable unavailableCause)
      s!"Unix peer credentials are unavailable: {unavailableCause}"
    pure (unsupportedOk && unavailableOk)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R8: fail-closed factory failure and callback error -/

def r8Target : String := "/unix/r8/control"
def r8ControlBody : ByteArray := "r8-control-body".toUTF8
def r8FactoryError : IO.Error := IO.userError "check-unix-factory-boom"
def r8CallbackError : IO.Error := IO.userError "check-unix-connection-callback-boom"

def r8Handler (contexts : Std.Mutex (Array Nat)) :
    PinnedResponsePlanHandler Nat :=
  fun context request => do
    pinnedIO (mutexPush contexts context)
    let _ ← request.body.next
    let response ← pinnedIO (responseWithLength 200 r8ControlBody)
    pure (.finite response)

def runR8 : IO Bool := do
  let label := "R8 fail-closed-factory-error-and-callback-error"
  try
    let mut ok := true
    -- First route: factory throws on the first connection, then derives the next context.
    let factoryCalls ← IO.mkRef (0 : Nat)
    let factory : HttpServerLeanin.Admission.ConnectionFacts → Nat → IO Nat :=
      fun _facts staticContext => do
        let index ← factoryCalls.modifyGet fun n => (n, n + 1)
        if index == 0 then throw r8FactoryError
        else pure (staticContext + 1)
    let contexts ← Std.Mutex.new (#[] : Array Nat)
    let rec ← TelemetryRec.new
    let client (path : ByteArray) :
        LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
        let failedWire ← unixBestEffortExchange path (h1CloseRequest r8Target)
        let controlWire ← withUnixClient path fun second =>
          unixSendCloseReadAll second (h1CloseRequest r8Target)
        pure (failedWire, controlWire)
    let run ← withTempSocketPath fun path => withUnixRoute (some 2) path 10
      (r8Handler contexts) client
      (observe? := some (fun _ => pure ()))
      (connectionContext? := some factory)
      (telemetry? := some rec.telemetry)
    ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failure is reported" run.failures) && ok
    ok := (← checkOneFailure s!"{label}: onConnectionFailure receives the exact thrown factory error once"
      r8FactoryError run.connectionFailures) && ok
    ok := (← checkEq s!"{label}: onAccepted? ran only for the following control"
      1 run.accepted.size) && ok
    let contextsSeen ← mutexRead contexts
    ok := (← checkEq s!"{label}: only the following control invokes the handler with derived context"
      #[11] contextsSeen) && ok
    let starts ← rec.starts.get
    ok := (← checkEq s!"{label}: the throwing factory connection starts no request lifecycle"
      1 starts.size) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the fail-closed factory and control clients complete"
          (errorTag error)
        ok := false
    | .ok (failedWire, controlWire) => do
        ok := (← checkEqBytes s!"{label}: the factory failure connection observes zero response bytes (EOF)"
          ByteArray.empty failedWire) && ok
        ok := (← checkWireResponse s!"{label}: the route keeps serving the exact control"
          controlWire 200 r8ControlBody (keepAlive := false)) && ok
    -- Second route: a throwing onConnectionFailure becomes the route's .failed callback error.
    let callbackSeen ← Std.Mutex.new (#[] : Array IO.Error)
    let throwingFactory : HttpServerLeanin.Admission.ConnectionFacts → Nat → IO Nat :=
      fun _facts _staticContext => throw r8FactoryError
    let throwingCallback : IO.Error → IO Unit := fun error => do
      mutexPush callbackSeen error
      throw r8CallbackError
    let clientB (path : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray :=
      unixBestEffortExchange path (h1CloseRequest r8Target)
    let emptyContexts ← Std.Mutex.new (#[] : Array Nat)
    let runB ← withTempSocketPath fun path => withUnixRoute (some 1) path 10
      (r8Handler emptyContexts) clientB
      (connectionContext? := some throwingFactory)
      (onConnectionFailure? := some throwingCallback)
    ok := (← checkRouteFailed
      s!"{label}: a throwing onConnectionFailure becomes the exact .failed callback error"
      r8CallbackError runB.routeOutcome? runB.outerError?) && ok
    let callbackErrors ← mutexRead callbackSeen
    ok := (← checkOneFailure
      s!"{label}: the throwing callback received the exact factory error once"
      r8FactoryError callbackErrors) && ok
    match runB.clientResult with
    | .error error => do
        reportFailure s!"{label}: the callback-error connection client completes" (errorTag error)
        ok := false
    | .ok wire => do
        ok := (← checkEqBytes s!"{label}: the callback-error connection observes zero response bytes (EOF)"
          ByteArray.empty wire) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R9: request/limit lifecycle independence -/

def r9MaxHeadBytes : Nat := 512
def r9MaxHeaderFields : Nat := 4
def r9MaxBodyBytes : Nat := 4
def r9Limits : RequestLimits :=
  { maxHeadBytes := r9MaxHeadBytes,
    maxHeaderFields := r9MaxHeaderFields,
    maxBodyBytes := some r9MaxBodyBytes }

def r9FixedControlTarget : String := "/unix/r9/fixed-control"
def r9ChunkedControlTarget : String := "/unix/r9/chunked-control"
def r9TrailerControlTarget : String := "/unix/r9/trailer-control"
def r9ChunkOverTarget : String := "/unix/r9/chunk-over"
def r9TrailerOverTarget : String := "/unix/r9/trailer-over"
def r9FinalControlTarget : String := "/unix/r9/final-control"
def r9FixedControlBody : ByteArray := "r9-fixed-control-body".toUTF8
def r9ChunkedControlBody : ByteArray := "r9-chunked-control-body".toUTF8
def r9TrailerControlBody : ByteArray := "r9-trailer-control-body".toUTF8
def r9FinalControlBody : ByteArray := "r9-final-control-body".toUTF8
def r9CandidateBody : ByteArray := "r9-candidate-body".toUTF8

def r9Handler (invoked : Std.Mutex (Array String))
    (observations : Std.Mutex (Array (String × BodyObs))) :
    PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (mutexPush invoked target)
    if target == r9ChunkOverTarget || target == r9TrailerOverTarget then
      let observation ← pinnedObserveBody request.body
      pinnedIO (mutexPush observations (target, observation))
      let response ← pinnedIO (responseWithLength 200 r9CandidateBody)
      pure (.finite response)
    else if target == r9FixedControlTarget then
      let _ ← request.body.next
      let response ← pinnedIO (responseWithLength 200 r9FixedControlBody)
      pure (.finite response)
    else if target == r9ChunkedControlTarget then
      let _ ← pinnedObserveBody request.body
      let response ← pinnedIO (responseWithLength 200 r9ChunkedControlBody)
      pure (.finite response)
    else if target == r9TrailerControlTarget then
      let _ ← pinnedObserveBody request.body
      let response ← pinnedIO (responseWithLength 200 r9TrailerControlBody)
      pure (.finite response)
    else if target == r9FinalControlTarget then
      let _ ← request.body.next
      let response ← pinnedIO (responseWithLength 200 r9FinalControlBody)
      pure (.finite response)
    else
      let response ← pinnedIO (responseWithLength 404 "r9-not-found".toUTF8)
      pure (.finite response)

structure R9Outcomes where
  fixedControl : ByteArray
  chunkedControl : ByteArray
  trailerControl : ByteArray
  headOver : ByteArray
  fieldOver : ByteArray
  bodyOver : ByteArray
  chunkOver : ByteArray
  trailerOver : ByteArray
  finalControl : ByteArray

def r9Client (path : ByteArray) : LeanIn.Task.EAsync IO.Error R9Outcomes := do
    let fixedControl ← withUnixClient path fun c =>
      unixSendCloseReadAll c (fixedCloseRequest r9FixedControlTarget ("abcd".toUTF8))
    let chunkedControl ← withUnixClient path fun c =>
      unixSendCloseReadAll c (chunkedCloseRequest r9ChunkedControlTarget ["abcd".toUTF8])
    let trailerControl ← withUnixClient path fun c =>
      unixSendCloseReadAll c
        (("POST " ++ r9TrailerControlTarget ++ " HTTP/1.1\r\nHost: unix-check\r\n"
          ++ "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
          ++ "3\r\nabc\r\n0\r\n"
          ++ "X-Trailer-0: 0\r\nX-Trailer-1: 1\r\n"
          ++ "X-Trailer-2: 2\r\nX-Trailer-3: 3\r\n\r\n").toUTF8)
    let headOver ← withUnixClient path fun c => do
      let _ ← (LeanIn.Runtime.Io.send c
        (paddedRequest "/unix/r9/head-over" (r9MaxHeadBytes + 1)) :
        LeanIn.Task.EAsync IO.Error Unit)
      unixReadToEnd c
    let fieldOver ← withUnixClient path fun c =>
      unixSendCloseReadAll c (h1Request "/unix/r9/field-over"
        "Connection: close\r\nX-1: a\r\nX-2: b\r\nX-3: c\r\nX-4: d\r\n")
    let bodyOver ← withUnixClient path fun c =>
      unixSendCloseReadAll c (fixedCloseRequest "/unix/r9/body-over" ("abcde".toUTF8))
    let chunkOver ← withUnixClient path fun c =>
      unixSendCloseReadAll c (chunkedCloseRequest r9ChunkOverTarget ["abcde".toUTF8])
    let trailerOver ← withUnixClient path fun c =>
      unixSendCloseReadAll c
        (("POST " ++ r9TrailerOverTarget ++ " HTTP/1.1\r\nHost: unix-check\r\n"
          ++ "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
          ++ "3\r\nabc\r\n0\r\n"
          ++ "X-Trailer-0: 0\r\nX-Trailer-1: 1\r\nX-Trailer-2: 2\r\n"
          ++ "X-Trailer-3: 3\r\nX-Trailer-4: 4\r\n\r\n").toUTF8)
    let finalControl ← withUnixClient path fun c =>
      unixSendCloseReadAll c (fixedCloseRequest r9FinalControlTarget ("abcd".toUTF8))
    pure { fixedControl := fixedControl, chunkedControl := chunkedControl,
           trailerControl := trailerControl, headOver := headOver, fieldOver := fieldOver,
           bodyOver := bodyOver, chunkOver := chunkOver, trailerOver := trailerOver,
           finalControl := finalControl }

def runR9 : IO Bool := do
  let label := "R9 request-limit-lifecycle-independence"
  try
    let invoked ← Std.Mutex.new (#[] : Array String)
    let observations ← Std.Mutex.new (#[] : Array (String × BodyObs))
    let handler := r9Handler invoked observations
    let run ← withTempSocketPath fun path => withUnixRoute (some 9) path () handler r9Client
      (requestLimits := r9Limits)
    let mut ok := true
    ok := (← checkRouteOkRecorded s!"{label}: the route returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkNoFailures s!"{label}: no connection body failure is reported" run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the limit and control clients complete" (errorTag error)
        ok := false
    | .ok outcomes => do
        ok := (← checkWireResponse s!"{label}: fixed in-limit control" outcomes.fixedControl
          200 r9FixedControlBody (keepAlive := false)) && ok
        ok := (← checkWireResponse s!"{label}: chunked in-limit control" outcomes.chunkedControl
          200 r9ChunkedControlBody (keepAlive := false)) && ok
        ok := (← checkWireResponse s!"{label}: trailer in-limit control" outcomes.trailerControl
          200 r9TrailerControlBody (keepAlive := false)) && ok
        ok := (← checkFixedRefusal s!"{label}: head over maxHeadBytes" outcomes.headOver 431) && ok
        ok := (← checkFixedRefusal s!"{label}: field count over maxHeaderFields"
          outcomes.fieldOver 431) && ok
        ok := (← checkFixedRefusal s!"{label}: fixed body over maxBodyBytes"
          outcomes.bodyOver 413) && ok
        ok := (← checkEqBytes s!"{label}: over-limit chunked body suppresses the response"
          ByteArray.empty outcomes.chunkOver) && ok
        ok := (← checkEqBytes s!"{label}: over-limit trailer section suppresses the response"
          ByteArray.empty outcomes.trailerOver) && ok
        ok := (← checkWireResponse s!"{label}: final in-limit control" outcomes.finalControl
          200 r9FinalControlBody (keepAlive := false)) && ok
    let invokedSeen ← mutexRead invoked
    ok := (← checkEq
      s!"{label}: only controls and the two streaming-over-limit requests reach the handler"
      #[r9FixedControlTarget, r9ChunkedControlTarget, r9TrailerControlTarget,
        r9ChunkOverTarget, r9TrailerOverTarget, r9FinalControlTarget] invokedSeen) && ok
    let observationsSeen ← mutexRead observations
    let observationFor (target : String) : Option BodyObs :=
      observationsSeen.findSome? fun entry => if entry.1 == target then some entry.2 else none
    match observationFor r9ChunkOverTarget, observationFor r9TrailerOverTarget with
    | some chunkOver, some trailerOver => do
        let expectedChunkError :=
          s!"the request body exceeds the configured limit of {r9MaxBodyBytes} bytes"
        let chunkErrorOk :=
          match chunkOver.error? with
          | some detail => detail == expectedChunkError && !chunkOver.sawEnd
          | none => false
        ok := (← checkThat
          s!"{label}: the over-limit chunked reader reports the configured body-cap error"
          s!"observed error {reprStr chunkOver.error?} and end {chunkOver.sawEnd}"
          chunkErrorOk) && ok
        let trailerErrorOk :=
          match trailerOver.error? with
          | some detail => detail.contains "trailer" && detail.contains "field limit"
              && !trailerOver.sawEnd
          | none => false
        ok := (← checkThat
          s!"{label}: the over-limit trailer reader reports the trailer field-limit error"
          s!"observed error {reprStr trailerOver.error?} and end {trailerOver.sawEnd}"
          trailerErrorOk) && ok
    | _, _ => do
        reportFailure s!"{label}: the over-limit streaming body observations were recorded"
          s!"observed targets {reprStr (observationsSeen.map Prod.fst)}"
        ok := false
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## R10: stop drain and fresh same-loop route -/

def r10Target : String := "/unix/r10/stop-drain"
def r10ControlTarget : String := "/unix/r10/control"
def r10ControlBody : ByteArray := "r10-fresh-route-control".toUTF8

structure R10ProducerRecord where
  started : Bool := false
  proceeded : Bool := false
  endStatus? : Option ResponseSinkStatus := none

def runStopDrain (label : String) (path1 : ByteArray) : IO Bool := do
  try
    let executor1 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce1 ← PathAnnounce.new
    let route1OutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let outerErrorRef ← IO.mkRef (none : Option IO.Error)
    let routeDoneGate ← ChannelGate.new
    let routeDoneBeforeReleaseRef ← IO.mkRef (none : Option Bool)
    let failures ← Std.Mutex.new (#[] : Array IO.Error)
    let connectionFailures ← Std.Mutex.new (#[] : Array IO.Error)
    let announce1PathRef ← IO.mkRef (none : Option ByteArray)
    let announce1RouteRef ← IO.mkRef (none : Option LeanIn.Runtime.ListenerRoute)
    let announce1Count ← Std.Mutex.new (0 : Nat)
    let producerRecordRef ← IO.mkRef ({} : R10ProducerRecord)
    let handlerCalls ← IO.mkRef (0 : Nat)
    let producerStartedGate ← ChannelGate.new
    let releaseGate ← ChannelGate.new
    let handler1 : PinnedResponsePlanHandler Unit := fun () _ => do
      pinnedIO (handlerCalls.modify fun n => n + 1)
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        pinnedIO (producerRecordRef.modify fun r => { r with started := true })
        pinnedIO producerStartedGate.release
        ChannelGate.waitPinned releaseGate
        pinnedIO (producerRecordRef.modify fun r => { r with proceeded := true })
        let ended ← ResponseSink.end sink
        pinnedIO (producerRecordRef.modify fun r => { r with endStatus? := some ended })
      pure (.streaming head { trailers := #[], produce := producer })
    let server ← IO.asTask (do
        try
          LeanIn.Runtime.withCarrierLoop fun loop => do
            let result1 ← serveH1SinglePinnedStreamingSinkUnix loop executor1 () path1
              handler1
              (count? := none)
              (announce := fun boundPath route => do
                mutexIncrement announce1Count
                announce1PathRef.set (some boundPath)
                announce1RouteRef.set (some route)
                PathAnnounce.publish announce1 boundPath)
              (onBodyFailure := fun error => mutexPush failures error)
              (onConnectionFailure := fun error => mutexPush connectionFailures error)
            route1OutcomeRef.set (some result1)
            let releaseState ← releaseGate.isSet
            routeDoneBeforeReleaseRef.set (some (!releaseState))
            routeDoneGate.release
        catch error =>
          outerErrorRef.set (some error)
          PathAnnounce.fail announce1 error
          throw error)
      _root_.Task.Priority.dedicated
    match ← PathAnnounce.wait announce1 with
    | .error error => do
        reportFailure s!"{label}: the stop-drain route announces its bound path" (errorTag error)
        try executor1.stop catch _error => pure ()
        let _ ← IO.wait server
        LeanIn.Runtime.Io.stop
        pure false
    | .ok _path1 => do
        let controller ← IO.asTask (do
            producerStartedGate.wait
            executor1.stop
            routeDoneGate.wait
            pure ())
          _root_.Task.Priority.dedicated
        let client1Result ← LeanIn.Runtime.withCarrierLoop fun loop => do
          let ce ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          let result : Except IO.Error ByteArray ← try
              LeanIn.Runtime.runOn loop ce (withUnixClient path1 fun client =>
                unixSendCloseReadAll client (h1CloseRequest r10Target))
            catch error => pure (.error error)
          try ce.stop catch _error => pure ()
          pure result
        -- A connection accepted after the stop closes with no body launched; the route
        -- then drains and returns its stopped-lane refusal.
        let stopProbeWire ← LeanIn.Runtime.withCarrierLoop fun loop => do
          let ce ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          let result : Except IO.Error ByteArray ← try
              LeanIn.Runtime.runOn loop ce
                (unixBestEffortExchange path1 (h1CloseRequest r10Target))
            catch error => pure (.error error)
          try ce.stop catch _error => pure ()
          pure result
        let _ ← IO.wait controller
        let _ ← IO.wait server
        try executor1.stop catch _error => pure ()
        let mut ok := true
        let route1Outcome? ← route1OutcomeRef.get
        let outerError? ← outerErrorRef.get
        let record ← producerRecordRef.get
        let failuresSeen ← mutexRead failures
        let connectionFailuresSeen ← mutexRead connectionFailures
        let announce1Path? ← announce1PathRef.get
        let announce1Route? ← announce1RouteRef.get
        let announce1CountSeen ← mutexRead announce1Count
        let doneBeforeRelease? ← routeDoneBeforeReleaseRef.get
        let releaseSet ← releaseGate.isSet
        ok := (← checkRouteRefused
          s!"{label}: the stopped route returns the runtime's exact .error (.refused .stoppedLane)"
          LeanIn.Runtime.PinnedServeRefusal.stoppedLane route1Outcome?) && ok
        ok := (← checkEq s!"{label}: the stopped route announced exactly once"
          1 announce1CountSeen) && ok
        ok := (← checkEqBytes
          s!"{label}: the stopped route announces the exact bound path bytes"
          path1 (announce1Path?.getD ByteArray.empty)) && ok
        ok := (← checkEq s!"{label}: the stopped route announces the exclusive route"
          (some LeanIn.Runtime.ListenerRoute.exclusive) announce1Route?) && ok
        ok := (← checkTrue s!"{label}: the admitted producer started"
          record.started) && ok
        ok := (← checkTrue
          s!"{label}: the admitted producer never proceeded past its unreleased gate"
          (!record.proceeded)) && ok
        ok := (← checkTrue s!"{label}: the producer gate was never released"
          (!releaseSet)) && ok
        ok := (← checkEq s!"{label}: the route returned after the admitted connection drained"
          (some true) doneBeforeRelease?) && ok
        match stopProbeWire with
        | .error error => do
            reportFailure s!"{label}: the post-stop connection closes with no response"
              (errorTag error)
            ok := false
        | .ok wire => do
            ok := (← checkEqBytes
              s!"{label}: the post-stop connection closes with no fabricated response"
              ByteArray.empty wire) && ok
        ok := (← checkOneFailure
          s!"{label}: onBodyFailure receives the exact closed-settlement error once"
          (IO.userError LeanIn.Runtime.pinnedClosedMessage) failuresSeen) && ok
        ok := (← checkEq s!"{label}: no connection admission failed"
          0 connectionFailuresSeen.size) && ok
        ok := (← checkEq
          s!"{label}: only the admitted connection invokes the handler (the post-stop connection does not)"
          1 (← handlerCalls.get)) && ok
        match client1Result with
        | .error error => do
            reportFailure s!"{label}: the stop-drain client reads the committed head to its end"
              (errorTag error)
            ok := false
        | .ok wire => do
            ok := (← checkEqBytes
              s!"{label}: the stop-drain client observes the exact committed head with no body bytes or terminal chunk"
              stopDrainExpectedWire wire) && ok
        ok := (← checkPathAbsentAndRebindable s!"{label} stop path" path1) && ok
        LeanIn.Runtime.Io.stop
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

def runR10 : IO Bool := do
  let label := "R10 stop-drain-and-listener-cleanup"
  let dir ← IO.FS.createTempDir
  let path1 := ((dir / "stop1.sock").toString).toUTF8
  let outcome ← runStopDrain label path1
  try IO.FS.removeDirAll dir catch _ => pure ()
  pure outcome

/-! ## R11: pre-start refusals bind nothing -/

def r11ControlTarget : String := "/unix/r11/control"
def r11ControlBody : ByteArray := "r11-control-body".toUTF8

def r11Handler (calls : IO.Ref Nat) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    pinnedIO (calls.modify fun n => n + 1)
    let _ ← request.body.next
    let response ← pinnedIO (responseWithLength 200 r11ControlBody)
    pure (.finite response)

def r11ValidControl (label : String) (path : ByteArray) : IO Bool := do
  try
    let handlerCalls ← IO.mkRef (0 : Nat)
    let run ← withUnixRoute (some 1) path () (r11Handler handlerCalls)
      (fun boundPath => withUnixClient boundPath fun client =>
        unixSendCloseReadAll client (h1CloseRequest r11ControlTarget))
      (observe? := some (fun _ => pure ()))
    let mut ok := true
    ok := (← checkRouteOkRecorded
      s!"{label}: the valid fresh-loop control returns .ok ()"
      run.routeOutcome? run.outerError?) && ok
    ok := (← checkAnnouncePath s!"{label}: valid control" path run) && ok
    ok := (← checkEq
      s!"{label}: the valid control accepts exactly one connection" 1 run.accepted.size) && ok
    ok := (← checkEq
      s!"{label}: the valid control invokes the handler once" 1 (← handlerCalls.get)) && ok
    ok := (← checkNoFailures
      s!"{label}: the valid control reports no connection body failure" run.failures) && ok
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the valid fresh-loop control client completes"
          (errorTag error)
        ok := false
    | .ok wire => do
        ok := (← checkWireResponse
          s!"{label}: the valid fresh-loop control serves an exact 200 response"
          wire 200 r11ControlBody (keepAlive := false)) && ok
    ok := (← checkTrue
      s!"{label}: the valid fresh-loop control unlinks its path on return"
      (← pathAbsent path)) && ok
    pure ok
  catch error =>
    reportFailure
      s!"{label}: the valid fresh-loop control completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

def r11RefusalArm (label : String) (expected : LeanIn.Runtime.PinnedServeRefusal)
    (probe : ByteArray → IO.Ref Nat → IO.Ref Nat → Std.Mutex (Array IO.Error) →
      IO (Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit))) : IO Bool := do
  withTempSocketPath fun path => do
    let handlerCalls ← IO.mkRef (0 : Nat)
    let announceCalls ← IO.mkRef (0 : Nat)
    let connectionFailures ← Std.Mutex.new (#[] : Array IO.Error)
    let mut ok := true
    ok := (← checkTrue
      s!"{label}: the target path is absent before the refused start"
      (← pathAbsent path)) && ok
    let result ← probe path handlerCalls announceCalls connectionFailures
    match result with
    | .error error => do
        reportFailure s!"{label}: the probe reported no setup exception" (errorTag error)
        ok := false
    | .ok outcome => do
        ok := (← checkRouteRefused
          s!"{label}: the route returns the exact typed refusal {reprStr expected}"
          expected (some outcome)) && ok
    ok := (← checkEq
      s!"{label}: announce was never called" 0 (← announceCalls.get)) && ok
    ok := (← checkEq
      s!"{label}: no handler was invoked" 0 (← handlerCalls.get)) && ok
    let failures ← mutexRead connectionFailures
    ok := (← checkNoFailures
      s!"{label}: no connection admission failure was reported" failures) && ok
    ok := (← checkTrue
      s!"{label}: the target path is still absent after the refused start"
      (← pathAbsent path)) && ok
    let controlOk ← r11ValidControl label path
    pure (ok && controlOk)

def r11StoppedProbe (path : ByteArray) (handlerCalls : IO.Ref Nat)
    (announceCalls : IO.Ref Nat) (connectionFailures : Std.Mutex (Array IO.Error)) :
    IO (Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  executor.stop
  let result : Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit) ← try
      let outcome ← LeanIn.Runtime.withCarrierLoop fun loop =>
        serveH1SinglePinnedStreamingSinkUnix loop executor () path (r11Handler handlerCalls)
          (count? := some 1)
          (announce := fun _ _ => announceCalls.modify fun n => n + 1)
          (onBodyFailure := fun _ => pure ())
          (onConnectionFailure := fun error => mutexPush connectionFailures error)
      pure (.ok outcome)
    catch error => pure (.error error)
  try executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  pure result

def r11NonOwnerProbe (path : ByteArray) (handlerCalls : IO.Ref Nat)
    (announceCalls : IO.Ref Nat) (connectionFailures : Std.Mutex (Array IO.Error)) :
    IO (Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let failureRef ← IO.mkRef (none : Option IO.Error)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let outcome ← serveH1SinglePinnedStreamingSinkUnix loop executor () path
            (r11Handler handlerCalls)
            (count? := some 1)
            (announce := fun _ _ => announceCalls.modify fun n => n + 1)
            (onBodyFailure := fun _ => pure ())
            (onConnectionFailure := fun error => mutexPush connectionFailures error)
          outcomeRef.set (some outcome)
        catch error => failureRef.set (some error))
      _root_.Task.Priority.dedicated
    let _ ← IO.wait probeTask
    pure ()
  try executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  match ← failureRef.get with
  | some error => pure (.error error)
  | none =>
      match ← outcomeRef.get with
      | some outcome => pure (.ok outcome)
      | none => pure (.error (.userError "the non-owner probe recorded no outcome"))

def r11UnregisteredProbe (path : ByteArray) (handlerCalls : IO.Ref Nat)
    (announceCalls : IO.Ref Nat) (connectionFailures : Std.Mutex (Array IO.Error)) :
    IO (Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let failureRef ← IO.mkRef (none : Option IO.Error)
  let cleanupFailureRef ← IO.mkRef (none : Option String)
  let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let loop ← LeanIn.Runtime.Io.CarrierLoop.new
      let probeResult : Except IO.Error Unit ← try
          let outcome ← serveH1SinglePinnedStreamingSinkUnix loop executor () path
            (r11Handler handlerCalls)
            (count? := some 1)
            (announce := fun _ _ => announceCalls.modify fun n => n + 1)
            (onBodyFailure := fun _ => pure ())
            (onConnectionFailure := fun error => mutexPush connectionFailures error)
          outcomeRef.set (some outcome)
          pure (.ok ())
        catch error => pure (.error error)
      match probeResult with
      | .ok () => pure ()
      | .error error => failureRef.set (some error)
      try loop.shutdownAndFree catch error =>
        cleanupFailureRef.set (some (describeErrorText error)))
    _root_.Task.Priority.dedicated
  let _ ← IO.wait probeTask
  try executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  match ← cleanupFailureRef.get with
  | some detail =>
      pure (.error (.userError s!"the unregistered loop cleanup failed: {detail}"))
  | none =>
      match ← failureRef.get with
      | some error => pure (.error error)
      | none =>
          match ← outcomeRef.get with
          | some outcome => pure (.ok outcome)
          | none => pure (.error (.userError "the unregistered probe recorded no outcome"))

def runR11 : IO Bool := do
  let label := "R11 prestart-refusals-bind-nothing"
  try
    let stoppedOk ← r11RefusalArm (label ++ " stopped lane")
      LeanIn.Runtime.PinnedServeRefusal.stoppedLane r11StoppedProbe
    let nonOwnerOk ← r11RefusalArm (label ++ " non-owner thread")
      LeanIn.Runtime.PinnedServeRefusal.nonOwner r11NonOwnerProbe
    let unregisteredOk ← r11RefusalArm (label ++ " unregistered loop")
      LeanIn.Runtime.PinnedServeRefusal.unregisteredThread r11UnregisteredProbe
    pure (stoppedOk && nonOwnerOk && unregisteredOk)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (errorTag (error : IO.Error))
    pure false

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def main : IO UInt32 := do
  let r1 ← runSafe "R1 fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup" runR1
  let r2 ← runSafe "R2 streaming-sink-owner-lane-backpressure-sibling" runR2
  let r3 ← runSafe "R3 half-close-finite-and-streaming" runR3
  let r4 ← runSafe "R4 abort-before-first-byte-and-midstream" runR4
  let r5 ← runSafe "R5 peer-credential-success-and-static-context" runR5
  let r6 ← runSafe "R6 factory-once-before-head-and-accepted" runR6
  let r7 ← runSafe "R7 fail-closed-credential-error-with-limits-control" runR7
  let r8 ← runSafe "R8 fail-closed-factory-error-and-callback-error" runR8
  let r9 ← runSafe "R9 request-limit-lifecycle-independence" runR9
  let r10 ← runSafe "R10 stop-drain-and-listener-cleanup" runR10
  let r11 ← runSafe "R11 prestart-refusals-bind-nothing" runR11
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  let rows : List (String × Bool) := [
    ("R1 fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup", r1),
    ("R2 streaming-sink-owner-lane-backpressure-sibling", r2),
    ("R3 half-close-finite-and-streaming", r3),
    ("R4 abort-before-first-byte-and-midstream", r4),
    ("R5 peer-credential-success-and-static-context", r5),
    ("R6 factory-once-before-head-and-accepted", r6),
    ("R7 fail-closed-credential-error-with-limits-control", r7),
    ("R8 fail-closed-factory-error-and-callback-error", r8),
    ("R9 request-limit-lifecycle-independence", r9),
    ("R10 stop-drain-and-listener-cleanup", r10),
    ("R11 prestart-refusals-bind-nothing", r11)
  ]
  for (label, passed) in rows do
    if passed then
      IO.println s!"ROW PASS {label}"
    else
      IO.println s!"ROW FAIL {label}"
  let ok := rows.all (fun row => row.2) && failures == 0
  IO.println s!"Unix H1 streaming-sink contract: {passes} PASS, {failures} FAIL"
  if ok then do
    IO.println "Unix H1 streaming-sink contract: all assertions passed"
    pure 0
  else do
    IO.println "Unix H1 streaming-sink contract: at least one assertion failed"
    pure 1

end UnixStreamingSinkContract

def main : IO UInt32 := UnixStreamingSinkContract.main
