/-
  Proxy streaming response-sink contract: the public H1 streaming response-sink routes commit and
  flush a response head before running the plan's producer, write backpressured pieces in order,
  end with terminal framing and trailers, expose chunked request trailers, observe downstream
  close and route stop as `.closed`, and preserve the existing finite, keep-alive, head-only and
  status/header policy.

  Actor: a check-owned loopback HTTP/1.1 client on `127.0.0.1` with an ephemeral port and a
  check-owned handler context with in-process channel gates and event registers, driving the
  public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes; the existing
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route is the same-run control where
  stated.

  Boundary: the public route entries, the announced loopback listener/port, raw HTTP/1.1 wire
  bytes parsed by the public `Http.Wire` decoder, the handler-visible `PinnedStreamingRequest`
  body/trailer observations, the producer-visible `ResponseSink` results and `ResponsePlan`
  outcomes, the producer event registers, the route results and the `onBodyFailure` callback. No
  driver, job, wake registration or blocking-pool internal state is reached.

  Rows:
    PS1 `h1-head-flush-pieces-backpressure` — a producer gated before its first write lets the
       client parse the committed head while no body chunk has arrived; releasing the piece gates
       delivers each written piece as its own complete chunk before the next gate, an empty write
       emits no chunk and returns `.ok`, `end` writes the terminal chunk and returns `.ok`, and
       the decoded body is exactly the concatenation of the written pieces; a fixed declared
       `Content-Length` control writes its exact length, while over-supplied and under-supplied
       bodies close the connection after the committed head and after the accepted bytes with no
       complete response, each beside a same-run valid exact-length control.
    PS2 `h1-trailers-and-request-trailers` — a chunked streaming plan with declared trailers
       (`x-trail-a: one`, `x-trail-b: two`) delivers exactly those parsed trailer fields in order
       after the terminal chunk; a fixed-length, no-body and HEAD plan declaring trailers is
       refused before any response byte with the route's failure row beside a valid chunked
       trailer control; a chunked request carrying `x-req-a: alpha` and `x-req-b: beta` delivers
       to `PinnedStreamingRequest.body.next` pieces whose concatenation equals the sent body,
       then `.trailers` fields equal to the sent request trailers, then `.end`, while a chunked
       request without trailers emits no `.trailers` observation and ends.
    PS3 `h1-cancel-peer-close-stop` — after the committed head, the client closes the socket while
       the producer awaits `waitClosed`; `waitClosed` returns `.closed`, the following `status`
       and `write` return `.closed`, the producer log shows no further piece pull, and no
       terminal chunk follows the close; a normal gate-release control completes; an executor
       stop while a streamed producer is gated returns the route without waiting for the gate,
       closes the sink and reports the exact `pinnedClosedMessage` once.
    PS4 `h1-keepalive-finite-headonly-policy` — a completed chunked streaming response keeps the
       connection reusable and the next request on the same connection receives its own exact
       response; a `.finite` plan through the new group route delivers an attested eager fixed
       response with zero reader opens and the exact wire bytes of the existing route's same-run
       control, and bodyless/HEAD controls open nothing; HEAD, 204, 205 and 304 plans commit the
       head with no body and never run the producer; informational status, handler
       `Transfer-Encoding`, duplicate and non-decimal `Content-Length`, 204 `Content-Length` and
       nonzero 205 `Content-Length` are refused before any response byte with the route's failure
       row beside a same-run valid control, while handler `Connection` fields are stripped and
       the route owns the connection field.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-proxy-streaming-sink-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-proxy-streaming-sink-contract'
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
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin

namespace ProxyStreamingSinkContract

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

def checkEqString (label expected actual : String) : IO Bool :=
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

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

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

/-! ## Check-owned mutex registers, channel gates and signals -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- One-shot channel latch: waiting from pinned or async code parks without blocking a carrier,
and release closes the channel from the check's IO side. -/
structure Gate where
  channel : LeanIn.Task.Sync.Channel Unit
  state : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  let channel ← LeanIn.Task.Sync.Channel.new Unit 1
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { channel := channel, state := state, cv := cv }

def Gate.release (gate : Gate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll
  LeanIn.Task.Sync.Channel.close gate.channel

def Gate.isSet (gate : Gate) : IO Bool :=
  gate.state.atomically do pure (← get)

def Gate.wait (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do return (← get)) (k := pure ())

def Gate.waitPinned (gate : Gate) : LeanIn.Runtime.Pinned Unit := do
  match ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Sync.Channel.recv gate.channel) with
  | .value _ => pure ()
  | .closed => pure ()
  | .empty => throw (.userError "the check gate channel reported empty on receive")

def Gate.waitE (gate : Gate) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.channel) with
  | .value _ => pure ()
  | .closed => pure ()
  | .empty => throw (.userError "the check gate channel reported empty on receive")

/-- Check-owned event signal from pinned producer code to the loopback client. -/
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

/-! ## Header, request and wire helpers -/

def mkHeader (name value : String) : IO Header := do
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check header {name}: {value} is invalid: {reprStr error}")

def contentLengthHeader (value : String) : IO Header := mkHeader "Content-Length" value

def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def transferEncodingFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "transfer-encoding"

def contentLengthFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "content-length"

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def getCloseRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def headCloseRequest (target : String) : ByteArray :=
  ("HEAD " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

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

def chunkedRequest (target : String) (body : ByteArray) (trailers : List String)
    (close : Bool) : ByteArray :=
  let head := "POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n"
    ++ "Transfer-Encoding: chunked\r\n"
    ++ (if close then "Connection: close\r\n" else "") ++ "\r\n"
  let bodyChunk := if body.isEmpty then ByteArray.empty else chunkFrame body
  let trailerBlock :=
    if trailers.isEmpty then ""
    else String.intercalate "\r\n" trailers ++ "\r\n"
  (head.toUTF8 ++ bodyChunk) ++ ("0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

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

/-- Read one complete response incrementally, stopping as soon as the decoder reports the message
complete, for the keep-alive exchange. -/
partial def readDecodedResponse (client : LeanIn.Net.Tcp.Client) (method : Method)
    (state : Http.Wire.DecoderState) (head? : Option Http.Wire.ResponseHead)
    (body : ByteArray) : LeanIn.Task.EAsync IO.Error ParsedResponse := do
  match ← LeanIn.Net.Tcp.recv client 65536 with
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
          readDecodedResponse client method next head?' body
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
              readDecodedResponse client method next head?' body'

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

partial def readToEnd (client : LeanIn.Net.Tcp.Client) :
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

def sendRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

partial def readAtLeastBytes (client : LeanIn.Net.Tcp.Client) (needed : Nat)
    (acc : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  if acc.size >= needed then
    pure acc
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none =>
        throw (.userError
          s!"the peer closed after {acc.size} of {needed} required response bytes")
    | some bytes => readAtLeastBytes client needed (acc ++ bytes)

partial def readHeadPrefix (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Http.Wire.ResponseHead × ByteArray) := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) acc with
  | .ok (head, rest) => pure (acc, head, rest)
  | .error .headIncomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (.userError "the peer closed before a complete response head arrived")
      | some bytes => readHeadPrefix client (acc ++ bytes)
  | .error error =>
      throw (.userError s!"the served response head does not parse: {reprStr error}")

/-! ## Route startup and observations -/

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

def Announce.watch (announce : Announce) (server : _root_.Task (Except IO.Error Unit)) :
    IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the route terminated before publishing its bound address")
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

structure GroupRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit

def withGroupSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
          (LeanIn.Runtime.loopback 0) handler
          (requestLimits := requestLimits) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := .error error }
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
      | .error error => do
          try executor.stop catch _error => pure ()
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeResult := served }
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

def withGroupStreamingRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
          (LeanIn.Runtime.loopback 0) handler
          (requestLimits := requestLimits) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := .error error }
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
      | .error error => do
          try executor.stop catch _error => pure ()
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeResult := served }
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

structure SingleSinkRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  failures : Array IO.Error
  accepted : Array (Option Nat)

def withSingleSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (observe? : Option (Option Nat → IO Unit) := none) : IO (SingleSinkRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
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
          let result ← serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := onBodyFailure)
            (onAccepted? := onAccepted?)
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
      let outerError? ← outerErrorRef.get
      let failures ← mutexRead failuresMutex
      let accepted ← mutexRead acceptedMutex
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures, accepted := accepted }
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
      let outerError? ← outerErrorRef.get
      let failures ← mutexRead failuresMutex
      let accepted ← mutexRead acceptedMutex
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures, accepted := accepted }

def checkGroupRouteOk (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  match routeResult with
  | .ok () => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | .error error => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed error {describeErrorText error}"
      pure false

def checkGroupRouteStopped (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  match routeResult with
  | .error _ => do
      reportPass s!"{label}: the route reports the refusal failure"
      pure true
  | .ok () => do
      reportFailure s!"{label}: the route reports the refusal failure"
        "the route completed without reporting an error"
      pure false

def checkClientOk {α : Type} (label : String) (result : Except IO.Error α) :
    IO (Option α) :=
  match result with
  | .ok value => pure (some value)
  | .error error => do
      reportFailure label s!"the client failed: {errorTag error}"
      pure none

def checkSinkStatus (label : String) (expected : ResponseSinkStatus)
    (actual : Option ResponseSinkStatus) : IO Bool :=
  checkEq label (some expected) actual

def checkExactHeaders (label : String) (expected actual : Array Header) : IO Bool :=
  checkEq label expected actual

def checkParsedStatusBody (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool := do
  let statusOk ← checkEq
    s!"{label}: status is the handler's status" expectedStatus parsed.statusCode
  let bodyOk ← checkEqBytes
    s!"{label}: decoded body is the exact bytes" expectedBody parsed.body
  pure (statusOk && bodyOk)

/-! ## PS1: H1 head-commit, immediate pieces and backpressure -/

structure Ps1ProducerRecord where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  write2Status? : Option ResponseSinkStatus := none
  emptyStatus? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none
  statusAfterEnd? : Option ResponseSinkStatus := none
  writeAfterEnd? : Option ResponseSinkStatus := none
  endAfterEnd? : Option ResponseSinkStatus := none

structure Ps1ChunkedOutcome where
  headWire : ByteArray
  head : Http.Wire.ResponseHead
  headRest : ByteArray
  chunk1 : ByteArray
  chunk2 : ByteArray
  terminalRest : ByteArray
  producer : Ps1ProducerRecord

def ps1Label : String := "PS1 h1-head-flush-pieces-backpressure"
def ps1Target : String := "/ps1/stream"

def runPs1Chunked : IO Bool := do
  let label := ps1Label
  let piece1 : ByteArray := "first-piece".toUTF8
  let piece2 : ByteArray := "second-piece".toUTF8
  let header ← mkHeader "X-Plan" "alpha"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[header] }
  let recordRef ← IO.mkRef ({} : Ps1ProducerRecord)
  let gate1 ← Gate.new
  let gate2 ← Gate.new
  let gate3 ← Gate.new
  let signal ← Signal.new String
  let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let ready ← ResponseSink.ready sink
    pinnedIO (recordRef.modify fun record => { record with readyStatus? := some ready })
    Signal.sendPinned signal "producer-gated"
    Gate.waitPinned gate1
    let write1 ← ResponseSink.write sink piece1
    pinnedIO (recordRef.modify fun record => { record with write1Status? := some write1 })
    Signal.sendPinned signal "wrote-piece1"
    Gate.waitPinned gate2
    let write2 ← ResponseSink.write sink piece2
    pinnedIO (recordRef.modify fun record => { record with write2Status? := some write2 })
    let emptyWrite ← ResponseSink.write sink ByteArray.empty
    pinnedIO (recordRef.modify fun record => { record with emptyStatus? := some emptyWrite })
    Signal.sendPinned signal "wrote-piece2"
    Gate.waitPinned gate3
    let ended ← ResponseSink.end sink
    pinnedIO (recordRef.modify fun record => { record with endStatus? := some ended })
    let statusAfterEnd ← ResponseSink.status sink
    pinnedIO (recordRef.modify fun record => { record with statusAfterEnd? := some statusAfterEnd })
    let writeAfterEnd ← ResponseSink.write sink ("after-end".toUTF8)
    pinnedIO (recordRef.modify fun record => { record with writeAfterEnd? := some writeAfterEnd })
    let endAfterEnd ← ResponseSink.end sink
    pinnedIO (recordRef.modify fun record => { record with endAfterEnd? := some endAfterEnd })
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    if request.head.target != ps1Target then
      throw (.userError s!"the PS1 handler received an unexpected target {request.head.target}")
    let _ ← request.body.next
    pure (.streaming head { trailers := #[], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps1ChunkedOutcome :=
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getCloseRequest ps1Target) :
        LeanIn.Task.EAsync IO.Error Unit)
      let _ ← Signal.awaitE signal
      let (headWire, head, rest) ← readHeadPrefix client ByteArray.empty
      monadLift (gate1.release : IO Unit)
      let _ ← Signal.awaitE signal
      let chunk1 ← readAtLeastBytes client (chunkFrame piece1).size ByteArray.empty
      monadLift (gate2.release : IO Unit)
      let _ ← Signal.awaitE signal
      let chunk2 ← readAtLeastBytes client (chunkFrame piece2).size ByteArray.empty
      monadLift (gate3.release : IO Unit)
      let terminalRest ← readToEnd client
      let producerRecord ← monadLift (recordRef.get : IO Ps1ProducerRecord)
      pure { headWire := headWire, head := head, headRest := rest, chunk1 := chunk1,
             chunk2 := chunk2, terminalRest := terminalRest, producer := producerRecord }
  let run ← withGroupSinkRoute 1 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: gated chunked exchange completes" run.clientResult with
  | none => pure false
  | some outcome => do
      let header1 ← mkHeader "X-Plan" "alpha"
      let teHeader ← mkHeader "Transfer-Encoding" "chunked"
      let closeHeader ← mkHeader "Connection" "close"
      let expectedHeaders := #[header1, teHeader, closeHeader]
      ok := (← checkEq s!"{label}: committed status equals the plan head status"
        200 outcome.head.status.code) && ok
      ok := (← checkExactHeaders s!"{label}: parsed head headers equal the plan head plus route framing"
        expectedHeaders outcome.head.headers) && ok
      ok := (← checkEqBytes s!"{label}: no body bytes arrived while the producer was gated"
        ByteArray.empty outcome.headRest) && ok
      ok := (← checkEqBytes s!"{label}: first chunk is one complete chunk frame of piece 1"
        (chunkFrame piece1) outcome.chunk1) && ok
      ok := (← checkEqBytes s!"{label}: second chunk is one complete chunk frame of piece 2"
        (chunkFrame piece2) outcome.chunk2) && ok
      ok := (← checkEqBytes s!"{label}: empty write emitted no chunk and end wrote the terminal chunk"
        lastChunkBytes outcome.terminalRest) && ok
      let fullWire := outcome.headWire ++ outcome.chunk1 ++ outcome.chunk2 ++ outcome.terminalRest
      match decodeResponse fullWire with
      | .error detail => do
          reportFailure s!"{label}: full wire decodes as a chunked stream" detail
          ok := false
      | .ok parsed => do
          ok := (← checkParsedStatusBody s!"{label} decoded stream"
            parsed 200 (piece1 ++ piece2)) && ok
          ok := (← checkEq s!"{label}: decoded trailers are empty"
            (#[] : Array Header) parsed.trailers) && ok
          ok := (← checkEq s!"{label}: decoded Transfer-Encoding is chunked"
            (#["chunked"] : Array String)
            (Http.Wire.headerValues parsed.headers "transfer-encoding")) && ok
      ok := (← checkSinkStatus s!"{label}: ready returns .ok" .ok outcome.producer.readyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: first write returns .ok" .ok outcome.producer.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: second write returns .ok" .ok outcome.producer.write2Status?) && ok
      ok := (← checkSinkStatus s!"{label}: empty write returns .ok" .ok outcome.producer.emptyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok outcome.producer.endStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: status after end returns .closed"
        .closed outcome.producer.statusAfterEnd?) && ok
      ok := (← checkSinkStatus s!"{label}: write after end returns .closed"
        .closed outcome.producer.writeAfterEnd?) && ok
      ok := (← checkSinkStatus s!"{label}: end after end returns .closed"
        .closed outcome.producer.endAfterEnd?) && ok
      pure ok

def ps1FixedTarget : String := "/ps1/fixed"

def runPs1FixedValid : IO Bool := do
  let label := ps1Label ++ " fixed declared length"
  let body : ByteArray := "abcd".toUTF8
  let pieceA : ByteArray := "ab".toUTF8
  let pieceB : ByteArray := "cd".toUTF8
  let clHeader ← contentLengthHeader (toString body.size)
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[clHeader] }
  let endRef ← IO.mkRef (none : Option ResponseSinkStatus)
  let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let _ ← ResponseSink.write sink pieceA
    let _ ← ResponseSink.write sink pieceB
    let ended ← ResponseSink.end sink
    pinnedIO (endRef.set (some ended))
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    if request.head.target != ps1FixedTarget then
      throw (.userError s!"the PS1 fixed handler received an unexpected target {request.head.target}")
    let _ ← request.body.next
    pure (.streaming head { trailers := #[], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
    withClient port fun client => sendRequestReadAll client (getCloseRequest ps1FixedTarget)
  let run ← withGroupSinkRoute 1 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: fixed exchange completes" run.clientResult with
  | none => pure false
  | some wire => do
      let mut wireOk := true
      match decodeResponse wire with
      | .error detail => do
          reportFailure s!"{label}: fixed response decodes" detail
          wireOk := false
      | .ok parsed => do
          wireOk := (← checkParsedStatusBody s!"{label} response" parsed 200 body) && wireOk
          wireOk := (← checkEq s!"{label}: declares Content-Length 4"
            (#["4"] : Array String)
            (Http.Wire.headerValues parsed.headers "content-length")) && wireOk
          wireOk := (← checkEq s!"{label}: carries no Transfer-Encoding"
            0 (transferEncodingFields parsed.headers).size) && wireOk
          wireOk := (← checkEq s!"{label}: carries exactly one Connection: close"
            (#["close"] : Array String)
            (Http.Wire.headerValues parsed.headers "connection")) && wireOk
      ok := wireOk && ok
      let headEnd? := Http.Wire.findHeadEnd wire
      match headEnd? with
      | none => do
          reportFailure s!"{label}: the response head is complete" "no complete head was observed"
          ok := false
      | some index => do
          let bodyWire := wire.extract (index + 4) wire.size
          ok := (← checkEqBytes s!"{label}: body wire equals the exact declared-length bytes"
            body bodyWire) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok (← endRef.get)) && ok
      pure ok

def ps1ControlTarget : String := "/ps1/control"
def ps1OverTarget : String := "/ps1/over"
def ps1UnderTarget : String := "/ps1/under"

def runPs1Mismatch (label : String) (mismatchTarget : String)
    (declaredLength : Nat) (acceptedPrefix : ByteArray) (written : Array ByteArray) : IO Bool := do
  let clHeader ← contentLengthHeader (toString declaredLength)
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[clHeader] }
  let controlBody : ByteArray := "ctl".toUTF8
  let controlCl ← contentLengthHeader (toString controlBody.size)
  let controlHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[controlCl] }
  let controlProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let _ ← ResponseSink.write sink controlBody
    let _ ← ResponseSink.end sink
    pure ()
  let mismatchProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    for piece in written do
      let _ ← ResponseSink.write sink piece
    let _ ← ResponseSink.end sink
    pure ()
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    if request.head.target == ps1ControlTarget then
      pure (.streaming controlHead { trailers := #[], produce := controlProducer })
    else if request.head.target == mismatchTarget then
      pure (.streaming head { trailers := #[], produce := mismatchProducer })
    else
      throw (.userError s!"the PS1 mismatch handler received an unexpected target {request.head.target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest ps1ControlTarget)
    let mismatchWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest mismatchTarget)
    pure (controlWire, mismatchWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped s!"{label}: the mismatch stops the route with its failure row"
    run.routeResult) && ok
  match ← checkClientOk s!"{label}: control and mismatch exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, mismatchWire) => do
      let mut controlOk := true
      match decodeResponse controlWire with
      | .error detail => do
          reportFailure s!"{label}: same-run control decodes" detail
          controlOk := false
      | .ok parsed => do
          controlOk := (← checkParsedStatusBody s!"{label} same-run control" parsed 200 controlBody) && controlOk
      ok := controlOk && ok
      match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) mismatchWire with
      | .error error => do
          reportFailure s!"{label}: mismatch response head parses" (reprStr error)
          ok := false
      | .ok (head, rest) => do
          ok := (← checkEq s!"{label}: mismatch head carries the declared status"
            200 head.status.code) && ok
          ok := (← checkEq s!"{label}: mismatch head declares Content-Length {declaredLength}"
            (#[toString declaredLength] : Array String)
            (Http.Wire.headerValues head.headers "content-length")) && ok
          ok := (← checkEqBytes
            s!"{label}: only the accepted bytes before the mismatch follow the head"
            acceptedPrefix rest) && ok
          ok := (← checkThat
            s!"{label}: the mismatch is not a complete declared-length response"
            "a complete response parsed for the mismatched declared length"
            (match decodeResponse mismatchWire with
             | .ok _ => false
             | .error _ => true)) && ok
      pure ok

def runPs1 : IO Bool := do
  let chunkedOk ← runPs1Chunked
  let fixedOk ← runPs1FixedValid
  let overOk ← runPs1Mismatch (ps1Label ++ " over-supplied fixed length") ps1OverTarget 4
    "abc".toUTF8 #[("abc".toUTF8), ("de".toUTF8)]
  let underOk ← runPs1Mismatch (ps1Label ++ " under-supplied fixed length") ps1UnderTarget 5
    "ab".toUTF8 #[("ab".toUTF8)]
  pure (chunkedOk && fixedOk && overOk && underOk)

/-! ## PS2: response trailers and request trailers -/

structure StreamingBodyObservation where
  body : ByteArray := ByteArray.empty
  trailers? : Option (Array Header) := none
  trailersCount : Nat := 0
  sawEnd : Bool := false
  error? : Option String := none

partial def observeStreamingBody (reader : PinnedStreamingBodyReader)
    (acc : StreamingBodyObservation := {}) : LeanIn.Runtime.Pinned StreamingBodyObservation := do
  match ← reader.next with
  | .piece bytes => observeStreamingBody reader { acc with body := acc.body ++ bytes }
  | .trailers trailers =>
      observeStreamingBody reader
        { acc with trailers? := some trailers, trailersCount := acc.trailersCount + 1 }
  | .end => pure { acc with sawEnd := true }
  | .error detail => pure { acc with error? := some detail }

structure Ps2TrailerRecord where
  endStatus? : Option ResponseSinkStatus := none
  producerRuns : Nat := 0

def ps2Label : String := "PS2 h1-trailers-and-request-trailers"
def ps2TrailerTarget : String := "/ps2/trailers"

def runPs2Trailers : IO Bool := do
  let label := ps2Label
  let body : ByteArray := "trailer-body".toUTF8
  let trailerA ← mkHeader "x-trail-a" "one"
  let trailerB ← mkHeader "x-trail-b" "two"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let recordRef ← IO.mkRef ({} : Ps2TrailerRecord)
  let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let _ ← ResponseSink.write sink body
    let ended ← ResponseSink.end sink
    pinnedIO (recordRef.modify fun record => { record with endStatus? := some ended })
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    if request.head.target != ps2TrailerTarget then
      throw (.userError s!"the PS2 trailer handler received an unexpected target {request.head.target}")
    let _ ← request.body.next
    pure (.streaming head { trailers := #[trailerA, trailerB], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
    withClient port fun client => sendRequestReadAll client (getCloseRequest ps2TrailerTarget)
  let run ← withGroupSinkRoute 1 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: trailer exchange completes" run.clientResult with
  | none => pure false
  | some wire => do
      match decodeResponse wire with
      | .error detail => do
          reportFailure s!"{label}: chunked trailer response decodes" detail
          pure false
      | .ok parsed => do
          ok := (← checkParsedStatusBody s!"{label} response" parsed 200 body) && ok
          let trailerA' ← mkHeader "x-trail-a" "one"
          let trailerB' ← mkHeader "x-trail-b" "two"
          ok := (← checkEq s!"{label}: parsed trailers equal the declared fields in order"
            #[trailerA', trailerB'] parsed.trailers) && ok
          ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok (← recordRef.get).endStatus?) && ok
          pure ok

def runPs2TrailerRefusal (label : String) (controlRequest refusalRequest : String → ByteArray)
    (refusalHead : IO StreamingResponseHead) : IO Bool := do
  let controlBody : ByteArray := "ctrl-trailer".toUTF8
  let controlTrailer ← mkHeader "x-ctrl" "v"
  let controlHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let refusalHead' ← refusalHead
  let refusalRuns ← IO.mkRef (0 : Nat)
  let controlProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let _ ← ResponseSink.write sink controlBody
    let _ ← ResponseSink.end sink
    pure ()
  let refusalProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun _ => do
    pinnedIO (refusalRuns.modify fun count => count + 1)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    if request.head.target == "/ps2/control" then
      pure (.streaming controlHead { trailers := #[controlTrailer], produce := controlProducer })
    else if request.head.target == "/ps2/refuse" then
      pure (.streaming refusalHead' { trailers := #[controlTrailer], produce := refusalProducer })
    else
      throw (.userError s!"the PS2 refusal handler received an unexpected target {request.head.target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendRequestReadAll client (controlRequest "/ps2/control")
    let refusalWire ← withClient port fun client =>
      sendRequestReadAll client (refusalRequest "/ps2/refuse")
    pure (controlWire, refusalWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped s!"{label}: refusal stops the route with its failure row"
    run.routeResult) && ok
  match ← checkClientOk s!"{label}: control and refusal exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, refusalWire) => do
      let mut controlOk := true
      match decodeResponse controlWire with
      | .error detail => do
          reportFailure s!"{label}: valid chunked-trailer control decodes" detail
          controlOk := false
      | .ok parsed => do
          controlOk := (← checkParsedStatusBody s!"{label} valid control" parsed 200 controlBody) && controlOk
          let trailer ← mkHeader "x-ctrl" "v"
          controlOk := (← checkEq s!"{label}: valid control carries its declared trailer"
            #[trailer] parsed.trailers) && controlOk
      ok := controlOk && ok
      ok := (← checkEqBytes
        s!"{label}: refusal commits zero response bytes"
        ByteArray.empty refusalWire) && ok
      ok := (← checkEq s!"{label}: refusal never runs the producer" 0 (← refusalRuns.get)) && ok
      pure ok

structure Ps2RequestObservation where
  target : String
  observation : StreamingBodyObservation

def runPs2RequestTrailers : IO Bool := do
  let label := ps2Label ++ " request trailers"
  let sentBody : ByteArray := "hello-request".toUTF8
  let plainBody : ByteArray := "plain-request".toUTF8
  let responseA : ByteArray := "ack-a".toUTF8
  let responseB : ByteArray := "ack-b".toUTF8
  let observationsMutex ← Std.Mutex.new (#[] : Array Ps2RequestObservation)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let target := request.head.target
    let observation ← observeStreamingBody request.body
    pinnedIO (mutexPush observationsMutex { target := target, observation := observation })
    let body : ByteArray :=
      if target == "/ps2/req-trailers" then responseA else responseB
    pure (.finite { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let trailWire ← withClient port fun client =>
      sendRequestReadAll client
        (chunkedRequest "/ps2/req-trailers" sentBody ["x-req-a: alpha", "x-req-b: beta"] true)
    let plainWire ← withClient port fun client =>
      sendRequestReadAll client (chunkedRequest "/ps2/no-trailers" plainBody [] true)
    pure (trailWire, plainWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: both chunked request exchanges complete" run.clientResult with
  | none => pure false
  | some (trailWire, plainWire) => do
      let mut wireOk := true
      match decodeResponse trailWire with
      | .error detail => do
          reportFailure s!"{label}: trailer-request response decodes" detail
          wireOk := false
      | .ok parsed => do
          wireOk := (← checkParsedStatusBody s!"{label} trailer-request response"
            parsed 200 responseA) && wireOk
      ok := wireOk && ok
      let mut plainOk := true
      match decodeResponse plainWire with
      | .error detail => do
          reportFailure s!"{label}: plain-request response decodes" detail
          plainOk := false
      | .ok parsed => do
          plainOk := (← checkParsedStatusBody s!"{label} plain-request response"
            parsed 200 responseB) && plainOk
      ok := plainOk && ok
      let observations ← mutexRead observationsMutex
      let byTarget (target : String) :=
        observations.findSome? fun entry =>
          if entry.target == target then some entry.observation else none
      match byTarget "/ps2/req-trailers", byTarget "/ps2/no-trailers" with
      | some trailObs, some plainObs => do
          ok := (← checkEqBytes s!"{label}: chunked request pieces concatenate to the sent body"
            sentBody trailObs.body) && ok
          ok := (← checkTrue s!"{label}: the chunked request reader reaches end" trailObs.sawEnd) && ok
          ok := (← checkEq s!"{label}: the chunked request reader reports no error"
            (none : Option String) trailObs.error?) && ok
          let trailerA ← mkHeader "x-req-a" "alpha"
          let trailerB ← mkHeader "x-req-b" "beta"
          ok := (← checkEq s!"{label}: chunked request trailers equal the sent fields in order"
            (some #[trailerA, trailerB]) trailObs.trailers?) && ok
          ok := (← checkEq s!"{label}: the chunked request emits one trailer observation"
            1 trailObs.trailersCount) && ok
          ok := (← checkEqBytes s!"{label}: plain chunked request body equals the sent body"
            plainBody plainObs.body) && ok
          ok := (← checkTrue s!"{label}: the plain chunked request reader reaches end"
            plainObs.sawEnd) && ok
          ok := (← checkEq s!"{label}: the plain chunked request emits no trailer observation"
            0 plainObs.trailersCount) && ok
          ok := (← checkEq s!"{label}: the plain chunked request reports no trailers"
            (none : Option (Array Header)) plainObs.trailers?) && ok
          pure ok
      | _, _ => do
          reportFailure s!"{label}: the handler observed both chunked requests"
            s!"observed targets {reprStr (observations.toList.map fun entry => entry.target)}"
          pure false

def ps2FixedRefusalHead : IO StreamingResponseHead := do
  let cl ← contentLengthHeader "3"
  pure { version := Version.http11, status := { code := 200 }, headers := #[cl] }

def ps2NoBodyRefusalHead : IO StreamingResponseHead := do
  pure { version := Version.http11, status := { code := 204 }, headers := #[] }

def runPs2 : IO Bool := do
  let trailersOk ← runPs2Trailers
  let fixedOk ← runPs2TrailerRefusal (ps2Label ++ " fixed-length trailer refusal")
    (fun target => getCloseRequest target) (fun target => getCloseRequest target)
    ps2FixedRefusalHead
  let noBodyOk ← runPs2TrailerRefusal (ps2Label ++ " no-body trailer refusal")
    (fun target => getCloseRequest target) (fun target => getCloseRequest target)
    ps2NoBodyRefusalHead
  let headOk ← runPs2TrailerRefusal (ps2Label ++ " HEAD trailer refusal")
    (fun target => getCloseRequest target) (fun target => headCloseRequest target) (pure
      { version := Version.http11, status := { code := 200 }, headers := #[] })
  let requestOk ← runPs2RequestTrailers
  pure (trailersOk && fixedOk && noBodyOk && headOk && requestOk)

/-! ## PS3: peer close, sink close observation and route stop -/

structure Ps3PeerCloseRecord where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  waitClosedStatus? : Option ResponseSinkStatus := none
  events : Array String := #[]

def ps3Label : String := "PS3 h1-cancel-peer-close-stop"
def ps3PeerCloseTarget : String := "/ps3/peer-close"
def ps3NormalTarget : String := "/ps3/normal"

def runPs3PeerClose : IO Bool := do
  let label := ps3Label
  let piece1 : ByteArray := "before-close".toUTF8
  let piece2 : ByteArray := "after-close".toUTF8
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let recordRef ← IO.mkRef ({} : Ps3PeerCloseRecord)
  let signal ← Signal.new String
  let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let ready ← ResponseSink.ready sink
    pinnedIO (recordRef.modify fun r => { r with readyStatus? := some ready })
    let write1 ← ResponseSink.write sink piece1
    pinnedIO (recordRef.modify fun r => { r with write1Status? := some write1 })
    pinnedIO (recordRef.modify fun r => { r with events := r.events.push "write1" })
    Signal.sendPinned signal "piece1-written"
    pinnedIO (recordRef.modify fun r => { r with events := r.events.push "waitClosed-start" })
    let waitClosed ← ResponseSink.waitClosed sink
    pinnedIO (recordRef.modify fun r => { r with waitClosedStatus? := some waitClosed })
    pinnedIO (recordRef.modify fun r => { r with events := r.events.push "waitClosed-returned" })
    pure ()
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    if request.head.target == ps3PeerCloseTarget then
      pure (.streaming head { trailers := #[], produce := producer })
    else if request.head.target == ps3NormalTarget then
      let normalProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink piece1
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming head { trailers := #[], produce := normalProducer })
    else
      throw (.userError s!"the PS3 handler received an unexpected target {request.head.target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let peerOutcome ← withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest ps3PeerCloseTarget) :
        LeanIn.Task.EAsync IO.Error Unit)
      let (_, _, headRest) ← readHeadPrefix client ByteArray.empty
      let _ ← Signal.awaitE signal
      let expectedChunk := chunkFrame piece1
      let chunk ← readAtLeastBytes client expectedChunk.size headRest
      let _ ← LeanIn.Net.Tcp.close client
      pure chunk
    let normalWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest ps3NormalTarget)
    pure (peerOutcome, normalWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: peer-close and normal exchanges complete" run.clientResult with
  | none => pure false
  | some (chunk, normalWire) => do
      ok := (← checkEqBytes s!"{label}: peer-close client observed the first piece chunk"
        (chunkFrame piece1) chunk) && ok
      let mut normalOk := true
      match decodeResponse normalWire with
      | .error detail => do
          reportFailure s!"{label}: normal control response decodes" detail
          normalOk := false
      | .ok parsed => do
          normalOk := (← checkParsedStatusBody s!"{label} normal control"
            parsed 200 piece1) && normalOk
      ok := normalOk && ok
      let record ← recordRef.get
      ok := (← checkSinkStatus s!"{label}: ready returns .ok" .ok record.readyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: first write returns .ok" .ok record.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: waitClosed returns .closed after peer close"
        .closed record.waitClosedStatus?) && ok
      ok := (← checkEq s!"{label}: the producer log shows the wait settled and no further piece pull"
        #["write1", "waitClosed-start", "waitClosed-returned"] record.events) && ok
      pure ok

structure Ps3StopRecord where
  producerStarted : Bool := false
  producerProceeded : Bool := false
  endStatus? : Option ResponseSinkStatus := none

def ps3StopTarget : String := "/ps3/stop"

def runPs3StopDrain : IO Bool := do
  let label := ps3Label ++ " stop-drain"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let releaseGate ← Gate.new
  let producerStarted ← Gate.new
  let routeDoneGate ← Gate.new
  let stopRecordRef ← IO.mkRef ({} : Ps3StopRecord)
  let failures ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let routeDoneUnreleasedRef ← IO.mkRef (false : Bool)
  let handler : PinnedResponsePlanHandler Unit := fun () _ => do
    let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
      pinnedIO (stopRecordRef.modify fun r => { r with producerStarted := true })
      pinnedIO producerStarted.release
      Gate.waitPinned releaseGate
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
        routeDoneUnreleasedRef.set (!(← releaseGate.isSet))
        routeDoneGate.release
      catch error =>
        routeDoneGate.release
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      reportFailure s!"{label}: the route publishes its loopback address" (describeErrorText error)
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure false
  | .ok address => do
      let port := portOfAddress address
      let controller : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
          producerStarted.wait
          executor.stop
          routeDoneGate.wait
          releaseGate.release)
        _root_.Task.Priority.dedicated
      let clientResult : Except IO.Error ByteArray ←
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let executorClient ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          let result : Except IO.Error ByteArray ← try
              LeanIn.Runtime.runOn loop executorClient (withClient port fun client =>
                sendRequestReadAll client (getCloseRequest ps3StopTarget))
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
      let mut ok := true
      ok := (← checkThat s!"{label}: the route completed without waiting for the gated producer"
        "the route completed only after the producer gate was released"
        routeDoneUnreleased) && ok
      ok := (← checkThat s!"{label}: the gated producer did not proceed"
        "the producer proceeded past its gate during stop-drain"
        (stopRecord.producerStarted && !stopRecord.producerProceeded)) && ok
      match routeOutcome? with
      | some (.ok ()) =>
          reportPass s!"{label}: the route returns .ok () after stop-drain"
      | some (.error failure) => do
          reportFailure s!"{label}: the route returns .ok () after stop-drain"
            s!"observed .error {reprStr failure}"
          ok := false
      | none => do
          reportFailure s!"{label}: the route returns .ok () after stop-drain"
            "no route outcome was recorded"
          ok := false
      ok := (← checkOneFailure s!"{label}: onBodyFailure reports pinnedClosedMessage once"
        (IO.userError LeanIn.Runtime.pinnedClosedMessage) failuresSnapshot) && ok
      match clientResult with
      | .error error => do
          reportFailure s!"{label}: the stop-drain client reads the committed head to its end"
            s!"the client failed: {errorTag error}"
          ok := false
      | .ok wire => do
          let expectedHead :=
            "HTTP/1.1 200 \r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".toUTF8
          ok := (← checkEqBytes
            s!"{label}: the client observes the committed head with no body or terminal chunk"
            expectedHead wire) && ok
      pure ok

def runPs3 : IO Bool := do
  let peerOk ← runPs3PeerClose
  let stopOk ← runPs3StopDrain
  pure (peerOk && stopOk)

/-! ## PS4: keep-alive, finite parity, head-only and policy -/

def ps4KeepFirstTarget : String := "/ps4/keep-first"
def ps4KeepSecondTarget : String := "/ps4/keep-second"

structure Ps4KeepOutcome where
  first : ParsedResponse
  second : Except String ParsedResponse

def runPs4KeepAlive : IO Bool := do
  let label := "PS4 h1-keepalive-chunked-then-next"
  let firstBody : ByteArray := "first-stream-body".toUTF8
  let secondBody : ByteArray := "second-fixed-body".toUTF8
  let firstHeader ← mkHeader "X-First" "one"
  let secondHeader ← mkHeader "X-Second" "two"
  let firstHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[firstHeader] }
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    if request.head.target == ps4KeepFirstTarget then
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink firstBody
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming firstHead { trailers := #[], produce := producer })
    else if request.head.target == ps4KeepSecondTarget then
      pure (.finite { status := { code := 201 }, headers := #[secondHeader],
                      body := some (Http.BodySource.ofBytes secondBody) })
    else
      throw (.userError s!"the PS4 keep-alive handler received an unexpected target {request.head.target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps4KeepOutcome :=
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest ps4KeepFirstTarget) :
        LeanIn.Task.EAsync IO.Error Unit)
      let first ← readDecodedResponse client .get (Http.Wire.DecoderState.initialFor .get) none
        ByteArray.empty
      let _ ← (LeanIn.Net.Tcp.send client (getCloseRequest ps4KeepSecondTarget) :
        LeanIn.Task.EAsync IO.Error Unit)
      let wire ← readToEnd client
      pure { first := first, second := decodeResponse wire }
  let run ← withGroupSinkRoute 1 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: keep-alive exchange completes" run.clientResult with
  | none => pure false
  | some outcome => do
      let firstHeader ← mkHeader "X-First" "one"
      let teHeader ← mkHeader "Transfer-Encoding" "chunked"
      ok := (← checkParsedStatusBody s!"{label} first streaming response"
        outcome.first 200 firstBody) && ok
      ok := (← checkExactHeaders s!"{label}: first reusable response carries the plan header plus chunked framing and no Connection field"
        #[firstHeader, teHeader] outcome.first.headers) && ok
      ok := (← checkEq s!"{label}: first streaming response declares no trailers"
        (#[] : Array Header) outcome.first.trailers) && ok
      match outcome.second with
      | .error detail => do
          reportFailure s!"{label}: second response on the same connection decodes" detail
          ok := false
      | .ok parsed => do
          let secondHeader ← mkHeader "X-Second" "two"
          let closeHeader ← mkHeader "Connection" "close"
          let clHeader ← contentLengthHeader (toString secondBody.size)
          ok := (← checkParsedStatusBody s!"{label} second response" parsed 201 secondBody) && ok
          ok := (← checkExactHeaders s!"{label}: second response carries its own head plus route framing"
            #[secondHeader, clHeader, closeHeader] parsed.headers) && ok
      pure ok

def instrumentedEagerSource (bytes : ByteArray) (opens : IO.Ref Nat) : BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        opens.modify fun count => count + 1
        let consumed ← IO.mkRef false
        pure { next := do
          let already ← consumed.modifyGet fun done => (done, true)
          if already || bytes.isEmpty then pure .end
          else pure (.piece bytes) } }

def ps4Label : String := "PS4 h1-keepalive-finite-headonly-policy"

def runPs4FiniteParity : IO Bool := do
  let label := ps4Label ++ " finite parity"
  let getBody : ByteArray := "eager-get-body".toUTF8
  let headBody : ByteArray := "eager-head-body".toUTF8
  let sinkOpens ← IO.mkRef (0 : Nat)
  let controlOpens ← IO.mkRef (0 : Nat)
  let getTarget := "/ps4/finite-get"
  let headTarget := "/ps4/finite-head"
  let bodylessTarget := "/ps4/finite-bodyless"
  let sinkHandler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    let target := request.head.target
    if target == getTarget then
      pure (.finite { status := { code := 200 }, body := some (instrumentedEagerSource getBody sinkOpens) })
    else if target == headTarget then
      pure (.finite { status := { code := 200 }, body := some (instrumentedEagerSource headBody sinkOpens) })
    else if target == bodylessTarget then
      pure (.finite { status := { code := 204 } })
    else
      throw (.userError s!"the PS4 finite sink handler received an unexpected target {target}")
  let controlHandler : PinnedStreamingHandler Unit := fun () request => do
    let _ ← request.body.next
    let target := request.head.target
    if target == getTarget then
      pure { status := { code := 200 }, body := some (instrumentedEagerSource getBody controlOpens) }
    else if target == headTarget then
      pure { status := { code := 200 }, body := some (instrumentedEagerSource headBody controlOpens) }
    else if target == bodylessTarget then
      pure { status := { code := 204 } }
    else
      throw (.userError s!"the PS4 finite control handler received an unexpected target {target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
    let getWire ← withClient port fun client => sendRequestReadAll client (getCloseRequest getTarget)
    let headWire ← withClient port fun client => sendRequestReadAll client (headCloseRequest headTarget)
    let bodylessWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest bodylessTarget)
    pure (getWire, headWire, bodylessWire)
  let sinkRun ← withGroupSinkRoute 3 sinkHandler client
  let controlRun ← withGroupStreamingRoute 3 controlHandler client
  let mut ok := true
  ok := (← checkGroupRouteOk (label ++ " sink route") sinkRun.routeResult) && ok
  ok := (← checkGroupRouteOk (label ++ " existing route control") controlRun.routeResult) && ok
  match ← checkClientOk s!"{label}: sink exchanges complete" sinkRun.clientResult,
      ← checkClientOk s!"{label}: control exchanges complete" controlRun.clientResult with
  | some (sinkGet, sinkHead, sinkBodyless), some (ctlGet, ctlHead, ctlBodyless) => do
      ok := (← checkEqBytes s!"{label}: GET eager wire equals the existing route control"
        ctlGet sinkGet) && ok
      ok := (← checkEqBytes s!"{label}: HEAD eager wire equals the existing route control"
        ctlHead sinkHead) && ok
      ok := (← checkEqBytes s!"{label}: bodyless 204 wire equals the existing route control"
        ctlBodyless sinkBodyless) && ok
      let mut getOk := true
      match decodeResponse sinkGet with
      | .error detail => do
          reportFailure s!"{label}: GET eager response decodes" detail
          getOk := false
      | .ok parsed =>
          getOk := (← checkParsedStatusBody s!"{label} GET eager response" parsed 200 getBody) && getOk
      ok := getOk && ok
      let mut headOk := true
      match decodeResponse sinkHead .head with
      | .error detail => do
          reportFailure s!"{label}: HEAD eager response decodes" detail
          headOk := false
      | .ok parsed => do
          headOk := (← checkEq s!"{label}: HEAD eager response status" 200 parsed.statusCode) && headOk
          headOk := (← checkEqBytes s!"{label}: HEAD eager response carries no body"
            ByteArray.empty parsed.body) && headOk
      ok := headOk && ok
      ok := (← checkEq s!"{label}: sink route eager GET/HEAD source open count" 0
        (← sinkOpens.get)) && ok
      ok := (← checkEq s!"{label}: existing route eager control open count" 0
        (← controlOpens.get)) && ok
      pure ok
  | _, _ => pure false

def runPs4HeadOnly : IO Bool := do
  let label := ps4Label ++ " head-only"
  let headHeader ← mkHeader "X-Head" "h"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[headHeader] }
  let head204 : StreamingResponseHead :=
    { version := Version.http11, status := { code := 204 }, headers := #[] }
  let head205 : StreamingResponseHead :=
    { version := Version.http11, status := { code := 205 }, headers := #[] }
  let head304 : StreamingResponseHead :=
    { version := Version.http11, status := { code := 304 }, headers := #[] }
  let producerRuns ← IO.mkRef (0 : Nat)
  let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun _ => do
    pinnedIO (producerRuns.modify fun count => count + 1)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    let target := request.head.target
    let selected : StreamingResponseHead :=
      if target == "/ps4/head" then head
      else if target == "/ps4/204" then head204
      else if target == "/ps4/205" then head205
      else if target == "/ps4/304" then head304
      else head
    pure (.streaming selected { trailers := #[], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let headWire ← withClient port fun client => sendRequestReadAll client (headCloseRequest "/ps4/head")
    let wire204 ← withClient port fun client => sendRequestReadAll client (getCloseRequest "/ps4/204")
    let wire205 ← withClient port fun client => sendRequestReadAll client (getCloseRequest "/ps4/205")
    let wire304 ← withClient port fun client => sendRequestReadAll client (getCloseRequest "/ps4/304")
    pure (headWire, wire204, wire205, wire304)
  let run ← withGroupSinkRoute 4 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: head-only exchanges complete" run.clientResult with
  | none => pure false
  | some (headWire, wire204, wire205, wire304) => do
      ok := (← checkEq s!"{label}: the producer never runs for HEAD, 204, 205 or 304"
        0 (← producerRuns.get)) && ok
      let checkHead (tag : String) (wire : ByteArray) (method : Method) (status : Nat)
          (expectedHeaders : Array Header) : IO Bool := do
        match decodeResponse wire method with
        | .error detail => do
            reportFailure s!"{label} {tag}: response decodes" detail
            pure false
        | .ok parsed => do
            let statusOk ← checkEq s!"{label} {tag}: status is the plan head status"
              status parsed.statusCode
            let bodyOk ← checkEqBytes s!"{label} {tag}: body is empty" ByteArray.empty parsed.body
            let headerOk ← checkExactHeaders s!"{label} {tag}: headers equal the plan head plus route framing"
              expectedHeaders parsed.headers
            pure (statusOk && bodyOk && headerOk)
      let closeHeader ← mkHeader "Connection" "close"
      let clHeader ← contentLengthHeader "0"
      ok := (← checkHead "HEAD" headWire .head 200 #[headHeader, closeHeader]) && ok
      ok := (← checkHead "204" wire204 .get 204 #[closeHeader]) && ok
      ok := (← checkHead "205" wire205 .get 205 #[clHeader, closeHeader]) && ok
      ok := (← checkHead "304" wire304 .get 304 #[closeHeader]) && ok
      pure ok

def runPs4ConnectionPolicy : IO Bool := do
  let label := ps4Label ++ " handler Connection fields"
  let controlBody : ByteArray := "ctl-body".toUTF8
  let policyBody : ByteArray := "pol-body".toUTF8
  let keepAliveHeader ← mkHeader "Connection" "keep-alive"
  let policyHeader ← mkHeader "X-Policy" "p"
  let controlHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let policyHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 },
      headers := #[keepAliveHeader, policyHeader] }
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    let target := request.head.target
    if target == "/ps4/policy-control" then
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink controlBody
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming controlHead { trailers := #[], produce := producer })
    else if target == "/ps4/policy-connection" then
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink policyBody
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming policyHead { trailers := #[], produce := producer })
    else
      throw (.userError s!"the PS4 connection-policy handler received an unexpected target {target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest "/ps4/policy-control")
    let policyWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest "/ps4/policy-connection")
    pure (controlWire, policyWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: policy exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, policyWire) => do
      let teHeader ← mkHeader "Transfer-Encoding" "chunked"
      let closeHeader ← mkHeader "Connection" "close"
      let policyHeader ← mkHeader "X-Policy" "p"
      let checkOne (tag : String) (wire : ByteArray) (expectedBody : ByteArray)
          (expectedHeaders : Array Header) : IO Bool := do
        match decodeResponse wire with
        | .error detail => do
            reportFailure s!"{label} {tag}: response decodes" detail
            pure false
        | .ok parsed => do
            let bodyOk ← checkEqBytes s!"{label} {tag}: body is exact" expectedBody parsed.body
            let headerOk ← checkExactHeaders s!"{label} {tag}: headers equal the expected route-owned fields"
              expectedHeaders parsed.headers
            pure (bodyOk && headerOk)
      ok := (← checkOne "control" controlWire controlBody #[teHeader, closeHeader]) && ok
      ok := (← checkOne "handler Connection stripped" policyWire policyBody
        #[policyHeader, teHeader, closeHeader]) && ok
      pure ok

def runPs4PolicyRefusal (label : String) (refusalHead : IO StreamingResponseHead) : IO Bool := do
  let controlBody : ByteArray := "policy-control".toUTF8
  let controlHead : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let refusalHead' ← refusalHead
  let refusalRuns ← IO.mkRef (0 : Nat)
  let controlProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let _ ← ResponseSink.write sink controlBody
    let _ ← ResponseSink.end sink
    pure ()
  let refusalProducer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun _ => do
    pinnedIO (refusalRuns.modify fun count => count + 1)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← request.body.next
    let target := request.head.target
    if target == "/ps4/policy-valid-control" then
      pure (.streaming controlHead { trailers := #[], produce := controlProducer })
    else if target == "/ps4/policy-refuse" then
      pure (.streaming refusalHead' { trailers := #[], produce := refusalProducer })
    else
      throw (.userError s!"the PS4 policy handler received an unexpected target {target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest "/ps4/policy-valid-control")
    let refusalWire ← withClient port fun client =>
      sendRequestReadAll client (getCloseRequest "/ps4/policy-refuse")
    pure (controlWire, refusalWire)
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped s!"{label}: the refusal stops the route with its failure row"
    run.routeResult) && ok
  match ← checkClientOk s!"{label}: valid control and refusal exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, refusalWire) => do
      let mut controlOk := true
      match decodeResponse controlWire with
      | .error detail => do
          reportFailure s!"{label}: same-run valid control decodes" detail
          controlOk := false
      | .ok parsed =>
          controlOk := (← checkParsedStatusBody s!"{label} same-run valid control"
            parsed 200 controlBody) && controlOk
      ok := controlOk && ok
      ok := (← checkEqBytes s!"{label}: refusal commits zero response bytes"
        ByteArray.empty refusalWire) && ok
      ok := (← checkEq s!"{label}: refusal never runs the producer" 0 (← refusalRuns.get)) && ok
      pure ok

def runPs4PolicyRefusals : IO Bool := do
  let label := ps4Label ++ " policy refusals"
  let infoOk ← runPs4PolicyRefusal s!"{label} informational status"
    (pure { version := Version.http11, status := { code := 101 }, headers := #[] })
  let teOk ← runPs4PolicyRefusal s!"{label} handler Transfer-Encoding" do
    let te ← mkHeader "Transfer-Encoding" "chunked"
    pure { version := Version.http11, status := { code := 200 }, headers := #[te] }
  let dupClOk ← runPs4PolicyRefusal s!"{label} duplicate Content-Length" do
    let cl1 ← contentLengthHeader "3"
    let cl2 ← contentLengthHeader "4"
    pure { version := Version.http11, status := { code := 200 }, headers := #[cl1, cl2] }
  let nonDecimalClOk ← runPs4PolicyRefusal s!"{label} non-decimal Content-Length" do
    let cl ← contentLengthHeader "abc"
    pure { version := Version.http11, status := { code := 200 }, headers := #[cl] }
  let cl204Ok ← runPs4PolicyRefusal s!"{label} 204 Content-Length" do
    let cl ← contentLengthHeader "3"
    pure { version := Version.http11, status := { code := 204 }, headers := #[cl] }
  let cl205Ok ← runPs4PolicyRefusal s!"{label} nonzero 205 Content-Length" do
    let cl ← contentLengthHeader "3"
    pure { version := Version.http11, status := { code := 205 }, headers := #[cl] }
  pure (infoOk && teOk && dupClOk && nonDecimalClOk && cl204Ok && cl205Ok)

def runPs4 : IO Bool := do
  let keepOk ← runPs4KeepAlive
  let finiteOk ← runPs4FiniteParity
  let headOnlyOk ← runPs4HeadOnly
  let connectionOk ← runPs4ConnectionPolicy
  let refusalsOk ← runPs4PolicyRefusals
  pure (keepOk && finiteOk && headOnlyOk && connectionOk && refusalsOk)

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def runAll : IO UInt32 := do
  let ps1 ← runSafe (ps1Label) runPs1
  let ps2 ← runSafe (ps2Label) runPs2
  let ps3 ← runSafe (ps3Label) runPs3
  let ps4 ← runSafe (ps4Label) runPs4
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"Proxy streaming sink contract: {passes} PASS, {failures} FAIL"
  if ps1 && ps2 && ps3 && ps4 && failures == 0 then do
    IO.println "Proxy streaming sink contract: all assertions passed"
    pure 0
  else do
    IO.println "Proxy streaming sink contract: at least one assertion failed"
    pure 1

end ProxyStreamingSinkContract

def main : IO UInt32 := ProxyStreamingSinkContract.runAll
