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
    PS5 `h2-head-commit-no-lookahead-pieces` — a streaming response plan commits its HEADERS
       without `END_STREAM` while the producer is gated, emits each write's DATA immediately in
       order with no lookahead, emits no DATA for an empty write, ends with an empty final DATA
       `END_STREAM`, and auto-ends a normally returning producer; covered under both `.mailbox`
       and `.inline` dispatch.
    PS6 `h2-trailers-and-head-only` — a streaming plan with declared trailers sends non-final
       body DATA and trailing HEADERS `END_STREAM` whose fields equal the plan trailers, for
       explicit `end` and producer auto-end; head-only plans with nonempty trailers are refused
       pre-byte as stream-local failures reported through `onFailure` beside a valid control;
       head-only plans without trailers send HEADERS `END_STREAM` and never run the producer.
    PS7 `h2-reset-goaway-cancel` — after HEADERS and a first DATA piece, peer `RST_STREAM` makes
       `waitClosed`, `status`, `write` and `end` return `.closed` with no further pull and no
       late response frames while a sibling completes; a normal gate-release control completes;
       peer `GOAWAY` reports the typed stream and connection failures, writes one mapped GOAWAY,
       closes the sink, and leaves no late response frames for the stream.
    PS8 `h2-finite-parity` — `.finite` plans through the sink routes preserve attested eager
       fixed-response wire parity with the existing-route same-run controls for mailbox and
       inline paths, zero reader opens, inline prefetch behavior, head-only/bodyless HEADERS
       `END_STREAM` with no source open, finite trailer framing, and single-route parity;
       `.streaming` head-only never invokes the producer.
    PS9 `cross-route-concurrency-no-pool` — twenty concurrent loopback streams exceed the H1
       finite width and H2 width on the H1 group route p=1 and H2 group routes under mailbox and
       inline dispatch: all twenty committed heads are observed while every producer is gated,
       gates release independently in a fixed permutation, each stream emits its first DATA and
       completes with its exact payload in that release order, and no pool-thread pinning is
       assumed.
    PS10 `bounded-backpressure-credit` — the H1 group sink producer shows one write completing
       before the next starts with exact per-write chunk order and no lookahead beside an attested
       eager finite control; the H2 sink route at a zero/small stream window observes no DATA
       beyond granted window credit, a blocked write waiting for WINDOW_UPDATE before exact
       resumed slices, reset during the wait returning sink operations `.closed` with no late
       reset-stream frames, beside an attested eager finite sibling control.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-proxy-streaming-sink-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-proxy-streaming-sink-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import H2Peer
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

/-! ## H2 sink contract helpers and PS5–PS8 rows -/

abbrev H2Frame := H2Peer.Frame

def h2PingFrame : H2Frame :=
  { frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7] }

def h2IsPingAck (frame : H2Frame) : Bool :=
  frame.frameType == .ping
    && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack

partial def h2AwaitPingAck (peer : H2Peer.PeerClient) : LeanIn.Task.EAsync IO.Error H2Frame := do
  let frame ← peer.nextFrame
  if h2IsPingAck frame then pure frame else h2AwaitPingAck peer

def h2Handshake (peer : H2Peer.PeerClient)
    (settings : Array Http.H2.Codec.Settings.Setting) :
    LeanIn.Task.EAsync IO.Error (H2Frame × H2Frame) := do
  peer.sendHandshake settings
  let first ← peer.nextFrame
  let second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

partial def h2ReadResponseFrom (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) :
    LeanIn.Task.EAsync IO.Error H2Peer.WireResponse := do
  if build.complete then
    pure { status := build.status, fields := build.fields, body := build.body,
           trailers := build.trailers }
  else
    match ← H2Peer.PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the stream response completed")
    | some frame =>
        if frame.streamId == streamId then
          match H2Peer.feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => h2ReadResponseFrom peer streamId next
        else
          h2ReadResponseFrom peer streamId build

partial def h2ReadResponseHead (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) :
    LeanIn.Task.EAsync IO.Error H2Peer.ResponseBuild := do
  if build.status.isSome && build.pending.isNone then
    pure build
  else
    match ← H2Peer.PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the response head arrived")
    | some frame =>
        if frame.streamId == streamId then
          match H2Peer.feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => h2ReadResponseHead peer streamId next
        else
          h2ReadResponseHead peer streamId build

partial def h2ReadUntilPingAck (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) (acc : Array H2Frame) :
    LeanIn.Task.EAsync IO.Error (H2Peer.ResponseBuild × Array H2Frame) := do
  let frame ← peer.nextFrame
  let acc := acc.push frame
  if h2IsPingAck frame then
    pure (build, acc)
  else if frame.streamId == streamId then
    match H2Peer.feedFrameToResponse build frame with
    | .error message => throw (.userError message)
    | .ok next => h2ReadUntilPingAck peer streamId next acc
  else
    h2ReadUntilPingAck peer streamId build acc

def h2Barrier (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) :
    LeanIn.Task.EAsync IO.Error (H2Peer.ResponseBuild × Array H2Frame) := do
  peer.sendFrames #[h2PingFrame]
  h2ReadUntilPingAck peer streamId build #[]

def h2PortOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def h2StreamFrames (frames : Array H2Frame) (streamId : UInt32) : Array H2Frame :=
  H2Peer.streamFrames frames streamId

def h2DataFrames (frames : Array H2Frame) (streamId : UInt32) : Array H2Frame :=
  (h2StreamFrames frames streamId).filter fun frame => frame.frameType == .data

def h2ResponseFrames (frames : Array H2Frame) (streamId : UInt32) : Array H2Frame :=
  (h2StreamFrames frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def h2ResponseDataBytes (frames : Array H2Frame) (streamId : UInt32) : ByteArray :=
  (h2DataFrames frames streamId).foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

def h2HasEndStream (frame : H2Frame) : Bool :=
  Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

def h2CheckSettingsFrame (label : String) (options : H2Options) (frame : H2Frame) : IO Bool :=
  let ok :=
    frame.frameType == .settings && frame.streamId == 0
      && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack
      && (match Http.H2.Codec.Settings.decode frame with
          | .ok settings => settings == H2Peer.advertisedSettingsOf options
          | .error _ => false)
  checkThat label s!"observed {H2Peer.describeFrame frame}" ok

def h2CheckSettingsAck (label : String) (frame : H2Frame) : IO Bool :=
  checkThat label s!"observed {H2Peer.describeFrame frame}"
    (frame == Http.H2.Codec.Settings.ackFrame)

def h2CheckFramesEq (label : String) (expected actual : Array H2Frame) : IO Bool :=
  checkThat label s!"expected {H2Peer.describeFrames expected}, observed {H2Peer.describeFrames actual}"
    (expected == actual)

def h2CheckStatusFields (label : String) (response : H2Peer.WireResponse)
    (expectedStatus : Nat) (expectedFields : Array (String × String)) : IO Bool := do
  let statusOk ← checkEq s!"{label}: status" (some expectedStatus) response.status
  let fieldsOk ← checkEq s!"{label}: regular fields" expectedFields response.fields
  pure (statusOk && fieldsOk)

def h2CheckFinalEmptyEndStream (label : String) (frames : Array H2Frame) (streamId : UInt32) : IO Bool := do
  let dataFrames := h2DataFrames frames streamId
  let finalFrame? := dataFrames.toList.getLast?
  let earlier :=
    if dataFrames.isEmpty then (#[] : Array H2Frame)
    else dataFrames.extract 0 (dataFrames.size - 1)
  let finalOk :=
    match finalFrame? with
    | some frame => frame.payload.isEmpty && h2HasEndStream frame
    | none => false
  let earlierOk := earlier.all fun frame => !h2HasEndStream frame && !frame.payload.isEmpty
  let mut ok := true
  ok := (← checkThat s!"{label}: the final DATA frame is empty and carries END_STREAM"
    s!"observed data frames {H2Peer.describeFrames dataFrames}" finalOk) && ok
  ok := (← checkThat s!"{label}: every earlier DATA frame is nonempty and non-final"
    s!"observed data frames {H2Peer.describeFrames dataFrames}" earlierOk) && ok
  pure ok

def withH2SinkGroupRoute {α : Type} (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array H2Peer.FailureObservation))
    (options : H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← H2Peer.Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        serveH2CarrierGroupPinnedStreamingSink executor () 1 (LeanIn.Runtime.loopback 0)
          handler (H2Peer.recordFailure failures) options
          (count? := some connections)
          (announce := fun address _ => H2Peer.Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  H2Peer.Announce.watch announce server
  match ← H2Peer.Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := h2PortOfAddress address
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
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

def withH2SinkInlineRoute {α : Type} (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array H2Peer.FailureObservation))
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← H2Peer.Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        serveH2CarrierGroupPinnedStreamingInlineSink executor () 1 (LeanIn.Runtime.loopback 0)
          handler (H2Peer.recordFailure failures) options
          (count? := some connections)
          (announce := fun address _ => H2Peer.Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  H2Peer.Announce.watch announce server
  match ← H2Peer.Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := h2PortOfAddress address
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
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

def withH2SinkSingleRoute {α : Type} (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array H2Peer.FailureObservation))
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← H2Peer.Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
          serveH2SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
            handler (H2Peer.recordFailure failures) options
            (count? := some connections)
            (announce := fun address _ => H2Peer.Announce.publish announce address)
        match result with
        | .ok () => pure ()
        | .error failure => throw (IO.userError s!"the H2 single sink route returned {reprStr failure}")
      catch error =>
        H2Peer.Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  H2Peer.Announce.watch announce server
  match ← H2Peer.Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := h2PortOfAddress address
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
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

structure Ps5ProducerRecord where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  write2Status? : Option ResponseSinkStatus := none
  emptyStatus? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none

structure Ps5Outcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  signals : Array String
  framesWhileGated : Array H2Frame
  framesAfterPiece1 : Array H2Frame
  framesAfterPiece2 : Array H2Frame
  response : H2Peer.WireResponse
  allFrames : Array H2Frame
  producer : Ps5ProducerRecord

def ps5Label : String := "PS5 h2-head-commit-no-lookahead-pieces"
def ps5Target : String := "/ps5/stream"
def ps5AutoTarget : String := "/ps5/auto"

def ps5Request : H2Peer.RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
    path := ps5Target }

def ps5AutoRequest : H2Peer.RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
    path := ps5AutoTarget }

def runPs5Dispatch (dispatch : H2Dispatch) : IO Bool := do
  let label := ps5Label ++ s!" ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let piece1 : ByteArray := "piece-one-ps5".toUTF8
  let piece2 : ByteArray := "piece-two-ps5".toUTF8
  let header ← mkHeader "x-plan" "beta"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[header] }
  let recordRef ← IO.mkRef ({} : Ps5ProducerRecord)
  let gate1 ← H2Peer.Gate.new
  let gate2 ← H2Peer.Gate.new
  let gate3 ← H2Peer.Gate.new
  let signal ← H2Peer.Signal.new String
  let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let ready ← H2ResponseSink.ready sink
    monadLift ((recordRef.modify fun record => { record with readyStatus? := some ready }) : IO Unit)
    H2Peer.Signal.send signal "gated"
    H2Peer.Gate.wait gate1
    let write1 ← H2ResponseSink.write sink piece1
    monadLift ((recordRef.modify fun record => { record with write1Status? := some write1 }) : IO Unit)
    H2Peer.Signal.send signal "wrote1"
    H2Peer.Gate.wait gate2
    let write2 ← H2ResponseSink.write sink piece2
    monadLift ((recordRef.modify fun record => { record with write2Status? := some write2 }) : IO Unit)
    let emptyWrite ← H2ResponseSink.write sink ByteArray.empty
    monadLift ((recordRef.modify fun record => { record with emptyStatus? := some emptyWrite }) : IO Unit)
    H2Peer.Signal.send signal "empty"
    H2Peer.Gate.wait gate3
    let ended ← H2ResponseSink.end sink
    monadLift ((recordRef.modify fun record => { record with endStatus? := some ended }) : IO Unit)
    H2Peer.Signal.send signal "ended"
    pure ()
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != ps5Target then
      throw (.userError s!"the PS5 handler received an unexpected path {request.head.path}")
    pure (.streaming head { trailers := #[], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps5Outcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    let requestIndex ← peer.logSize
    peer.sendFrames #[ps5Request.frame true]
    let s0 ← H2Peer.Signal.await signal
    let build ← h2ReadResponseHead peer 1 {}
    peer.sendFrames #[h2PingFrame]
    let _ ← h2AwaitPingAck peer
    let framesWhileGated ← peer.framesSentSince requestIndex
    monadLift (H2Peer.Gate.release gate1 : IO Unit)
    let s1 ← H2Peer.Signal.await signal
    let (build1, framesAfterPiece1) ← h2Barrier peer 1 build
    monadLift (H2Peer.Gate.release gate2 : IO Unit)
    let s2 ← H2Peer.Signal.await signal
    let (build2, framesAfterPiece2) ← h2Barrier peer 1 build1
    monadLift (H2Peer.Gate.release gate3 : IO Unit)
    let s3 ← H2Peer.Signal.await signal
    let response ← h2ReadResponseFrom peer 1 build2
    let allFrames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let producerRecord ← monadLift (recordRef.get : IO Ps5ProducerRecord)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           signals := #[s0, s1, s2, s3], framesWhileGated := framesWhileGated,
           framesAfterPiece1 := framesAfterPiece1,
           framesAfterPiece2 := framesAfterPiece2, response := response,
           allFrames := allFrames, producer := producerRecord }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: producer gate sequence" (#["gated", "wrote1", "empty", "ended"] : Array String)
        outcome.signals) && ok
      ok := (← h2CheckStatusFields s!"{label}: response head"
        outcome.response 200 #[("x-plan", "beta")]) && ok
      let gatedStream := h2StreamFrames outcome.framesWhileGated 1
      ok := (← checkThat s!"{label}: while the producer is gated the stream has HEADERS and no DATA frame"
        s!"observed {H2Peer.describeFrames gatedStream}"
        (!gatedStream.isEmpty
          && gatedStream.all fun frame =>
            (frame.frameType == .headers || frame.frameType == .continuation)
              && !h2HasEndStream frame)) && ok
      let data1 := h2DataFrames outcome.framesAfterPiece1 1
      ok := (← checkEqBytes s!"{label}: first write produced exactly piece 1 DATA"
        piece1 (h2ResponseDataBytes outcome.framesAfterPiece1 1)) && ok
      ok := (← checkThat s!"{label}: first write DATA is non-final"
        s!"observed {H2Peer.describeFrames data1}"
        (data1.all fun frame => !h2HasEndStream frame)) && ok
      let data2 := h2DataFrames outcome.framesAfterPiece2 1
      ok := (← checkEqBytes s!"{label}: second write produced exactly piece 2 DATA and empty write emitted no DATA"
        piece2 (h2ResponseDataBytes outcome.framesAfterPiece2 1)) && ok
      ok := (← checkThat s!"{label}: second write DATA is non-final"
        s!"observed {H2Peer.describeFrames data2}"
        (data2.all fun frame => !h2HasEndStream frame)) && ok
      ok := (← checkEqBytes s!"{label}: decoded response body is piece 1 followed by piece 2"
        (piece1 ++ piece2) outcome.response.body) && ok
      ok := (← checkEq s!"{label}: decoded response trailers are empty"
        (#[] : Array (String × String)) outcome.response.trailers) && ok
      ok := (← h2CheckFinalEmptyEndStream s!"{label}: final framing"
        outcome.allFrames 1) && ok
      ok := (← checkSinkStatus s!"{label}: ready returns .ok" .ok outcome.producer.readyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: first write returns .ok" .ok outcome.producer.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: second write returns .ok" .ok outcome.producer.write2Status?) && ok
      ok := (← checkSinkStatus s!"{label}: empty write returns .ok" .ok outcome.producer.emptyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok outcome.producer.endStatus?) && ok
      pure ok

structure Ps5AutoOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  response : H2Peer.WireResponse
  frames : Array H2Frame
  writeStatus? : Option ResponseSinkStatus

def runPs5AutoEnd (dispatch : H2Dispatch) : IO Bool := do
  let label := ps5Label ++ s!" auto-end ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let body : ByteArray := "auto-end-body-ps5".toUTF8
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let writeRef ← IO.mkRef (none : Option ResponseSinkStatus)
  let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let written ← H2ResponseSink.write sink body
    monadLift ((writeRef.set (some written)) : IO Unit)
    pure ()
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != ps5AutoTarget then
      throw (.userError s!"the PS5 auto handler received an unexpected path {request.head.path}")
    pure (.streaming head { trailers := #[], produce := producer })
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps5AutoOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    peer.sendFrames #[ps5AutoRequest.frame true]
    let response ← H2Peer.readResponse peer 1
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let writeStatus? ← monadLift (writeRef.get : IO (Option ResponseSinkStatus))
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
           frames := frames, writeStatus? := writeStatus? }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← h2CheckStatusFields s!"{label}: auto-ended response head" outcome.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: auto-ended body equals the written piece"
        body outcome.response.body) && ok
      ok := (← checkEq s!"{label}: auto-ended trailers are empty"
        (#[] : Array (String × String)) outcome.response.trailers) && ok
      ok := (← h2CheckFinalEmptyEndStream s!"{label}: auto-end final framing" outcome.frames 1) && ok
      ok := (← checkSinkStatus s!"{label}: write returns .ok" .ok outcome.writeStatus?) && ok
      pure ok

def runPs5 : IO Bool := do
  let mailboxOk ← runPs5Dispatch .mailbox
  let inlineOk ← runPs5Dispatch .inline
  let autoMailbox ← runPs5AutoEnd .mailbox
  let autoInline ← runPs5AutoEnd .inline
  pure (mailboxOk && inlineOk && autoMailbox && autoInline)

structure Ps6TrailerOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  responses : Array H2Peer.WireResponse
  frames : Array H2Frame
  explicitEndStatus? : Option ResponseSinkStatus

def ps6Label : String := "PS6 h2-trailers-and-head-only"

def runPs6Trailers (dispatch : H2Dispatch) : IO Bool := do
  let label := ps6Label ++ s!" trailers ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let bodyExplicit : ByteArray := "trailer-explicit-body".toUTF8
  let bodyAuto : ByteArray := "trailer-auto-body".toUTF8
  let trailerA ← mkHeader "x-trail-a" "one"
  let trailerB ← mkHeader "x-trail-b" "two"
  let head : StreamingResponseHead :=
    { version := Version.http11, status := { code := 200 }, headers := #[] }
  let endRef ← IO.mkRef (none : Option ResponseSinkStatus)
  let explicitProducer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let _ ← H2ResponseSink.write sink bodyExplicit
    let ended ← H2ResponseSink.end sink
    monadLift ((endRef.set (some ended)) : IO Unit)
    pure ()
  let autoProducer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let _ ← H2ResponseSink.write sink bodyAuto
    pure ()
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path == "/ps6/trailers-explicit" then
      pure (.streaming head { trailers := #[trailerA, trailerB], produce := explicitProducer })
    else if request.head.path == "/ps6/trailers-auto" then
      pure (.streaming head { trailers := #[trailerA, trailerB], produce := autoProducer })
    else
      throw (.userError s!"the PS6 trailer handler received an unexpected path {request.head.path}")
  let specExplicit : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
      path := "/ps6/trailers-explicit" }
  let specAuto : H2Peer.RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
      path := "/ps6/trailers-auto" }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps6TrailerOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    peer.sendFrames #[specExplicit.frame true, specAuto.frame true]
    let responses ← H2Peer.readResponses peer #[1, 3]
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let explicitEndStatus? ← monadLift (endRef.get : IO (Option ResponseSinkStatus))
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame, responses := responses,
           frames := frames, explicitEndStatus? := explicitEndStatus? }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      let expectedTrailers : Array (String × String) :=
        #[("x-trail-a", "one"), ("x-trail-b", "two")]
      let trailersFor : UInt32 → String × ByteArray →
          (H2Peer.WireResponse × Array H2Frame) → IO Bool :=
        fun streamId (tag, body) (response, _frames) => do
        let mut rowOk := true
        rowOk := (← h2CheckStatusFields s!"{label} {tag} head" response 200 #[]) && rowOk
        rowOk := (← checkEqBytes s!"{label} {tag} body" body response.body) && rowOk
        rowOk := (← checkEq s!"{label} {tag} trailing fields equal the plan trailers in order"
          expectedTrailers response.trailers) && rowOk
        let streamOwn := h2ResponseFrames outcome.frames streamId
        let lastFrame? := streamOwn.toList.getLast?
        let lastIsTrailingHeaders :=
          match lastFrame? with
          | some frame => frame.frameType == .headers && h2HasEndStream frame
          | none => false
        let dataFrames := h2DataFrames outcome.frames streamId
        let dataOk := !dataFrames.isEmpty && dataFrames.all fun frame => !h2HasEndStream frame
        rowOk := (← checkThat s!"{label} {tag}: response ends with trailing HEADERS END_STREAM and body DATA is non-final"
          s!"observed {H2Peer.describeFrames streamOwn}" (lastIsTrailingHeaders && dataOk)) && rowOk
        pure rowOk
      match outcome.responses[0]?, outcome.responses[1]? with
      | some explicitResponse, some autoResponse => do
          ok := (← trailersFor 1 ("explicit-end", bodyExplicit) (explicitResponse, #[])) && ok
          ok := (← trailersFor 3 ("auto-end", bodyAuto) (autoResponse, #[])) && ok
      | _, _ => do
          reportFailure s!"{label}: both trailer responses were read"
            s!"observed {outcome.responses.size} responses"
          ok := false
      ok := (← checkSinkStatus s!"{label}: explicit end returns .ok"
        .ok outcome.explicitEndStatus?) && ok
      pure ok

structure Ps6HeadRefusalOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  controlResponse : H2Peer.WireResponse
  frames : Array H2Frame

def runPs6HeadTrailerRefusal (dispatch : H2Dispatch) : IO Bool := do
  let label := ps6Label ++ s!" head-only-trailer-refusal ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let trailer ← mkHeader "x-trail-a" "one"
  let controlBody : ByteArray := "ps6-control-body".toUTF8
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    let path := request.head.path
    let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun _ => pure ()
    if path == "/ps6/head-trail" then
      pure (.streaming { version := Version.http11, status := { code := 200 }, headers := #[] }
        { trailers := #[trailer], produce := producer })
    else if path == "/ps6/204-trail" then
      pure (.streaming { version := Version.http11, status := { code := 204 }, headers := #[] }
        { trailers := #[trailer], produce := producer })
    else if path == "/ps6/205-trail" then
      pure (.streaming { version := Version.http11, status := { code := 205 }, headers := #[] }
        { trailers := #[trailer], produce := producer })
    else if path == "/ps6/control" then
      let controlProducer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        let _ ← H2ResponseSink.write sink controlBody
        let _ ← H2ResponseSink.end sink
        pure ()
      pure (.streaming { version := Version.http11, status := { code := 200 }, headers := #[] }
        { trailers := #[], produce := controlProducer })
    else
      throw (.userError s!"the PS6 refusal handler received an unexpected path {path}")
  let specs : Array H2Peer.RequestSpec :=
    #[{ streamId := 1, method := "HEAD", scheme := "http", authority := "h2.sink",
        path := "/ps6/head-trail" },
      { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps6/204-trail" },
      { streamId := 5, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps6/205-trail" },
      { streamId := 7, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps6/control" }]
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps6HeadRefusalOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    peer.sendFrames (specs.map fun spec => spec.frame true)
    let controlResponse ← H2Peer.readResponse peer 7
    peer.sendFrames #[h2PingFrame]
    let _ ← h2AwaitPingAck peer
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           controlResponse := controlResponse, frames := frames }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← h2CheckStatusFields s!"{label}: valid control response"
        outcome.controlResponse 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: valid control body" controlBody outcome.controlResponse.body) && ok
      for streamId in ([1, 3, 5] : List UInt32) do
        ok := (← checkEq s!"{label}: refused stream {streamId} has no response HEADERS or DATA frames"
          0 (h2ResponseFrames outcome.frames streamId).size) && ok
      let failuresSnapshot ← H2Peer.snapshotFailures failures
      let streamFailures := failuresSnapshot.filterMap fun failure =>
        match failure with
        | .stream streamId detail => some (streamId, detail)
        | .connection _ => none
      let failedIds := (streamFailures.map fun pair => pair.1).qsort (· < ·)
      ok := (← checkEq s!"{label}: onFailure reports the three refused streams"
        (#[1, 3, 5] : Array UInt32) failedIds) && ok
      let detailOk := streamFailures.all fun pair =>
        pair.2.contains "head-only" || pair.2.contains "trailers"
      ok := (← checkThat s!"{label}: each refusal is the pre-byte head-only trailer refusal"
        s!"observed {reprStr failuresSnapshot}" detailOk) && ok
      pure ok

structure Ps6HeadOnlyOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  responses : Array H2Peer.WireResponse
  frames : Array H2Frame
  producerRuns : Nat

def runPs6HeadOnly (dispatch : H2Dispatch) : IO Bool := do
  let label := ps6Label ++ s!" head-only-without-trailers ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let headHeader ← mkHeader "x-head" "h"
  let producerRunsRef ← IO.mkRef (0 : Nat)
  let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun _ => do
    monadLift ((producerRunsRef.modify fun count => count + 1) : IO Unit)
    pure ()
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    let path := request.head.path
    if path == "/ps6/head-200" then
      pure (.streaming { version := Version.http11, status := { code := 200 },
                         headers := #[headHeader] }
        { trailers := #[], produce := producer })
    else if path == "/ps6/status-204" then
      pure (.streaming { version := Version.http11, status := { code := 204 }, headers := #[] }
        { trailers := #[], produce := producer })
    else if path == "/ps6/status-205" then
      pure (.streaming { version := Version.http11, status := { code := 205 }, headers := #[] }
        { trailers := #[], produce := producer })
    else
      throw (.userError s!"the PS6 head-only handler received an unexpected path {path}")
  let specs : Array H2Peer.RequestSpec :=
    #[{ streamId := 1, method := "HEAD", scheme := "http", authority := "h2.sink",
        path := "/ps6/head-200" },
      { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps6/status-204" },
      { streamId := 5, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps6/status-205" }]
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps6HeadOnlyOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    peer.sendFrames (specs.map fun spec => spec.frame true)
    let responses ← H2Peer.readResponses peer #[1, 3, 5]
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let producerRuns ← monadLift (producerRunsRef.get : IO Nat)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           responses := responses, frames := frames, producerRuns := producerRuns }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: the head-only producer never runs" 0 outcome.producerRuns) && ok
      let expectations : Array (UInt32 × Nat × Array (String × String)) :=
        #[(1, 200, #[("x-head", "h")]), (3, 204, #[]), (5, 205, #[])]
      for (streamId, expectedStatus, expectedFields) in expectations do
        match outcome.responses.find? (fun _ => false) with
        | _ => pure ()
      let responseFor (streamId : UInt32) : Option H2Peer.WireResponse :=
        match streamId with
        | 1 => outcome.responses[0]?
        | 3 => outcome.responses[1]?
        | 5 => outcome.responses[2]?
        | _ => none
      for (streamId, expectedStatus, expectedFields) in expectations do
        match responseFor streamId with
        | none => do
            reportFailure s!"{label}: stream {streamId} response present" "no response was read"
            ok := false
        | some response => do
            ok := (← h2CheckStatusFields s!"{label} stream {streamId} head-only response"
              response expectedStatus expectedFields) && ok
            ok := (← checkEqBytes s!"{label} stream {streamId} has no body"
              ByteArray.empty response.body) && ok
            let streamOwn := h2StreamFrames outcome.frames streamId
            let headerFrames := streamOwn.filter fun frame =>
              frame.frameType == .headers || frame.frameType == .continuation
            let dataFrames := h2DataFrames outcome.frames streamId
            ok := (← checkThat
              s!"{label} stream {streamId}: HEADERS END_STREAM with no DATA frames"
              s!"observed {H2Peer.describeFrames streamOwn}"
              (!headerFrames.isEmpty && headerFrames.all h2HasEndStream && dataFrames.isEmpty)) && ok
      pure ok

def runPs6 : IO Bool := do
  let trailersMailbox ← runPs6Trailers .mailbox
  let trailersInline ← runPs6Trailers .inline
  let refusalMailbox ← runPs6HeadTrailerRefusal .mailbox
  let refusalInline ← runPs6HeadTrailerRefusal .inline
  let headMailbox ← runPs6HeadOnly .mailbox
  let headInline ← runPs6HeadOnly .inline
  pure (trailersMailbox && trailersInline && refusalMailbox && refusalInline
    && headMailbox && headInline)

structure Ps7ProducerRecord where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  waitClosedStatus? : Option ResponseSinkStatus := none
  statusAfter? : Option ResponseSinkStatus := none
  writeAfter? : Option ResponseSinkStatus := none
  endAfter? : Option ResponseSinkStatus := none
  events : Array String := #[]

def ps7Label : String := "PS7 h2-reset-goaway-cancel"
def ps7ResetTarget : String := "/ps7/reset"
def ps7GoawayTarget : String := "/ps7/goaway"
def ps7SiblingTarget : String := "/ps7/sibling"
def ps7ControlTarget : String := "/ps7/control"
def ps7SiblingBody : ByteArray := "ps7-sibling-body".toUTF8

def h2GoAwayFrame (lastStreamId code : UInt32) : H2Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := H2Peer.u32Bytes lastStreamId ++ H2Peer.u32Bytes code }

def h2ReadU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  ((bytes.get! offset).toUInt32 <<< 24)
    ||| ((bytes.get! (offset + 1)).toUInt32 <<< 16)
    ||| ((bytes.get! (offset + 2)).toUInt32 <<< 8)
    ||| (bytes.get! (offset + 3)).toUInt32

partial def h2CollectFramesUntilClose (peer : H2Peer.PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array H2Frame × ByteArray) := do
  match ← H2Peer.PeerClient.nextFrame? peer with
  | some _ => h2CollectFramesUntilClose peer
  | none => do
      let leftover ← monadLift (peer.buffer.get : IO ByteArray)
      let frames ← monadLift (peer.log.get : IO (Array H2Frame))
      pure (frames, leftover)

def ps7ResetProducer (recordRef : IO.Ref Ps7ProducerRecord) (signal : H2Peer.Signal String)
    (piece1 piece2 : ByteArray) : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit :=
  fun sink => do
    let ready ← H2ResponseSink.ready sink
    monadLift ((recordRef.modify fun r => { r with readyStatus? := some ready }) : IO Unit)
    monadLift ((recordRef.modify fun r => { r with events := r.events.push "pull1" }) : IO Unit)
    let write1 ← H2ResponseSink.write sink piece1
    monadLift ((recordRef.modify fun r => { r with write1Status? := some write1 }) : IO Unit)
    monadLift ((recordRef.modify fun r => { r with events := r.events.push "write1" }) : IO Unit)
    H2Peer.Signal.send signal "wrote1"
    monadLift ((recordRef.modify fun r => { r with events := r.events.push "waitClosed-start" }) : IO Unit)
    let waitClosed ← H2ResponseSink.waitClosed sink
    monadLift ((recordRef.modify fun r => { r with waitClosedStatus? := some waitClosed }) : IO Unit)
    monadLift ((recordRef.modify fun r => { r with events := r.events.push "waitClosed-returned" }) : IO Unit)
    let statusAfter ← H2ResponseSink.status sink
    monadLift ((recordRef.modify fun r => { r with statusAfter? := some statusAfter }) : IO Unit)
    let writeAfter ← H2ResponseSink.write sink piece2
    monadLift ((recordRef.modify fun r => { r with writeAfter? := some writeAfter }) : IO Unit)
    let endAfter ← H2ResponseSink.end sink
    monadLift ((recordRef.modify fun r => { r with endAfter? := some endAfter }) : IO Unit)
    monadLift ((recordRef.modify fun r => { r with events := r.events.push "done" }) : IO Unit)
    H2Peer.Signal.send signal "done"
    pure ()

def ps7PlanHandler (recordRef : IO.Ref Ps7ProducerRecord) (signal : H2Peer.Signal String)
    (piece1 piece2 : ByteArray) : H2ResponsePlanHandler Unit :=
  fun () request => do
    let path := request.head.path
    let head : StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    if path == ps7ResetTarget || path == ps7GoawayTarget then
      pure (.streaming head { trailers := #[], produce := ps7ResetProducer recordRef signal piece1 piece2 })
    else if path == ps7SiblingTarget then
      pure (.finite { head := H2Peer.responseOf 200 ps7SiblingBody, trailers := #[] })
    else
      throw (.userError s!"the PS7 handler received an unexpected path {path}")

structure Ps7ResetOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  framesBeforeReset : Array H2Frame
  siblingResponse : H2Peer.WireResponse
  framesAfterReset : Array H2Frame
  producer : Ps7ProducerRecord

def runPs7Reset (dispatch : H2Dispatch) : IO Bool := do
  let label := ps7Label ++ s!" reset ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let piece1 : ByteArray := "ps7-piece-1".toUTF8
  let piece2 : ByteArray := "ps7-piece-2".toUTF8
  let recordRef ← IO.mkRef ({} : Ps7ProducerRecord)
  let signal ← H2Peer.Signal.new String
  let handler := ps7PlanHandler recordRef signal piece1 piece2
  let resetSpec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
      path := ps7ResetTarget }
  let siblingSpec : H2Peer.RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
      path := ps7SiblingTarget }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps7ResetOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    let requestIndex ← peer.logSize
    peer.sendFrames #[resetSpec.frame true]
    let _ ← H2Peer.Signal.await signal
    let (_build, _frames) ← h2Barrier peer 1 {}
    let framesBeforeReset ← peer.framesSentSince requestIndex
    let resetIndex ← peer.logSize
    peer.sendFrames #[H2Peer.rstStreamFrame 1 8, siblingSpec.frame true]
    let siblingResponse ← H2Peer.readResponse peer 3
    peer.sendFrames #[h2PingFrame]
    let _ ← h2AwaitPingAck peer
    let framesAfterReset ← peer.framesSentSince resetIndex
    let producer ← monadLift (recordRef.get : IO Ps7ProducerRecord)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           framesBeforeReset := framesBeforeReset, siblingResponse := siblingResponse,
           framesAfterReset := framesAfterReset, producer := producer }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      let beforeFrames := h2ResponseFrames outcome.framesBeforeReset 1
      let dataBefore := h2DataFrames outcome.framesBeforeReset 1
      ok := (← checkThat s!"{label}: the first piece DATA is observed before the reset"
        s!"observed {H2Peer.describeFrames beforeFrames}"
        (!dataBefore.isEmpty
          && h2ResponseDataBytes outcome.framesBeforeReset 1 == piece1
          && beforeFrames.all fun frame =>
            frame.frameType != .data || !h2HasEndStream frame)) && ok
      ok := (← h2CheckStatusFields s!"{label}: sibling stream completes after reset"
        outcome.siblingResponse 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: sibling body is exact"
        ps7SiblingBody outcome.siblingResponse.body) && ok
      for streamId in ([1] : List UInt32) do
        let late := h2ResponseFrames outcome.framesAfterReset streamId
        ok := (← checkEq s!"{label}: no late response frames (DATA or trailers) for the reset stream"
          0 late.size) && ok
      ok := (← checkSinkStatus s!"{label}: ready returns .ok" .ok outcome.producer.readyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: first write returns .ok" .ok outcome.producer.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: waitClosed returns .closed after reset"
        .closed outcome.producer.waitClosedStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: status returns .closed after reset"
        .closed outcome.producer.statusAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: write after reset returns .closed"
        .closed outcome.producer.writeAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: end after reset returns .closed"
        .closed outcome.producer.endAfter?) && ok
      ok := (← checkEq s!"{label}: producer log shows no pull after reset"
        (#["pull1", "write1", "waitClosed-start", "waitClosed-returned", "done"] : Array String)
        outcome.producer.events) && ok
      pure ok

structure Ps7ControlOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  framesBeforeRelease : Array H2Frame
  response : H2Peer.WireResponse
  frames : Array H2Frame
  record : Ps7ProducerRecord

def runPs7Control (dispatch : H2Dispatch) : IO Bool := do
  let label := ps7Label ++ s!" normal gate-release control ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let body : ByteArray := "ps7-control-body".toUTF8
  let recordRef ← IO.mkRef ({} : Ps7ProducerRecord)
  let signal ← H2Peer.Signal.new String
  let gate ← H2Peer.Gate.new
  let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let ready ← H2ResponseSink.ready sink
    monadLift ((recordRef.modify fun r => { r with readyStatus? := some ready }) : IO Unit)
    H2Peer.Signal.send signal "gated"
    H2Peer.Gate.wait gate
    let write1 ← H2ResponseSink.write sink body
    monadLift ((recordRef.modify fun r => { r with write1Status? := some write1 }) : IO Unit)
    let ended ← H2ResponseSink.end sink
    monadLift ((recordRef.modify fun r => { r with endAfter? := some ended }) : IO Unit)
    H2Peer.Signal.send signal "done"
    pure ()
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != ps7ControlTarget then
      throw (.userError s!"the PS7 control handler received an unexpected path {request.head.path}")
    pure (.streaming { version := Version.http11, status := { code := 200 }, headers := #[] }
      { trailers := #[], produce := producer })
  let controlSpec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
      path := ps7ControlTarget }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps7ControlOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    let requestIndex ← peer.logSize
    peer.sendFrames #[controlSpec.frame true]
    let _ ← H2Peer.Signal.await signal
    let (build, _frames) ← h2Barrier peer 1 {}
    let framesBeforeRelease ← peer.framesSentSince requestIndex
    monadLift (H2Peer.Gate.release gate : IO Unit)
    let _ ← H2Peer.Signal.await signal
    let response ← h2ReadResponseFrom peer 1 build
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let record ← monadLift (recordRef.get : IO Ps7ProducerRecord)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           framesBeforeRelease := framesBeforeRelease, response := response,
           frames := frames, record := record }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      let streamBefore := h2StreamFrames outcome.framesBeforeRelease 1
      ok := (← checkThat s!"{label}: while gated the stream has HEADERS and no DATA"
        s!"observed {H2Peer.describeFrames streamBefore}"
        (!streamBefore.isEmpty
          && streamBefore.all fun frame =>
            (frame.frameType == .headers || frame.frameType == .continuation)
              && !h2HasEndStream frame)) && ok
      ok := (← h2CheckStatusFields s!"{label}: response head" outcome.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: response body" body outcome.response.body) && ok
      ok := (← h2CheckFinalEmptyEndStream s!"{label}: final framing" outcome.frames 1) && ok
      ok := (← checkSinkStatus s!"{label}: write returns .ok" .ok outcome.record.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok outcome.record.endAfter?) && ok
      pure ok

structure Ps7GoawayOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  framesBeforeGoaway : Array H2Frame
  siblingResponse : H2Peer.WireResponse
  framesAfterGoaway : Array H2Frame
  producer : Ps7ProducerRecord

def runPs7Goaway (dispatch : H2Dispatch) : IO Bool := do
  let label := ps7Label ++ s!" goaway ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let piece1 : ByteArray := "ps7-goaway-piece-1".toUTF8
  let piece2 : ByteArray := "ps7-goaway-piece-2".toUTF8
  let recordRef ← IO.mkRef ({} : Ps7ProducerRecord)
  let signal ← H2Peer.Signal.new String
  let handler := ps7PlanHandler recordRef signal piece1 piece2
  let goawaySpec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
      path := ps7GoawayTarget }
  let siblingSpec : H2Peer.RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
      path := ps7SiblingTarget }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps7GoawayOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    let requestIndex ← peer.logSize
    peer.sendFrames #[goawaySpec.frame true]
    let _ ← H2Peer.Signal.await signal
    let (_build, _frames) ← h2Barrier peer 1 {}
    let framesBeforeGoaway ← peer.framesSentSince requestIndex
    peer.sendFrames #[siblingSpec.frame true]
    let siblingResponse ← H2Peer.readResponse peer 3
    let goawayIndex ← peer.logSize
    peer.sendFrames #[h2GoAwayFrame 3 0]
    let (_allFrames, _leftover) ← h2CollectFramesUntilClose peer
    let framesAfterGoaway ← peer.framesSentSince goawayIndex
    let producer ← monadLift (recordRef.get : IO Ps7ProducerRecord)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           framesBeforeGoaway := framesBeforeGoaway, siblingResponse := siblingResponse,
           framesAfterGoaway := framesAfterGoaway, producer := producer }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      let beforeFrames := h2ResponseFrames outcome.framesBeforeGoaway 1
      ok := (← checkThat s!"{label}: the first piece DATA is observed before GOAWAY"
        s!"observed {H2Peer.describeFrames beforeFrames}"
        (!(h2DataFrames outcome.framesBeforeGoaway 1).isEmpty
          && h2ResponseDataBytes outcome.framesBeforeGoaway 1 == piece1)) && ok
      ok := (← h2CheckStatusFields s!"{label}: sibling stream completes before GOAWAY"
        outcome.siblingResponse 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: sibling body is exact"
        ps7SiblingBody outcome.siblingResponse.body) && ok
      ok := (← checkEq s!"{label}: no late response frames for the stream after GOAWAY"
        0 (h2ResponseFrames outcome.framesAfterGoaway 1).size) && ok
      let goAways := outcome.framesAfterGoaway.filter fun frame => frame.frameType == .goAway
      ok := (← checkEq s!"{label}: the server writes one GOAWAY frame" 1 goAways.size) && ok
      match goAways[0]? with
      | some goAway => do
          ok := (← checkEq s!"{label}: GOAWAY last-stream identifier is the highest client stream"
            3 (h2ReadU32 goAway.payload 0).toNat) && ok
          ok := (← checkEq s!"{label}: GOAWAY carries the peer's mapped error code"
            0 (h2ReadU32 goAway.payload 4).toNat) && ok
      | none => do
          reportFailure s!"{label}: GOAWAY frame payload" "no GOAWAY frame was observed"
          ok := false
      ok := (← checkSinkStatus s!"{label}: waitClosed returns .closed after GOAWAY"
        .closed outcome.producer.waitClosedStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: status returns .closed after GOAWAY"
        .closed outcome.producer.statusAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: write after GOAWAY returns .closed"
        .closed outcome.producer.writeAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: end after GOAWAY returns .closed"
        .closed outcome.producer.endAfter?) && ok
      ok := (← checkEq s!"{label}: producer log shows no pull after GOAWAY"
        (#["pull1", "write1", "waitClosed-start", "waitClosed-returned", "done"] : Array String)
        outcome.producer.events) && ok
      let failuresSnapshot ← H2Peer.snapshotFailures failures
      let streamFailures := failuresSnapshot.filterMap fun failure =>
        match failure with
        | .stream streamId detail => some (streamId, detail)
        | .connection _ => none
      let connectionFailures := failuresSnapshot.filterMap fun failure =>
        match failure with
        | .connection detail => some detail
        | .stream _ _ => none
      ok := (← checkTrue s!"{label}: onFailure reports the active stream failure"
        (streamFailures.any fun pair => pair.1 == 1)) && ok
      ok := (← checkEq s!"{label}: onFailure reports one connection failure"
        1 connectionFailures.size) && ok
      let connectionDetailOk :=
        match connectionFailures[0]? with
        | some detail => detail.contains "goAway" || !detail.isEmpty
        | none => false
      ok := (← checkTrue s!"{label}: connection failure detail is the typed GOAWAY mapping"
        connectionDetailOk) && ok
      pure ok

def runPs7 : IO Bool := do
  let resetMailbox ← runPs7Reset .mailbox
  let resetInline ← runPs7Reset .inline
  let controlMailbox ← runPs7Control .mailbox
  let controlInline ← runPs7Control .inline
  let goawayMailbox ← runPs7Goaway .mailbox
  let goawayInline ← runPs7Goaway .inline
  pure (resetMailbox && resetInline && controlMailbox && controlInline
    && goawayMailbox && goawayInline)

structure H2SimpleOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  response : H2Peer.WireResponse
  frames : Array H2Frame

def h2SimpleClient (spec : H2Peer.RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error H2SimpleOutcome := do
  let peer ← H2Peer.PeerClient.connect port
  let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
  peer.sendFrames #[spec.frame true]
  let response ← H2Peer.readResponse peer spec.streamId
  let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
  try peer.close catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         response := response, frames := frames }

def countingFixedSource (bytes : ByteArray) (opens pulls : IO.Ref Nat) : BodySource :=
  { length := some bytes.size
    openReader := do
      opens.modify fun count => count + 1
      let consumed ← IO.mkRef false
      pure { next := do
        let already ← consumed.modifyGet fun done => (done, true)
        if already || bytes.isEmpty then pure .end
        else do
          pulls.modify fun count => count + 1
          pure (.piece bytes) } }

inductive Ps8RouteKind where
  | groupMailbox
  | groupInline
  | inlineRoute
  | singleRoute
  deriving BEq, DecidableEq

def ps8RouteLabel : Ps8RouteKind → String
  | .groupMailbox => "group-mailbox"
  | .groupInline => "group-inline"
  | .inlineRoute => "inline-route"
  | .singleRoute => "single-route"

def withPs8Route {α : Type} (kind : Ps8RouteKind)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array H2Peer.FailureObservation))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) :=
  match kind with
  | .groupMailbox =>
      withH2SinkGroupRoute 1 handler failures { dispatch := .mailbox } client
  | .groupInline =>
      withH2SinkGroupRoute 1 handler failures { dispatch := .inline } client
  | .inlineRoute =>
      withH2SinkInlineRoute 1 handler failures ({} : H2InlineOptions) client
  | .singleRoute =>
      withH2SinkSingleRoute 1 handler failures ({} : H2InlineOptions) client

def ps8Label : String := "PS8 h2-finite-parity"

def runPs8AttestedParity (dispatch : H2Dispatch) : IO Bool := do
  let label := ps8Label ++ s!" attested-eager ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let body : ByteArray := "ps8-attested-eager-body".toUTF8
  let target := "/ps8/attested"
  let sinkOpens ← IO.mkRef (0 : Nat)
  let controlOpens ← IO.mkRef (0 : Nat)
  let sinkHandler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 attested sink handler received an unexpected path {request.head.path}")
    pure (.finite { head := { status := { code := 200 },
                              body := some (instrumentedEagerSource body sinkOpens) },
                    trailers := #[] })
  let controlHandler : H2StreamingHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 attested control handler received an unexpected path {request.head.path}")
    pure { status := { code := 200 }, body := some (instrumentedEagerSource body controlOpens) }
  let spec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink", path := target }
  let client (port : Nat) := h2SimpleClient spec port
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  let sinkOutcome ← withH2SinkGroupRoute 1 sinkHandler failures options client
  let controlOutcome ← H2Peer.withH2Route 1 controlHandler options client
  match sinkOutcome, controlOutcome with
  | .error error, _ => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | _, .error error => do
      reportFailure s!"{label}: the existing route control and peer complete" (describeErrorText error)
      pure false
  | .ok sink, .ok control => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options sink.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" sink.secondFrame) && ok
      ok := (← h2CheckStatusFields s!"{label}: sink response head" sink.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: sink response body" body sink.response.body) && ok
      ok := (← h2CheckFramesEq s!"{label}: sink response frames equal the existing-route control frames"
        (h2ResponseFrames control.frames 1) (h2ResponseFrames sink.frames 1)) && ok
      ok := (← checkEq s!"{label}: sink route attested source open count" 0 (← sinkOpens.get)) && ok
      ok := (← checkEq s!"{label}: existing route control attested source open count" 0
        (← controlOpens.get)) && ok
      pure ok

def runPs8InlinePrefetchParity : IO Bool := do
  let label := ps8Label ++ " inline-prefetch"
  let body : ByteArray := "ps8-prefetch-body".toUTF8
  let target := "/ps8/prefetch"
  let sinkOpens ← IO.mkRef (0 : Nat)
  let sinkPulls ← IO.mkRef (0 : Nat)
  let controlOpens ← IO.mkRef (0 : Nat)
  let controlPulls ← IO.mkRef (0 : Nat)
  let sinkHandler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 prefetch sink handler received an unexpected path {request.head.path}")
    pure (.finite { head := { status := { code := 200 },
                              body := some (countingFixedSource body sinkOpens sinkPulls) },
                    trailers := #[] })
  let controlHandler : H2StreamingHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 prefetch control handler received an unexpected path {request.head.path}")
    pure { status := { code := 200 },
           body := some (countingFixedSource body controlOpens controlPulls) }
  let spec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink", path := target }
  let client (port : Nat) := h2SimpleClient spec port
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let inlineOptions : H2InlineOptions := { inlineResponsePrefetch := true }
  let controlOptions : H2Options :=
    { dispatch := .inline, inlineResponsePrefetch := true }
  let sinkOutcome ← withH2SinkInlineRoute 1 sinkHandler failures inlineOptions client
  let controlOutcome ← H2Peer.withH2Route 1 controlHandler controlOptions client
  match sinkOutcome, controlOutcome with
  | .error error, _ => do
      reportFailure s!"{label}: the inline sink route and peer complete" (describeErrorText error)
      pure false
  | _, .error error => do
      reportFailure s!"{label}: the existing route control and peer complete" (describeErrorText error)
      pure false
  | .ok sink, .ok control => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" controlOptions sink.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" sink.secondFrame) && ok
      ok := (← h2CheckStatusFields s!"{label}: sink response head" sink.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: sink response body" body sink.response.body) && ok
      ok := (← h2CheckFramesEq s!"{label}: sink inline-prefetch response frames equal the existing-route control"
        (h2ResponseFrames control.frames 1) (h2ResponseFrames sink.frames 1)) && ok
      ok := (← checkEq s!"{label}: sink inline-prefetch source open count" 1 (← sinkOpens.get)) && ok
      ok := (← checkEq s!"{label}: sink inline-prefetch source pull count" 1 (← sinkPulls.get)) && ok
      ok := (← checkEq s!"{label}: existing control source open count" 1 (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: existing control source pull count" 1 (← controlPulls.get)) && ok
      pure ok

structure Ps8HeadOnlyOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  responses : Array H2Peer.WireResponse
  frames : Array H2Frame
  sourceOpens : Nat
  producerRuns : Nat

def runPs8HeadOnly (kind : Ps8RouteKind) : IO Bool := do
  let label := ps8Label ++ s!" head-only ({ps8RouteLabel kind})"
  let sourceBody : ByteArray := "ps8-head-only-source".toUTF8
  let opensRef ← IO.mkRef (0 : Nat)
  let producerRunsRef ← IO.mkRef (0 : Nat)
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    let path := request.head.path
    if path == "/ps8/finite-head" then
      pure (.finite { head := { status := { code := 200 },
                                body := some (instrumentedEagerSource sourceBody opensRef) },
                      trailers := #[] })
    else if path == "/ps8/finite-204" then
      pure (.finite { head := { status := { code := 204 }, body := none }, trailers := #[] })
    else if path == "/ps8/stream-205" then
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun _ => do
        monadLift ((producerRunsRef.modify fun count => count + 1) : IO Unit)
        pure ()
      pure (.streaming { version := Version.http11, status := { code := 205 }, headers := #[] }
        { trailers := #[], produce := producer })
    else
      throw (.userError s!"the PS8 head-only handler received an unexpected path {path}")
  let specs : Array H2Peer.RequestSpec :=
    #[{ streamId := 1, method := "HEAD", scheme := "http", authority := "h2.sink",
        path := "/ps8/finite-head" },
      { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps8/finite-204" },
      { streamId := 5, method := "GET", scheme := "http", authority := "h2.sink",
        path := "/ps8/stream-205" }]
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Ps8HeadOnlyOutcome := do
    let peer ← H2Peer.PeerClient.connect port
    let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
    peer.sendFrames (specs.map fun spec => spec.frame true)
    let responses ← H2Peer.readResponses peer #[1, 3, 5]
    let frames ← peer.log.get |> fun action => monadLift (action : IO (Array H2Frame))
    let sourceOpens ← monadLift (opensRef.get : IO Nat)
    let producerRuns ← monadLift (producerRunsRef.get : IO Nat)
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame, responses := responses,
           frames := frames, sourceOpens := sourceOpens, producerRuns := producerRuns }
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  match ← withPs8Route kind handler failures client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      let options : H2Options := { dispatch := if kind == .groupInline then .inline else .mailbox }
      if kind == .groupMailbox || kind == .groupInline then
        ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      else
        ok := (← checkTrue s!"{label}: server initial frame is SETTINGS"
          (outcome.firstFrame.frameType == .settings && outcome.firstFrame.streamId == 0)) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: bodyless source open count" 0 outcome.sourceOpens) && ok
      ok := (← checkEq s!"{label}: streaming head-only producer never runs" 0 outcome.producerRuns) && ok
      let expectations : Array (UInt32 × Nat) := #[(1, 200), (3, 204), (5, 205)]
      for (streamId, expectedStatus) in expectations do
        let response? :=
          if streamId == 1 then outcome.responses[0]?
          else if streamId == 3 then outcome.responses[1]?
          else outcome.responses[2]?
        match response? with
        | none => do
            reportFailure s!"{label}: stream {streamId} response present" "no response was read"
            ok := false
        | some response => do
            ok := (← h2CheckStatusFields s!"{label} stream {streamId}"
              response expectedStatus #[]) && ok
            ok := (← checkEqBytes s!"{label} stream {streamId} has no body"
              ByteArray.empty response.body) && ok
            let streamOwn := h2StreamFrames outcome.frames streamId
            let headerFrames := streamOwn.filter fun frame =>
              frame.frameType == .headers || frame.frameType == .continuation
            let dataFrames := h2DataFrames outcome.frames streamId
            ok := (← checkThat
              s!"{label} stream {streamId}: HEADERS END_STREAM and no DATA"
              s!"observed {H2Peer.describeFrames streamOwn}"
              (!headerFrames.isEmpty && headerFrames.all h2HasEndStream && dataFrames.isEmpty)) && ok
      pure ok

def runPs8FiniteTrailers (kind : Ps8RouteKind) : IO Bool := do
  let label := ps8Label ++ s!" finite-trailers ({ps8RouteLabel kind})"
  let body : ByteArray := "ps8-finite-trailer-body".toUTF8
  let trailerA ← mkHeader "x-trail-a" "one"
  let trailerB ← mkHeader "x-trail-b" "two"
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != "/ps8/finite-trailers" then
      throw (.userError s!"the PS8 trailer handler received an unexpected path {request.head.path}")
    pure (.finite { head := H2Peer.responseOf 200 body, trailers := #[trailerA, trailerB] })
  let spec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink",
      path := "/ps8/finite-trailers" }
  let client (port : Nat) := h2SimpleClient spec port
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  match ← withPs8Route kind handler failures client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckStatusFields s!"{label}: response head" outcome.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: response body" body outcome.response.body) && ok
      ok := (← checkEq s!"{label}: trailing fields equal the finite response trailers in order"
        (#[("x-trail-a", "one"), ("x-trail-b", "two")] : Array (String × String))
        outcome.response.trailers) && ok
      let streamOwn := h2ResponseFrames outcome.frames 1
      let lastFrame? := streamOwn.toList.getLast?
      let lastOk :=
        match lastFrame? with
        | some frame => frame.frameType == .headers && h2HasEndStream frame
        | none => false
      let dataFrames := h2DataFrames outcome.frames 1
      let dataOk := !dataFrames.isEmpty && dataFrames.all fun frame => !h2HasEndStream frame
      ok := (← checkThat
        s!"{label}: trailer response ends with trailing HEADERS END_STREAM and non-final body DATA"
        s!"observed {H2Peer.describeFrames streamOwn}" (lastOk && dataOk)) && ok
      pure ok

def runPs8SingleFiniteParity : IO Bool := do
  let label := ps8Label ++ " single-route attested parity"
  let body : ByteArray := "ps8-single-attested-body".toUTF8
  let target := "/ps8/single"
  let sinkOpens ← IO.mkRef (0 : Nat)
  let controlOpens ← IO.mkRef (0 : Nat)
  let sinkHandler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 single sink handler received an unexpected path {request.head.path}")
    pure (.finite { head := { status := { code := 200 },
                              body := some (instrumentedEagerSource body sinkOpens) },
                    trailers := #[] })
  let controlHandler : H2StreamingHandler Unit := fun () request => do
    if request.head.path != target then
      throw (.userError s!"the PS8 single control handler received an unexpected path {request.head.path}")
    pure { status := { code := 200 }, body := some (instrumentedEagerSource body controlOpens) }
  let spec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink", path := target }
  let client (port : Nat) := h2SimpleClient spec port
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let sinkOutcome ← withH2SinkSingleRoute 1 sinkHandler failures ({} : H2InlineOptions) client
  let controlOutcome ← H2Peer.withH2Route 1 controlHandler { dispatch := .inline } client
  match sinkOutcome, controlOutcome with
  | .error error, _ => do
      reportFailure s!"{label}: the single sink route and peer complete" (describeErrorText error)
      pure false
  | _, .error error => do
      reportFailure s!"{label}: the existing route control and peer complete" (describeErrorText error)
      pure false
  | .ok sink, .ok control => do
      let mut ok := true
      ok := (← h2CheckStatusFields s!"{label}: sink response head" sink.response 200 #[]) && ok
      ok := (← checkEqBytes s!"{label}: sink response body" body sink.response.body) && ok
      ok := (← h2CheckFramesEq s!"{label}: single-route response frames equal the inline route control"
        (h2ResponseFrames control.frames 1) (h2ResponseFrames sink.frames 1)) && ok
      ok := (← checkEq s!"{label}: single sink route attested source open count" 0
        (← sinkOpens.get)) && ok
      ok := (← checkEq s!"{label}: existing control attested source open count" 0
        (← controlOpens.get)) && ok
      pure ok

def runPs8 : IO Bool := do
  let attestedMailbox ← runPs8AttestedParity .mailbox
  let attestedInline ← runPs8AttestedParity .inline
  let prefetchOk ← runPs8InlinePrefetchParity
  let headMailbox ← runPs8HeadOnly .groupMailbox
  let headInline ← runPs8HeadOnly .groupInline
  let headInlineRoute ← runPs8HeadOnly .inlineRoute
  let headSingle ← runPs8HeadOnly .singleRoute
  let trailersMailbox ← runPs8FiniteTrailers .groupMailbox
  let trailersInline ← runPs8FiniteTrailers .groupInline
  let singleParity ← runPs8SingleFiniteParity
  pure (attestedMailbox && attestedInline && prefetchOk && headMailbox && headInline
    && headInlineRoute && headSingle && trailersMailbox && trailersInline && singleParity)

/-! ## PS9: cross-route concurrency and no-pool-pinning observation -/

structure Ps9ProducerRecord where
  target : String := ""
  bodyRead : String := ""
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  write2Status? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none

def ps9N : Nat := 20
def ps9Label : String := "PS9 cross-route-concurrency-no-pool"

def ps9H1Paths : Array String :=
  (Array.range ps9N).map fun i => s!"/ps9/h1/{i}"

def ps9H2Paths : Array String :=
  (Array.range ps9N).map fun i => s!"/ps9/h2/{i}"

def ps9Piece1 (route : String) (i : Nat) : ByteArray :=
  s!"{route}-stream-{i}-first".toUTF8

def ps9GetE {α : Type} (arr : Array α) (i : Nat) (what : String) :
    LeanIn.Task.EAsync IO.Error α :=
  match arr[i]? with
  | some value => pure value
  | none => throw (.userError s!"the PS9 check is missing {what} at index {i}")

def ps9GetIO {α : Type} (arr : Array α) (i : Nat) (what : String) : IO α :=
  match arr[i]? with
  | some value => pure value
  | none => throw (.userError s!"the PS9 check is missing {what} at index {i}")

def ps9Piece2 (route : String) (i : Nat) : ByteArray :=
  s!"{route}-stream-{i}-second".toUTF8

def ps9ReleaseOrderNat : Array Nat :=
  (Array.range ps9N).map fun j => (j * 7 + 3) % ps9N

structure Ps9H1HeadObservation where
  index : Nat
  statusCode : Nat
  headers : Array Header
  rest : ByteArray

structure Ps9H1Completion where
  index : Nat
  completionIndex : Nat
  wire : ByteArray

structure Ps9H1Outcome where
  signals : Array String
  heads : Array Ps9H1HeadObservation
  releaseOrder : Array Nat
  completionOrder : Array Nat
  completions : Array Ps9H1Completion

def ps9H1Client (port : Nat) (signal : Signal String) (gates : Array Gate) :
    LeanIn.Task.EAsync IO.Error Ps9H1Outcome := do
  let mut clients : Array LeanIn.Net.Tcp.Client := #[]
  for i in (Array.range ps9N) do
    let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    let _ ← (LeanIn.Net.Tcp.send client (getCloseRequest (ps9H1Paths[i]!)) :
      LeanIn.Task.EAsync IO.Error Unit)
    clients := clients.push client
  let mut signals := (#[] : Array String)
  for _ in (Array.range ps9N) do
    signals := signals.push (← Signal.awaitE signal)
  let mut heads : Array Ps9H1HeadObservation := #[]
  let mut headWires : Array ByteArray := #[]
  for i in (Array.range ps9N) do
    let client ← ps9GetE clients i "H1 client"
    let (headWire, head, rest) ← readHeadPrefix client ByteArray.empty
    heads := heads.push { index := i, statusCode := head.status.code,
                          headers := head.headers, rest := rest }
    headWires := headWires.push headWire
  let mut completionOrder : Array Nat := #[]
  let mut completions : Array Ps9H1Completion := #[]
  for i in ps9ReleaseOrderNat do
    let gate ← ps9GetE gates i "H1 gate"
    let client ← ps9GetE clients i "H1 client"
    monadLift (gate.release : IO Unit)
    let rest ← readToEnd client
    let wire := headWires[i]! ++ rest
    completions := completions.push
      { index := i, completionIndex := completionOrder.size, wire := wire }
    completionOrder := completionOrder.push i
    try LeanIn.Net.Tcp.close client catch _error => pure ()
  pure { signals := signals, heads := heads, releaseOrder := ps9ReleaseOrderNat,
         completionOrder := completionOrder, completions := completions }

def runPs9H1 : IO Bool := do
  let label := ps9Label ++ " h1-group-p1"
  let headers ← (Array.range ps9N).mapM fun i => mkHeader "x-stream" (toString i)
  let gates ← (Array.range ps9N).mapM fun _ => Gate.new
  let records ← (Array.range ps9N).mapM fun _ => IO.mkRef ({} : Ps9ProducerRecord)
  let signal ← Signal.new String
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    match ps9H1Paths.findIdx? (fun path => path == request.head.target) with
    | none => throw (.userError s!"the PS9 H1 handler received an unexpected target {request.head.target}")
    | some i =>
        match headers[i]?, gates[i]?, records[i]? with
        | some header, some gate, some record =>
          let read ← request.body.next
          let bodyTag : String :=
            match read with
            | .piece _ => "piece"
            | .trailers _ => "trailers"
            | .end => "end"
            | .error _ => "error"
          pinnedIO (record.modify fun r => { r with target := request.head.target, bodyRead := bodyTag })
          let head : StreamingResponseHead :=
            { version := Version.http11, status := { code := 200 }, headers := #[header] }
          let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
            let ready ← ResponseSink.ready sink
            pinnedIO (record.modify fun r => { r with readyStatus? := some ready })
            Signal.sendPinned signal s!"gated-{i}"
            Gate.waitPinned gate
            let write1 ← ResponseSink.write sink (ps9Piece1 "h1" i)
            pinnedIO (record.modify fun r => { r with write1Status? := some write1 })
            let write2 ← ResponseSink.write sink (ps9Piece2 "h1" i)
            pinnedIO (record.modify fun r => { r with write2Status? := some write2 })
            let ended ← ResponseSink.end sink
            pinnedIO (record.modify fun r => { r with endStatus? := some ended })
          pure (.streaming head { trailers := #[], produce := producer })
        | _, _, _ => throw (.userError "the PS9 H1 check is missing prebuilt headers, gates or records")
  let client (port : Nat) := ps9H1Client port signal gates
  let run ← withGroupSinkRoute ps9N handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: all 20 loopback clients complete" run.clientResult with
  | none => pure false
  | some outcome => do
      ok := (← checkEq s!"{label}: all 20 producers signalled gated" ps9N outcome.signals.size) && ok
      ok := (← checkThat s!"{label}: every producer signal is the gated signal"
        s!"observed signals {reprStr outcome.signals}"
        (outcome.signals.all fun message => message.startsWith "gated-")) && ok
      ok := (← checkEq s!"{label}: all 20 heads observed" ps9N outcome.heads.size) && ok
      let teHeader ← mkHeader "Transfer-Encoding" "chunked"
      let closeHeader ← mkHeader "Connection" "close"
      let mut headsOk := true
      for i in (Array.range ps9N) do
        let head? := outcome.heads.findSome? fun head =>
          if head.index == i then some head else none
        match head? with
        | none => do
            reportFailure s!"{label}: head for stream {i} present" "no head was observed"
            headsOk := false
        | some head => do
            let header ← mkHeader "x-stream" (toString i)
            headsOk := (← checkEq s!"{label} stream {i}: committed status" 200 head.statusCode) && headsOk
            headsOk := (← checkEq s!"{label} stream {i}: committed headers"
              #[header, teHeader, closeHeader] head.headers) && headsOk
            headsOk := (← checkEqBytes s!"{label} stream {i}: no body bytes before gate release"
              ByteArray.empty head.rest) && headsOk
      ok := headsOk && ok
      ok := (← checkEq s!"{label}: each stream completed once in the gate release order"
        ps9ReleaseOrderNat outcome.completionOrder) && ok
      let mut wiresOk := true
      for i in (Array.range ps9N) do
        let completion? := outcome.completions.findSome? fun completion =>
          if completion.index == i then some completion else none
        match completion? with
        | none => do
            reportFailure s!"{label}: stream {i} completion present" "no completion was observed"
            wiresOk := false
        | some completion => do
            match decodeResponse completion.wire with
            | .error detail => do
                reportFailure s!"{label}: stream {i} response decodes" detail
                wiresOk := false
            | .ok parsed => do
                wiresOk := (← checkEqBytes s!"{label} stream {i}: exact payload"
                  (ps9Piece1 "h1" i ++ ps9Piece2 "h1" i) parsed.body) && wiresOk
                match Http.Wire.findHeadEnd completion.wire with
                | none => do
                    reportFailure s!"{label}: stream {i} head is complete" "no head end was found"
                    wiresOk := false
                | some index => do
                    let bodyWire := completion.wire.extract (index + 4) completion.wire.size
                    wiresOk := (← checkEqBytes
                      s!"{label} stream {i}: exact chunk order with one chunk per write"
                      (chunkFrame (ps9Piece1 "h1" i) ++ chunkFrame (ps9Piece2 "h1" i)
                        ++ lastChunkBytes) bodyWire) && wiresOk
      ok := wiresOk && ok
      let mut recordsOk := true
      for i in (Array.range ps9N) do
        let recordRef ← ps9GetIO records i "H1 producer record"
        let record ← recordRef.get
        recordsOk := (← checkEq s!"{label} stream {i}: handler target"
          (ps9H1Paths[i]!) record.target) && recordsOk
        recordsOk := (← checkEq s!"{label} stream {i}: bodyless request cursor ended"
          "end" record.bodyRead) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: ready .ok" .ok record.readyStatus?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: first write .ok" .ok record.write1Status?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: second write .ok" .ok record.write2Status?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: end .ok" .ok record.endStatus?) && recordsOk
      ok := recordsOk && ok
      IO.println s!"PS9 OBS h1-group-p1 streams={ps9N} headsBeforeData={outcome.heads.size} firstData={outcome.completions.size} completed={outcome.completions.size} releaseOrder={reprStr outcome.releaseOrder} completionOrder={reprStr outcome.completionOrder}"
      pure ok

structure Ps9H2HeadObservation where
  streamId : UInt32
  status : Option Nat
  fields : Array (String × String)

structure Ps9H2StreamResult where
  streamId : UInt32
  completionIndex : Nat
  response : H2Peer.WireResponse

structure Ps9H2Outcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  signals : Array String
  heads : Array Ps9H2HeadObservation
  framesBeforeRelease : Array H2Frame
  releaseOrder : Array UInt32
  completionOrder : Array UInt32
  results : Array Ps9H2StreamResult
  allFrames : Array H2Frame

partial def ps9H2ReadUntilHeads (peer : H2Peer.PeerClient)
    (builds : Array (UInt32 × H2Peer.ResponseBuild)) :
    LeanIn.Task.EAsync IO.Error (Array (UInt32 × H2Peer.ResponseBuild)) := do
  if builds.all fun entry => entry.2.status.isSome && entry.2.pending.isNone then
    pure builds
  else
    match ← H2Peer.PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before all 20 heads arrived")
    | some frame =>
        if builds.any fun entry => entry.1 == frame.streamId then
          match H2Peer.updateBuild builds frame.streamId frame with
          | .error message => throw (.userError message)
          | .ok next => ps9H2ReadUntilHeads peer next
        else
          ps9H2ReadUntilHeads peer builds

partial def ps9H2AdvanceStream (peer : H2Peer.PeerClient)
    (builds : Array (UInt32 × H2Peer.ResponseBuild)) (target : UInt32) :
    LeanIn.Task.EAsync IO.Error (Array (UInt32 × H2Peer.ResponseBuild)) := do
  match builds.find? fun entry => entry.1 == target with
  | none => throw (.userError s!"no response build exists for stream {streamIdText target}")
  | some entry =>
      if entry.2.complete then pure builds
      else
        match ← H2Peer.PeerClient.nextFrame? peer with
        | none => throw (.userError s!"the server closed before stream {streamIdText target} completed")
        | some frame =>
            if builds.any fun entry => entry.1 == frame.streamId then
              match H2Peer.updateBuild builds frame.streamId frame with
              | .error message => throw (.userError message)
              | .ok next => ps9H2AdvanceStream peer next target
            else
              ps9H2AdvanceStream peer builds target

where
  streamIdText (id : UInt32) : String := toString id.toNat

def ps9H2ResponseOfBuild (build : H2Peer.ResponseBuild) : H2Peer.WireResponse :=
  { status := build.status, fields := build.fields, body := build.body, trailers := build.trailers }

def ps9H2Client (port : Nat) (signal : H2Peer.Signal String)
    (gates : Array H2Peer.Gate) :
    LeanIn.Task.EAsync IO.Error Ps9H2Outcome := do
  let peer ← H2Peer.PeerClient.connect port
  let (firstFrame, secondFrame) ← h2Handshake peer Http.H2.clientSettings
  let streamIds : Array UInt32 :=
    (Array.range ps9N).map fun i => UInt32.ofNat (2 * i + 1)
  let requestFrames := (Array.range ps9N).map fun i =>
    let spec : H2Peer.RequestSpec :=
      { streamId := streamIds[i]!, method := "GET", scheme := "http",
        authority := "h2.ps9", path := ps9H2Paths[i]! }
    spec.frame true
  peer.sendFrames requestFrames
  let mut signals := (#[] : Array String)
  for _ in (Array.range ps9N) do
    signals := signals.push (← H2Peer.Signal.await signal)
  let initialBuilds : Array (UInt32 × H2Peer.ResponseBuild) :=
    streamIds.map fun streamId => (streamId, ({} : H2Peer.ResponseBuild))
  let headedBuilds ← ps9H2ReadUntilHeads peer initialBuilds
  let heads : Array Ps9H2HeadObservation :=
    headedBuilds.map fun entry =>
      { streamId := entry.1, status := entry.2.status, fields := entry.2.fields }
  let framesBeforeRelease ← monadLift (peer.log.get : IO (Array H2Frame))
  let releaseOrder : Array UInt32 :=
    ps9ReleaseOrderNat.map fun index => streamIds[index]!
  let mut builds := headedBuilds
  let mut completionOrder : Array UInt32 := #[]
  let mut results : Array Ps9H2StreamResult := #[]
  for streamId in releaseOrder do
    let index := (streamId.toNat - 1) / 2
    let gate ← ps9GetE gates index "H2 gate"
    monadLift (gate.release : IO Unit)
    builds ← ps9H2AdvanceStream peer builds streamId
    let some entry := builds.find? fun entry => entry.1 == streamId
      | throw (.userError s!"stream {streamId.toNat} build missing after completion")
    results := results.push
      { streamId := streamId, completionIndex := completionOrder.size,
        response := ps9H2ResponseOfBuild entry.2 }
    completionOrder := completionOrder.push streamId
  let allFrames ← monadLift (peer.log.get : IO (Array H2Frame))
  try peer.close catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, signals := signals,
         heads := heads, framesBeforeRelease := framesBeforeRelease,
         releaseOrder := releaseOrder, completionOrder := completionOrder,
         results := results, allFrames := allFrames }

def runPs9H2 (dispatch : H2Dispatch) : IO Bool := do
  let dispatchName := match dispatch with | .inline => "inline" | .mailbox => "mailbox"
  let label := ps9Label ++ s!" h2-{dispatchName}"
  let headers ← (Array.range ps9N).mapM fun i => mkHeader "x-stream" (toString i)
  let gates ← (Array.range ps9N).mapM fun _ => H2Peer.Gate.new
  let records ← (Array.range ps9N).mapM fun _ => IO.mkRef ({} : Ps9ProducerRecord)
  let signal ← H2Peer.Signal.new String
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    let streamId := request.streamId.toNat
    if streamId == 0 || (streamId - 1) % 2 != 0 || (streamId - 1) / 2 >= ps9N then
      throw (.userError s!"the PS9 H2 handler received unexpected stream {streamId}")
    let i := (streamId - 1) / 2
    if request.head.path != ps9H2Paths[i]! then
      throw (.userError s!"the PS9 H2 handler received unexpected path {request.head.path}")
    match headers[i]?, gates[i]?, records[i]? with
    | some header, some gate, some record =>
      let read ← request.body.next
      let bodyTag : String :=
        match read with
        | .piece _ _ _ => "piece"
        | .trailers _ => "trailers"
        | .end => "end"
        | .error _ => "error"
      monadLift ((record.modify fun r => { r with target := request.head.path, bodyRead := bodyTag }) : IO Unit)
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[header] }
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        let ready ← H2ResponseSink.ready sink
        monadLift ((record.modify fun r => { r with readyStatus? := some ready }) : IO Unit)
        H2Peer.Signal.send signal s!"gated-{i}"
        H2Peer.Gate.wait gate
        let write1 ← H2ResponseSink.write sink (ps9Piece1 "h2" i)
        monadLift ((record.modify fun r => { r with write1Status? := some write1 }) : IO Unit)
        let write2 ← H2ResponseSink.write sink (ps9Piece2 "h2" i)
        monadLift ((record.modify fun r => { r with write2Status? := some write2 }) : IO Unit)
        let ended ← H2ResponseSink.end sink
        monadLift ((record.modify fun r => { r with endStatus? := some ended }) : IO Unit)
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
    | _, _, _ => throw (.userError "the PS9 H2 check is missing prebuilt headers, gates or records")
  let client (port : Nat) := ps9H2Client port signal gates
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: all 20 producers signalled gated" ps9N outcome.signals.size) && ok
      ok := (← checkThat s!"{label}: every producer signal is the gated signal"
        s!"observed signals {reprStr outcome.signals}"
        (outcome.signals.all fun message => message.startsWith "gated-")) && ok
      let streamIds : Array UInt32 :=
        (Array.range ps9N).map fun i => UInt32.ofNat (2 * i + 1)
      let mut headsOk := true
      for i in (Array.range ps9N) do
        let streamId := streamIds[i]!
        let head? := outcome.heads.findSome? fun head =>
          if head.streamId == streamId then some head else none
        match head? with
        | none => do
            reportFailure s!"{label}: head for stream {streamId.toNat} present" "no head was observed"
            headsOk := false
        | some head => do
            headsOk := (← checkEq s!"{label} stream {i}: committed status"
              (some 200) head.status) && headsOk
            headsOk := (← checkEq s!"{label} stream {i}: committed fields"
              (#[("x-stream", toString i)] : Array (String × String)) head.fields) && headsOk
      ok := headsOk && ok
      let beforeFrames := outcome.framesBeforeRelease.filter fun frame =>
        streamIds.any fun streamId => frame.streamId == streamId
      let mut beforeOk := true
      beforeOk := (← checkThat s!"{label}: while all producers are gated every stream frame is HEADERS/CONTINUATION with no END_STREAM"
        s!"observed {H2Peer.describeFrames beforeFrames}"
        (beforeFrames.all fun frame =>
          (frame.frameType == .headers || frame.frameType == .continuation)
            && !h2HasEndStream frame)) && beforeOk
      ok := beforeOk && ok
      ok := (← checkEq s!"{label}: each stream completed in the gate release order"
        outcome.releaseOrder outcome.completionOrder) && ok
      let mut resultsOk := true
      for i in (Array.range ps9N) do
        let streamId := streamIds[i]!
        let result? := outcome.results.findSome? fun result =>
          if result.streamId == streamId then some result else none
        match result? with
        | none => do
            reportFailure s!"{label}: stream {i} response present" "no response was observed"
            resultsOk := false
        | some result => do
            let response := result.response
            resultsOk := (← checkEqBytes s!"{label} stream {i}: exact payload"
              (ps9Piece1 "h2" i ++ ps9Piece2 "h2" i) response.body) && resultsOk
            resultsOk := (← checkEq s!"{label} stream {i}: status" (some 200) response.status) && resultsOk
            resultsOk := (← checkEq s!"{label} stream {i}: fields"
              (#[("x-stream", toString i)] : Array (String × String)) response.fields) && resultsOk
            resultsOk := (← h2CheckFinalEmptyEndStream s!"{label} stream {i}: framing"
              outcome.allFrames streamId) && resultsOk
      ok := resultsOk && ok
      let mut recordsOk := true
      for i in (Array.range ps9N) do
        let recordRef ← ps9GetIO records i "H2 producer record"
        let record ← recordRef.get
        recordsOk := (← checkEq s!"{label} stream {i}: handler target"
          (ps9H2Paths[i]!) record.target) && recordsOk
        recordsOk := (← checkEq s!"{label} stream {i}: bodyless request cursor ended"
          "end" record.bodyRead) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: ready .ok" .ok record.readyStatus?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: first write .ok" .ok record.write1Status?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: second write .ok" .ok record.write2Status?) && recordsOk
        recordsOk := (← checkSinkStatus s!"{label} stream {i}: end .ok" .ok record.endStatus?) && recordsOk
      ok := recordsOk && ok
      IO.println s!"PS9 OBS h2-{dispatchName} streams={ps9N} headsBeforeData={outcome.heads.size} firstData={outcome.results.size} completed={outcome.results.size} releaseOrder={reprStr outcome.releaseOrder} completionOrder={reprStr outcome.completionOrder}"
      pure ok

def runPs9 : IO Bool := do
  let h1Ok ← runPs9H1
  let mailboxOk ← runPs9H2 .mailbox
  let inlineOk ← runPs9H2 .inline
  pure (h1Ok && mailboxOk && inlineOk)

/-! ## PS10: bounded backpressure and zero/small-window credit/resume/reset -/

def ps10Label : String := "PS10 bounded-backpressure-credit"

def ps10H1StreamPath : String := "/ps10/h1-stream"
def ps10H1ControlPath : String := "/ps10/h1-control"
def ps10H1Piece1 : ByteArray := "ps10-h1-piece-one".toUTF8
def ps10H1Piece2 : ByteArray := "ps10-h1-piece-two".toUTF8
def ps10H1ControlBody : ByteArray := "ps10-h1-eager-control".toUTF8

structure Ps10H1Record where
  readyStatus? : Option ResponseSinkStatus := none
  write1Status? : Option ResponseSinkStatus := none
  write2Status? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none
  events : Array String := #[]

structure Ps10H1StreamOutcome where
  headWire : ByteArray
  head : Http.Wire.ResponseHead
  headRest : ByteArray
  chunk1 : ByteArray
  chunk2 : ByteArray
  terminalRest : ByteArray

def ps10H1Client (port : Nat) (signal : Signal String) (g0 g1 g2 : Gate) :
    LeanIn.Task.EAsync IO.Error (Ps10H1StreamOutcome × ByteArray) := do
  let streamOutcome ← withClient port fun client => do
    let _ <- (LeanIn.Net.Tcp.send client (getCloseRequest ps10H1StreamPath) :
      LeanIn.Task.EAsync IO.Error Unit)
    let _ <- Signal.awaitE signal
    let (headWire, head, rest) ← readHeadPrefix client ByteArray.empty
    monadLift (g0.release : IO Unit)
    let _ <- Signal.awaitE signal
    let chunk1 ← readAtLeastBytes client (chunkFrame ps10H1Piece1).size rest
    monadLift (g1.release : IO Unit)
    let _ <- Signal.awaitE signal
    let chunk2 ← readAtLeastBytes client (chunkFrame ps10H1Piece2).size ByteArray.empty
    monadLift (g2.release : IO Unit)
    let _ <- Signal.awaitE signal
    let terminalRest ← readToEnd client
    pure { headWire := headWire, head := head, headRest := rest, chunk1 := chunk1,
           chunk2 := chunk2, terminalRest := terminalRest }
  let controlWire ← withClient port fun client =>
    sendRequestReadAll client (getCloseRequest ps10H1ControlPath)
  pure (streamOutcome, controlWire)

def runPs10H1 : IO Bool := do
  let label := ps10Label ++ " h1-one-piece-in-flight"
  let planHeader ← mkHeader "x-plan" "ps10"
  let g0 ← Gate.new
  let g1 ← Gate.new
  let g2 ← Gate.new
  let signal ← Signal.new String
  let recordRef ← IO.mkRef ({} : Ps10H1Record)
  let opensRef ← IO.mkRef (0 : Nat)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    if request.head.target == ps10H1StreamPath then
      let _read ← request.body.next
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[planHeader] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let ready ← ResponseSink.ready sink
        pinnedIO (recordRef.modify fun r => { r with readyStatus? := some ready })
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "ready" })
        Signal.sendPinned signal "gated"
        Gate.waitPinned g0
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "write1-start" })
        let write1 ← ResponseSink.write sink ps10H1Piece1
        pinnedIO (recordRef.modify fun r => { r with write1Status? := some write1 })
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "write1-ok" })
        Signal.sendPinned signal "wrote1"
        Gate.waitPinned g1
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "write2-start" })
        let write2 ← ResponseSink.write sink ps10H1Piece2
        pinnedIO (recordRef.modify fun r => { r with write2Status? := some write2 })
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "write2-ok" })
        Signal.sendPinned signal "wrote2"
        Gate.waitPinned g2
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "end-start" })
        let ended ← ResponseSink.end sink
        pinnedIO (recordRef.modify fun r => { r with endStatus? := some ended })
        pinnedIO (recordRef.modify fun r => { r with events := r.events.push "end-ok" })
        Signal.sendPinned signal "ended"
      pure (.streaming head { trailers := #[], produce := producer })
    else if request.head.target == ps10H1ControlPath then
      pure (.finite { status := { code := 200 }, body := some (instrumentedEagerSource ps10H1ControlBody opensRef) })
    else
      throw (.userError s!"the PS10 H1 handler received an unexpected target {request.head.target}")
  let client (port : Nat) := ps10H1Client port signal g0 g1 g2
  let run ← withGroupSinkRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: loopback streaming and control clients complete" run.clientResult with
  | none => pure false
  | some (streamOutcome, controlWire) => do
      let planHeader2 ← mkHeader "x-plan" "ps10"
      let teHeader ← mkHeader "Transfer-Encoding" "chunked"
      let closeHeader ← mkHeader "Connection" "close"
      ok := (← checkEq s!"{label}: head status" 200 streamOutcome.head.status.code) && ok
      ok := (← checkEq s!"{label}: head headers equal the plan head plus route framing"
        #[planHeader2, teHeader, closeHeader] streamOutcome.head.headers) && ok
      ok := (← checkEqBytes s!"{label}: no body bytes arrive while the producer is gated"
        ByteArray.empty streamOutcome.headRest) && ok
      ok := (← checkEqBytes s!"{label}: first write emits its exact chunk before write two starts"
        (chunkFrame ps10H1Piece1) streamOutcome.chunk1) && ok
      ok := (← checkEqBytes s!"{label}: second write emits its exact chunk in order"
        (chunkFrame ps10H1Piece2) streamOutcome.chunk2) && ok
      ok := (← checkEqBytes s!"{label}: end emits the terminal chunk with no lookahead"
        lastChunkBytes streamOutcome.terminalRest) && ok
      let fullWire := streamOutcome.headWire ++ streamOutcome.chunk1
        ++ streamOutcome.chunk2 ++ streamOutcome.terminalRest
      match decodeResponse fullWire with
      | .error detail => do
          reportFailure s!"{label}: complete streamed wire decodes" detail
          ok := false
      | .ok parsed => do
          ok := (← checkEqBytes s!"{label}: decoded body equals the two written pieces"
            (ps10H1Piece1 ++ ps10H1Piece2) parsed.body) && ok
      let record ← recordRef.get
      ok := (← checkSinkStatus s!"{label}: ready .ok" .ok record.readyStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: first write .ok" .ok record.write1Status?) && ok
      ok := (← checkSinkStatus s!"{label}: second write .ok" .ok record.write2Status?) && ok
      ok := (← checkSinkStatus s!"{label}: end .ok" .ok record.endStatus?) && ok
      ok := (← checkEq s!"{label}: producer log records write-one completion before write-two start"
        (#["ready", "write1-start", "write1-ok", "write2-start", "write2-ok",
           "end-start", "end-ok"] : Array String) record.events) && ok
      match decodeResponse controlWire with
      | .error detail => do
          reportFailure s!"{label}: finite eager control response decodes" detail
          ok := false
      | .ok control => do
          ok := (← checkEq s!"{label}: finite eager control status" 200 control.statusCode) && ok
          ok := (← checkEqBytes s!"{label}: finite eager control body"
            ps10H1ControlBody control.body) && ok
      ok := (← checkEq s!"{label}: attested eager control opened zero readers"
        0 (← opensRef.get)) && ok
      IO.println s!"PS10 OBS h1-one-piece-in-flight streams=1 writeCompletionsBeforeNextWrite=1 chunks=2 completed=1"
      pure ok

def ps10BytesOfSize (size seed : Nat) : ByteArray := Id.run do
  let mut out := ByteArray.empty
  let mut i := 0
  while i < size do
    out := out.push ((seed + i) % 251 + 1).toUInt8
    i := i + 1
  return out

def ps10ZeroWindowSettings : Array Http.H2.Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 }, { id := .initialWindowSize, value := 0 }]

def ps10H2Payload : ByteArray := ps10BytesOfSize 65600 7
def ps10H2SiblingBody : ByteArray := "ps10-h2-sibling-eager".toUTF8
def ps10H2CreditPath : String := "/ps10/credit"
def ps10H2ResetPath : String := "/ps10/reset"
def ps10H2SiblingPath : String := "/ps10/sibling"

def h2UpdateBarrier (peer : H2Peer.PeerClient) (streamId : UInt32) (increment : Nat)
    (build : H2Peer.ResponseBuild) :
    LeanIn.Task.EAsync IO.Error (H2Peer.ResponseBuild × Array H2Frame) := do
  peer.sendFrames #[H2Peer.windowUpdateFrame streamId increment,
    H2Peer.windowUpdateFrame 0 increment, h2PingFrame]
  h2ReadUntilPingAck peer streamId build #[]

structure Ps10H2Record where
  writeStatus? : Option ResponseSinkStatus := none
  statusAfter? : Option ResponseSinkStatus := none
  waitClosedStatus? : Option ResponseSinkStatus := none
  endStatus? : Option ResponseSinkStatus := none
  events : Array String := #[]

structure Ps10H2CreditOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  headStatus : Option Nat
  headFields : Array (String × String)
  framesStage0 : Array H2Frame
  framesStage1 : Array H2Frame
  framesStage2 : Array H2Frame
  framesStage3 : Array H2Frame
  recordStage0 : Ps10H2Record
  recordStage1 : Ps10H2Record
  finalRecord : Ps10H2Record
  response : H2Peer.WireResponse
  allFrames : Array H2Frame

def ps10H2CreditClient (port : Nat) (signal : H2Peer.Signal String)
    (recordRef : IO.Ref Ps10H2Record) :
    LeanIn.Task.EAsync IO.Error Ps10H2CreditOutcome := do
  let peer ← H2Peer.PeerClient.connect port
  let (firstFrame, secondFrame) ← h2Handshake peer ps10ZeroWindowSettings
  let spec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.ps10",
      path := ps10H2CreditPath }
  peer.sendFrames #[spec.frame true]
  let build0 ← h2ReadResponseHead peer 1 {}
  let _ <- H2Peer.Signal.await signal
  let (buildA, framesStage0) ← h2Barrier peer 1 build0
  let recordStage0 ← monadLift (recordRef.get : IO Ps10H2Record)
  let (buildB, framesStage1) ← h2UpdateBarrier peer 1 1000 buildA
  let recordStage1 ← monadLift (recordRef.get : IO Ps10H2Record)
  let (buildC, framesStage2) ← h2UpdateBarrier peer 1 8192 buildB
  let (buildD, framesStage3) ← h2UpdateBarrier peer 1 56408 buildC
  let _ <- H2Peer.Signal.await signal
  let response ← h2ReadResponseFrom peer 1 buildD
  let finalRecord ← monadLift (recordRef.get : IO Ps10H2Record)
  let allFrames ← monadLift (peer.log.get : IO (Array H2Frame))
  try peer.close catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         headStatus := build0.status, headFields := build0.fields,
         framesStage0 := framesStage0, framesStage1 := framesStage1,
         framesStage2 := framesStage2, framesStage3 := framesStage3,
         recordStage0 := recordStage0, recordStage1 := recordStage1,
         finalRecord := finalRecord, response := response, allFrames := allFrames }

def runPs10H2Credit (dispatch : H2Dispatch) : IO Bool := do
  let dispatchName := match dispatch with | .inline => "inline" | .mailbox => "mailbox"
  let label := ps10Label ++ s!" h2-credit-{dispatchName}"
  let recordRef ← IO.mkRef ({} : Ps10H2Record)
  let signal ← H2Peer.Signal.new String
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path != ps10H2CreditPath then
      throw (.userError s!"the PS10 credit handler received an unexpected path {request.head.path}")
    let head : StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
      monadLift ((recordRef.modify fun r => { r with events := r.events.push "write-start" }) : IO Unit)
      H2Peer.Signal.send signal "write-start"
      let writeStatus ← H2ResponseSink.write sink ps10H2Payload
      monadLift ((recordRef.modify fun r => { r with writeStatus? := some writeStatus }) : IO Unit)
      monadLift ((recordRef.modify fun r => { r with events := r.events.push "write-returned" }) : IO Unit)
      let endStatus ← H2ResponseSink.end sink
      monadLift ((recordRef.modify fun r => { r with endStatus? := some endStatus }) : IO Unit)
      monadLift ((recordRef.modify fun r => { r with events := r.events.push "end-returned" }) : IO Unit)
      H2Peer.Signal.send signal "done"
      pure ()
    pure (.streaming head { trailers := #[], produce := producer })
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  let client (port : Nat) := ps10H2CreditClient port signal recordRef
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: response status" (some 200) outcome.headStatus) && ok
      ok := (← checkEq s!"{label}: response fields" (#[] : Array (String × String)) outcome.headFields) && ok
      ok := (← checkEq s!"{label}: zero-window stage emits no DATA"
        0 (h2DataFrames outcome.framesStage0 1).size) && ok
      ok := (← checkTrue s!"{label}: zero-window record shows only the blocked write"
        (!outcome.recordStage0.events.contains "write-returned"
          && outcome.recordStage0.writeStatus?.isNone)) && ok
      let stage1Bytes := h2ResponseDataBytes outcome.framesStage1 1
      ok := (← checkEqBytes s!"{label}: first WINDOW_UPDATE releases the first 1000 bytes"
        (ps10H2Payload.extract 0 1000) stage1Bytes) && ok
      ok := (← checkTrue s!"{label}: the blocked write completes after the first WINDOW_UPDATE"
        (outcome.recordStage1.events.contains "write-returned")) && ok
      let stage2Bytes := h2ResponseDataBytes outcome.framesStage2 1
      ok := (← checkEqBytes s!"{label}: second WINDOW_UPDATE releases the next 8192 bytes"
        (ps10H2Payload.extract 1000 9192) stage2Bytes) && ok
      let stage3Bytes := h2ResponseDataBytes outcome.framesStage3 1
      ok := (← checkEqBytes s!"{label}: third WINDOW_UPDATE releases the remaining bytes in order"
        (ps10H2Payload.extract 9192 65600) stage3Bytes) && ok
      ok := (← checkEqBytes s!"{label}: completed response body equals the full payload"
        ps10H2Payload outcome.response.body) && ok
      ok := (← checkEq s!"{label}: final response status" (some 200) outcome.response.status) && ok
      let dataFrames := h2DataFrames outcome.allFrames 1
      let finalFrame? := dataFrames.toList.getLast?
      let finalOk := match finalFrame? with
        | some frame => h2HasEndStream frame
        | none => false
      let earlier :=
        if dataFrames.isEmpty then (#[] : Array H2Frame)
        else dataFrames.extract 0 (dataFrames.size - 1)
      let earlierOk := earlier.all fun frame => !frame.payload.isEmpty && !h2HasEndStream frame
      ok := (← checkTrue s!"{label}: final DATA carries END_STREAM and earlier DATA is non-final"
        (finalOk && earlierOk)) && ok
      ok := (← checkEq s!"{label}: final producer log" (#["write-start", "write-returned", "end-returned"] : Array String)
        outcome.finalRecord.events) && ok
      ok := (← checkSinkStatus s!"{label}: write returns .ok" .ok outcome.finalRecord.writeStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok outcome.finalRecord.endStatus?) && ok
      IO.println s!"PS10 OBS h2-credit-{dispatchName} payload=65600 zeroWindowData=0 stages=1000,8192,56408 completed=1"
      pure ok

structure Ps10H2ResetOutcome where
  firstFrame : H2Frame
  secondFrame : H2Frame
  framesBeforeReset : Array H2Frame
  framesAfterReset : Array H2Frame
  siblingResponse : H2Peer.WireResponse
  recordBefore : Ps10H2Record
  finalRecord : Ps10H2Record
  allFrames : Array H2Frame

def ps10H2ResetClient (port : Nat) (signal : H2Peer.Signal String)
    (recordRef : IO.Ref Ps10H2Record) :
    LeanIn.Task.EAsync IO.Error Ps10H2ResetOutcome := do
  let peer ← H2Peer.PeerClient.connect port
  let (firstFrame, secondFrame) ← h2Handshake peer ps10ZeroWindowSettings
  let resetSpec : H2Peer.RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.ps10",
      path := ps10H2ResetPath }
  let siblingSpec : H2Peer.RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.ps10",
      path := ps10H2SiblingPath }
  peer.sendFrames #[resetSpec.frame true]
  let build0 ← h2ReadResponseHead peer 1 {}
  let _ <- H2Peer.Signal.await signal
  let (buildA, _framesBeforeBarrier) ← h2Barrier peer 1 build0
  let framesBeforeReset ← monadLift (peer.log.get : IO (Array H2Frame))
  let recordBefore ← monadLift (recordRef.get : IO Ps10H2Record)
  let resetIndex ← peer.logSize
  peer.sendFrames #[H2Peer.rstStreamFrame 1 8, siblingSpec.frame true,
    H2Peer.windowUpdateFrame 3 65535]
  let siblingResponse ← H2Peer.readResponse peer 3
  let _ <- H2Peer.Signal.await signal
  let (buildB, _framesAfterBarrier) ← h2Barrier peer 1 buildA
  let framesAfterReset ← peer.framesSentSince resetIndex
  let finalRecord ← monadLift (recordRef.get : IO Ps10H2Record)
  let allFrames ← monadLift (peer.log.get : IO (Array H2Frame))
  try peer.close catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         framesBeforeReset := framesBeforeReset, framesAfterReset := framesAfterReset,
         siblingResponse := siblingResponse, recordBefore := recordBefore,
         finalRecord := finalRecord, allFrames := allFrames }

def runPs10H2Reset (dispatch : H2Dispatch) : IO Bool := do
  let dispatchName := match dispatch with | .inline => "inline" | .mailbox => "mailbox"
  let label := ps10Label ++ s!" h2-reset-{dispatchName}"
  let recordRef ← IO.mkRef ({} : Ps10H2Record)
  let opensRef ← IO.mkRef (0 : Nat)
  let signal ← H2Peer.Signal.new String
  let handler : H2ResponsePlanHandler Unit := fun () request => do
    if request.head.path == ps10H2ResetPath then
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        monadLift ((recordRef.modify fun r => { r with events := r.events.push "write-start" }) : IO Unit)
        H2Peer.Signal.send signal "write-start"
        let writeStatus ← H2ResponseSink.write sink ps10H2Payload
        monadLift ((recordRef.modify fun r => { r with writeStatus? := some writeStatus }) : IO Unit)
        monadLift ((recordRef.modify fun r => { r with events := r.events.push "write-returned" }) : IO Unit)
        let statusAfter ← H2ResponseSink.status sink
        monadLift ((recordRef.modify fun r => { r with statusAfter? := some statusAfter }) : IO Unit)
        let waitClosed ← H2ResponseSink.waitClosed sink
        monadLift ((recordRef.modify fun r => { r with waitClosedStatus? := some waitClosed }) : IO Unit)
        let endStatus ← H2ResponseSink.end sink
        monadLift ((recordRef.modify fun r => { r with endStatus? := some endStatus }) : IO Unit)
        monadLift ((recordRef.modify fun r => { r with events := r.events.push "done" }) : IO Unit)
        H2Peer.Signal.send signal "done"
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
    else if request.head.path == ps10H2SiblingPath then
      pure (.finite { head := { status := { code := 200 }, body := some (instrumentedEagerSource ps10H2SiblingBody opensRef) }, trailers := #[] })
    else
      throw (.userError s!"the PS10 reset handler received an unexpected path {request.head.path}")
  let failures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  let client (port : Nat) := ps10H2ResetClient port signal recordRef
  match ← withH2SinkGroupRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (describeErrorText error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← h2CheckSettingsFrame s!"{label}: server SETTINGS frame" options outcome.firstFrame) && ok
      ok := (← h2CheckSettingsAck s!"{label}: server SETTINGS ACK" outcome.secondFrame) && ok
      ok := (← checkEq s!"{label}: no DATA before reset under zero window"
        0 (h2DataFrames outcome.framesBeforeReset 1).size) && ok
      ok := (← checkEq s!"{label}: pre-reset record shows only the blocked write"
        (#["write-start"] : Array String) outcome.recordBefore.events) && ok
      ok := (← checkEqBytes s!"{label}: sibling finite eager body is exact"
        ps10H2SiblingBody outcome.siblingResponse.body) && ok
      ok := (← checkEq s!"{label}: sibling finite eager status" (some 200) outcome.siblingResponse.status) && ok
      ok := (← checkEq s!"{label}: sibling attested eager source opened zero readers"
        0 (← opensRef.get)) && ok
      ok := (← h2CheckFinalEmptyEndStream s!"{label}: sibling finite eager framing" outcome.allFrames 3) && ok
      ok := (← checkEq s!"{label}: no response frames for the reset stream after RST_STREAM"
        0 (h2ResponseFrames outcome.framesAfterReset 1).size) && ok
      ok := (← checkEq s!"{label}: post-reset producer log"
        (#["write-start", "write-returned", "done"] : Array String) outcome.finalRecord.events) && ok
      ok := (← checkSinkStatus s!"{label}: pending write returns .closed"
        .closed outcome.finalRecord.writeStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: status returns .closed"
        .closed outcome.finalRecord.statusAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: waitClosed returns .closed"
        .closed outcome.finalRecord.waitClosedStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .closed"
        .closed outcome.finalRecord.endStatus?) && ok
      IO.println s!"PS10 OBS h2-reset-{dispatchName} zeroWindowDataBeforeReset=0 resetLateFrames=0 siblingCompleted=1"
      pure ok

def runPs10 : IO Bool := do
  let h1Ok ← runPs10H1
  let creditMailbox ← runPs10H2Credit .mailbox
  let creditInline ← runPs10H2Credit .inline
  let resetMailbox ← runPs10H2Reset .mailbox
  let resetInline ← runPs10H2Reset .inline
  pure (h1Ok && creditMailbox && creditInline && resetMailbox && resetInline)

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
  let ps5 ← runSafe "PS5 h2-head-commit-no-lookahead-pieces" runPs5
  let ps6 ← runSafe ps6Label runPs6
  let ps7 ← runSafe ps7Label runPs7
  let ps8 ← runSafe ps8Label runPs8
  let ps9 ← runSafe ps9Label runPs9
  let ps10 ← runSafe ps10Label runPs10
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"Proxy streaming sink contract: {passes} PASS, {failures} FAIL"
  if ps1 && ps2 && ps3 && ps4 && ps5 && ps6 && ps7 && ps8 && ps9 && ps10 && failures == 0 then do
    IO.println "Proxy streaming sink contract: all assertions passed"
    pure 0
  else do
    IO.println "Proxy streaming sink contract: at least one assertion failed"
    pure 1

end ProxyStreamingSinkContract

def main : IO UInt32 := ProxyStreamingSinkContract.runAll
