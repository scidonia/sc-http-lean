/-
  Unified cleartext streaming-sink route contract.

  Actor: a check-owned loopback cleartext client (raw TCP H1/client or raw h2c frames built from
  the public `Http.H2.Codec` and the existing `H2Peer` helpers) and a check-owned owner of an H1
  `PinnedResponsePlanHandler` and an H2 `H2ResponsePlanHandler`, driving the public
  `HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink` entry on one loopback listener.

  Boundary: the public route entry, the announced loopback `127.0.0.1` listener/port, the raw TCP
  wire bytes of the selected protocol, the handler-visible `PinnedStreamingRequest`/`H2Request`
  and producer-visible `ResponseSink`/`H2ResponseSink` operations, the public
  `onFailure`/`onBodyFailure`/`onAccepted?`/`announce` callbacks and the public
  `ServerTelemetry`/`H2ServerTelemetry` callbacks. No route, connection runtime, job, pool, cell,
  or session internals are reached.

  Given: each row starts its own unified listener on an ephemeral `127.0.0.1` port with
  check-owned handlers, gates, signals and registers; H1 requests and h2c frames are constructed
  from check-owned literals and the public codec; telemetry doubles are check-owned recorders
  installed through public option values.

  When / Then (rows U1-U8):
    U1 `cleartext-concurrent-h1-h2c-backpressure` — concurrent H1 streaming-sink and h2c
       prior-knowledge streaming-sink requests on one cleartext listener; both heads commit while
       both producers are gated, each released piece arrives once in order with no lookahead, an
       empty write emits no chunk/DATA and returns `.ok`, both complete with exact responses, and
       a same-run ungated finite H1/H2 control on the same listener returns exact wire responses.
    U2 `cleartext-segmented-preface-prefix-preservation` — a segmented 24-octet preface in three
       sends, a single buffered write containing preface + SETTINGS + request frames, and a
       segmented H1 request preserve every byte under `.mailbox` and `.inline`; each H2 response
       matches the existing `serveH2CarrierGroupPinnedStreamingSink` /
       `serveH2CarrierGroupPinnedStreamingInlineSink` same-run wire control for the same request
       and options, handlers run once each, `onBodyFailure` stays empty, and each valid H2
       connection reports only the existing route's normal clean peer-close
       `.connection transport closed` observation through `onFailure` (no stream or handler
       failures).
    U3 `cleartext-unknown-preface-local-refusal` — an unknown 24-octet prefix receives the bounded
       400 refusal and connection close, a short garbage prefix and a partial H2-preface prefix
       close connection-locally with the exact H1 truncated-head error once to `onBodyFailure`,
       the answered refusal reports nothing, `onFailure` receives only the valid H2 connection's
       normal clean peer-close observation (no refusal or pre-selection failure), accept
       continues to serve a valid H1 and h2c request on the same listener, and an H1-then-h2c
       control confirms both protocols remain independent.
    U4 `cleartext-request-limits-auto-continue-onaccepted` — H1 head and fixed-body limits produce
       the same 431/413 refusal wire as the existing H1 sink route, `Expect: 100-continue` under
       `autoContinue` true sends the exact interim before the final response while false returns
       the exact 417 before any body read or handler call, a bodyless Expect control is unchanged,
       `onAccepted?` observes one route-returned loop id per accepted connection across both
       protocols, `announce` fires once, and a same-run existing-route control matches the wire.
    U5 `cleartext-sniff-eof-stop-deadline-containment` — empty EOF closes cleanly with no report,
       a partial non-H2 EOF reports the exact H1 peer-close head error once to `onBodyFailure`,
       a pre-fired stop and a harness-clock deadline each report the exact stopped/expired head
       error once with zero response bytes and no handler call, no pre-selection failure reaches
       `onFailure`, and a same-run valid H1/h2c control still completes.
    U6 `cleartext-callbacks-onbodyfailure-onfailure` — an H1 handler failure reports its exact
       `IO.Error` once to `onBodyFailure` and not `onFailure` with zero response bytes, an H2
       handler failure matches the existing H2 sink route's `H2Failure` observation and not
       `onBodyFailure`, only the failing connection/stream is affected, and valid H1 and h2c
       controls on the same listener complete with exact responses.
    U7 `cleartext-telemetry-both-branches` — enabled H1 `ServerTelemetry` and H2
       `H2ServerTelemetry` report per-request start/complete brackets with decoded headers,
       method, resolved route template without the raw path, handler/producer-visible marker
       `Task.Local`, terminal status, exact payload bytes and present nonnegative duration for
       concurrent H1/h2c requests and unmatched-path requests, and the legacy H1 observer fires
       once per request.
    U8 `cleartext-telemetry-inert-defaults-and-option-forwarding` — default and explicit inert
       options preserve exact H1/H2 wire parity with the existing separate sink routes and leave
       the handler's default `Task.Local` uninstalled; H1 inert is `telemetry? := none`, H2 inert
       is `serverTelemetry := some {}` with counting legacy `telemetry.onServerComplete` and
       `streamLocal` counters staying zero (no `routeTemplate` rescoping). Enabled
       `H2ServerTelemetry` alongside counting legacy `telemetry`/`streamLocal` factories fires
       only `onStart`/`localContext`/`onComplete` once per stream on both `.mailbox` and
       `.inline`, with the handler observing only the new marker local.

  Why: the new cleartext unified route is the additive public surface that selects h2c prior
  knowledge or HTTP/1.1 from a buffered connection prefix on one listener; its protocol
  selection, wiring, containment, controls and telemetry must hold through the public boundary.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unified-sink-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-unified-sink-contract'
-/
import Http.H1
import Http.H2
import Http.Server
import Http.Telemetry
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.H1
import H2Peer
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

namespace UnifiedSinkContract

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

def checkNoErrors (label : String) (errors : Array IO.Error) : IO Bool := do
  let ok ← checkEq label 0 errors.size
  if ok then pure true else do
    reportFailure label (describeErrors errors)
    pure false

def checkErrorsEq (label : String) (expected actual : Array IO.Error) : IO Bool := do
  if expected.size == actual.size
      && (expected.toList.zip actual.toList).all (fun pair => sameError pair.1 pair.2) then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected [{describeErrors expected}], observed [{describeErrors actual}]"
    pure false

def checkOneError (label : String) (expected : IO.Error)
    (errors : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 1 errors.size
  match errors[0]? with
  | some actual =>
      if sameError expected actual then pure countOk else do
        reportFailure s!"{label}: exact payload {errorTag expected}" (describeErrors errors)
        pure false
  | none =>
      reportFailure s!"{label}: exact payload {errorTag expected}" (describeErrors errors)
      pure false

def checkNoH2Failures (label : String)
    (failures : Array H2Peer.FailureObservation) : IO Bool :=
  checkEq label (#[] : Array H2Peer.FailureObservation) failures

def h2CleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def h2CleanCloseFailures (count : Nat) : Array H2Peer.FailureObservation :=
  (List.replicate count (H2Peer.FailureObservation.connection h2CleanCloseDetail)).toArray

def checkH2CleanCloseOnly (label : String) (connections : Nat)
    (failures : Array H2Peer.FailureObservation) : IO Bool :=
  checkEq label (h2CleanCloseFailures connections) failures

def describeRouteResult : Except IO.Error Unit → String
  | .ok () => ".ok ()"
  | .error error => s!".error ({describeErrorText error})"

def checkRouteOk (label : String) (result : Except IO.Error Unit) : IO Bool :=
  match result with
  | .ok () => do
      reportPass label
      pure true
  | .error _ => do
      reportFailure label s!"observed {describeRouteResult result}"
      pure false

def checkClientOk {α : Type} (label : String) (result : Except IO.Error α) :
    IO (Option α) :=
  match result with
  | .ok value => pure (some value)
  | .error error => do
      reportFailure label s!"the client failed: {errorTag error}"
      pure none

/-! ## Check-owned mutex registers, gates, signals and pinned crossings -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do pure (← get)

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

def eio {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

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

def Signal.sendE {α : Type} (signal : Signal α) (value : α) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.send signal.channel value) with
  | .sent => pure ()
  | .closed => throw (.userError "the check signal channel closed before send")
  | .full => throw (.userError "the check signal channel was full")

def Signal.awaitE {α : Type} (signal : Signal α) : LeanIn.Task.EAsync IO.Error α := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv signal.channel) with
  | .value value => pure value
  | .closed => throw (.userError "the check signal channel closed before a value arrived")
  | .empty => throw (.userError "the check signal channel reported empty")

/-! ## In-memory response bodies and wire helpers -/

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def finiteResponse (status : Nat) (body : ByteArray) : Http.Server.Response :=
  { status := { code := status }, headers := #[], body := some (finiteSource body) }

def h2FiniteResponse (status : Nat) (body : ByteArray) : H2Response :=
  { head := finiteResponse status body, trailers := #[] }

def streamingHead (status : Nat) (headers : Array Header := #[]) : StreamingResponseHead :=
  { version := Version.http11, status := { code := status }, headers := headers }

def mkHeader (name value : String) : IO Header := do
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check header {name}: {value} is invalid: {reprStr error}")

def refusalBytes (statusCode : Nat) : ByteArray :=
  ("HTTP/1.1 " ++ toString statusCode
    ++ " \r\nContent-Length: 0\r\nConnection: close\r\n\r\n").toUTF8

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
  wire : ByteArray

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
                     headers := head.headers, body := body, trailers := trailers, wire := wire }
          | .error error =>
              throw s!"the served response body does not complete: {reprStr error}"
          | _ => throw "the served response body did not reach its terminal state"

def headerValues (headers : Array Header) (name : String) : Array String :=
  Http.Wire.headerValues headers name

def checkParsedResponse (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: status" expectedStatus parsed.statusCode) && ok
  ok := (← checkEqBytes s!"{label}: body" expectedBody parsed.body) && ok
  pure ok

def checkExactRefusal (label : String) (status : Nat) (wire : ByteArray) : IO Bool := do
  let expected := refusalBytes status
  let mut ok := true
  ok := (← checkEqBytes s!"{label}: exact HTTP/1.1 {status} refusal bytes" expected wire) && ok
  if ok then
    match decodeResponse wire with
    | .error detail => do
        reportFailure s!"{label}: refusal head parses" detail
        ok := false
    | .ok parsed => do
        ok := (← checkEq s!"{label}: parsed status {status}" status parsed.statusCode) && ok
        ok := (← checkEqBytes s!"{label}: refusal carries no body"
          ByteArray.empty parsed.body) && ok
  pure ok

def h1GetClose (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def h1Request (method target : String) (fields : List (String × String))
    (body : ByteArray := ByteArray.empty) : ByteArray :=
  let lines :=
    fields.map (fun entry => entry.1 ++ ": " ++ entry.2 ++ "\r\n")
  (method ++ " " ++ target ++ " HTTP/1.1\r\n" ++ String.join lines ++ "\r\n").toUTF8
    ++ body

def h1PostClose (target : String) (fields : List (String × String))
    (body : ByteArray) : ByteArray :=
  h1Request "POST" target (fields ++ [("Connection", "close")]) body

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

def sendPartialShutdownReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← LeanIn.Net.Tcp.shutdown client
  readToEnd client

def sendAndClose (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  LeanIn.Net.Tcp.close client

def closeWithNoBytes (port : Nat) : LeanIn.Task.EAsync IO.Error Unit := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.close client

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

/-! ## Announce, route runners and observation records -/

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
      | none => return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

structure UnifiedConfig where
  h1Handler : PinnedResponsePlanHandler Unit
  h2Handler : H2ResponsePlanHandler Unit
  options : H2Options := {}
  requestLimits : RequestLimits := {}
  count? : Option Nat := none
  observeAccepted : Bool := false
  readControls : ReadControls := {}
  autoContinue : Bool := true
  telemetry? : Option ServerTelemetry := none

structure UnifiedRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit
  announced? : Option Std.Net.SocketAddress
  announceCount : Nat
  accepted : Array (Option Nat)
  bodyFailures : Array IO.Error
  h2Failures : Array H2Peer.FailureObservation
  carrierTids : List UInt64

def finishCarrierTeardown (carriersRef : IO.Ref (Option (LeanIn.Runtime.Carriers 256))) :
    IO (List UInt64) := do
  match ← carriersRef.get with
  | none => pure []
  | some carriers => do
      let tids : List UInt64 ← try
          LeanIn.Runtime.Carriers.tids carriers
        catch _error => pure []
      try
        LeanIn.Runtime.Carriers.stop carriers
        LeanIn.Runtime.Carriers.join carriers
      catch _error => pure ()
      pure tids

def withUnifiedRoute {α : Type} (cfg : UnifiedConfig)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (UnifiedRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announceCount ← Std.Mutex.new (0 : Nat)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let h2FailuresMutex ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let acceptedMutex ← Std.Mutex.new (#[] : Array (Option Nat))
  let onBodyFailure : IO.Error → IO Unit := fun error => mutexPush failuresMutex error
  let onFailure : H2Failure → IO Unit := fun failure => H2Peer.recordFailure h2FailuresMutex failure
  let onAccepted? : Option (Option Nat → IO Unit) :=
    if cfg.observeAccepted then
      some (fun value => mutexPush acceptedMutex value)
    else none
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let (carriers, outcome) ←
          HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink executor () ()
            1 (LeanIn.Runtime.loopback 0) cfg.h1Handler cfg.h2Handler onFailure
            (options := cfg.options) (requestLimits := cfg.requestLimits)
            (onBodyFailure := onBodyFailure)
            (count? := cfg.count?) (forceHandoff := false)
            (announce := fun address _ => do
              announceCount.atomically do set ((← get) + 1)
              announcedRef.set (some address)
              Announce.publish announce address)
            (onAccepted? := onAccepted?) (readControls := cfg.readControls)
            (autoContinue := cfg.autoContinue) (telemetry? := cfg.telemetry?)
        carriersRef.set (some carriers)
        routeOutcomeRef.set (some outcome)
        match outcome with
        | .ok () => pure ()
        | .error error => Announce.fail announce error; throw error
      catch error =>
        Announce.fail announce error
        routeOutcomeRef.set (some (.error error))
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeResult ← match ← routeOutcomeRef.get with
        | some recorded => pure recorded
        | none => pure (.error error)
      let carriers? ← carriersRef.get
      let tids ← match carriers? with
        | some carriers =>
            try LeanIn.Runtime.Carriers.tids carriers catch _ => pure []
        | none => pure []
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let h2Failures ← mutexRead h2FailuresMutex
      let announceCountValue ← mutexRead announceCount
      let _ ← finishCarrierTeardown carriersRef
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := routeResult,
             announced? := announced?, announceCount := announceCountValue, accepted := accepted,
             bodyFailures := failures, h2Failures := h2Failures, carrierTids := tids }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        let _ : Except IO.Error Unit ← try
            clientExecutor.stop
            pure (.ok ())
          catch _error => pure (.error (.userError "client executor stop failed"))
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeResult ← match ← routeOutcomeRef.get with
        | some recorded => pure recorded
        | none => pure (.error (.userError "the unified route task ended without an outcome"))
      let carriers? ← carriersRef.get
      let tids ← match carriers? with
        | some carriers =>
            try LeanIn.Runtime.Carriers.tids carriers catch _ => pure []
        | none => pure []
      let announced? ← announcedRef.get
      let accepted ← mutexRead acceptedMutex
      let failures ← mutexRead failuresMutex
      let h2Failures ← mutexRead h2FailuresMutex
      let announceCountValue ← mutexRead announceCount
      let _ ← finishCarrierTeardown carriersRef
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeResult := routeResult,
             announced? := announced?, announceCount := announceCountValue, accepted := accepted,
             bodyFailures := failures, h2Failures := h2Failures, carrierTids := tids }

structure ControlRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit

def withControlRoute {α : Type}
    (serve : LeanIn.Runtime.Executor 256 → (Std.Net.SocketAddress → IO Unit) →
      IO (Except IO.Error Unit))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (ControlRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let outcome ← serve executor (fun address => Announce.publish announce address)
        routeOutcomeRef.set (some outcome)
        match outcome with
        | .ok () => pure ()
        | .error error => Announce.fail announce error; throw error
      catch error =>
        Announce.fail announce error
        routeOutcomeRef.set (some (.error error))
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeResult ← match ← routeOutcomeRef.get with
        | some recorded => pure recorded
        | none => pure (.error error)
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := routeResult }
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
      let routeResult ← match ← routeOutcomeRef.get with
        | some recorded => pure recorded
        | none => pure (.error (.userError "the control route task ended without an outcome"))
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeResult := routeResult }

def withH1SinkControl {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) : IO (ControlRun α) :=
  withControlRoute (fun executor publish => do
    let (_carriers, outcome) ←
      HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
        (LeanIn.Runtime.loopback 0) handler
        (requestLimits := requestLimits) (count? := some connections)
        (announce := fun address _ => publish address)
        (readControls := readControls) (autoContinue := autoContinue) (telemetry? := telemetry?)
    pure outcome) client

def inlineOptionsOf (options : H2Options) : H2InlineOptions :=
  { serverSettings := options.serverSettings
    readControls := options.readControls
    inlineResponsePrefetch := options.inlineResponsePrefetch
    telemetry := options.telemetry
    routeTemplate := options.routeTemplate
    streamLocal := options.streamLocal
    serverTelemetry := options.serverTelemetry }

def withH2SinkControl {α : Type} (inline : Bool) (connections : Nat)
    (handler : H2ResponsePlanHandler Unit) (options : H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (failures? : Option (Std.Mutex (Array H2Peer.FailureObservation)) := none) :
    IO (ControlRun α) :=
  let onFailure : H2Failure → IO Unit :=
    match failures? with
    | some register => fun failure => H2Peer.recordFailure register failure
    | none => fun _ => pure ()
  withControlRoute (fun executor publish => do
    if inline then
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink executor () 1
          (LeanIn.Runtime.loopback 0) handler onFailure
          (inlineOptionsOf options) (count? := some connections)
          (announce := fun address _ => publish address)
      pure outcome
    else
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink executor () 1
          (LeanIn.Runtime.loopback 0) handler onFailure options
          (count? := some connections) (announce := fun address _ => publish address)
      pure outcome) client

/-! ## H2 peer helpers over the public codec -/

abbrev H2Frame := H2Peer.Frame

def h2SettingsAck : H2Frame := Http.H2.Codec.Settings.ackFrame

def h2PingFrame : H2Frame :=
  { frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7] }

def h2IsPingAck (frame : H2Frame) : Bool :=
  frame.frameType == .ping && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack

partial def h2AwaitPingAck (peer : H2Peer.PeerClient) : LeanIn.Task.EAsync IO.Error H2Frame := do
  let frame ← peer.nextFrame
  if h2IsPingAck frame then pure frame else h2AwaitPingAck peer

def h2Handshake (peer : H2Peer.PeerClient) : LeanIn.Task.EAsync IO.Error (H2Frame × H2Frame) := do
  peer.sendHandshake Http.H2.clientSettings
  let first ← peer.nextFrame
  let second ← peer.nextFrame
  peer.sendFrames #[h2SettingsAck]
  pure (first, second)

partial def h2ReadResponseHead (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) (frames : Array H2Frame) :
    LeanIn.Task.EAsync IO.Error (H2Peer.ResponseBuild × Array H2Frame) := do
  if build.status.isSome && build.pending.isNone then
    pure (build, frames)
  else
    match ← H2Peer.PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the response head arrived")
    | some frame =>
        if frame.streamId == streamId then
          match H2Peer.feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => h2ReadResponseHead peer streamId next (frames.push frame)
        else
          h2ReadResponseHead peer streamId build frames

partial def h2FinishResponse (peer : H2Peer.PeerClient) (streamId : UInt32)
    (build : H2Peer.ResponseBuild) (frames : Array H2Frame) :
    LeanIn.Task.EAsync IO.Error (H2Peer.WireResponse × Array H2Frame) := do
  if build.complete then
    pure ({ status := build.status, fields := build.fields, body := build.body,
            trailers := build.trailers }, frames)
  else
    match ← H2Peer.PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the response completed")
    | some frame =>
        if frame.streamId == streamId then
          match H2Peer.feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => h2FinishResponse peer streamId next (frames.push frame)
        else
          h2FinishResponse peer streamId build frames

partial def h2NextStreamFrame (peer : H2Peer.PeerClient) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error H2Frame := do
  match ← H2Peer.PeerClient.nextFrame? peer with
  | none => throw (.userError s!"the server closed before a frame for stream {streamId}")
  | some frame =>
      if frame.streamId == streamId then pure frame
      else h2NextStreamFrame peer streamId

def h2RequestSpec (streamId : UInt32) (method path authority : String)
    (regular : Array (String × String) := #[]) : H2Peer.RequestSpec :=
  { streamId := streamId, method := method, scheme := "http", authority := authority,
    path := path, regular := regular }

def h2SimpleClient (spec : H2Peer.RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (H2Frame × H2Frame × H2Peer.WireResponse × Array H2Frame) := do
  let peer ← H2Peer.PeerClient.connect port
  let (first, second) ← h2Handshake peer
  peer.sendFrames #[spec.frame true]
  let response ← H2Peer.readResponse peer spec.streamId
  let frames ← eio (peer.log.get)
  peer.close
  pure (first, second, response, frames.filter fun frame => frame.streamId == spec.streamId)

def h2CheckHandshake (label : String) (options : H2Options)
    (first second : H2Frame) : IO Bool := do
  let mut ok := true
  let settingsOk :=
    first.frameType == .settings && first.streamId == 0
      && !Http.H2.Codec.Flags.has first.flags Http.H2.Codec.Flags.ack
      && (match Http.H2.Codec.Settings.decode first with
          | .ok settings => settings == H2Peer.advertisedSettingsOf options
          | .error _ => false)
  ok := (← checkThat s!"{label}: server SETTINGS match the options"
    s!"observed {H2Peer.describeFrame first}" settingsOk) && ok
  ok := (← checkThat s!"{label}: server ACKs client SETTINGS"
    s!"observed {H2Peer.describeFrame second}" (second == h2SettingsAck)) && ok
  pure ok

def h2ResponseEqual (a b : H2Peer.WireResponse) : Bool :=
  a.status == b.status && a.fields == b.fields && a.body == b.body && a.trailers == b.trailers

def h2CheckFramesEq (label : String) (expected actual : Array H2Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected {H2Peer.describeFrames expected}, observed {H2Peer.describeFrames actual}"
    pure false

def checkH2Response (label : String) (response : H2Peer.WireResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: status" (some expectedStatus) response.status) && ok
  ok := (← checkEqBytes s!"{label}: body" expectedBody response.body) && ok
  pure ok

/-! ## Sink status text -/

def sinkStatusText : ResponseSinkStatus → String
  | .ok => "ok"
  | .closed => "closed"

/-! ## U1 — concurrent H1/h2c streaming with pull-on-write backpressure -/

def u1Label : String := "U1 cleartext-concurrent-h1-h2c-backpressure"
def u1H1Stream : String := "/u1/h1-stream"
def u1H2Stream : String := "/u1/h2-stream"
def u1H1Control : String := "/u1/h1-control"
def u1H2Control : String := "/u1/h2-control"
def u1Piece1 : ByteArray := "u1-piece-one".toUTF8
def u1Piece2 : ByteArray := "u1-piece-two".toUTF8
def u1ControlH1Body : ByteArray := "u1-control-h1".toUTF8
def u1ControlH2Body : ByteArray := "u1-control-h2".toUTF8

structure U1Observations where
  h1Head : Http.Wire.ResponseHead
  h1Rest : ByteArray
  h1Chunk1 : ByteArray
  h1Chunk2 : ByteArray
  h1Tail : ByteArray
  h1ControlWire : ByteArray
  h2Response : H2Peer.WireResponse
  h2HeadFrames : Array H2Frame
  h2TailFrames : Array H2Frame
  h2Control : H2Peer.WireResponse

def runU1 : IO Bool := do
  let label := u1Label
  let events ← Std.Mutex.new (#[] : Array String)
  let h1Events := events
  let h2Events := events
  let h1Gate1 ← Gate.new
  let h1Gate2 ← Gate.new
  let h1Gate3 ← Gate.new
  let h2Gate1 ← Gate.new
  let h2Gate2 ← Gate.new
  let h2Gate3 ← Gate.new
  let h1Signal ← Signal.new String
  let h2Signal ← Signal.new String
  let h1Producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
    let ready ← ResponseSink.ready sink
    pinnedIO (mutexPush h1Events s!"h1:ready:{sinkStatusText ready}")
    Signal.sendPinned h1Signal "h1-gated"
    Gate.waitPinned h1Gate1
    let w1 ← ResponseSink.write sink u1Piece1
    pinnedIO (mutexPush h1Events s!"h1:write1:{sinkStatusText w1}")
    Signal.sendPinned h1Signal "h1-wrote-1"
    Gate.waitPinned h1Gate2
    let w2 ← ResponseSink.write sink u1Piece2
    pinnedIO (mutexPush h1Events s!"h1:write2:{sinkStatusText w2}")
    let empty ← ResponseSink.write sink ByteArray.empty
    pinnedIO (mutexPush h1Events s!"h1:empty:{sinkStatusText empty}")
    Signal.sendPinned h1Signal "h1-wrote-2"
    Gate.waitPinned h1Gate3
    let ended ← ResponseSink.end sink
    pinnedIO (mutexPush h1Events s!"h1:end:{sinkStatusText ended}")
  let h1Handler : PinnedResponsePlanHandler Unit := fun () request => do
    pinnedIO (mutexPush h1Events s!"h1:handler:{request.head.target}")
    if request.head.target == u1H1Stream then
      pure (.streaming (streamingHead 200) { trailers := #[], produce := h1Producer })
    else if request.head.target == u1H1Control then
      pure (.finite (finiteResponse 200 u1ControlH1Body))
    else
      throw (.userError s!"the U1 H1 handler received an unexpected target {request.head.target}")
  let h2Producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
    let ready ← H2ResponseSink.ready sink
    eio (mutexPush h2Events s!"h2:ready:{sinkStatusText ready}")
    Signal.sendE h2Signal "h2-gated"
    Gate.waitE h2Gate1
    let w1 ← H2ResponseSink.write sink u1Piece1
    eio (mutexPush h2Events s!"h2:write1:{sinkStatusText w1}")
    Signal.sendE h2Signal "h2-wrote-1"
    Gate.waitE h2Gate2
    let w2 ← H2ResponseSink.write sink u1Piece2
    eio (mutexPush h2Events s!"h2:write2:{sinkStatusText w2}")
    let empty ← H2ResponseSink.write sink ByteArray.empty
    eio (mutexPush h2Events s!"h2:empty:{sinkStatusText empty}")
    Signal.sendE h2Signal "h2-wrote-2"
    Gate.waitE h2Gate3
    let ended ← H2ResponseSink.end sink
    eio (mutexPush h2Events s!"h2:end:{sinkStatusText ended}")
  let h2Handler : H2ResponsePlanHandler Unit := fun () request => do
    eio (mutexPush h2Events s!"h2:handler:{request.head.path}")
    if request.head.path == u1H2Stream then
      pure (.streaming (streamingHead 200) { trailers := #[], produce := h2Producer })
    else if request.head.path == u1H2Control then
      pure (.finite (h2FiniteResponse 200 u1ControlH2Body))
    else
      throw (.userError s!"the U1 H2 handler received an unexpected path {request.head.path}")
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error U1Observations := do
    let h1 ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    let h2 ← H2Peer.PeerClient.connect port
    let (_h2First, _h2Second) ← h2Handshake h2
    let _ ← (LeanIn.Net.Tcp.send h1 (h1GetClose u1H1Stream) :
      LeanIn.Task.EAsync IO.Error Unit)
    h2.sendFrames #[h2RequestSpec 1 "GET" u1H2Stream "u1.h2" |>.frame true]
    let (_h1HeadWire, h1Head, h1Rest) ← readHeadPrefix h1 ByteArray.empty
    let (h2Build0, h2HeadFrames) ← h2ReadResponseHead h2 1 ({} : H2Peer.ResponseBuild) #[]
    match ← Signal.awaitE h1Signal with
    | "h1-gated" => pure ()
    | other => throw (.userError s!"unexpected H1 signal {other}")
    match ← Signal.awaitE h2Signal with
    | "h2-gated" => pure ()
    | other => throw (.userError s!"unexpected H2 signal {other}")
    -- Release piece gates one at a time in fixed order.
    monadLift (h1Gate1.release : IO Unit)
    let h1Chunk1 ← readAtLeastBytes h1 (chunkFrame u1Piece1).size ByteArray.empty
    monadLift (h2Gate1.release : IO Unit)
    let h2Piece1Frame ← h2NextStreamFrame h2 1
    let h2Build1 ← match H2Peer.feedFrameToResponse h2Build0 h2Piece1Frame with
      | .ok next => pure next
      | .error message => throw (.userError message)
    let h2Head1 ← Signal.awaitE h2Signal
    if h2Head1 != "h2-wrote-1" then
      throw (.userError s!"unexpected H2 signal after piece 1: {h2Head1}")
    let h1Sig1 ← Signal.awaitE h1Signal
    if h1Sig1 != "h1-wrote-1" then
      throw (.userError s!"unexpected H1 signal after piece 1: {h1Sig1}")
    monadLift (h1Gate2.release : IO Unit)
    let h1Chunk2 ← readAtLeastBytes h1 (chunkFrame u1Piece2).size ByteArray.empty
    monadLift (h2Gate2.release : IO Unit)
    let h2Piece2Frame ← h2NextStreamFrame h2 1
    let h2Build2 ← match H2Peer.feedFrameToResponse h2Build1 h2Piece2Frame with
      | .ok next => pure next
      | .error message => throw (.userError message)
    let h2Sig2 ← Signal.awaitE h2Signal
    if h2Sig2 != "h2-wrote-2" then
      throw (.userError s!"unexpected H2 signal after piece 2: {h2Sig2}")
    let h1Sig2 ← Signal.awaitE h1Signal
    if h1Sig2 != "h1-wrote-2" then
      throw (.userError s!"unexpected H1 signal after piece 2: {h1Sig2}")
    monadLift (h1Gate3.release : IO Unit)
    monadLift (h2Gate3.release : IO Unit)
    let h1Tail ← readToEnd h1
    let (h2Response, h2TailFrames) ← h2FinishResponse h2 1 h2Build2 #[]
    LeanIn.Net.Tcp.close h1
    h2.close
    -- Same-run ungated finite controls on the same listener.
    let h1ControlWire ← withClient port fun socket =>
      sendRequestReadAll socket (h1GetClose u1H1Control)
    let h2ControlPeer ← H2Peer.PeerClient.connect port
    let (_cFirst, _cSecond) ← h2Handshake h2ControlPeer
    h2ControlPeer.sendFrames #[h2RequestSpec 1 "GET" u1H2Control "u1.h2" |>.frame true]
    let h2ControlResponse ← H2Peer.readResponse h2ControlPeer 1
    h2ControlPeer.close
    pure { h1Head := h1Head, h1Rest := h1Rest, h1Chunk1 := h1Chunk1,
           h1Chunk2 := h1Chunk2, h1Tail := h1Tail, h1ControlWire := h1ControlWire,
           h2Response := h2Response, h2HeadFrames := h2HeadFrames,
           h2TailFrames := h2TailFrames, h2Control := h2ControlResponse }
  -- Run the main route with four connections (two streaming, two control).
  let run ← withUnifiedRoute { h1Handler := h1Handler, h2Handler := h2Handler, count? := some 4 }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: only normal H2 peer-close connection failures are reported"
    2 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: concurrent streaming and control exchanges complete"
      run.clientResult with
  | none => pure false
  | some obs => do
      -- H1 committed head status and no body while gated.
      ok := (← checkEq s!"{label}: H1 head commits status 200 while producer gated"
        200 obs.h1Head.status.code) && ok
      ok := (← checkEqBytes s!"{label}: H1 no body bytes arrive while producer gated"
        ByteArray.empty obs.h1Rest) && ok
      ok := (← checkEqBytes s!"{label}: H1 first released piece is one complete chunk"
        (chunkFrame u1Piece1) obs.h1Chunk1) && ok
      ok := (← checkEqBytes s!"{label}: H1 second released piece is one complete chunk"
        (chunkFrame u1Piece2) obs.h1Chunk2) && ok
      ok := (← checkEqBytes s!"{label}: H1 empty write emitted no chunk and end wrote terminal"
        lastChunkBytes obs.h1Tail) && ok
      match decodeResponse obs.h1ControlWire with
      | .error detail => do
          reportFailure s!"{label}: H1 control response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: H1 control response"
            parsed 200 u1ControlH1Body) && ok
      -- H2 committed head, pieces, terminal.
      let h2HeadHadNoData :=
        (obs.h2HeadFrames.all fun frame => frame.frameType != .data)
          && obs.h2Response.status == some 200
      ok := (← checkTrue s!"{label}: H2 head commits 200 with no DATA while producer gated"
        h2HeadHadNoData) && ok
      let dataTail := obs.h2TailFrames.filter fun frame => frame.frameType == .data
      let tailOnlyFinal :=
        match dataTail.toList with
        | [frame] =>
            frame.payload.isEmpty
              && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
        | _ => false
      ok := (← checkThat s!"{label}: H2 tail frames carry the final empty END_STREAM DATA only"
        s!"observed tail frames {H2Peer.describeFrames obs.h2TailFrames}"
        tailOnlyFinal) && ok
      ok := (← checkH2Response s!"{label}: H2 streaming response"
        obs.h2Response 200 (u1Piece1 ++ u1Piece2)) && ok
      ok := (← checkH2Response s!"{label}: H2 control response"
        obs.h2Control 200 u1ControlH2Body) && ok
      -- Producer and handler event logs.
      let allEvents ← mutexRead events
      let h1Prefix := allEvents.filter fun e => e.startsWith "h1:"
      let h2Prefix := allEvents.filter fun e => e.startsWith "h2:"
      ok := (← checkEq s!"{label}: H1 producer and handler events in order"
        #[s!"h1:handler:{u1H1Stream}", "h1:ready:ok", "h1:write1:ok", "h1:write2:ok",
          "h1:empty:ok", "h1:end:ok", s!"h1:handler:{u1H1Control}"] h1Prefix) && ok
      ok := (← checkEq s!"{label}: H2 producer and handler events in order"
        #[s!"h2:handler:{u1H2Stream}", "h2:ready:ok", "h2:write1:ok", "h2:write2:ok",
          "h2:empty:ok", "h2:end:ok", s!"h2:handler:{u1H2Control}"] h2Prefix) && ok
      ok := (← checkTrue s!"{label}: no cross-protocol handler events"
        (h1Prefix.all (fun e => !e.contains "h2") && h2Prefix.all (fun e => !e.contains "h1")))
        && ok
      pure ok


/-! ## U2 — segmented preface and buffered prefix preservation -/

def u2Label : String := "U2 cleartext-segmented-preface-prefix-preservation"
def u2H1Target : String := "/u2/h1-seg"
def u2H2Path : String := "/u2/h2"
def u2H1BodyOf (target : String) : ByteArray := ("u2-h1:" ++ target).toUTF8
def u2H2BodyOf (path : String) : ByteArray := ("u2-h2:" ++ path).toUTF8

def u2H1Handler (records : Std.Mutex (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    pinnedIO (mutexPush records s!"h1:{request.head.target}")
    pure (.finite (finiteResponse 200 (u2H1BodyOf request.head.target)))

def u2H2Handler (records : Std.Mutex (Array String)) : H2ResponsePlanHandler Unit :=
  fun () request => do
    eio (mutexPush records s!"h2:{request.head.path}")
    pure (.finite (h2FiniteResponse 200 (u2H2BodyOf request.head.path)))

def h2SettingsBytes : Except String ByteArray := do
  let frame ← H2Peer.settingsFrame Http.H2.clientSettings
  H2Peer.encodeFrame frame

def h2RequestFrameBytes (spec : H2Peer.RequestSpec) : Except String ByteArray :=
  H2Peer.encodeFrame (spec.frame true)

structure U2H2Exchange where
  first : H2Frame
  second : H2Frame
  response : H2Peer.WireResponse
  responseFrames : Array H2Frame

def u2H2SegmentedClient (peer : H2Peer.PeerClient) (spec : H2Peer.RequestSpec) :
    LeanIn.Task.EAsync IO.Error U2H2Exchange := do
  let preface := Http.H2.connectionPreface
  peer.sendRaw (preface.extract 0 1)
  peer.sendRaw (preface.extract 1 6)
  peer.sendRaw (preface.extract 6 24)
  match h2SettingsBytes with
  | .error message => throw (.userError message)
  | .ok settings =>
      peer.sendRaw settings
      let first ← peer.nextFrame
      let second ← peer.nextFrame
      peer.sendFrames #[h2SettingsAck]
      peer.sendFrames #[spec.frame true]
      let response ← H2Peer.readResponse peer spec.streamId
      let frames ← eio (peer.log.get)
      peer.close
      pure { first := first, second := second, response := response,
             responseFrames := frames.filter fun frame => frame.streamId == spec.streamId }

def u2H2BufferedClient (peer : H2Peer.PeerClient) (spec : H2Peer.RequestSpec) :
    LeanIn.Task.EAsync IO.Error U2H2Exchange := do
  let preface := Http.H2.connectionPreface
  match h2SettingsBytes, h2RequestFrameBytes spec with
  | .ok settings, .ok requestFrame =>
      peer.sendRaw (preface ++ settings ++ requestFrame)
      let first ← peer.nextFrame
      let second ← peer.nextFrame
      peer.sendFrames #[h2SettingsAck]
      let response ← H2Peer.readResponse peer spec.streamId
      let frames ← eio (peer.log.get)
      peer.close
      pure { first := first, second := second, response := response,
             responseFrames := frames.filter fun frame => frame.streamId == spec.streamId }
  | .error message, _ => throw (.userError message)
  | _, .error message => throw (.userError message)

def u2H2Request : H2Peer.RequestSpec :=
  h2RequestSpec 1 "GET" u2H2Path "u2.h2"

def u2H1SegmentedExchange (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => do
    let request := h1GetClose u2H1Target
    let split1 := request.extract 0 22
    let split2 := request.extract 22 42
    let split3 := request.extract 42 request.size
    let _ ← (LeanIn.Net.Tcp.send client split1 : LeanIn.Task.EAsync IO.Error Unit)
    let _ ← (LeanIn.Net.Tcp.send client split2 : LeanIn.Task.EAsync IO.Error Unit)
    let _ ← (LeanIn.Net.Tcp.send client split3 : LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client

structure U2DispatchObs where
  h1Wire : ByteArray
  seg : U2H2Exchange
  buffered : U2H2Exchange

def runU2Dispatch (dispatch : H2Dispatch) (labelSuffix : String) : IO Bool := do
  let label := u2Label ++ " " ++ labelSuffix
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let options : H2Options := { dispatch := dispatch }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error U2DispatchObs := do
    let h1Wire ← u2H1SegmentedExchange port
    let segPeer ← H2Peer.PeerClient.connect port
    let seg ← u2H2SegmentedClient segPeer u2H2Request
    let bufPeer ← H2Peer.PeerClient.connect port
    let buffered ← u2H2BufferedClient bufPeer u2H2Request
    pure { h1Wire := h1Wire, seg := seg, buffered := buffered }
  let run ← withUnifiedRoute
    { h1Handler := u2H1Handler h1Records, h2Handler := u2H2Handler h2Records,
      options := options, count? := some 3 }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: only normal H2 peer-close connection failures are reported"
    2 run.h2Failures) && ok
  -- Same-run existing-route wire control for the same request/options.
  let controlHandlerRecords ← Std.Mutex.new (#[] : Array String)
  let controlClient (port : Nat) : LeanIn.Task.EAsync IO.Error U2H2Exchange := do
    let peer ← H2Peer.PeerClient.connect port
    let firstSecondAndResponse : LeanIn.Task.EAsync IO.Error U2H2Exchange := do
      let (first, second) ← h2Handshake peer
      peer.sendFrames #[u2H2Request.frame true]
      let response ← H2Peer.readResponse peer u2H2Request.streamId
      let frames ← eio (peer.log.get)
      peer.close
      pure { first := first, second := second, response := response,
             responseFrames := frames.filter fun frame => frame.streamId == u2H2Request.streamId }
    firstSecondAndResponse
  let control ← withH2SinkControl (inline := dispatch == .inline) 1
    (u2H2Handler controlHandlerRecords) options controlClient
  ok := (← checkRouteOk s!"{label}: existing-route control returns .ok ()"
    control.routeResult) && ok
  match ← checkClientOk s!"{label}: segmented, buffered and H1 exchanges complete"
      run.clientResult, ← checkClientOk s!"{label}: existing-route control completes"
      control.clientResult with
  | some obs, some controlObs => do
      -- H1 segmented request reaches handler once and returns exact expected response.
      match decodeResponse obs.h1Wire with
      | .error detail => do
          reportFailure s!"{label}: H1 segmented response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: H1 segmented response"
            parsed 200 (u2H1BodyOf u2H1Target)) && ok
      -- Both H2 rows selected H2, handshake matched options, exact response.
      ok := (← h2CheckHandshake s!"{label} segmented" options obs.seg.first obs.seg.second) && ok
      ok := (← h2CheckHandshake s!"{label} buffered" options obs.buffered.first
        obs.buffered.second) && ok
      ok := (← checkH2Response s!"{label}: segmented response"
        obs.seg.response 200 (u2H2BodyOf u2H2Path)) && ok
      ok := (← checkH2Response s!"{label}: buffered response"
        obs.buffered.response 200 (u2H2BodyOf u2H2Path)) && ok
      ok := (← checkThat s!"{label}: buffered prefix preserved the exact control response"
        "the buffered response differs from the existing-route same-run control"
        (h2ResponseEqual obs.buffered.response controlObs.response)) && ok
      ok := (← checkThat s!"{label}: segmented preface preserved the exact control response"
        "the segmented response differs from the existing-route same-run control"
        (h2ResponseEqual obs.seg.response controlObs.response)) && ok
      ok := (← h2CheckFramesEq s!"{label}: segmented response frames match existing-route control"
        controlObs.responseFrames obs.seg.responseFrames) && ok
      ok := (← h2CheckFramesEq s!"{label}: buffered response frames match existing-route control"
        controlObs.responseFrames obs.buffered.responseFrames) && ok
      let h1Events ← mutexRead h1Records
      let h2Events ← mutexRead h2Records
      ok := (← checkEq s!"{label}: H1 handler invoked once for the segmented request"
        #[s!"h1:{u2H1Target}"] h1Events) && ok
      ok := (← checkEq s!"{label}: H2 handler invoked once per H2 connection, no duplicate request"
        #[s!"h2:{u2H2Path}", s!"h2:{u2H2Path}"] h2Events) && ok
      pure ok
  | _, _ => pure false

def runU2 : IO Bool := do
  let mailboxOk ← runU2Dispatch .mailbox "mailbox"
  let inlineOk ← runU2Dispatch .inline "inline"
  pure (mailboxOk && inlineOk)


/-! ## U3 — unknown preface and garbage prefix connection-local refusal -/

def u3Label : String := "U3 cleartext-unknown-preface-local-refusal"
def u3H1Path : String := "/u3/h1"
def u3H2Path : String := "/u3/h2"
def u3H1BodyOf (target : String) : ByteArray := ("u3-h1:" ++ target).toUTF8
def u3H2BodyOf (path : String) : ByteArray := ("u3-h2:" ++ path).toUTF8
def u3Unknown24 : ByteArray := "BAD REQUEST LINE\r\n\r\n    ".toUTF8
def u3ShortGarbage : ByteArray := "NOT-HTTP".toUTF8
def u3PartialPreface : ByteArray := Http.H2.connectionPreface.extract 0 8
def peerCloseHeadError : IO.Error :=
  IO.userError "the peer closed before a complete request head arrived"

def u3H1Handler (records : Std.Mutex (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    pinnedIO (mutexPush records s!"h1:{request.head.target}")
    pure (.finite (finiteResponse 200 (u3H1BodyOf request.head.target)))

def u3H2Handler (records : Std.Mutex (Array String)) : H2ResponsePlanHandler Unit :=
  fun () request => do
    eio (mutexPush records s!"h2:{request.head.path}")
    pure (.finite (h2FiniteResponse 200 (u3H2BodyOf request.head.path)))

structure U3Obs where
  unknownWire : ByteArray
  garbageWire : ByteArray
  partialWire : ByteArray
  h1Wire : ByteArray
  h2 : H2Peer.WireResponse

def u3Client (port : Nat) : LeanIn.Task.EAsync IO.Error U3Obs := do
  let unknownWire ← withClient port fun client =>
    sendRequestReadAll client u3Unknown24
  let garbageWire ← withClient port fun client =>
    sendPartialShutdownReadAll client u3ShortGarbage
  let partialWire ← withClient port fun client =>
    sendPartialShutdownReadAll client u3PartialPreface
  let h1Wire ← withClient port fun client =>
    sendRequestReadAll client (h1GetClose u3H1Path)
  let h2Peer ← H2Peer.PeerClient.connect port
  let (_first, _second) ← h2Handshake h2Peer
  h2Peer.sendFrames #[h2RequestSpec 1 "GET" u3H2Path "u3.h2" |>.frame true]
  let h2 ← H2Peer.readResponse h2Peer 1
  h2Peer.close
  pure { unknownWire := unknownWire, garbageWire := garbageWire, partialWire := partialWire,
         h1Wire := h1Wire, h2 := h2 }

def runU3Control : IO Bool := do
  let label := u3Label ++ " control"
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × H2Peer.WireResponse) := do
    let h1Wire ← withClient port fun client =>
      sendRequestReadAll client (h1GetClose u3H1Path)
    let h2Peer ← H2Peer.PeerClient.connect port
    let (_first, _second) ← h2Handshake h2Peer
    h2Peer.sendFrames #[h2RequestSpec 1 "GET" u3H2Path "u3.h2" |>.frame true]
    let h2 ← H2Peer.readResponse h2Peer 1
    h2Peer.close
    pure (h1Wire, h2)
  let run ← withUnifiedRoute
    { h1Handler := u3H1Handler h1Records, h2Handler := u3H2Handler h2Records,
      count? := some 2 }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: only normal H2 peer-close connection failures are reported"
    1 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: valid H1 and h2c exchanges complete" run.clientResult with
  | none => pure false
  | some (h1Wire, h2) => do
      match decodeResponse h1Wire with
      | .error detail => do
          reportFailure s!"{label}: H1 response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: H1 response"
            parsed 200 (u3H1BodyOf u3H1Path)) && ok
      ok := (← checkH2Response s!"{label}: H2 response"
        h2 200 (u3H2BodyOf u3H2Path)) && ok
      let h1Events ← mutexRead h1Records
      let h2Events ← mutexRead h2Records
      ok := (← checkEq s!"{label}: H1 handler invoked once" #[s!"h1:{u3H1Path}"] h1Events) && ok
      ok := (← checkEq s!"{label}: H2 handler invoked once" #[s!"h2:{u3H2Path}"] h2Events) && ok
      pure ok

def runU3 : IO Bool := do
  let label := u3Label
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let run ← withUnifiedRoute
    { h1Handler := u3H1Handler h1Records, h2Handler := u3H2Handler h2Records,
      count? := some 5 }
    u3Client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkErrorsEq s!"{label}: onBodyFailure receives exactly the two truncated-head errors"
    #[peerCloseHeadError, peerCloseHeadError] run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: onFailure receives only normal H2 peer-close"
    1 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: refusal and valid exchanges complete" run.clientResult with
  | none => ok := false
  | some obs => do
      ok := (← checkExactRefusal s!"{label}: unknown 24-octet prefix refusal"
        400 obs.unknownWire) && ok
      ok := (← checkEqBytes s!"{label}: short garbage prefix reads zero response bytes"
        ByteArray.empty obs.garbageWire) && ok
      ok := (← checkEqBytes s!"{label}: partial H2 preface prefix reads zero response bytes"
        ByteArray.empty obs.partialWire) && ok
      match decodeResponse obs.h1Wire with
      | .error detail => do
          reportFailure s!"{label}: subsequent H1 response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: subsequent valid H1 response"
            parsed 200 (u3H1BodyOf u3H1Path)) && ok
      ok := (← checkH2Response s!"{label}: subsequent valid h2c response"
        obs.h2 200 (u3H2BodyOf u3H2Path)) && ok
      let h1Events ← mutexRead h1Records
      let h2Events ← mutexRead h2Records
      ok := (← checkEq s!"{label}: H1 handler invoked once" #[s!"h1:{u3H1Path}"] h1Events) && ok
      ok := (← checkEq s!"{label}: H2 handler invoked once" #[s!"h2:{u3H2Path}"] h2Events) && ok
  let controlOk ← runU3Control
  pure (ok && controlOk)


/-! ## U4 — RequestLimits, autoContinue, onAccepted? and announce -/

partial def drainStreamingBody (request : PinnedStreamingRequest)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← request.body.next with
  | .piece piece => drainStreamingBody request (acc ++ piece)
  | .trailers _ => drainStreamingBody request acc
  | .end => pure acc
  | .error detail => throw (.userError detail)

def u4Label : String := "U4 cleartext-request-limits-auto-continue-onaccepted"
def u4Body : ByteArray := "u4-response".toUTF8
def u4Interim : ByteArray := HttpServerLeanin.H1.continueBytes

def u4Handler (records : Std.Mutex (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    let _ ← drainStreamingBody request
    pinnedIO (mutexPush records request.head.target)
    pure (.finite (finiteResponse 200 u4Body))

def u4H2Handler (records : Std.Mutex (Array String)) : H2ResponsePlanHandler Unit :=
  fun () request => do
    eio (mutexPush records request.head.path)
    pure (.finite (h2FiniteResponse 200 u4Body))

def u4OverHeadRequest : ByteArray :=
  h1Request "GET" "/u4/head-over"
    [("Host", "127.0.0.1"), ("Connection", "close"),
     ("X-Pad", String.ofList (List.replicate 120 'a'))]

def u4OkRequest : ByteArray := h1GetClose "/u4/ok"

def u4OverBodyRequest : ByteArray :=
  h1PostClose "/u4/body-over"
    [("Host", "127.0.0.1"), ("Content-Length", "5")] "12345".toUTF8

def u4OkBodyRequest : ByteArray :=
  h1PostClose "/u4/body-ok"
    [("Host", "127.0.0.1"), ("Content-Length", "4")] "abcd".toUTF8

def u4ExpectHead (target : String) (length : Nat) : ByteArray :=
  h1Request "POST" target
    [("Host", "127.0.0.1"), ("Expect", "100-continue"),
     ("Content-Length", toString length), ("Connection", "close")]

def u4BodylessExpect (target : String) : ByteArray :=
  h1Request "GET" target
    [("Host", "127.0.0.1"), ("Expect", "100-continue"), ("Connection", "close")]

def u4TwoRequestClient (first second : ByteArray) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let w1 ← withClient port fun client => sendRequestReadAll client first
  let w2 ← withClient port fun client => sendRequestReadAll client second
  pure (w1, w2)

-- The target of a check-owned request derived from the request line.
def validRequestTarget (request : ByteArray) : String :=
  let text := String.fromUTF8? request |>.getD ""
  match text.splitOn " " with
  | _method :: target :: _ => target
  | _ => ""

def u4LimitsParity (labelSuffix : String) (limits : RequestLimits)
    (overRequest validRequest : ByteArray) (overStatus : Nat) : IO Bool := do
  let label := u4Label ++ " " ++ labelSuffix
  let unifiedRecords ← Std.Mutex.new (#[] : Array String)
  let unified ← withUnifiedRoute
    { h1Handler := u4Handler unifiedRecords, h2Handler := u4H2Handler (← Std.Mutex.new #[]),
      requestLimits := limits, count? := some 2 }
    (u4TwoRequestClient overRequest validRequest)
  let controlRecords ← Std.Mutex.new (#[] : Array String)
  let control ← withH1SinkControl 2 (u4Handler controlRecords)
    (u4TwoRequestClient overRequest validRequest) (requestLimits := limits)
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: unified route returns .ok ()" unified.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H1 control route returns .ok ()"
    control.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure receives no answered refusal"
    unified.bodyFailures) && ok
  match ← checkClientOk s!"{label}: unified exchanges complete" unified.clientResult,
      ← checkClientOk s!"{label}: existing control exchanges complete" control.clientResult with
  | some (overWire, validWire), some (controlOver, controlValid) => do
      ok := (← checkExactRefusal s!"{label}: over-limit refusal" overStatus overWire) && ok
      match decodeResponse validWire with
      | .error detail => do
          reportFailure s!"{label}: valid control response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: valid control response"
            parsed 200 u4Body) && ok
      ok := (← checkEqBytes s!"{label}: over-limit refusal wire matches existing H1 route"
        controlOver overWire) && ok
      ok := (← checkEqBytes s!"{label}: valid control wire matches existing H1 route"
        controlValid validWire) && ok
      let events ← mutexRead unifiedRecords
      ok := (← checkEq s!"{label}: handler invoked only for the valid control"
        #[validRequestTarget validRequest] events) && ok
  | _, _ => ok := false
  pure ok

def u4ExpectTrueClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) :=
  withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client (u4ExpectHead "/u4/expect" 3) :
      LeanIn.Task.EAsync IO.Error Unit)
    let interimBytes ← readAtLeastBytes client u4Interim.size ByteArray.empty
    let _ ← (LeanIn.Net.Tcp.send client "req".toUTF8 : LeanIn.Task.EAsync IO.Error Unit)
    let finalWire ← readToEnd client
    pure (interimBytes, finalWire, interimBytes ++ finalWire)

def u4ExpectFalseClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
  let refusalWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client (u4ExpectHead "/u4/expect" 3) :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  let bodylessWire ← withClient port fun client =>
    sendRequestReadAll client (u4BodylessExpect "/u4/bodyless")
  pure (refusalWire, bodylessWire, refusalWire ++ bodylessWire)

def u4RunExpectTrue : IO Bool := do
  let label := u4Label ++ " autoContinue-true"
  let unifiedRecords ← Std.Mutex.new (#[] : Array String)
  let unified ← withUnifiedRoute
    { h1Handler := u4Handler unifiedRecords, h2Handler := u4H2Handler (← Std.Mutex.new #[]),
      count? := some 1, autoContinue := true }
    u4ExpectTrueClient
  let controlRecords ← Std.Mutex.new (#[] : Array String)
  let control ← withH1SinkControl 1 (u4Handler controlRecords) u4ExpectTrueClient
    (autoContinue := true)
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: unified route returns .ok ()" unified.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H1 control route returns .ok ()"
    control.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" unified.bodyFailures) && ok
  match ← checkClientOk s!"{label}: unified exchange completes" unified.clientResult,
      ← checkClientOk s!"{label}: existing control exchange completes" control.clientResult with
  | some (interimWire, finalWire, allWire), some (_cInterim, _cFinal, cAllWire) => do
      ok := (← checkEqBytes s!"{label}: exact interim precedes the final response"
        u4Interim interimWire) && ok
      match decodeResponse finalWire with
      | .error detail => do
          reportFailure s!"{label}: final response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: final response" parsed 200 u4Body) && ok
      ok := (← checkEqBytes s!"{label}: interim+final wire matches existing H1 route"
        cAllWire allWire) && ok
      let events ← mutexRead unifiedRecords
      ok := (← checkEq s!"{label}: handler invoked once" #["/u4/expect"] events) && ok
  | _, _ => ok := false
  pure ok

def u4RunExpectFalse : IO Bool := do
  let label := u4Label ++ " autoContinue-false"
  let unifiedRecords ← Std.Mutex.new (#[] : Array String)
  let unified ← withUnifiedRoute
    { h1Handler := u4Handler unifiedRecords, h2Handler := u4H2Handler (← Std.Mutex.new #[]),
      count? := some 2, autoContinue := false }
    u4ExpectFalseClient
  let controlRecords ← Std.Mutex.new (#[] : Array String)
  let control ← withH1SinkControl 2 (u4Handler controlRecords) u4ExpectFalseClient
    (autoContinue := false)
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: unified route returns .ok ()" unified.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H1 control route returns .ok ()"
    control.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure receives no answered 417"
    unified.bodyFailures) && ok
  match ← checkClientOk s!"{label}: unified exchanges complete" unified.clientResult,
      ← checkClientOk s!"{label}: existing control exchanges complete" control.clientResult with
  | some (refusalWire, bodylessWire, allWire), some (_cRefusal, _cBodyless, cAllWire) => do
      ok := (← checkExactRefusal s!"{label}: disabled Expect refusal" 417 refusalWire) && ok
      ok := (← checkTrue s!"{label}: bodyless Expect carries no interim"
        !(bodylessWire.size >= u4Interim.size
          && bodylessWire.extract 0 u4Interim.size == u4Interim)) && ok
      match decodeResponse bodylessWire with
      | .error detail => do
          reportFailure s!"{label}: bodyless Expect response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: bodyless Expect control response"
            parsed 200 u4Body) && ok
      ok := (← checkEqBytes s!"{label}: refusal+bodyless wire matches existing H1 route"
        cAllWire allWire) && ok
      let events ← mutexRead unifiedRecords
      ok := (← checkEq s!"{label}: handler invoked only for the bodyless control"
        #["/u4/bodyless"] events) && ok
  | _, _ => ok := false
  pure ok

def u4RunAccepted : IO Bool := do
  let label := u4Label ++ " onAccepted-announce"
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × H2Peer.WireResponse) := do
    let h1Wire ← withClient port fun client => sendRequestReadAll client u4OkRequest
    let peer ← H2Peer.PeerClient.connect port
    let (_first, _second) ← h2Handshake peer
    peer.sendFrames #[h2RequestSpec 1 "GET" "/u4/h2" "u4.h2" |>.frame true]
    let response ← H2Peer.readResponse peer 1
    peer.close
    pure (h1Wire, response)
  let run ← withUnifiedRoute
    { h1Handler := u4Handler h1Records, h2Handler := u4H2Handler h2Records,
      count? := some 2, observeAccepted := true }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkEq s!"{label}: announce is called exactly once" 1 run.announceCount) && ok
  ok := (← checkEq s!"{label}: onAccepted? observes one entry per accepted connection"
    2 run.accepted.size) && ok
  let allSome := run.accepted.all fun entry => entry.isSome
  ok := (← checkTrue s!"{label}: every accepted observation carries a route-supplied loop id"
    allSome) && ok
  let membership := run.accepted.all fun entry =>
    match entry with
    | some id => run.carrierTids.any (fun tid => tid == UInt64.ofNat id)
    | none => false
  ok := (← checkThat s!"{label}: accepted loop ids are the route's carrier thread ids"
    s!"observed {reprStr run.accepted}, carrier tids {reprStr run.carrierTids}" membership) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: only normal H2 peer-close connection failures are reported"
    1 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: both protocol exchanges complete" run.clientResult with
  | none => ok := false
  | some (h1Wire, h2) => do
      match decodeResponse h1Wire with
      | .error detail => do
          reportFailure s!"{label}: H1 response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: H1 response" parsed 200 u4Body) && ok
      ok := (← checkH2Response s!"{label}: H2 response" h2 200 u4Body) && ok
  pure ok

def runU4 : IO Bool := do
  let headOk ← u4LimitsParity "maxHeadBytes" { maxHeadBytes := 64 }
    u4OverHeadRequest u4OkRequest 431
  let bodyOk ← u4LimitsParity "maxBodyBytes" { maxBodyBytes := some 4 }
    u4OverBodyRequest u4OkBodyRequest 413
  let trueOk ← u4RunExpectTrue
  let falseOk ← u4RunExpectFalse
  let acceptedOk ← u4RunAccepted
  pure (headOk && bodyOk && trueOk && falseOk && acceptedOk)


/-! ## U5 — sniff EOF, stop and deadline containment -/

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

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

structure TimeoutSetup where
  hc : LeanIn.Runtime.HarnessClock
  clockExecutor : LeanIn.Runtime.Executor 256
  arms : ArmCounter
  readControls : ReadControls

def newTimeoutSetup : IO TimeoutSetup := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clockExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let baseClock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush clockExecutor)
  let arms ← ArmCounter.new
  let clock := recordingClock baseClock arms
  let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
  let readControls : ReadControls :=
    { clock? := some clock, readDeadline? := some bound }
  pure { hc := hc, clockExecutor := clockExecutor, arms := arms, readControls := readControls }

def u5Label : String := "U5 cleartext-sniff-eof-stop-deadline-containment"
def u5H1Path : String := "/u5/h1"
def u5H2Path : String := "/u5/h2"
def u5H1Body : ByteArray := "u5-h1-body".toUTF8
def u5H2Body : ByteArray := "u5-h2-body".toUTF8
def u5PartialHead : ByteArray := "GET /u5/partial HTTP/1.1\r\nHost: 127.0.0.1\r\n".toUTF8
def stoppedHeadError : IO.Error := IO.userError "the request head read was stopped"
def expiredHeadError : IO.Error := IO.userError "the request head read expired"

def u5H1Handler (records : Std.Mutex (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    pinnedIO (mutexPush records s!"h1:{request.head.target}")
    pure (.finite (finiteResponse 200 u5H1Body))

def u5H2Handler (records : Std.Mutex (Array String)) : H2ResponsePlanHandler Unit :=
  fun () request => do
    eio (mutexPush records s!"h2:{request.head.path}")
    pure (.finite (h2FiniteResponse 200 u5H2Body))

structure U5Obs where
  emptyWire : ByteArray
  partialWire : ByteArray
  h1Wire : ByteArray
  h2 : H2Peer.WireResponse

def u5MixedClient (port : Nat) : LeanIn.Task.EAsync IO.Error U5Obs := do
  closeWithNoBytes port
  let partialWire ← withClient port fun client =>
    sendPartialShutdownReadAll client u5PartialHead
  let h1Wire ← withClient port fun client =>
    sendRequestReadAll client (h1GetClose u5H1Path)
  let peer ← H2Peer.PeerClient.connect port
  let (_first, _second) ← h2Handshake peer
  peer.sendFrames #[h2RequestSpec 1 "GET" u5H2Path "u5.h2" |>.frame true]
  let h2 ← H2Peer.readResponse peer 1
  peer.close
  pure { emptyWire := ByteArray.empty, partialWire := partialWire, h1Wire := h1Wire, h2 := h2 }

def runU5Control (labelSuffix : String) : IO Bool := do
  let label := u5Label ++ " " ++ labelSuffix
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × H2Peer.WireResponse) := do
    let h1Wire ← withClient port fun client =>
      sendRequestReadAll client (h1GetClose u5H1Path)
    let peer ← H2Peer.PeerClient.connect port
    let (_first, _second) ← h2Handshake peer
    peer.sendFrames #[h2RequestSpec 1 "GET" u5H2Path "u5.h2" |>.frame true]
    let h2 ← H2Peer.readResponse peer 1
    peer.close
    pure (h1Wire, h2)
  let run ← withUnifiedRoute
    { h1Handler := u5H1Handler h1Records, h2Handler := u5H2Handler h2Records,
      count? := some 2 }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: only normal H2 peer-close connection failures are reported"
    1 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: valid H1 and h2c controls complete" run.clientResult with
  | none => ok := false
  | some (h1Wire, h2) => do
      match decodeResponse h1Wire with
      | .error detail => do
          reportFailure s!"{label}: H1 control response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: H1 control response" parsed 200 u5H1Body) && ok
      ok := (← checkH2Response s!"{label}: H2 control response" h2 200 u5H2Body) && ok
  pure ok

def u5RunStop : IO Bool := do
  let label := u5Label ++ " stop"
  let stop ← newStop
  fireStop stop
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
    withClient port fun client => readToEnd client
  let run ← withUnifiedRoute
    { h1Handler := u5H1Handler h1Records, h2Handler := u5H2Handler h2Records,
      count? := some 1, readControls := { stop? := some stop } }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: pre-fired stop route returns .ok ()" run.routeResult) && ok
  ok := (← checkOneError s!"{label}: onBodyFailure receives the exact stopped head error once"
    stoppedHeadError run.bodyFailures) && ok
  ok := (← checkNoH2Failures s!"{label}: no pre-selection failure reaches onFailure"
    run.h2Failures) && ok
  match ← checkClientOk s!"{label}: stopped connection reads to close" run.clientResult with
  | none => ok := false
  | some wire =>
      ok := (← checkEqBytes s!"{label}: stopped connection writes zero response bytes"
        ByteArray.empty wire) && ok
  ok := (← checkEq s!"{label}: stopped connection invokes no handler" 0 (← mutexRead h1Records).size) && ok
  ok := (← checkEq s!"{label}: stopped connection invokes no H2 handler" 0 (← mutexRead h2Records).size) && ok
  pure ok

def runU5Deadline : IO Bool := do
  let label := u5Label ++ " deadline"
  let setup ← newTimeoutSetup
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
    withClient port fun client => do
      monadLift (setup.arms.waitAbove 0 : IO Unit)
      monadLift ((do let _ ← LeanIn.Runtime.HarnessClock.advance setup.hc; pure ()) : IO Unit)
      readToEnd client
  let run ← withUnifiedRoute
    { h1Handler := u5H1Handler h1Records, h2Handler := u5H2Handler h2Records,
      count? := some 1, readControls := setup.readControls }
    client
  try setup.clockExecutor.stop catch _error => pure ()
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: expired deadline route returns .ok ()" run.routeResult) && ok
  ok := (← checkOneError s!"{label}: onBodyFailure receives the exact expired head error once"
    expiredHeadError run.bodyFailures) && ok
  ok := (← checkNoH2Failures s!"{label}: no pre-selection failure reaches onFailure"
    run.h2Failures) && ok
  match ← checkClientOk s!"{label}: expired connection reads to close" run.clientResult with
  | none => ok := false
  | some wire =>
      ok := (← checkEqBytes s!"{label}: expired connection writes zero response bytes"
        ByteArray.empty wire) && ok
  ok := (← checkEq s!"{label}: expired connection invokes no handler" 0 (← mutexRead h1Records).size) && ok
  ok := (← checkEq s!"{label}: expired connection invokes no H2 handler" 0 (← mutexRead h2Records).size) && ok
  pure ok

def runU5 : IO Bool := do
  let label := u5Label
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let run ← withUnifiedRoute
    { h1Handler := u5H1Handler h1Records, h2Handler := u5H2Handler h2Records,
      count? := some 4 }
    u5MixedClient
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: mixed EOF/valid route returns .ok ()" run.routeResult) && ok
  ok := (← checkErrorsEq s!"{label}: partial non-H2 EOF reports the exact peer-close head error once"
    #[peerCloseHeadError] run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: onFailure receives only the valid H2 connection close"
    1 run.h2Failures) && ok
  match ← checkClientOk s!"{label}: empty EOF, partial EOF and valid controls complete"
      run.clientResult with
  | none => ok := false
  | some obs => do
      ok := (← checkEqBytes s!"{label}: partial non-H2 EOF reads zero response bytes"
        ByteArray.empty obs.partialWire) && ok
      match decodeResponse obs.h1Wire with
      | .error detail => do
          reportFailure s!"{label}: valid H1 after EOF decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: valid H1 after EOF" parsed 200 u5H1Body) && ok
      ok := (← checkH2Response s!"{label}: valid h2c after EOF" obs.h2 200 u5H2Body) && ok
      let h1Events ← mutexRead h1Records
      let h2Events ← mutexRead h2Records
      ok := (← checkEq s!"{label}: H1 handler invoked once" #[s!"h1:{u5H1Path}"] h1Events) && ok
      ok := (← checkEq s!"{label}: H2 handler invoked once" #[s!"h2:{u5H2Path}"] h2Events) && ok
  let stopOk ← u5RunStop
  let stopControlOk ← runU5Control "stop-control"
  let deadlineOk ← runU5Deadline
  let deadlineControlOk ← runU5Control "deadline-control"
  pure (ok && stopOk && stopControlOk && deadlineOk && deadlineControlOk)


/-! ## U6 — onBodyFailure and H2 onFailure callback routing -/

def u6Label : String := "U6 cleartext-callbacks-onbodyfailure-onfailure"
def u6H1FailPath : String := "/u6/h1-fail"
def u6H2FailPath : String := "/u6/h2-fail"
def u6H1ValidPath : String := "/u6/h1-ok"
def u6H2ValidPath : String := "/u6/h2-ok"
def u6H1Body : ByteArray := "u6-h1-ok".toUTF8
def u6H2Body : ByteArray := "u6-h2-ok".toUTF8
def u6H1Failure : IO.Error := IO.userError "u6-h1-handler-failure"
def u6H2FailureMessage : String := "u6-h2-handler-failure"

def u6H1Handler (records : Std.Mutex (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    if request.head.target == u6H1FailPath then
      throw u6H1Failure
    else
      pinnedIO (mutexPush records s!"h1:{request.head.target}")
      pure (.finite (finiteResponse 200 u6H1Body))

def u6H2Handler (records : Std.Mutex (Array String)) : H2ResponsePlanHandler Unit :=
  fun () request => do
    if request.head.path == u6H2FailPath then
      throw (IO.userError u6H2FailureMessage)
    else
      eio (mutexPush records s!"h2:{request.head.path}")
      pure (.finite (h2FiniteResponse 200 u6H2Body))

partial def h2CollectUntilRst (peer : H2Peer.PeerClient) (streamId : UInt32)
    (acc : Array H2Frame := #[]) : LeanIn.Task.EAsync IO.Error (Array H2Frame) := do
  match ← H2Peer.PeerClient.nextFrame? peer with
  | none => pure acc
  | some frame =>
      let acc := acc.push frame
      if frame.frameType == .rstStream && frame.streamId == streamId then
        pure acc
      else if frame.frameType == .goAway then
        pure acc
      else
        h2CollectUntilRst peer streamId acc

def u6FailingH2Client (port : Nat) : LeanIn.Task.EAsync IO.Error (Array H2Frame) := do
  let peer ← H2Peer.PeerClient.connect port
  let (_first, _second) ← h2Handshake peer
  peer.sendFrames #[h2RequestSpec 1 "GET" u6H2FailPath "u6.h2" |>.frame true]
  let frames ← h2CollectUntilRst peer 1
  peer.close
  pure frames

structure U6Obs where
  h1FailWire : ByteArray
  h2FailFrames : Array H2Frame
  h1ValidWire : ByteArray
  h2Valid : H2Peer.WireResponse

def u6Client (port : Nat) : LeanIn.Task.EAsync IO.Error U6Obs := do
  let h1FailWire ← withClient port fun client =>
    sendRequestReadAll client (h1GetClose u6H1FailPath)
  let h2FailFrames ← u6FailingH2Client port
  let h1ValidWire ← withClient port fun client =>
    sendRequestReadAll client (h1GetClose u6H1ValidPath)
  let peer ← H2Peer.PeerClient.connect port
  let (_first, _second) ← h2Handshake peer
  peer.sendFrames #[h2RequestSpec 1 "GET" u6H2ValidPath "u6.h2" |>.frame true]
  let h2Valid ← H2Peer.readResponse peer 1
  peer.close
  pure { h1FailWire := h1FailWire, h2FailFrames := h2FailFrames,
         h1ValidWire := h1ValidWire, h2Valid := h2Valid }

def streamFailuresOnly (failures : Array H2Peer.FailureObservation) :
    Array H2Peer.FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream streamId detail => some (.stream streamId detail)
    | .connection _ => none

def connectionFailuresOnly (failures : Array H2Peer.FailureObservation) :
    Array H2Peer.FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream _ _ => none
    | .connection detail => some (.connection detail)

def runU6 : IO Bool := do
  let label := u6Label
  let h1Records ← Std.Mutex.new (#[] : Array String)
  let h2Records ← Std.Mutex.new (#[] : Array String)
  let run ← withUnifiedRoute
    { h1Handler := u6H1Handler h1Records, h2Handler := u6H2Handler h2Records,
      count? := some 4 }
    u6Client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkErrorsEq s!"{label}: onBodyFailure reports the exact H1 handler failure once"
    #[u6H1Failure] run.bodyFailures) && ok
  -- Same-run existing H2 sink route control for the failing handler's H2Failure shape.
  let controlRecords ← Std.Mutex.new (#[] : Array String)
  let controlFailures ← Std.Mutex.new (#[] : Array H2Peer.FailureObservation)
  let controlClient (port : Nat) : LeanIn.Task.EAsync IO.Error (Array H2Frame) := do
    let peer ← H2Peer.PeerClient.connect port
    let (_first, _second) ← h2Handshake peer
    peer.sendFrames #[h2RequestSpec 1 "GET" u6H2FailPath "u6.h2" |>.frame true]
    let frames ← h2CollectUntilRst peer 1
    peer.close
    pure frames
  let control ← withH2SinkControl (inline := false) 1 (u6H2Handler controlRecords) {}
    controlClient (failures? := some controlFailures)
  ok := (← checkRouteOk s!"{label}: existing H2 sink control returns .ok ()"
    control.routeResult) && ok
  let controlFailureArray ← mutexRead controlFailures
  let unifiedStreamFailures := streamFailuresOnly run.h2Failures
  let controlStreamFailures := streamFailuresOnly controlFailureArray
  ok := (← checkEq s!"{label}: H2 handler failure reports the same stream H2Failure shape as the existing route"
    controlStreamFailures unifiedStreamFailures) && ok
  ok := (← checkEq s!"{label}: exactly one stream-scoped H2 failure is reported"
    1 unifiedStreamFailures.size) && ok
  match unifiedStreamFailures[0]? with
  | some failure =>
      let detail :=
        match failure with
        | .stream _ detail => detail
        | .connection detail => detail
      ok := (← checkThat s!"{label}: the stream failure carries the handler's raised detail"
        s!"observed detail {reprStr detail}"
        (detail.contains u6H2FailureMessage)) && ok
  | none => ok := false
  let unifiedConnectionFailures := connectionFailuresOnly run.h2Failures
  let allCleanClose := unifiedConnectionFailures.all fun failure =>
    match failure with
    | .connection detail => detail == h2CleanCloseDetail
    | .stream _ _ => false
  ok := (← checkTrue s!"{label}: H2 connection failures are only normal peer-close observations"
    allCleanClose) && ok
  match ← checkClientOk s!"{label}: failing and valid exchanges complete" run.clientResult,
      ← checkClientOk s!"{label}: existing H2 control exchange completes" control.clientResult with
  | some obs, some controlFrames => do
      ok := (← checkEqBytes s!"{label}: H1 handler failure closes with zero response bytes"
        ByteArray.empty obs.h1FailWire) && ok
      let rstFrames := obs.h2FailFrames.filter fun frame => frame.frameType == .rstStream
      let controlRstFrames := controlFrames.filter fun frame => frame.frameType == .rstStream
      ok := (← h2CheckFramesEq s!"{label}: H2 handler failure writes the same RST_STREAM frames as the existing route"
        controlRstFrames rstFrames) && ok
      ok := (← checkThat s!"{label}: only the failing stream is affected and no response frames are written"
        s!"observed H2 failure frames {H2Peer.describeFrames obs.h2FailFrames}"
        (rstFrames.size == 1
          && obs.h2FailFrames.all fun frame =>
            frame.frameType != .headers && frame.frameType != .data)) && ok
      match decodeResponse obs.h1ValidWire with
      | .error detail => do
          reportFailure s!"{label}: valid H1 control response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: valid H1 control response"
            parsed 200 u6H1Body) && ok
      ok := (← checkH2Response s!"{label}: valid h2c control response"
        obs.h2Valid 200 u6H2Body) && ok
      let h1Events ← mutexRead h1Records
      let h2Events ← mutexRead h2Records
      ok := (← checkEq s!"{label}: H1 handler completed only the valid request"
        #[s!"h1:{u6H1ValidPath}"] h1Events) && ok
      ok := (← checkEq s!"{label}: H2 handler completed only the valid request"
        #[s!"h2:{u6H2ValidPath}"] h2Events) && ok
      pure ok
  | _, _ => pure false


/-! ## U7 — telemetry on both unified branches -/

def u7Label : String := "U7 cleartext-telemetry-both-branches"
def u7H1Known : String := "/u7/h1-known"
def u7H1Unmatched : String := "/u7/h1-unmatched"
def u7H2Known : String := "/u7/h2-known"
def u7H2Unmatched : String := "/u7/h2-unmatched"
def u7H1KnownBody : ByteArray := "h1-known-body".toUTF8
def u7H1UnmatchedBody : ByteArray := "h1-unmatched".toUTF8
def u7H2KnownBody : ByteArray := "h2-known-body".toUTF8
def u7H2UnmatchedBody : ByteArray := "h2-unmatched".toUTF8
def u7H1Template : Http.Telemetry.RouteTemplate := { text := "/u7/h1/{fixed}" }
def u7H2Template : Http.Telemetry.RouteTemplate := { text := "/u7/h2/{fixed}" }

def u7Local (requestId : Nat) (tag : String) : LeanIn.Task.Local :=
  { requestId := requestId, trace := "u7-" ++ tag,
    traceContext :=
      { traceIdHi := 0x7000000000000000 + UInt64.ofNat requestId
        traceIdLo := 0x7100000000000000
        spanId := 0x7200000000000001 + UInt64.ofNat requestId
        flags := 1
        traceState := tag } }

def taskLocalEq (a b : LeanIn.Task.Local) : Bool :=
  a.requestId == b.requestId && a.deadline == b.deadline && a.trace == b.trace
    && a.traceContext == b.traceContext

structure U7LocalObs where
  key : String
  taskLocal : LeanIn.Task.Local

structure H1TelemetryRecorder where
  starts : Std.Mutex (Array ServerStart)
  completes : Std.Mutex (Array ServerComplete)
  lifecycles : Std.Mutex (Array Http.Telemetry.ServerLifecycle)
  events : Std.Mutex (Array String)

def H1TelemetryRecorder.new : IO H1TelemetryRecorder := do
  pure { starts := ← Std.Mutex.new (#[] : Array ServerStart)
         completes := ← Std.Mutex.new (#[] : Array ServerComplete)
         lifecycles := ← Std.Mutex.new (#[] : Array Http.Telemetry.ServerLifecycle)
         events := ← Std.Mutex.new (#[] : Array String) }

structure U7DeterministicClock where
  remaining : IO.Ref (List Nat)
  reads : IO.Ref Nat

def U7DeterministicClock.new (values : List Nat) : IO U7DeterministicClock := do
  let remaining ← IO.mkRef values
  let reads ← IO.mkRef 0
  pure { remaining := remaining, reads := reads }

def U7DeterministicClock.nowMs (clock : U7DeterministicClock) : IO Nat := do
  let values ← clock.remaining.get
  match values with
  | value :: rest =>
      clock.remaining.set rest
      clock.reads.modify fun n => n + 1
      pure value
  | [] => throw (.userError "the U7 deterministic clock sequence is exhausted")

def h1TelemetryOf (rec : H1TelemetryRecorder) (clock : U7DeterministicClock)
    (localContext : ServerStart → IO (Option LeanIn.Task.Local)) : ServerTelemetry :=
  { observer :=
      { Http.Telemetry.Observer.inert with
        onServerComplete := fun lifecycle => do
          mutexPush rec.lifecycles lifecycle
          mutexPush rec.events "observer.onServerComplete" }
    routeTemplate := fun head =>
      if head.target == u7H1Known then some u7H1Template else none
    onStart := fun start => do
      mutexPush rec.starts start
      mutexPush rec.events "onStart"
    onComplete := fun complete => do
      mutexPush rec.completes complete
      mutexPush rec.events "onComplete"
    localContext := localContext
    nowMs := clock.nowMs }

structure H2TelemetryRecorder where
  starts : Std.Mutex (Array H2ServerStart)
  completes : Std.Mutex (Array H2ServerComplete)
  events : Std.Mutex (Array String)

def H2TelemetryRecorder.new : IO H2TelemetryRecorder := do
  pure { starts := ← Std.Mutex.new (#[] : Array H2ServerStart)
         completes := ← Std.Mutex.new (#[] : Array H2ServerComplete)
         events := ← Std.Mutex.new (#[] : Array String) }

def h2TelemetryOf (rec : H2TelemetryRecorder) : H2ServerTelemetry :=
  { onStart := fun start => do
      mutexPush rec.starts start
      mutexPush rec.events s!"onStart:{start.streamId}"
    onComplete := fun complete => do
      mutexPush rec.completes complete
      mutexPush rec.events s!"onComplete:{complete.start.streamId}"
    localContext := fun start => do
      mutexPush rec.events s!"localContext:{start.streamId}"
      let tag := if start.routeTemplate?.isSome then "h2-known" else "h2-unmatched"
      let id := if start.routeTemplate?.isSome then 8000 else 8001
      pure (some (u7Local id tag)) }

def u7H1LocalFor (start : ServerStart) : LeanIn.Task.Local :=
  let tag := if start.routeTemplate.isSome then "h1-known" else "h1-unmatched"
  u7Local (7000 + start.requestId) tag

structure U7H1Obs where
  handlerLocal : U7LocalObs
  producerLocal? : Option U7LocalObs

structure U7H2Obs where
  handlerLocal : U7LocalObs
  producerLocal? : Option U7LocalObs

def u7CheckH1Start (label : String) (expected : ServerStart)
    (starts : Array ServerStart) : IO Bool :=
  checkEq label #[expected] (starts.filter fun start => start.requestId == expected.requestId)

def u7CheckPresentDuration (label : String) (lifecycle : Http.Telemetry.ServerLifecycle) :
    IO Bool :=
  checkTrue label (match lifecycle.durationMs with | some value => value >= 0 | none => false)

def u7CheckNoRaw (label : String) (rawPath : String)
    (starts : Array ServerStart) (completes : Array ServerComplete)
    (lifecycles : Array Http.Telemetry.ServerLifecycle) : IO Bool :=
  let noRaw := !(reprStr starts).contains rawPath
    && !(reprStr completes).contains rawPath
    && !(reprStr lifecycles).contains rawPath
  checkTrue label noRaw

def runU7 : IO Bool := do
  let label := u7Label
  let h1Rec ← H1TelemetryRecorder.new
  let h1Clock ← U7DeterministicClock.new [1000, 1017, 2000, 2023]
  let h2Rec ← H2TelemetryRecorder.new
  let h1Gate ← Gate.new
  let h2Gate ← Gate.new
  let h1Entered ← Signal.new String
  let h2Entered ← Signal.new String
  let h1HandlerObs ← Std.Mutex.new (#[] : Array U7LocalObs)
  let h1ProducerObs ← Std.Mutex.new (#[] : Array U7LocalObs)
  let h2HandlerObs ← Std.Mutex.new (#[] : Array U7LocalObs)
  let h2ProducerObs ← Std.Mutex.new (#[] : Array U7LocalObs)
  let h1Handler : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← drainStreamingBody request
    let localCtx ← LeanIn.Runtime.Pinned.«local»
    let target := request.head.target
    pinnedIO (mutexPush h1HandlerObs { key := target, taskLocal := localCtx })
    if target == u7H1Known then do
      Signal.sendPinned h1Entered "h1-entered"
      Gate.waitPinned h1Gate
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let prodLocal ← LeanIn.Runtime.Pinned.«local»
        pinnedIO (mutexPush h1ProducerObs { key := target, taskLocal := prodLocal })
        let _ ← ResponseSink.write sink u7H1KnownBody
        let _ ← ResponseSink.end sink
        pure ()
      pure (.streaming (streamingHead 200) { trailers := #[], produce := producer })
    else if target == u7H1Unmatched then
      pure (.finite (finiteResponse 200 u7H1UnmatchedBody))
    else
      throw (.userError s!"the U7 H1 handler received an unexpected target {target}")
  let h2Handler : H2ResponsePlanHandler Unit := fun () request => do
    let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let path := request.head.path
    eio (mutexPush h2HandlerObs { key := path, taskLocal := localCtx })
    if path == u7H2Known then do
      Signal.sendE h2Entered "h2-entered"
      Gate.waitE h2Gate
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        let prodLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
        eio (mutexPush h2ProducerObs { key := path, taskLocal := prodLocal })
        let _ ← H2ResponseSink.write sink u7H2KnownBody
        let _ ← H2ResponseSink.end sink
        pure ()
      pure (.streaming (streamingHead 200) { trailers := #[], produce := producer })
    else if path == u7H2Unmatched then
      pure (.finite (h2FiniteResponse 200 u7H2UnmatchedBody))
    else
      throw (.userError s!"the U7 H2 handler received an unexpected path {path}")
  let h1Telemetry := h1TelemetryOf h1Rec h1Clock (fun start => pure (some (u7H1LocalFor start)))
  let h2Telemetry := h2TelemetryOf h2Rec
  let options : H2Options :=
    { serverTelemetry := some h2Telemetry
      routeTemplate := some fun head =>
        if head.path == u7H2Known then some u7H2Template else none }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error
        (ByteArray × H2Peer.WireResponse × ByteArray × H2Peer.WireResponse) := do
    -- Concurrent matched H1 and h2c requests, both gated inside their handlers.
    let h1Sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    let h2Peer ← H2Peer.PeerClient.connect port
    let (_h2First, _h2Second) ← h2Handshake h2Peer
    let h1KnownReq := h1PostClose u7H1Known
      [("Host", "127.0.0.1"), ("X-H1-Marker", "u7h1"), ("Content-Length", "3")]
      "req".toUTF8
    let _ ← (LeanIn.Net.Tcp.send h1Sock h1KnownReq : LeanIn.Task.EAsync IO.Error Unit)
    h2Peer.sendFrames
      #[h2RequestSpec 1 "GET" u7H2Known "u7.h2" #[("x-h2-marker", "u7h2")] |>.frame true]
    match ← Signal.awaitE h1Entered with
    | "h1-entered" => pure ()
    | other => throw (.userError s!"unexpected H1 entered signal {other}")
    match ← Signal.awaitE h2Entered with
    | "h2-entered" => pure ()
    | other => throw (.userError s!"unexpected H2 entered signal {other}")
    monadLift (h1Gate.release : IO Unit)
    monadLift (h2Gate.release : IO Unit)
    let h1KnownWire ← readToEnd h1Sock
    let h2Known ← H2Peer.readResponse h2Peer 1
    LeanIn.Net.Tcp.close h1Sock
    h2Peer.close
    -- Unmatched H1 and h2c requests.
    let h1UnmatchedWire ← withClient port fun socket =>
      sendRequestReadAll socket
        (h1Request "GET" u7H1Unmatched
          [("Host", "127.0.0.1"), ("Connection", "close")])
    let h2Peer2 ← H2Peer.PeerClient.connect port
    let (_u1, _u2) ← h2Handshake h2Peer2
    h2Peer2.sendFrames
      #[h2RequestSpec 1 "GET" u7H2Unmatched "u7.h2" |>.frame true]
    let h2Unmatched ← H2Peer.readResponse h2Peer2 1
    h2Peer2.close
    pure (h1KnownWire, h2Known, h1UnmatchedWire, h2Unmatched)
  let run ← withUnifiedRoute
    { h1Handler := h1Handler, h2Handler := h2Handler, options := options,
      count? := some 4, telemetry? := some h1Telemetry }
    client
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: the route returns .ok ()" run.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" run.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: onFailure receives only normal H2 peer-close"
    2 run.h2Failures) && ok
  let h1Starts ← mutexRead h1Rec.starts
  let h1Completes ← mutexRead h1Rec.completes
  let h1Lifecycles ← mutexRead h1Rec.lifecycles
  let h2Starts ← mutexRead h2Rec.starts
  let h2Completes ← mutexRead h2Rec.completes
  ok := (← checkTrue s!"{label}: H1 start/complete/observer counts are one per H1 request"
    (h1Starts.size == 2 && h1Completes.size == 2 && h1Lifecycles.size == 2)) && ok
  ok := (← checkTrue s!"{label}: H2 start/complete counts are one per H2 stream"
    (h2Starts.size == 2 && h2Completes.size == 2)) && ok
  -- H1 matched records.
  let h1KnownStart : ServerStart :=
    { requestId := 0, parseRefusal := false, method := some .post,
      routeTemplate := some u7H1Template,
      headers := #[("Host", "127.0.0.1"), ("X-H1-Marker", "u7h1"),
        ("Content-Length", "3"), ("Connection", "close")] }
  let h1KnownLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some u7H1Template,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 3, responseBytes := u7H1KnownBody.size },
      durationMs := some 17 }
  ok := (← u7CheckH1Start s!"{label}: matched H1 ServerStart records decoded headers, method and template"
    h1KnownStart h1Starts) && ok
  match h1Completes.find? (fun complete => complete.start.requestId == 0) with
  | some complete =>
      ok := (← checkEq s!"{label}: matched H1 ServerComplete pairs start and lifecycle"
        { start := h1KnownStart, lifecycle := h1KnownLifecycle } complete) && ok
  | none => ok := false
  ok := (← checkEq s!"{label}: H1 observer receives the exact matched lifecycle"
    #[h1KnownLifecycle] (h1Lifecycles.filter fun lifecycle => lifecycle.method == some .post)) && ok
  -- H1 unmatched records.
  let h1UnmatchedStart : ServerStart :=
    { requestId := 1, parseRefusal := false, method := some .get, routeTemplate := none,
      headers := #[("Host", "127.0.0.1"), ("Connection", "close")] }
  let h1UnmatchedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := none, outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := u7H1UnmatchedBody.size },
      durationMs := some 23 }
  ok := (← checkEq s!"{label}: unmatched H1 start records no template and no raw path"
    #[h1UnmatchedStart] (h1Starts.filter fun s => s.requestId == 1)) && ok
  match h1Completes.find? (fun c => c.start.requestId == 1) with
  | some complete =>
      ok := (← checkEq s!"{label}: unmatched H1 complete pairs its start and lifecycle"
        { start := h1UnmatchedStart, lifecycle := h1UnmatchedLifecycle } complete) && ok
  | none => ok := false
  ok := (← checkEq s!"{label}: H1 observer receives the exact unmatched lifecycle"
    #[h1UnmatchedLifecycle] (h1Lifecycles.filter fun lifecycle => lifecycle.method == some .get)) && ok
  ok := (← u7CheckNoRaw s!"{label}: H1 telemetry omits the raw request paths"
    u7H1Known h1Starts h1Completes h1Lifecycles) && ok
  ok := (← u7CheckNoRaw s!"{label}: H1 telemetry omits the unmatched raw path"
    u7H1Unmatched h1Starts h1Completes h1Lifecycles) && ok
  -- H2 matched and unmatched records.
  let h2KnownStart : H2ServerStart :=
    { streamId := 1, parseRefusal := false, method? := some .get,
      routeTemplate? := some u7H2Template, headers := #[("x-h2-marker", "u7h2")] }
  let h2UnmatchedStart : H2ServerStart :=
    { streamId := 1, parseRefusal := false, method? := some .get,
      routeTemplate? := none, headers := #[] }
  match h2Starts.find? (fun start => start.routeTemplate?.isSome),
        h2Starts.find? (fun start => start.routeTemplate?.isNone) with
  | some knownStart, some unmatchedStart => do
      ok := (← checkEq s!"{label}: matched H2 start records headers, method and template"
        h2KnownStart knownStart) && ok
      ok := (← checkEq s!"{label}: unmatched H2 start records no template"
        h2UnmatchedStart unmatchedStart) && ok
  | _, _ => ok := false
  match h2Completes.find? (fun complete => complete.start.routeTemplate?.isSome),
        h2Completes.find? (fun complete => complete.start.routeTemplate?.isNone) with
  | some knownComplete, some unmatchedComplete => do
      ok := (← checkEq s!"{label}: matched H2 complete pairs start and lifecycle"
        (some h2KnownStart) (if knownComplete.start == h2KnownStart then some knownComplete.start else none)) && ok
      ok := (← checkEq s!"{label}: matched H2 lifecycle method/template/outcome/bytes"
        (some (.get, some u7H2Template, .response { code := 200 },
          { requestBytes := 0, responseBytes := u7H2KnownBody.size }))
        (some (knownComplete.lifecycle.method.getD .get,
          knownComplete.lifecycle.routeTemplate, knownComplete.lifecycle.outcome,
          knownComplete.lifecycle.bytes))) && ok
      ok := (← u7CheckPresentDuration s!"{label}: matched H2 lifecycle has a present nonnegative duration"
        knownComplete.lifecycle) && ok
      ok := (← checkEq s!"{label}: unmatched H2 complete pairs start and lifecycle"
        (some h2UnmatchedStart) (if unmatchedComplete.start == h2UnmatchedStart then some unmatchedComplete.start else none)) && ok
      ok := (← checkEq s!"{label}: unmatched H2 lifecycle method/template/outcome/bytes"
        (some (.get, (none : Option Http.Telemetry.RouteTemplate), .response { code := 200 },
          { requestBytes := 0, responseBytes := u7H2UnmatchedBody.size }))
        (some (unmatchedComplete.lifecycle.method.getD .get,
          unmatchedComplete.lifecycle.routeTemplate, unmatchedComplete.lifecycle.outcome,
          unmatchedComplete.lifecycle.bytes))) && ok
      ok := (← u7CheckPresentDuration s!"{label}: unmatched H2 lifecycle has a present nonnegative duration"
        unmatchedComplete.lifecycle) && ok
  | _, _ => ok := false
  ok := (← checkTrue s!"{label}: H2 telemetry omits raw paths and H1/H2 records stay disjoint"
    (!(reprStr h2Starts).contains u7H2Known
      && !(reprStr h2Completes).contains u7H2Known
      && !(reprStr h2Starts).contains u7H2Unmatched
      && !(reprStr h2Completes).contains u7H2Unmatched
      && !(reprStr h1Starts).contains "/u7/h2"
      && !(reprStr h2Starts).contains "/u7/h1")) && ok
  -- Local observations in handlers and producers.
  let h1HandlerLocals ← mutexRead h1HandlerObs
  let h1ProducerLocals ← mutexRead h1ProducerObs
  let h2HandlerLocals ← mutexRead h2HandlerObs
  let h2ProducerLocals ← mutexRead h2ProducerObs
  let h1KnownHandler := h1HandlerLocals.find? (fun obs => obs.key == u7H1Known)
  let h1UnmatchedHandler := h1HandlerLocals.find? (fun obs => obs.key == u7H1Unmatched)
  let h1KnownProducer := h1ProducerLocals.find? (fun obs => obs.key == u7H1Known)
  let h2KnownHandler := h2HandlerLocals.find? (fun obs => obs.key == u7H2Known)
  let h2UnmatchedHandler := h2HandlerLocals.find? (fun obs => obs.key == u7H2Unmatched)
  let h2KnownProducer := h2ProducerLocals.find? (fun obs => obs.key == u7H2Known)
  ok := (← checkTrue s!"{label}: H1 matched handler observes its installed marker Task.Local"
    (match h1KnownHandler with
     | some obs => taskLocalEq obs.taskLocal (u7Local 7000 "h1-known")
     | none => false)) && ok
  ok := (← checkTrue s!"{label}: H1 matched producer observes the marker Task.Local"
    (match h1KnownProducer with
     | some obs => taskLocalEq obs.taskLocal (u7Local 7000 "h1-known")
     | none => false)) && ok
  ok := (← checkTrue s!"{label}: H1 unmatched handler observes its own marker Task.Local"
    (match h1UnmatchedHandler with
     | some obs => taskLocalEq obs.taskLocal (u7Local 7001 "h1-unmatched")
     | none => false)) && ok
  ok := (← checkTrue s!"{label}: H2 matched handler observes its installed marker Task.Local"
    (match h2KnownHandler with
     | some obs => taskLocalEq obs.taskLocal (u7Local 8000 "h2-known")
     | none => false)) && ok
  ok := (← checkTrue s!"{label}: H2 matched producer observes the marker Task.Local"
    (match h2KnownProducer with
     | some obs => taskLocalEq obs.taskLocal (u7Local 8000 "h2-known")
     | none => false)) && ok
  ok := (← checkTrue s!"{label}: H2 unmatched handler observes its own marker Task.Local"
    (match h2UnmatchedHandler with
     | some obs => taskLocalEq obs.taskLocal (u7Local 8001 "h2-unmatched")
     | none => false)) && ok
  match ← checkClientOk s!"{label}: concurrent and unmatched exchanges complete" run.clientResult with
  | none => ok := false
  | some (h1KnownWire, h2Known, h1UnmatchedWire, h2Unmatched) => do
      match decodeResponse h1KnownWire .post with
      | .error detail => do
          reportFailure s!"{label}: matched H1 response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: matched H1 streaming response"
            parsed 200 u7H1KnownBody) && ok
      ok := (← checkH2Response s!"{label}: matched h2c streaming response"
        h2Known 200 u7H2KnownBody) && ok
      match decodeResponse h1UnmatchedWire with
      | .error detail => do
          reportFailure s!"{label}: unmatched H1 response decodes" detail
          ok := false
      | .ok parsed =>
          ok := (← checkParsedResponse s!"{label}: unmatched H1 response"
            parsed 200 u7H1UnmatchedBody) && ok
      ok := (← checkH2Response s!"{label}: unmatched h2c response"
        h2Unmatched 200 u7H2UnmatchedBody) && ok
  -- The legacy observer fires exactly once per H1 request and in start/complete order.
  let h1Events ← mutexRead h1Rec.events
  ok := (← checkEq s!"{label}: H1 legacy observer fires once per H1 request"
    (#["onStart", "onComplete", "observer.onServerComplete",
       "onStart", "onComplete", "observer.onServerComplete"] :
        Array String) h1Events) && ok
  let h2Events ← mutexRead h2Rec.events
  ok := (← checkTrue s!"{label}: H2 onStart/localContext/onComplete fire once per stream"
    (h2Events == #[ "onStart:1", "localContext:1", "onComplete:1",
                   "onStart:1", "localContext:1", "onComplete:1" ])) && ok
  pure ok


/-! ## U8 — telemetry inert defaults, wire parity and H2 option forwarding -/

def u8Label : String := "U8 cleartext-telemetry-inert-defaults-and-option-forwarding"
def u8H1Path : String := "/u8/h1"
def u8H2Path : String := "/u8/h2"
def u8H1Body : ByteArray := "u8-h1-body".toUTF8
def u8H2Body : ByteArray := "u8-h2-body".toUTF8
def u8MarkerLocal : LeanIn.Task.Local := u7Local 9100 "u8-marker"

def taskLocalIsDefault (ctx : LeanIn.Task.Local) : Bool :=
  ctx.requestId == 0 && ctx.trace == "" && ctx.traceContext.isAbsent
    && ctx.deadline == none

def u8H1Handler (locals : Std.Mutex (Array LeanIn.Task.Local)) :
    PinnedResponsePlanHandler Unit :=
  fun () _ => do
    let localCtx ← LeanIn.Runtime.Pinned.«local»
    pinnedIO (mutexPush locals localCtx)
    pure (.finite (finiteResponse 200 u8H1Body))

def u8H2Handler (locals : Std.Mutex (Array LeanIn.Task.Local)) :
    H2ResponsePlanHandler Unit :=
  fun () _ => do
    let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (mutexPush locals localCtx)
    pure (.finite (h2FiniteResponse 200 u8H2Body))

structure U8Obs where
  h1Wire : ByteArray
  h2 : H2Peer.WireResponse
  h2Frames : Array H2Frame

def u8TwoClient (port : Nat) : LeanIn.Task.EAsync IO.Error U8Obs := do
  let h1Wire ← withClient port fun client =>
    sendRequestReadAll client (h1GetClose u8H1Path)
  let peer ← H2Peer.PeerClient.connect port
  let (_first, _second) ← h2Handshake peer
  peer.sendFrames #[h2RequestSpec 1 "GET" u8H2Path "u8.h2" |>.frame true]
  let h2 ← H2Peer.readResponse peer 1
  let frames ← eio (peer.log.get)
  peer.close
  pure { h1Wire := h1Wire, h2 := h2,
         h2Frames := frames.filter fun frame => frame.streamId == 1 }

def u8H1ControlClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client =>
    sendRequestReadAll client (h1GetClose u8H1Path)

def u8H2ControlClient (port : Nat) : LeanIn.Task.EAsync IO.Error U2H2Exchange := do
  let peer ← H2Peer.PeerClient.connect port
  let (first, second) ← h2Handshake peer
  peer.sendFrames #[h2RequestSpec 1 "GET" u8H2Path "u8.h2" |>.frame true]
  let response ← H2Peer.readResponse peer 1
  let frames ← eio (peer.log.get)
  peer.close
  pure { first := first, second := second, response := response,
         responseFrames := frames.filter fun frame => frame.streamId == 1 }

structure U8VariantObs where
  unified : U8Obs
  h1Local : LeanIn.Task.Local
  h2Local : LeanIn.Task.Local
  h1ControlWire : ByteArray
  h2Control : U2H2Exchange

def runU8Variant (labelSuffix : String) (h1Telemetry? : Option ServerTelemetry)
    (h2Options : H2Options) (expectDefaultLocal : Bool) : IO Bool := do
  let label := u8Label ++ " " ++ labelSuffix
  let h1Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let h2Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let unified ← withUnifiedRoute
    { h1Handler := u8H1Handler h1Locals, h2Handler := u8H2Handler h2Locals,
      options := h2Options, count? := some 2, telemetry? := h1Telemetry? }
    u8TwoClient
  let controlH1Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let h1Control ← withH1SinkControl 1 (u8H1Handler controlH1Locals) u8H1ControlClient
    (telemetry? := h1Telemetry?)
  let controlH2Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let h2Control ← withH2SinkControl (inline := h2Options.dispatch == .inline) 1
    (u8H2Handler controlH2Locals) h2Options u8H2ControlClient
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: unified route returns .ok ()" unified.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H1 control returns .ok ()"
    h1Control.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H2 control returns .ok ()"
    h2Control.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" unified.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: onFailure receives only normal H2 peer-close"
    1 unified.h2Failures) && ok
  match ← checkClientOk s!"{label}: unified exchanges complete" unified.clientResult,
      ← checkClientOk s!"{label}: H1 control exchange completes" h1Control.clientResult,
      ← checkClientOk s!"{label}: H2 control exchange completes" h2Control.clientResult with
  | some obs, some h1ControlWire, some h2ControlObs => do
      ok := (← checkEqBytes s!"{label}: H1 wire matches the existing H1 sink route"
        h1ControlWire obs.h1Wire) && ok
      ok := (← checkThat s!"{label}: H2 response matches the existing H2 sink route"
        "the H2 response differs from the existing separate route control"
        (h2ResponseEqual obs.h2 h2ControlObs.response)) && ok
      ok := (← h2CheckFramesEq s!"{label}: H2 response frames match the existing H2 sink route"
        h2ControlObs.responseFrames obs.h2Frames) && ok
      ok := (← checkParsedResponse s!"{label}: H1 response decodes to the expected response"
        (match decodeResponse obs.h1Wire with
         | .ok parsed => parsed
         | .error _ => { version := .http11, statusCode := 0, headers := #[],
                         body := ByteArray.empty, trailers := #[], wire := ByteArray.empty })
        200 u8H1Body) && ok
      ok := (← checkH2Response s!"{label}: H2 response body" obs.h2 200 u8H2Body) && ok
      let h1LocalValues ← mutexRead h1Locals
      let h2LocalValues ← mutexRead h2Locals
      let h1Default := match h1LocalValues[0]? with
        | some localCtx => taskLocalIsDefault localCtx
        | none => false
      let h2Default := match h2LocalValues[0]? with
        | some localCtx => taskLocalIsDefault localCtx
        | none => false
      let h2Marker := match h2LocalValues[0]? with
        | some localCtx => taskLocalEq localCtx u8MarkerLocal
        | none => false
      ok := (← checkTrue s!"{label}: H1 handler observes the default uninstalled Task.Local"
        h1Default) && ok
      if expectDefaultLocal then do
        ok := (← checkTrue s!"{label}: H2 handler observes the default uninstalled Task.Local"
          h2Default) && ok
      else do
        ok := (← checkTrue s!"{label}: H2 handler observes the active marker Task.Local"
          h2Marker) && ok
      pure ok
  | _, _, _ => pure false

structure U8H2ForwardCounters where
  starts : Std.Mutex Nat
  localContexts : Std.Mutex Nat
  completes : Std.Mutex Nat
  legacyObserver : Std.Mutex Nat
  legacyLocal : Std.Mutex Nat

def U8H2ForwardCounters.new : IO U8H2ForwardCounters := do
  pure { starts := ← Std.Mutex.new 0, localContexts := ← Std.Mutex.new 0,
         completes := ← Std.Mutex.new 0, legacyObserver := ← Std.Mutex.new 0,
         legacyLocal := ← Std.Mutex.new 0 }

def U8H2ForwardCounters.bump (counter : Std.Mutex Nat) : IO Unit :=
  counter.atomically do set ((← get) + 1)

def counterValue (counter : Std.Mutex Nat) : IO Nat :=
  mutexRead counter

def u8ActiveH2Options (counters : U8H2ForwardCounters) (dispatch : H2Dispatch) :
    H2Options :=
  { dispatch := dispatch
    telemetry :=
      { Http.Telemetry.Observer.inert with
        onServerComplete := fun _ => U8H2ForwardCounters.bump counters.legacyObserver }
    streamLocal := some fun _ => do
      U8H2ForwardCounters.bump counters.legacyLocal
      pure none
    serverTelemetry := some
      { onStart := fun _ => U8H2ForwardCounters.bump counters.starts
        localContext := fun _ => do
          U8H2ForwardCounters.bump counters.localContexts
          pure (some u8MarkerLocal)
        onComplete := fun _ => U8H2ForwardCounters.bump counters.completes } }

def u8CheckForwardCounters (label : String) (counters : U8H2ForwardCounters) :
    IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: H2ServerTelemetry onStart fires once per stream"
    1 (← counterValue counters.starts)) && ok
  ok := (← checkEq s!"{label}: H2ServerTelemetry localContext fires once per stream"
    1 (← counterValue counters.localContexts)) && ok
  ok := (← checkEq s!"{label}: H2ServerTelemetry onComplete fires once per stream"
    1 (← counterValue counters.completes)) && ok
  ok := (← checkEq s!"{label}: legacy telemetry.onServerComplete stays at zero invocations"
    0 (← counterValue counters.legacyObserver)) && ok
  ok := (← checkEq s!"{label}: legacy streamLocal stays at zero invocations"
    0 (← counterValue counters.legacyLocal)) && ok
  pure ok

def u8RunForward (dispatch : H2Dispatch) (labelSuffix : String) : IO Bool := do
  let label := u8Label ++ " forward-" ++ labelSuffix
  let unifiedCounters ← U8H2ForwardCounters.new
  let unifiedOptions := u8ActiveH2Options unifiedCounters dispatch
  let h1Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let h2Locals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let unifiedClient (port : Nat) : LeanIn.Task.EAsync IO.Error U2H2Exchange :=
    u8H2ControlClient port
  let unified ← withUnifiedRoute
    { h1Handler := u8H1Handler h1Locals, h2Handler := u8H2Handler h2Locals,
      options := unifiedOptions, count? := some 1 }
    unifiedClient
  let controlCounters ← U8H2ForwardCounters.new
  let controlOptions := u8ActiveH2Options controlCounters dispatch
  let controlLocals ← Std.Mutex.new (#[] : Array LeanIn.Task.Local)
  let control ← withH2SinkControl (inline := dispatch == .inline) 1
    (u8H2Handler controlLocals) controlOptions u8H2ControlClient
  let mut ok := true
  ok := (← checkRouteOk s!"{label}: unified route returns .ok ()" unified.routeResult) && ok
  ok := (← checkRouteOk s!"{label}: existing H2 control returns .ok ()" control.routeResult) && ok
  ok := (← checkNoErrors s!"{label}: onBodyFailure stays empty" unified.bodyFailures) && ok
  ok := (← checkH2CleanCloseOnly s!"{label}: onFailure receives only normal H2 peer-close"
    1 unified.h2Failures) && ok
  ok := (← u8CheckForwardCounters s!"{label} unified" unifiedCounters) && ok
  ok := (← u8CheckForwardCounters s!"{label} existing control" controlCounters) && ok
  match ← checkClientOk s!"{label}: unified exchange completes" unified.clientResult,
      ← checkClientOk s!"{label}: existing control exchange completes" control.clientResult with
  | some obs, some controlObs => do
      ok := (← checkH2Response s!"{label}: unified response body" obs.response 200 u8H2Body) && ok
      ok := (← checkThat s!"{label}: unified response matches existing control"
        "the unified response differs from the existing route control"
        (h2ResponseEqual obs.response controlObs.response)) && ok
      let unifiedLocalValues ← mutexRead h2Locals
      let unifiedMarker := match unifiedLocalValues[0]? with
        | some localCtx => taskLocalEq localCtx u8MarkerLocal
        | none => false
      ok := (← checkTrue s!"{label}: unified handler observes the new marker local only"
        unifiedMarker) && ok
      let controlLocalValues ← mutexRead controlLocals
      let controlMarker := match controlLocalValues[0]? with
        | some localCtx => taskLocalEq localCtx u8MarkerLocal
        | none => false
      ok := (← checkTrue s!"{label}: existing control handler observes the new marker local"
        controlMarker) && ok
      pure ok
  | _, _ => pure false

def runU8 : IO Bool := do
  -- (a) all defaults.
  let defaultOk ← runU8Variant "defaults" none {} true
  -- (b) explicit inert: H1 telemetry? explicitly none; H2 explicit inert H2ServerTelemetry and
  -- legacy inert fields, with legacy telemetry/streamLocal counters that stay zero because the
  -- explicit inert H2ServerTelemetry is authoritative.
  let inertLegacyCounters ← U8H2ForwardCounters.new
  let inertOptions : H2Options :=
    { telemetry :=
        { Http.Telemetry.Observer.inert with
          onServerComplete := fun _ => U8H2ForwardCounters.bump inertLegacyCounters.legacyObserver }
      streamLocal := some fun _ => do
        U8H2ForwardCounters.bump inertLegacyCounters.legacyLocal
        pure none
      serverTelemetry := some {} }
  let inertOk ← runU8Variant "explicit-inert" none inertOptions true
  let inertCountersOk ← do
    let mut ok := true
    ok := (← checkEq "U8 explicit-inert: no legacy telemetry callback fires"
      0 (← counterValue inertLegacyCounters.legacyObserver)) && ok
    ok := (← checkEq "U8 explicit-inert: no legacy streamLocal factory fires"
      0 (← counterValue inertLegacyCounters.legacyLocal)) && ok
    pure ok
  -- (c) enabled H2ServerTelemetry + legacy telemetry/streamLocal counters on both dispatches.
  let mailboxOk ← u8RunForward .mailbox "mailbox"
  let inlineOk ← u8RunForward .inline "inline"
  pure (defaultOk && inertOk && inertCountersOk && mailboxOk && inlineOk)

end UnifiedSinkContract

open UnifiedSinkContract

def main : IO UInt32 := do
  let mut ok := true
  ok := (← runU1) && ok
  ok := (← runU2) && ok
  ok := (← runU3) && ok
  ok := (← runU4) && ok
  ok := (← runU5) && ok
  ok := (← runU6) && ok
  ok := (← runU7) && ok
  ok := (← runU8) && ok
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"UnifiedSinkContract: {passes} passed, {failures} failed"
  if ok && failures == 0 then
    pure 0
  else
    pure 1
