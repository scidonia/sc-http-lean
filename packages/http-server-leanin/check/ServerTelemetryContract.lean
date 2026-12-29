/-
  Server telemetry contract for the pinned HTTP/1 serving routes.

  Actor: an application caller that owns a loopback listener and drives the public
  `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingSink` routes with an
  application-supplied `ServerTelemetry` value, while a repository-local loopback TCP client
  sends raw HTTP/1 request bytes and reads raw response bytes.

  Boundary: the public route entry points on a bound `127.0.0.1` ephemeral listener, observed
  through (a) the raw bytes the loopback client receives and (b) the public `ServerTelemetry`
  callbacks (`routeTemplate`, `onStart`, `onComplete`, `localContext`, `observer.onServerComplete`)
  and `nowMs`. Every observation is of real loopback TCP bytes or public callback values; no
  private server state, external network, real clock, or fixture file is used.

  Given: each route run starts a fresh executor and listener, a deterministic injected clock, and
  a check-owned recorder over `IO.Ref` arrays.

  When and Then:
    SH1-NORMAL — a keep-alive `POST /items/123` request returns the exact 200 response; the route
          reports one ordered `ServerStart`/`ServerComplete` bracket and one matching observer
          lifecycle with the hook's template, decoded header pairs, exact payload octets, and
          injected duration; the raw target is absent from every telemetry record.
    SH1-PARSE — a malformed request head yields connection close with no bytes on the streaming
          route and the existing fixed 400 close with zero body on the sink route; each reports
          one parse-refusal lifecycle with no method or route template.
    SH1-LIMITS — a head over `RequestLimits.maxHeaderFields` yields the existing 431 close with
          zero body and one parse-refusal lifecycle, with no route template reported.
    SH1-FRAMING — parsed-head framing refusals yield the existing 400, 501, and 413 statuses with
          close and zero body bytes, one lifecycle each with method, template, outcome and injected
          duration, no handler dispatch, and zero request-body octets counted for the 413.
    SH1-STREAM — a chunked request body and an unknown-length response source, and a sink producer
          writing pieces through `ResponseSink.write`, deliver the exact decoded body while the
          lifecycle counts only payload octets, excluding heads, chunk-size lines, CRLF, and the
          terminal chunk.
    SH1-LOCAL — two sequential keep-alive requests observe their own distinct supplied
          `Task.Local`/`TraceContext`, a nested `Pinned.withLocal` scope installs and restores
          lexically, and each request reports its own paired lifecycle.
    SH1-INERT — omitted and explicit `telemetry? := none` produce identical wire bytes and handler
          observations across a keep-alive normal response, framed 431/413/400/501 refusals, a
          streamed chunked response, and a malformed-head refusal; every handler observes the
          default `Task.Local` with absent `traceContext` and request id 0.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-telemetry-contract && lake exe http-server-leanin-telemetry-contract'
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Telemetry
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Sync
import Std.Http.Server
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool
import Tls

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace ServerTelemetryContract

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

/-! ## In-memory bodies and pinned crossings -/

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

partial def nextPiece (remaining : IO.Ref (List ByteArray)) : IO BodyRead := do
  let pieces ← remaining.get
  match pieces with
  | [] => pure .end
  | piece :: rest =>
      remaining.set rest
      if piece.isEmpty then nextPiece remaining else pure (.piece piece)

def multiPieceReader (pieces : List ByteArray) : IO BodyReader := do
  let remaining ← IO.mkRef pieces
  pure { next := nextPiece remaining }

def unknownLengthSource (pieces : List ByteArray) : BodySource :=
  { length := none, openReader := multiPieceReader pieces }

partial def drainPinnedBody (request : PinnedRequest) (acc : ByteArray := ByteArray.empty) :
    LeanIn.Runtime.Pinned ByteArray := do
  match ← request.body.next with
  | .piece piece => drainPinnedBody request (acc ++ piece)
  | .end => pure acc
  | .error detail => throw (.userError detail)

partial def drainStreamingBody (request : PinnedStreamingRequest)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← request.body.next with
  | .piece piece => drainStreamingBody request (acc ++ piece)
  | .trailers _ => drainStreamingBody request acc
  | .end => pure acc
  | .error detail => throw (.userError detail)

/-! ## Request bytes, chunk framing and byte predicates -/

def hexDigitLower (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

partial def hexDigits (n : Nat) (acc : List Char) : List Char :=
  if n == 0 then acc else hexDigits (n / 16) (hexDigitLower (n % 16) :: acc)

def toHexLower (n : Nat) : String :=
  if n == 0 then "0" else String.ofList (hexDigits n [])

partial def chunkedFraming : List ByteArray → ByteArray
  | [] => "0\r\n\r\n".toUTF8
  | piece :: rest =>
      (toHexLower piece.size).toUTF8 ++ "\r\n".toUTF8 ++ piece ++ "\r\n".toUTF8
        ++ chunkedFraming rest

def headerLines (fields : List (String × String)) : String :=
  String.join (fields.map fun entry => entry.1 ++ ": " ++ entry.2 ++ "\r\n")

def requestWithBody (method target : String) (fields : List (String × String))
    (body : ByteArray := ByteArray.empty) : ByteArray :=
  (method ++ " " ++ target ++ " HTTP/1.1\r\n" ++ headerLines fields ++ "\r\n").toUTF8 ++ body

partial def findSubBytes (needle haystack : ByteArray) (start : Nat := 0) : Option Nat :=
  if needle.size == 0 then some start
  else if start + needle.size > haystack.size then none
  else if haystack.extract start (start + needle.size) == needle then some start
  else findSubBytes needle haystack (start + 1)

def bytesAfterHead (wire : ByteArray) : Option ByteArray :=
  match findSubBytes "\r\n\r\n".toUTF8 wire with
  | none => none
  | some index => some (wire.extract (index + 4) wire.size)

def containsSubString (needle haystack : String) : Bool :=
  (haystack.splitOn needle).length > 1

def headerValues (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun header => if header.nameEq name then some header.value else none

def recordContainsTarget (target : String) (starts : Array ServerStart)
    (completes : Array ServerComplete)
    (lifecycles : Array Http.Telemetry.ServerLifecycle) : Bool :=
  starts.any (fun start => containsSubString target (reprStr start)) ||
  completes.any (fun complete => containsSubString target (reprStr complete)) ||
  lifecycles.any (fun lifecycle => containsSubString target (reprStr lifecycle))

def targetsAbsent (targets : List String) (starts : Array ServerStart)
    (completes : Array ServerComplete)
    (lifecycles : Array Http.Telemetry.ServerLifecycle) : Bool :=
  targets.all fun target =>
    !recordContainsTarget target starts completes lifecycles

/-! ## The wire response -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray
  wire : ByteArray

inductive ReadOutcome where
  | complete (response : ParsedResponse)
  | closed (received : Nat) (detail : String)
  | failed (detail : String)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (wire : ByteArray) (received : Nat) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536 (some 5000)
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.closed received
        s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    let wire := wire ++ bytes
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body wire (received + bytes.size)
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
                    body := body
                    wire := wire })
        | _ =>
            readResponseLoop client next body wire (received + bytes.size)

def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome :=
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get)
    ByteArray.empty ByteArray.empty 0

def readOneOrThrow (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ParsedResponse := do
  match ← readOneResponse client with
  | .complete response => pure response
  | .closed received detail =>
      throw (.userError s!"the response did not complete: {detail} ({received} bytes)")
  | .failed detail => throw (.userError detail)

def readToClose (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 (some 5000) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

def confirmClosed (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536 (some 5000)
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .ok none => pure true
  | .ok (some _) => pure false
  | .error _ => pure false

/-! ## The loopback client -/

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

def withClient {α : Type} (port : Nat)
    (k : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error α ← try
      let value ← k client
      pure (.ok value)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match outcome with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

def exchangeOne (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ParsedResponse :=
  withClient port fun client => do
    LeanIn.Net.Tcp.send client request
    readOneOrThrow client

/-! ## Route startup announcement and drivers -/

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

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error (Except IO.Error Unit))) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok (.ok ()) =>
          Announce.fail announce Announce.earlyCompletionError
      | .ok (.error routeError) => Announce.fail announce routeError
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

inductive TelemetryMode where
  | omitted
  | explicit (telemetry? : Option ServerTelemetry)

structure GroupRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome : Except IO.Error Unit

def finishGroupRun {α : Type} (clientResult : Except IO.Error α)
    (server : _root_.Task (Except IO.Error (Except IO.Error Unit)))
    (executor : LeanIn.Runtime.Executor 256) : IO (GroupRun α) := do
  match clientResult with
  | .error error => do
      try executor.stop catch _ => pure ()
      let served : Except IO.Error (Except IO.Error Unit) ← match ← IO.wait server with
        | .ok outcome => pure (.ok outcome)
        | .error error => pure (.error error)
      LeanIn.Runtime.Io.stop
      let routeOutcome : Except IO.Error Unit :=
        match served with
        | .ok outcome => outcome
        | .error error => .error error
      pure { clientResult := .error error, routeOutcome := routeOutcome }
  | .ok value => do
      let served : Except IO.Error (Except IO.Error Unit) ← match ← IO.wait server with
        | .ok outcome => pure (.ok outcome)
        | .error error => pure (.error error)
      LeanIn.Runtime.Io.stop
      let routeOutcome : Except IO.Error Unit :=
        match served with
        | .ok outcome => outcome
        | .error error => .error error
      pure { clientResult := .ok value, routeOutcome := routeOutcome }

def withStreamingRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match mode with
          | .omitted =>
              HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
          | .explicit telemetry? =>
              HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (telemetry? := telemetry?)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      finishGroupRun outcome server executor

def withSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match mode with
          | .omitted =>
              HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
          | .explicit telemetry? =>
              HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (telemetry? := telemetry?)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      finishGroupRun outcome server executor

/-! ## Check-owned telemetry recorder and deterministic clock -/

structure Recorder where
  starts : IO.Ref (Array ServerStart)
  completes : IO.Ref (Array ServerComplete)
  lifecycles : IO.Ref (Array Http.Telemetry.ServerLifecycle)
  events : IO.Ref (Array String)

def Recorder.new : IO Recorder := do
  let starts ← IO.mkRef (#[] : Array ServerStart)
  let completes ← IO.mkRef (#[] : Array ServerComplete)
  let lifecycles ← IO.mkRef (#[] : Array Http.Telemetry.ServerLifecycle)
  let events ← IO.mkRef (#[] : Array String)
  pure { starts := starts, completes := completes, lifecycles := lifecycles, events := events }

def Recorder.telemetry (rec : Recorder)
    (routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate)
    (nowMs : IO Nat)
    (localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun _ => pure none) :
    ServerTelemetry :=
  { observer :=
      { Http.Telemetry.Observer.inert with
        onServerComplete := fun lifecycle => do
          rec.lifecycles.modify fun xs => xs.push lifecycle
          rec.events.modify fun xs => xs.push "observer.onServerComplete" }
    routeTemplate := routeTemplate
    onStart := fun start => do
      rec.starts.modify fun xs => xs.push start
      rec.events.modify fun xs => xs.push "onStart"
    onComplete := fun complete => do
      rec.completes.modify fun xs => xs.push complete
      rec.events.modify fun xs => xs.push "onComplete"
    localContext := localContext
    nowMs := nowMs }

structure DeterministicClock where
  remaining : IO.Ref (List Nat)
  reads : IO.Ref Nat

def DeterministicClock.new (values : List Nat) : IO DeterministicClock := do
  let remaining ← IO.mkRef values
  let reads ← IO.mkRef 0
  pure { remaining := remaining, reads := reads }

def DeterministicClock.nowMs (clock : DeterministicClock) : IO Nat := do
  let values ← clock.remaining.get
  match values with
  | value :: rest =>
      clock.remaining.set rest
      clock.reads.modify fun n => n + 1
      pure value
  | [] => throw (.userError "the deterministic clock sequence is exhausted")

/-! ## Shared assertion helpers -/

def checkEventSequence (label : String) (expected : Array String) (rec : Recorder) : IO Bool := do
  let events ← rec.events.get
  checkEq label expected events

def checkTelemetryRecords (labels : String × String × String × String)
    (expectedStarts : Array ServerStart)
    (expectedCompletes : Array ServerComplete)
    (expectedLifecycles : Array Http.Telemetry.ServerLifecycle)
    (rec : Recorder) : IO Bool := do
  let starts ← rec.starts.get
  let completes ← rec.completes.get
  let lifecycles ← rec.lifecycles.get
  let startOk ← checkEq labels.1 expectedStarts starts
  let completeOk ← checkEq labels.2.1 expectedCompletes completes
  let lifecycleOk ← checkEq labels.2.2.1 expectedLifecycles lifecycles
  pure (startOk && completeOk && lifecycleOk)

def checkTargetsAbsent (label : String) (targets : List String) (rec : Recorder) : IO Bool := do
  let starts ← rec.starts.get
  let completes ← rec.completes.get
  let lifecycles ← rec.lifecycles.get
  checkThat label "a raw request target appears in a telemetry record"
    (targetsAbsent targets starts completes lifecycles)

/-! ## SH1-NORMAL -/

def runRepeatedCompletion : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [1000, 1042]
  let telemetry := rec.telemetry (fun _ => none) clock.nowMs
  match ← ServerTelemetryRuntime.new (some telemetry) with
  | none => do
      reportFailure "SH1-NORMAL: a repeated completion advances no second observer call"
        "the telemetry runtime was not created"
      pure false
  | some runtime => do
      let state ← runtime.startRequest fun id =>
        { requestId := id, parseRefusal := true }
      state.complete (.failure .parse)
      let firstCompletes ← rec.completes.get
      let firstLifecycles ← rec.lifecycles.get
      let firstReads ← clock.reads.get
      state.complete (.failure .parse)
      let completes ← rec.completes.get
      let lifecycles ← rec.lifecycles.get
      let reads ← clock.reads.get
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := none
          routeTemplate := none
          outcome := .failure .parse
          bytes := { requestBytes := 0, responseBytes := 0 }
          durationMs := some 42 }
      checkThat "SH1-NORMAL: a repeated completion advances no second observer call"
        s!"after first completion: {firstCompletes.size} completions, {firstLifecycles.size} observer calls, {firstReads} clock reads; after second: {completes.size} completions, {lifecycles.size} observer calls, {reads} clock reads"
        (firstCompletes.size == 1 && firstLifecycles == #[expectedLifecycle] &&
          firstReads == 2 && completes == firstCompletes && lifecycles == firstLifecycles &&
          reads == firstReads)

def runNormal : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [1000, 1042]
  let template : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/items/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let requestBody : ByteArray := "abc".toUTF8
  let responseBody : ByteArray := "hello".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"),
     ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
     ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/items/123" fields requestBody
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let _ ← drainPinnedBody request
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let run ← withStreamingRoute 1 handler client (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure "SH1-NORMAL: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq "SH1-NORMAL: the wire response status is 200" 200 parsed.statusCode) && ok
      ok := (← checkEqBytes "SH1-NORMAL: the wire response body is the handler's exact octets"
        responseBody parsed.body) && ok
      ok := (← checkThat "SH1-NORMAL: the wire response body framing carries the exact finite body"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      let starts ← rec.starts.get
      let completes ← rec.completes.get
      let lifecycles ← rec.lifecycles.get
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := false
          method := some .post
          routeTemplate := some template
          headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post
          routeTemplate := some template
          outcome := .response { code := 200 }
          bytes := { requestBytes := requestBody.size, responseBytes := responseBody.size }
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      ok := (← checkEq
        "SH1-NORMAL: one ServerStart records the parsed request and its headers"
        #[expectedStart] starts) && ok
      ok := (← checkEq
        "SH1-NORMAL: one ServerComplete pairs the start with the exact lifecycle"
        #[expectedComplete] completes) && ok
      ok := (← checkEq
        "SH1-NORMAL: the observer receives exactly one matching lifecycle"
        #[expectedLifecycle] lifecycles) && ok
      ok := (← checkEventSequence
        "SH1-NORMAL: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH1-NORMAL: the raw request target is absent from the telemetry records"
        ["/items/123"] rec) && ok
      let repeatedOk ← runRepeatedCompletion
      pure (ok && repeatedOk)

/-! ## SH1-PARSE -/

def malformedRequest : ByteArray :=
  "GET /parse HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def runParse : IO Bool := do
  let mut ok := true
  -- Streaming route: existing connection-close/no-response behavior.
  let recStream ← Recorder.new
  let clockStream ← DeterministicClock.new [2000, 2007]
  let template : Http.Telemetry.RouteTemplate := { text := "/parse/{x}" }
  let telemetryStream := recStream.telemetry (fun _ => some template) clockStream.nowMs
  let handlerStream : PinnedStreamingHandler Unit := fun () _ => do
    pinnedIO (recStream.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 } }
  let clientStream : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client malformedRequest
      readToClose client
  let runStream ← withStreamingRoute 1 handlerStream clientStream
    (mode := .explicit (some telemetryStream))
  match runStream.clientResult with
  | .error error => do
      reportFailure "SH1-PARSE: the streaming route closes with no response bytes"
        s!"the client failed: {error}"
      ok := false
  | .ok wire => do
      ok := (← checkEqBytes
        "SH1-PARSE: the streaming route sends no response bytes for a malformed head"
        ByteArray.empty wire) && ok
  let expectedStart : ServerStart :=
    { requestId := 0, parseRefusal := true, method := none, routeTemplate := none, headers := #[] }
  let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := none
      routeTemplate := none
      outcome := .failure .parse
      bytes := { requestBytes := 0, responseBytes := 0 }
      durationMs := some 7 }
  let expectedComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedLifecycle }
  let recStreamOk ← checkTelemetryRecords
    ("SH1-PARSE: one parse-refusal ServerStart records no method or route template",
     "SH1-PARSE: one ServerComplete pairs the malformed head with the parse failure",
     "SH1-PARSE: the observer receives exactly one parse-failure lifecycle",
     "")
    #[expectedStart] #[expectedComplete] #[expectedLifecycle] recStream
  ok := recStreamOk && ok
  ok := (← checkEventSequence
    "SH1-PARSE: the streaming parse refusal runs start, complete, and one observer call in order"
    #["onStart", "onComplete", "observer.onServerComplete"] recStream) && ok
  ok := (← checkTargetsAbsent
    "SH1-PARSE: the malformed request bytes are absent from the streaming telemetry records"
    ["/parse", "HTTP/1.x"] recStream) && ok
  -- Sink route: existing fixed 400 with Connection: close and zero body bytes.
  let recSink ← Recorder.new
  let clockSink ← DeterministicClock.new [3000, 3006]
  let telemetrySink := recSink.telemetry (fun _ => some template) clockSink.nowMs
  let handlerSink : PinnedResponsePlanHandler Unit := fun () _ => do
    pinnedIO (recSink.events.modify fun xs => xs.push "handler")
    pure (.finite { status := { code := 200 } })
  let clientSink : Nat → LeanIn.Task.EAsync IO.Error (ParsedResponse × Bool) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client malformedRequest
      let response ← readOneOrThrow client
      let closed ← confirmClosed client
      pure (response, closed)
  let runSink ← withSinkRoute 1 handlerSink clientSink
    (mode := .explicit (some telemetrySink))
  match runSink.clientResult with
  | .error error => do
      reportFailure "SH1-PARSE: the sink route answers a malformed head with its fixed 400"
        s!"the client failed: {error}"
      ok := false
  | .ok (parsed, closed) => do
      ok := (← checkEq "SH1-PARSE: the sink route answers a malformed head with 400"
        400 parsed.statusCode) && ok
      ok := (← checkEq
        "SH1-PARSE: the sink 400 carries exactly one Connection: close field"
        #["close"] (headerValues parsed.headers "Connection")) && ok
      ok := (← checkEqBytes
        "SH1-PARSE: the sink 400 carries zero body bytes" ByteArray.empty parsed.body) && ok
      ok := (← checkThat "SH1-PARSE: the sink closes the connection after the 400"
        "the connection did not report end-of-stream after the refusal" closed) && ok
  let expectedSinkLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := none
      routeTemplate := none
      outcome := .response { code := 400 }
      bytes := { requestBytes := 0, responseBytes := 0 }
      durationMs := some 6 }
  let expectedSinkComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedSinkLifecycle }
  let recSinkOk ← checkTelemetryRecords
    ("SH1-PARSE: one parse-refusal ServerStart records no method or route template on the sink route",
     "SH1-PARSE: one ServerComplete pairs the sink refusal with its 400 response",
     "SH1-PARSE: the observer receives exactly one sink 400 lifecycle",
     "")
    #[expectedStart] #[expectedSinkComplete] #[expectedSinkLifecycle] recSink
  ok := recSinkOk && ok
  ok := (← checkEventSequence
    "SH1-PARSE: the sink parse refusal runs start, complete, and one observer call in order"
    #["onStart", "onComplete", "observer.onServerComplete"] recSink) && ok
  ok := (← checkTargetsAbsent
    "SH1-PARSE: the malformed request bytes are absent from the sink telemetry records"
    ["/parse", "HTTP/1.x"] recSink) && ok
  pure ok

/-! ## SH1-LIMITS -/

def runLimits : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [4000, 4011]
  let template : Http.Telemetry.RouteTemplate := { text := "/limit/{x}" }
  let telemetry := rec.telemetry (fun _ => some template) clock.nowMs
  let request : ByteArray :=
    "GET /over-limit HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Extra: one\r\n\r\n".toUTF8
  let handler : PinnedStreamingHandler Unit := fun () _ => do
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 } }
  let client : Nat → LeanIn.Task.EAsync IO.Error (ParsedResponse × Bool) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      let response ← readOneOrThrow client
      let closed ← confirmClosed client
      pure (response, closed)
  let run ← withStreamingRoute 1 handler client
    (requestLimits := { maxHeaderFields := 1 })
    (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure "SH1-LIMITS: the client receives the 431 head-limit refusal"
        s!"the client failed: {error}"
      pure false
  | .ok (parsed, closed) => do
      let mut ok := true
      ok := (← checkEq "SH1-LIMITS: the head over maxHeaderFields receives 431"
        431 parsed.statusCode) && ok
      ok := (← checkEq "SH1-LIMITS: the 431 carries exactly one Connection: close field"
        #["close"] (headerValues parsed.headers "Connection")) && ok
      ok := (← checkEqBytes "SH1-LIMITS: the 431 carries zero body bytes"
        ByteArray.empty parsed.body) && ok
      ok := (← checkThat "SH1-LIMITS: the connection closes after the 431"
        "the connection did not report end-of-stream after the refusal" closed) && ok
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := true
          method := none
          routeTemplate := none
          headers := #[] }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := none
          routeTemplate := none
          outcome := .response { code := 431 }
          bytes := { requestBytes := 0, responseBytes := 0 }
          durationMs := some 11 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        ("SH1-LIMITS: one parse-refusal ServerStart records no method or route template",
         "SH1-LIMITS: one ServerComplete pairs the head limit with its 431 response",
         "SH1-LIMITS: the observer receives exactly one 431 lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH1-LIMITS: the head-limit refusal runs start, complete, and one observer call in order"
        #["onStart", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH1-LIMITS: the raw request target is absent from the telemetry records"
        ["/over-limit"] rec) && ok
      pure ok

/-! ## SH1-FRAMING -/

def runFraming : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [5000, 5020, 6000, 6030, 7000, 7042]
  let templateA : Http.Telemetry.RouteTemplate := { text := "/a/{x}" }
  let templateB : Http.Telemetry.RouteTemplate := { text := "/b/{x}" }
  let templateC : Http.Telemetry.RouteTemplate := { text := "/c/{x}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/refuse-a" then some templateA
    else if head.target == "/refuse-b" then some templateB
    else if head.target == "/refuse-c" then some templateC
    else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let fieldsA : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", "0"), ("Content-Length", "1")]
  let requestA := requestWithBody "POST" "/refuse-a" fieldsA
  let fieldsB : List (String × String) :=
    [("Host", "127.0.0.1"), ("Transfer-Encoding", "gzip, chunked")]
  let requestB := requestWithBody "POST" "/refuse-b" fieldsB
  let bodyC : ByteArray := "12345".toUTF8
  let fieldsC : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString bodyC.size)]
  let requestC := requestWithBody "POST" "/refuse-c" fieldsC bodyC
  let handlerCalls ← IO.mkRef 0
  let handler : PinnedStreamingHandler Unit := fun () _ => do
    pinnedIO (handlerCalls.modify fun n => n + 1)
    pure { status := { code := 200 } }
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port => do
    let a ← exchangeOne port requestA
    let b ← exchangeOne port requestB
    let c ← exchangeOne port requestC
    pure #[a, b, c]
  let run ← withStreamingRoute 3 handler client
    (requestLimits := { maxBodyBytes := some 4 })
    (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure "SH1-FRAMING: the three refusal exchanges produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let mut ok := true
      let statuses := responses.map fun response => response.statusCode
      ok := (← checkEq
        "SH1-FRAMING: the three refusals carry the existing 400, 501, and 413 statuses"
        #[400, 501, 413] statuses) && ok
      let refusalClosed (response : ParsedResponse) : Bool :=
        response.body.isEmpty && headerValues response.headers "Connection" == #["close"]
      ok := (← checkThat
        "SH1-FRAMING: every refusal closes the connection with zero body bytes"
        "a refusal response carried a body or did not carry exactly one Connection: close"
        (responses.all refusalClosed)) && ok
      let startA : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .post,
          routeTemplate := some templateA, headers := fieldsA.toArray }
      let startB : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .post,
          routeTemplate := some templateB, headers := fieldsB.toArray }
      let startC : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .post,
          routeTemplate := some templateC, headers := fieldsC.toArray }
      let lifecycleA : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateA,
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 20 }
      let lifecycleB : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateB,
          outcome := .response { code := 501 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 30 }
      let lifecycleC : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateC,
          outcome := .response { code := 413 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[startA, startB, startC]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[lifecycleA, lifecycleB, lifecycleC]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := startA, lifecycle := lifecycleA },
           { start := startB, lifecycle := lifecycleB },
           { start := startC, lifecycle := lifecycleC } ]
      let recOk ← checkTelemetryRecords
        ("SH1-FRAMING: the three ServerStart records are the parsed requests in order",
         "SH1-FRAMING: the ServerComplete records pair each start with its refusal lifecycle",
         "SH1-FRAMING: the observer receives exactly the three refusal lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH1-FRAMING: the refusal callbacks run start, complete, and one observer call per request"
        #["onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete"] rec) && ok
      let calls ← handlerCalls.get
      ok := (← checkEq
        "SH1-FRAMING: the handler is never invoked for any framing refusal" 0 calls) && ok
      let lifecycles ← rec.lifecycles.get
      match lifecycles[2]? with
      | some third =>
          ok := (← checkEq
            "SH1-FRAMING: the 413 exchange reads no request body bytes"
            0 third.bytes.requestBytes) && ok
      | none => do
          reportFailure "SH1-FRAMING: the 413 exchange reads no request body bytes"
            "the third refusal lifecycle was not recorded"
          ok := false
      ok := (← checkTargetsAbsent
        "SH1-FRAMING: the raw request targets are absent from the telemetry records"
        ["/refuse-a", "/refuse-b", "/refuse-c"] rec) && ok
      pure ok

/-! ## SH1-STREAM -/

def runStream : IO Bool := do
  let mut ok := true
  -- Streaming route: chunked request body and unknown-length response source.
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [8000, 8042]
  let template : Http.Telemetry.RouteTemplate := { text := "/stream/{id}" }
  let telemetry := rec.telemetry
    (fun head => if head.target == "/stream/up" then some template else none) clock.nowMs
  let requestPieces : List ByteArray := ["abcd".toUTF8, "efghij".toUTF8]
  let requestFraming := chunkedFraming requestPieces
  let requestFields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Transfer-Encoding", "chunked")]
  let request := requestWithBody "POST" "/stream/up" requestFields requestFraming
  let responsePieces : List ByteArray := ["ab".toUTF8, "cde".toUTF8]
  let expectedResponseBody :=
    responsePieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  let expectedResponseFraming := chunkedFraming responsePieces
  let expectedRequestBytes :=
    requestPieces.foldl (fun total piece => total + piece.size) 0
  let expectedResponseBytes :=
    responsePieces.foldl (fun total piece => total + piece.size) 0
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let _ ← drainPinnedBody request
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 }, body := some (unknownLengthSource responsePieces) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let run ← withStreamingRoute 1 handler client (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure "SH1-STREAM: the streaming route delivers the decoded response body"
        s!"the client failed: {error}"
      ok := false
  | .ok parsed => do
      ok := (← checkEq "SH1-STREAM: the streamed response status is 200" 200 parsed.statusCode) && ok
      ok := (← checkEqBytes
        "SH1-STREAM: the streamed response decodes to the handler's exact payload pieces"
        expectedResponseBody parsed.body) && ok
      ok := (← checkEq "SH1-STREAM: the streamed response carries chunked Transfer-Encoding"
        #["chunked"] (headerValues parsed.headers "Transfer-Encoding")) && ok
      ok := (← checkThat
        "SH1-STREAM: the wire chunked framing delimits the payload pieces and terminal chunk"
        "the wire bytes after the response head are not the exact chunked payload framing"
        (bytesAfterHead parsed.wire == some expectedResponseFraming)) && ok
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := false
          method := some .post
          routeTemplate := some template
          headers := requestFields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post
          routeTemplate := some template
          outcome := .response { code := 200 }
          bytes := { requestBytes := expectedRequestBytes
                     responseBytes := expectedResponseBytes }
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        ("SH1-STREAM: one ServerStart records the chunked request's headers",
         "SH1-STREAM: one ServerComplete counts only decoded request and response payload octets",
         "SH1-STREAM: the observer receives exactly one streamed lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH1-STREAM: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH1-STREAM: the raw request target is absent from the telemetry records"
        ["/stream/up"] rec) && ok
  -- Sink route: streaming plan producer writes pieces through ResponseSink.write.
  let recSink ← Recorder.new
  let clockSink ← DeterministicClock.new [9000, 9042]
  let templateSink : Http.Telemetry.RouteTemplate := { text := "/sink/{id}" }
  let telemetrySink := recSink.telemetry
    (fun head => if head.target == "/sink/up" then some templateSink else none) clockSink.nowMs
  let sinkRequestBody : ByteArray := "wxyz".toUTF8
  let sinkFields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString sinkRequestBody.size)]
  let sinkRequest := requestWithBody "POST" "/sink/up" sinkFields sinkRequestBody
  let sinkPiece1 : ByteArray := "sha".toUTF8
  let sinkPiece2 : ByteArray := "ke".toUTF8
  let sinkPieces : List ByteArray := [sinkPiece1, sinkPiece2]
  let expectedSinkBody :=
    sinkPieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  let expectedSinkFraming := chunkedFraming sinkPieces
  let expectedSinkResponseBytes :=
    sinkPieces.foldl (fun total piece => total + piece.size) 0
  let sinkWrites ← IO.mkRef (#[] : Array Http.Server.ResponseSinkStatus)
  let handlerSink : PinnedResponsePlanHandler Unit := fun () request => do
    let _ ← drainStreamingBody request
    pinnedIO (recSink.events.modify fun xs => xs.push "handler")
    let head : Http.Server.StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
      let status1 ← ResponseSink.write sink sinkPiece1
      let status2 ← ResponseSink.write sink sinkPiece2
      let status3 ← ResponseSink.end sink
      pinnedIO (sinkWrites.modify fun xs => ((xs.push status1).push status2).push status3)
    pure (.streaming head { trailers := #[], produce := producer })
  let clientSink : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client sinkRequest
      readOneOrThrow client
  let runSink ← withSinkRoute 1 handlerSink clientSink (mode := .explicit (some telemetrySink))
  match runSink.clientResult with
  | .error error => do
      reportFailure "SH1-STREAM: the sink streamed response delivers the decoded payload"
        s!"the client failed: {error}"
      ok := false
  | .ok parsed => do
      ok := (← checkEq "SH1-STREAM: the sink streamed response status is 200"
        200 parsed.statusCode) && ok
      ok := (← checkEqBytes
        "SH1-STREAM: the sink streamed response decodes to the producer's exact payload pieces"
        expectedSinkBody parsed.body) && ok
      ok := (← checkEq "SH1-STREAM: the sink streamed response carries chunked Transfer-Encoding"
        #["chunked"] (headerValues parsed.headers "Transfer-Encoding")) && ok
      ok := (← checkThat
        "SH1-STREAM: the sink wire framing excludes the terminal chunk from the payload count"
        "the wire bytes after the sink response head are not the exact chunked payload framing"
        (bytesAfterHead parsed.wire == some expectedSinkFraming)) && ok
      let writes ← sinkWrites.get
      ok := (← checkEq
        "SH1-STREAM: the sink producer's two writes and its end succeed"
        #[ResponseSinkStatus.ok, ResponseSinkStatus.ok, ResponseSinkStatus.ok] writes) && ok
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := false
          method := some .post
          routeTemplate := some templateSink
          headers := sinkFields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post
          routeTemplate := some templateSink
          outcome := .response { code := 200 }
          bytes := { requestBytes := sinkRequestBody.size
                     responseBytes := expectedSinkResponseBytes }
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        ("SH1-STREAM: one ServerStart records the sink request's headers",
         "SH1-STREAM: one ServerComplete counts the sink request and payload pieces only",
         "SH1-STREAM: the observer receives exactly one sink streamed lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] recSink
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH1-STREAM: the sink callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] recSink) && ok
      ok := (← checkTargetsAbsent
        "SH1-STREAM: the raw sink request target is absent from the telemetry records"
        ["/sink/up"] recSink) && ok
  pure ok

/-! ## SH1-LOCAL -/

def localsEqual (a b : LeanIn.Task.Local) : Bool :=
  a.requestId == b.requestId && a.deadline == b.deadline && a.trace == b.trace
    && a.traceContext == b.traceContext

def localForStart (start : ServerStart) : LeanIn.Task.Local :=
  let id := start.requestId
  { requestId := id + 1
    traceContext :=
      { traceIdHi := 0x1000000000000001 + UInt64.ofNat id
        traceIdLo := 0x2000000000000002 + UInt64.ofNat id
        spanId := 0x3000000000000003 + UInt64.ofNat id
        flags := 1
        traceState := s!"vendor=req{id}" } }

def nestedLocal : LeanIn.Task.Local :=
  { requestId := 99
    traceContext :=
      { traceIdHi := 0x0badf00d00000001
        traceIdLo := 0x0badf00d00000002
        spanId := 0x0badf00d00000003
        flags := 1
        traceState := "vendor=nested" } }

structure LocalObservation where
  target : String
  beforeNested : LeanIn.Task.Local
  nested : LeanIn.Task.Local
  afterNested : LeanIn.Task.Local

def runLocal : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [1000, 1042, 2000, 2042]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let observations ← IO.mkRef (#[] : Array LocalObservation)
  let templateOne : Http.Telemetry.RouteTemplate := { text := "/locals/{id}/first" }
  let templateTwo : Http.Telemetry.RouteTemplate := { text := "/locals/{id}/second" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/locals/one" then some templateOne
    else if head.target == "/locals/two" then some templateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let bodyOne : ByteArray := "one".toUTF8
  let bodyTwo : ByteArray := "two".toUTF8
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let before ← LeanIn.Runtime.Pinned.«local»
    let nested ← LeanIn.Runtime.Pinned.withLocal nestedLocal LeanIn.Runtime.Pinned.«local»
    let after ← LeanIn.Runtime.Pinned.«local»
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push
        { target := target, beforeNested := before, nested := nested, afterNested := after }
      rec.events.modify fun xs => xs.push "handler")
    if target == "/locals/one" then
      pure { status := { code := 200 }, body := some (finiteSource bodyOne) }
    else if target == "/locals/two" then
      pure { status := { code := 200 }, body := some (finiteSource bodyTwo) }
    else
      pure { status := { code := 404 } }
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let requestOne := requestWithBody "GET" "/locals/one" fields
  let requestTwo := requestWithBody "GET" "/locals/two" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      let first ← readOneOrThrow client
      LeanIn.Net.Tcp.send client requestTwo
      let second ← readOneOrThrow client
      pure #[first, second]
  let run ← withStreamingRoute 1 handler client (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure "SH1-LOCAL: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let mut ok := true
      match responses[0]?, responses[1]? with
      | some first, some second => do
          ok := (← checkThat
            "SH1-LOCAL: the first keep-alive response is 200 with the first handler body"
            s!"observed status {first.statusCode} and body {describeBytes first.body}"
            (first.statusCode == 200 && first.body == bodyOne)) && ok
          ok := (← checkThat
            "SH1-LOCAL: the second keep-alive response is 200 with the second handler body"
            s!"observed status {second.statusCode} and body {describeBytes second.body}"
            (second.statusCode == 200 && second.body == bodyTwo)) && ok
      | _, _ => do
          reportFailure "SH1-LOCAL: both keep-alive responses arrive"
            "fewer than two responses were read"
          ok := false
      let obsArr ← observations.get
      let supArr ← supplied.get
      let targets := obsArr.map fun observation => observation.target
      ok := (← checkEq "SH1-LOCAL: the handler runs once per keep-alive request in order"
        #["/locals/one", "/locals/two"] targets) && ok
      match obsArr[0]?, obsArr[1]?, supArr[0]?, supArr[1]? with
      | some o0, some o1, some s0, some s1 => do
          ok := (← checkThat
            "SH1-LOCAL: the two supplied locals are distinct and carry non-absent TraceContexts"
            "the supplied locals were equal or absent"
            (!localsEqual s0 s1 && !s0.traceContext.isAbsent && !s1.traceContext.isAbsent)) && ok
          ok := (← checkThat
            "SH1-LOCAL: the first handler observes the first request's supplied TraceContext and request id"
            s!"expected {reprStr s0.traceContext} id {s0.requestId}, observed {reprStr o0.beforeNested.traceContext} id {o0.beforeNested.requestId}"
            (localsEqual o0.beforeNested s0 &&
              o0.beforeNested.traceContext == s0.traceContext)) && ok
          ok := (← checkThat
            "SH1-LOCAL: the second handler observes the second request's distinct TraceContext and request id"
            s!"expected {reprStr s1.traceContext} id {s1.requestId}, observed {reprStr o1.beforeNested.traceContext} id {o1.beforeNested.requestId}"
            (localsEqual o1.beforeNested s1 &&
              o1.beforeNested.traceContext == s1.traceContext &&
              o1.beforeNested.traceContext != o0.beforeNested.traceContext)) && ok
          ok := (← checkThat
            "SH1-LOCAL: a nested Pinned.withLocal computation observes its own lexical local"
            "the nested computation did not observe the nested local"
            (localsEqual o0.nested nestedLocal && localsEqual o1.nested nestedLocal)) && ok
          ok := (← checkThat
            "SH1-LOCAL: the request local is restored after the nested Pinned.withLocal scope"
            "the local after the nested scope did not equal the request local"
            (localsEqual o0.afterNested o0.beforeNested &&
              localsEqual o1.afterNested o1.beforeNested)) && ok
      | _, _, _, _ => do
          reportFailure "SH1-LOCAL: the handler and localContext observations are recorded"
            s!"observed {obsArr.size} handler observations and {supArr.size} supplied locals"
          ok := false
      let localStartOne : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some templateOne, headers := fields.toArray }
      let localStartTwo : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .get,
          routeTemplate := some templateTwo, headers := fields.toArray }
      let localLifecycleOne : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateOne,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyOne.size },
          durationMs := some 42 }
      let localLifecycleTwo : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateTwo,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyTwo.size },
          durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[localStartOne, localStartTwo]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[localLifecycleOne, localLifecycleTwo]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := localStartOne, lifecycle := localLifecycleOne },
           { start := localStartTwo, lifecycle := localLifecycleTwo } ]
      let recOk ← checkTelemetryRecords
        ("SH1-LOCAL: the two ServerStart records pair each request with its route template",
         "SH1-LOCAL: the two ServerComplete records pair each request with its own lifecycle",
         "SH1-LOCAL: the observer receives exactly two matching lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH1-LOCAL: both keep-alive requests run start, handler, complete, and one observer call in order"
        #["onStart", "handler", "onComplete", "observer.onServerComplete",
          "onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH1-LOCAL: the raw request targets are absent from the telemetry records"
        ["/locals/one", "/locals/two"] rec) && ok
      pure ok

/-! ## SH1-INERT -/

def inertLimits : RequestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 }

structure InertObservation where
  target : String
  taskLocal : LeanIn.Task.Local

structure InertStreamingResult where
  normalFirst : ParsedResponse
  normalSecond : ParsedResponse
  refusal400 : ParsedResponse
  refusal501 : ParsedResponse
  refusal413 : ParsedResponse
  refusal431 : ParsedResponse
  streamed : ParsedResponse

structure InertSinkResult where
  malformed : ParsedResponse
  malformedClosed : Bool

def inertNormalOne : ByteArray := requestWithBody "GET" "/ok" [("Host", "127.0.0.1")]
def inertNormalTwo : ByteArray := requestWithBody "GET" "/ok2" [("Host", "127.0.0.1")]

def inertRefusal400 : ByteArray :=
  "POST /bad400 HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n".toUTF8

def inertRefusal501 : ByteArray :=
  "POST /bad501 HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: gzip, chunked\r\n\r\n".toUTF8

def inertRefusal413 : ByteArray :=
  requestWithBody "POST" "/bad413"
    [("Host", "127.0.0.1"), ("Content-Length", "5")] "12345".toUTF8

def inertRefusal431 : ByteArray :=
  "GET /bad431 HTTP/1.1\r\nHost: 127.0.0.1\r\nX-A: 1\r\nX-B: 2\r\nX-C: 3\r\n\r\n".toUTF8

def inertStreamRequest : ByteArray :=
  requestWithBody "POST" "/stream/up"
    [("Host", "127.0.0.1"), ("Transfer-Encoding", "chunked")]
    (chunkedFraming ["abcd".toUTF8])

def inertResponseBody : ByteArray := "hello".toUTF8

def inertResponsePieces : List ByteArray := ["ab".toUTF8, "cde".toUTF8]

def inertResponseBodyJoined : ByteArray :=
  inertResponsePieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

def inertStreamingHandler (observations : IO.Ref (Array InertObservation)) :
    PinnedStreamingHandler Unit :=
  fun () request => do
    let ctxLocal ← LeanIn.Runtime.Pinned.«local»
    let _ ← drainPinnedBody request
    let target := request.head.target
    pinnedIO (observations.modify fun xs => xs.push { target := target, taskLocal := ctxLocal })
    if target == "/stream/up" then
      pure { status := { code := 200 }, body := some (unknownLengthSource inertResponsePieces) }
    else
      pure { status := { code := 200 }, body := some (finiteSource inertResponseBody) }

def inertStreamingClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error InertStreamingResult := do
  let normalPair ← withClient port fun client => do
    LeanIn.Net.Tcp.send client inertNormalOne
    let first ← readOneOrThrow client
    LeanIn.Net.Tcp.send client inertNormalTwo
    let second ← readOneOrThrow client
    pure (first, second)
  let refusal400 ← exchangeOne port inertRefusal400
  let refusal501 ← exchangeOne port inertRefusal501
  let refusal413 ← exchangeOne port inertRefusal413
  let refusal431 ← exchangeOne port inertRefusal431
  let streamed ← exchangeOne port inertStreamRequest
  pure
    { normalFirst := normalPair.1
      normalSecond := normalPair.2
      refusal400 := refusal400
      refusal501 := refusal501
      refusal413 := refusal413
      refusal431 := refusal431
      streamed := streamed }

def inertSinkHandler (handlerCalls : IO.Ref Nat) : PinnedResponsePlanHandler Unit :=
  fun () _ => do
    pinnedIO (handlerCalls.modify fun n => n + 1)
    pure (.finite { status := { code := 200 }, body := some (finiteSource inertResponseBody) })

def inertSinkClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error InertSinkResult :=
  withClient port fun client => do
    LeanIn.Net.Tcp.send client malformedRequest
    let malformed ← readOneOrThrow client
    let closed ← confirmClosed client
    pure { malformed := malformed, malformedClosed := closed }

def checkInertMode (modeLabel : String) (streamRun : GroupRun InertStreamingResult)
    (sinkRun : GroupRun InertSinkResult) (observations : Array InertObservation)
    (sinkHandlerCalls : Nat) : IO (Option (InertStreamingResult × InertSinkResult) × Bool) := do
  match streamRun.clientResult, sinkRun.clientResult with
  | .error error, _ => do
      reportFailure s!"{modeLabel}: the inert streaming exchanges complete"
        s!"the client failed: {error}"
      pure (none, false)
  | _, .error error => do
      reportFailure s!"{modeLabel}: the inert sink malformed exchange completes"
        s!"the client failed: {error}"
      pure (none, false)
  | .ok streamed, .ok sink => do
      let mut ok := true
      let normalClosedOk (response : ParsedResponse) : Bool :=
        response.statusCode == 200 && response.body == inertResponseBody &&
        headerValues response.headers "Connection" == #[] &&
        headerValues response.headers "Content-Length" == #[toString inertResponseBody.size]
      ok := (← checkThat
        s!"{modeLabel}: the keep-alive normal response keeps its 200 exact-body baseline"
        s!"status {streamed.normalFirst.statusCode}, body {describeBytes streamed.normalFirst.body}, headers {reprStr streamed.normalFirst.headers}"
        (normalClosedOk streamed.normalFirst)) && ok
      ok := (← checkThat
        s!"{modeLabel}: the second keep-alive request on the same connection is served from the handler"
        s!"status {streamed.normalSecond.statusCode}, body {describeBytes streamed.normalSecond.body}, headers {reprStr streamed.normalSecond.headers}"
        (normalClosedOk streamed.normalSecond)) && ok
      let refusalOk (response : ParsedResponse) (code : Nat) : Bool :=
        response.statusCode == code && response.body.isEmpty &&
        headerValues response.headers "Connection" == #["close"]
      ok := (← checkThat s!"{modeLabel}: the framed 400 refusal keeps its close and zero-body baseline"
        s!"status {streamed.refusal400.statusCode}, body {describeBytes streamed.refusal400.body}, headers {reprStr streamed.refusal400.headers}"
        (refusalOk streamed.refusal400 400)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 501 refusal keeps its close and zero-body baseline"
        s!"status {streamed.refusal501.statusCode}, body {describeBytes streamed.refusal501.body}, headers {reprStr streamed.refusal501.headers}"
        (refusalOk streamed.refusal501 501)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 413 refusal keeps its close and zero-body baseline"
        s!"status {streamed.refusal413.statusCode}, body {describeBytes streamed.refusal413.body}, headers {reprStr streamed.refusal413.headers}"
        (refusalOk streamed.refusal413 413)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 431 refusal keeps its close and zero-body baseline"
        s!"status {streamed.refusal431.statusCode}, body {describeBytes streamed.refusal431.body}, headers {reprStr streamed.refusal431.headers}"
        (refusalOk streamed.refusal431 431)) && ok
      let expectedFraming := chunkedFraming inertResponsePieces
      let streamedOk (response : ParsedResponse) : Bool :=
        response.statusCode == 200 && response.body == inertResponseBodyJoined &&
        headerValues response.headers "Transfer-Encoding" == #["chunked"] &&
        headerValues response.headers "Connection" == #[] &&
        bytesAfterHead response.wire == some expectedFraming
      ok := (← checkThat
        s!"{modeLabel}: the streamed chunked response keeps its exact decoded body and framing baseline"
        s!"status {streamed.streamed.statusCode}, body {describeBytes streamed.streamed.body}, headers {reprStr streamed.streamed.headers}"
        (streamedOk streamed.streamed)) && ok
      let malformedOk := sink.malformed.statusCode == 400 && sink.malformed.body.isEmpty &&
        headerValues sink.malformed.headers "Connection" == #["close"] && sink.malformedClosed
      ok := (← checkThat
        s!"{modeLabel}: the malformed head receives the fixed close 400 with no body and closes"
        s!"status {sink.malformed.statusCode}, body {describeBytes sink.malformed.body}, headers {reprStr sink.malformed.headers}, closed {sink.malformedClosed}"
        malformedOk) && ok
      let targets := observations.map fun observation => observation.target
      ok := (← checkEq
        s!"{modeLabel}: the handler runs for the two normal requests and the streamed request in order"
        #["/ok", "/ok2", "/stream/up"] targets) && ok
      let defaultLocalOk (observation : InertObservation) : Bool :=
        observation.taskLocal.requestId == 0 && observation.taskLocal.traceContext.isAbsent &&
        observation.taskLocal.deadline == none && observation.taskLocal.trace == ""
      let describeLocals := String.intercalate ", "
        (observations.toList.map fun observation =>
          s!"id={observation.taskLocal.requestId} trace={reprStr observation.taskLocal.traceContext}")
      ok := (← checkThat
        s!"{modeLabel}: every handler observes the default Task.Local with absent TraceContext and request id 0"
        s!"observed locals [{describeLocals}]"
        (observations.all defaultLocalOk)) && ok
      ok := (← checkEq
        s!"{modeLabel}: the malformed-head refusal invokes no sink handler" 0 sinkHandlerCalls) && ok
      pure (some (streamed, sink), ok)

def runInert : IO Bool := do
  let mut ok := true
  let obsOmitted ← IO.mkRef (#[] : Array InertObservation)
  let callsOmitted ← IO.mkRef 0
  let streamOmitted ← withStreamingRoute 6 (inertStreamingHandler obsOmitted)
    inertStreamingClient (requestLimits := inertLimits) (mode := .omitted)
  let sinkOmitted ← withSinkRoute 1 (inertSinkHandler callsOmitted)
    inertSinkClient (mode := .omitted)
  let obsOmittedArr ← obsOmitted.get
  let callsOmittedVal ← callsOmitted.get
  let omittedCheck ← checkInertMode "SH1-INERT(omitted)" streamOmitted sinkOmitted
    obsOmittedArr callsOmittedVal
  ok := omittedCheck.2 && ok
  let obsNone ← IO.mkRef (#[] : Array InertObservation)
  let callsNone ← IO.mkRef 0
  let streamNone ← withStreamingRoute 6 (inertStreamingHandler obsNone)
    inertStreamingClient (requestLimits := inertLimits) (mode := .explicit none)
  let sinkNone ← withSinkRoute 1 (inertSinkHandler callsNone)
    inertSinkClient (mode := .explicit none)
  let obsNoneArr ← obsNone.get
  let callsNoneVal ← callsNone.get
  let noneCheck ← checkInertMode "SH1-INERT(explicit none)" streamNone sinkNone
    obsNoneArr callsNoneVal
  ok := noneCheck.2 && ok
  match omittedCheck.1, noneCheck.1 with
  | some (omittedStream, omittedSink), some (noneStream, noneSink) => do
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the normal exchanges"
        "the normal response wire bytes differ between omitted and explicit none"
        (omittedStream.normalFirst.wire == noneStream.normalFirst.wire &&
          omittedStream.normalSecond.wire == noneStream.normalSecond.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the 400 refusal"
        "the 400 refusal wire bytes differ between omitted and explicit none"
        (omittedStream.refusal400.wire == noneStream.refusal400.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the 501 refusal"
        "the 501 refusal wire bytes differ between omitted and explicit none"
        (omittedStream.refusal501.wire == noneStream.refusal501.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the 413 refusal"
        "the 413 refusal wire bytes differ between omitted and explicit none"
        (omittedStream.refusal413.wire == noneStream.refusal413.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the 431 refusal"
        "the 431 refusal wire bytes differ between omitted and explicit none"
        (omittedStream.refusal431.wire == noneStream.refusal431.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the streamed response"
        "the streamed response wire bytes differ between omitted and explicit none"
        (omittedStream.streamed.wire == noneStream.streamed.wire)) && ok
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical wire bytes for the malformed-head 400"
        "the malformed-head 400 wire bytes differ between omitted and explicit none"
        (omittedSink.malformed.wire == noneSink.malformed.wire)) && ok
      let sameObservations : Bool :=
        obsOmittedArr.size == obsNoneArr.size &&
        (List.range obsOmittedArr.size).all fun index =>
          match obsOmittedArr[index]?, obsNoneArr[index]? with
          | some left, some right =>
              left.target == right.target && localsEqual left.taskLocal right.taskLocal
          | _, _ => false
      ok := (← checkThat
        "SH1-INERT: omitted and explicit none produce identical handler observations"
        "the handler observations differ between omitted and explicit none"
        sameObservations) && ok
  | _, _ => do
      reportFailure
        "SH1-INERT: omitted and explicit none produce identical wire bytes and handler observations"
        "at least one inert mode did not complete its exchanges"
      ok := false
  pure ok

/-! ## Slice 2 — buffered route telemetry scenarios -/

inductive BufferedRouteKind where
  | single
  | group
  | queued

def exchangeOutcome (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome :=
  withClient port fun client => do
    LeanIn.Net.Tcp.send client request
    readOneResponse client

partial def drainBufferedBodyAsync (reader : Http.BodyReader)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let read : Http.BodyRead ← monadLift reader.next
  match read with
  | .piece piece => drainBufferedBodyAsync reader (acc ++ piece)
  | .end => pure acc
  | .error detail => throw (.userError detail)

def withSingleBufferedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let sharedHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
      fun _ request => handler () request
    let clientTask ← IO.asTask (do
        match ← Announce.wait announce with
        | .error error => throw error
        | .ok address => do
            let port := portOfAddress address
            LeanIn.Runtime.withCarrierLoop fun clientLoop => do
              let result : Except IO.Error α ← try
                  LeanIn.Runtime.runOn clientLoop clientExecutor (client port)
                catch error => pure (.error error)
              match result with
              | .ok value => do
                  clientExecutor.stop
                  pure value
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
                        catch _ => pure (.error (.userError "retire probe failed"))
                      pure ()
                  try
                    let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
                    pure ()
                  catch _ => pure ()
                  clientExecutor.stop
                  throw error)
      _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        match mode with
        | .omitted =>
            HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0)
              (some connections) (fun address _ => Announce.publish announce address)
              sharedHandler requestLimits (fun _ : IO.Error => pure ())
        | .explicit telemetry? =>
            HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0)
              (some connections) (fun address _ => Announce.publish announce address)
              sharedHandler requestLimits (fun _ : IO.Error => pure ())
              (telemetry? := telemetry?)
      catch error => pure (.error error)
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let outcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    pure { clientResult := outcome, routeOutcome := served }

def withBufferedGroupRoute {α : Type} (kind : BufferedRouteKind) (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match kind, mode with
          | .single, _ => throw (.userError "buffered group route kind is not single")
          | .group, .omitted =>
              HttpServerLeanin.serveH1CarrierGroupPinnedBuffered executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (onBodyFailure := fun _ : IO.Error => pure ())
          | .group, .explicit telemetry? =>
              HttpServerLeanin.serveH1CarrierGroupPinnedBuffered executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (onBodyFailure := fun _ : IO.Error => pure ())
                (telemetry? := telemetry?)
          | .queued, .omitted =>
              HttpServerLeanin.serveH1CarrierGroupQueuedBuffered executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (onBodyFailure := fun _ : IO.Error => pure ())
          | .queued, .explicit telemetry? =>
              HttpServerLeanin.serveH1CarrierGroupQueuedBuffered executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (onBodyFailure := fun _ : IO.Error => pure ())
                (telemetry? := telemetry?)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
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
          try executor.stop catch _ => pure ()
          let served : Except IO.Error (Except IO.Error Unit) ← match ← IO.wait server with
            | .ok outcome => pure (.ok outcome)
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          let routeOutcome : Except IO.Error Unit :=
            match served with
            | .ok outcome => outcome
            | .error error => .error error
          pure { clientResult := .error error, routeOutcome := routeOutcome }
      | .ok value => do
          let served : Except IO.Error (Except IO.Error Unit) ← match ← IO.wait server with
            | .ok outcome => pure (.ok outcome)
            | .error error => pure (.error error)
          try executor.stop catch _ => pure ()
          LeanIn.Runtime.Io.stop
          let routeOutcome : Except IO.Error Unit :=
            match served with
            | .ok outcome => outcome
            | .error error => .error error
          pure { clientResult := .ok value, routeOutcome := routeOutcome }

def withBufferedRoute {α : Type} (kind : BufferedRouteKind) (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) :=
  match kind with
  | .single =>
      withSingleBufferedRoute connections handler client requestLimits mode
  | .group | .queued =>
      withBufferedGroupRoute kind connections handler client requestLimits mode

structure BufferedNormalObservation where
  target : String
  bodyBytes : ByteArray

def runSh2NormalKind (kind : BufferedRouteKind) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [11000, 11042]
  let template : Http.Telemetry.RouteTemplate := { text := "/buffered/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/buffered/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let requestBody : ByteArray := "abcdef".toUTF8
  let responseBody : ByteArray := "replied".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/buffered/123" fields requestBody
  let handlerObs ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let bodyBytes ← drainBufferedBodyAsync request.body
    let target := request.head.target
    let recordHandler : IO Unit := do
      handlerObs.modify fun xs => xs.push { target := target, bodyBytes := bodyBytes }
      rec.events.modify fun xs => xs.push "handler"
    monadLift recordHandler
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let run ← withBufferedRoute kind 1 handler client (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq s!"{labelPrefix}: the wire response status is 200"
        200 parsed.statusCode) && ok
      ok := (← checkEqBytes
        s!"{labelPrefix}: the wire response body is the handler's exact seven octets"
        responseBody parsed.body) && ok
      ok := (← checkThat
        s!"{labelPrefix}: the buffered wire body carries the exact finite body"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      let starts ← rec.starts.get
      let completes ← rec.completes.get
      let lifecycles ← rec.lifecycles.get
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := false
          method := some .post
          routeTemplate := some template
          headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post
          routeTemplate := some template
          outcome := .response { code := 200 }
          bytes := { requestBytes := requestBody.size, responseBytes := responseBody.size }
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: one ServerStart records the parsed request and its headers",
         s!"{labelPrefix}: one ServerComplete pairs the start with the exact lifecycle",
         s!"{labelPrefix}: the observer receives exactly one matching lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{labelPrefix}: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      let obsArr ← handlerObs.get
      match obsArr[0]? with
      | some observation => do
          ok := (← checkEqBytes
            s!"{labelPrefix}: the buffered handler reads the request's exact six body octets"
            requestBody observation.bodyBytes) && ok
      | none => do
          reportFailure
            s!"{labelPrefix}: the buffered handler reads the request's exact six body octets"
            "the handler recorded no observation"
          ok := false
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw request target is absent from the telemetry records"
        ["/buffered/123"] rec) && ok
      pure ok

def runSh2Normal : IO Bool := do
  let single ← runSh2NormalKind .single "SH2-NORMAL(serveH1SinglePinnedBuffered)"
  let group ← runSh2NormalKind .group "SH2-NORMAL(serveH1CarrierGroupPinnedBuffered)"
  let queued ← runSh2NormalKind .queued "SH2-NORMAL(serveH1CarrierGroupQueuedBuffered)"
  pure (single && group && queued)

def checkRefusalResponse (label : String) (outcome : ReadOutcome)
    (expectedStatus : Nat) : IO Bool :=
  match outcome with
  | .complete response =>
      let statusOk := response.statusCode == expectedStatus
      let closeOk := headerValues response.headers "Connection" == #["close"]
      let bodyOk := response.body.isEmpty
      checkThat label
        s!"status {response.statusCode}, body {describeBytes response.body}, headers {reprStr response.headers}"
        (statusOk && closeOk && bodyOk)
  | .closed received detail => do
      reportFailure label s!"connection closed with {received} bytes: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

def checkClosedEmpty (label : String) (outcome : ReadOutcome) : IO Bool :=
  match outcome with
  | .closed received _ => checkEq label 0 received
  | .complete response => do
      reportFailure label s!"an unexpected response with status {response.statusCode} arrived"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

def sh2MalformedRequest : ByteArray :=
  "GET /refuse/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def sh2HeadLimitFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]

def sh2HeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/refuse/head-limit" sh2HeadLimitFields

def sh2DupFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Content-Length", "0"), ("Content-Length", "1")]

def sh2DupRequest : ByteArray :=
  requestWithBody "POST" "/refuse/dup" sh2DupFields

def sh2TeFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Transfer-Encoding", "gzip, chunked")]

def sh2TeRequest : ByteArray :=
  requestWithBody "POST" "/refuse/te" sh2TeFields

def sh2FixedBody : ByteArray := "12345".toUTF8

def sh2FixedFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Content-Length", toString sh2FixedBody.size)]

def sh2FixedRequest : ByteArray :=
  requestWithBody "POST" "/refuse/fixed" sh2FixedFields sh2FixedBody

def sh2ChunkPieces : List ByteArray := ["abcdef".toUTF8]

def sh2ChunkFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Transfer-Encoding", "chunked")]

def sh2ChunkRequest : ByteArray :=
  requestWithBody "POST" "/refuse/chunk" sh2ChunkFields (chunkedFraming sh2ChunkPieces)

def sh2TrailerFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Transfer-Encoding", "chunked")]

def sh2TrailerBody : ByteArray :=
  "0\r\nX-T1: 1\r\nX-T2: 2\r\nX-T3: 3\r\nX-T4: 4\r\n\r\n".toUTF8

def sh2TrailerRequest : ByteArray :=
  requestWithBody "POST" "/refuse/trailer" sh2TrailerFields sh2TrailerBody

def sh2RefusalFields : List (String × String) :=
  [("Host", "127.0.0.1")]

def sh2RefusalClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array ReadOutcome) := do
  let r0 ← exchangeOutcome port sh2MalformedRequest
  let r1 ← exchangeOutcome port sh2HeadLimitRequest
  let r2 ← exchangeOutcome port sh2DupRequest
  let r3 ← exchangeOutcome port sh2TeRequest
  let r4 ← exchangeOutcome port sh2FixedRequest
  let r5 ← exchangeOutcome port sh2ChunkRequest
  let r6 ← exchangeOutcome port sh2TrailerRequest
  pure #[r0, r1, r2, r3, r4, r5, r6]

def runSh2RefuseKind (kind : BufferedRouteKind) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new
    [11000, 11042, 11100, 11142, 11200, 11242, 11300, 11342,
     11400, 11442, 11500, 11542, 11600, 11642]
  let templateDup : Http.Telemetry.RouteTemplate := { text := "/refused/{k}/dup" }
  let templateTe : Http.Telemetry.RouteTemplate := { text := "/refused/{k}/te" }
  let templateFixed : Http.Telemetry.RouteTemplate := { text := "/refused/{k}/fixed" }
  let templateChunk : Http.Telemetry.RouteTemplate := { text := "/refused/{k}/chunk" }
  let templateTrailer : Http.Telemetry.RouteTemplate := { text := "/refused/{k}/trailer" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/refuse/dup" then some templateDup
    else if head.target == "/refuse/te" then some templateTe
    else if head.target == "/refuse/fixed" then some templateFixed
    else if head.target == "/refuse/chunk" then some templateChunk
    else if head.target == "/refuse/trailer" then some templateTrailer
    else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let handlerCalls ← IO.mkRef 0
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () _ => do
    monadLift (handlerCalls.modify fun n => n + 1 : IO Unit)
    pure { status := { code := 200 } }
  let run ← withBufferedRoute kind 7 handler sh2RefusalClient
    (requestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 })
    (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the refusal exchanges produce their wire outcomes"
        s!"the client failed: {error}"
      pure false
  | .ok outcomes => do
      let mut ok := true
      match outcomes[0]?, outcomes[1]?, outcomes[2]?, outcomes[3]?, outcomes[4]?,
          outcomes[5]?, outcomes[6]? with
      | some r0, some r1, some r2, some r3, some r4, some r5, some r6 => do
          ok := (← checkClosedEmpty
            s!"{labelPrefix}: the malformed head closes with no response bytes" r0) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the head over maxHeaderFields receives the existing 431 close"
            r1 431) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the duplicate Content-Length fields receive the existing 400 close"
            r2 400) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the unsupported final transfer coding receives the existing 501 close"
            r3 501) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the fixed body over maxBodyBytes receives the existing 413 close"
            r4 413) && ok
          ok := (← checkClosedEmpty
            s!"{labelPrefix}: the chunked body over maxBodyBytes closes with no numeric response"
            r5) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the trailer section over maxHeaderFields receives the existing 431 close"
            r6 431) && ok
      | _, _, _, _, _, _, _ => do
          reportFailure s!"{labelPrefix}: the seven refusal exchanges arrive"
            s!"observed {outcomes.size} outcomes"
          ok := false
      let start0 : ServerStart :=
        { requestId := 0, parseRefusal := true, method := none, routeTemplate := none, headers := #[] }
      let start1 : ServerStart :=
        { requestId := 1, parseRefusal := true, method := none, routeTemplate := none, headers := #[] }
      let start2 : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .post,
          routeTemplate := some templateDup, headers := sh2DupFields.toArray }
      let start3 : ServerStart :=
        { requestId := 3, parseRefusal := false, method := some .post,
          routeTemplate := some templateTe, headers := sh2TeFields.toArray }
      let start4 : ServerStart :=
        { requestId := 4, parseRefusal := false, method := some .post,
          routeTemplate := some templateFixed, headers := sh2FixedFields.toArray }
      let start5 : ServerStart :=
        { requestId := 5, parseRefusal := false, method := some .post,
          routeTemplate := some templateChunk, headers := sh2ChunkFields.toArray }
      let start6 : ServerStart :=
        { requestId := 6, parseRefusal := false, method := some .post,
          routeTemplate := some templateTrailer, headers := sh2TrailerFields.toArray }
      let lifecycle0 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .failure .parse,
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle1 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle2 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateDup,
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle3 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateTe,
          outcome := .response { code := 501 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle4 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateFixed,
          outcome := .response { code := 413 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle5 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateChunk,
          outcome := .failure .bodyTooLarge,
          bytes := { requestBytes := 4, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle6 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateTrailer,
          outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedStarts : Array ServerStart :=
        #[start0, start1, start2, start3, start4, start5, start6]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[lifecycle0, lifecycle1, lifecycle2, lifecycle3, lifecycle4, lifecycle5, lifecycle6]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := start0, lifecycle := lifecycle0 },
           { start := start1, lifecycle := lifecycle1 },
           { start := start2, lifecycle := lifecycle2 },
           { start := start3, lifecycle := lifecycle3 },
           { start := start4, lifecycle := lifecycle4 },
           { start := start5, lifecycle := lifecycle5 },
           { start := start6, lifecycle := lifecycle6 } ]
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: the seven ServerStart records capture the parsed and parse-refusal rows",
         s!"{labelPrefix}: the seven ServerComplete records pair each start with its lifecycle",
         s!"{labelPrefix}: the observer receives exactly the seven refusal lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      let triple := #["onStart", "onComplete", "observer.onServerComplete"]
      let expectedEvents := (List.range 7).foldl (fun acc _ => acc ++ triple) (#[] : Array String)
      ok := (← checkEventSequence
        s!"{labelPrefix}: the refusal callbacks run start, complete, and one observer call per request"
        expectedEvents rec) && ok
      let calls ← handlerCalls.get
      ok := (← checkEq
        s!"{labelPrefix}: the handler is never invoked for any buffered refusal" 0 calls) && ok
      let lifecycles ← rec.lifecycles.get
      match lifecycles[5]?, lifecycles[6]? with
      | some chunkLc, some trailerLc => do
          ok := (← checkEq
            s!"{labelPrefix}: the chunked body cap counts only admitted request octets"
            4 chunkLc.bytes.requestBytes) && ok
          ok := (← checkEq
            s!"{labelPrefix}: the trailer-limit refusal counts zero request body octets"
            0 trailerLc.bytes.requestBytes) && ok
      | _, _ => do
          reportFailure s!"{labelPrefix}: the chunk-cap and trailer-limit lifecycles are recorded"
            "fewer than seven lifecycles were recorded"
          ok := false
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw refusal targets and bytes are absent from the telemetry records"
        ["/refuse/malformed", "HTTP/1.x", "/refuse/head-limit", "/refuse/dup",
         "/refuse/te", "/refuse/fixed", "/refuse/chunk", "/refuse/trailer"] rec) && ok
      pure ok

def runSh2Refuse : IO Bool := do
  let single ← runSh2RefuseKind .single "SH2-REFUSE(serveH1SinglePinnedBuffered)"
  let group ← runSh2RefuseKind .group "SH2-REFUSE(serveH1CarrierGroupPinnedBuffered)"
  pure (single && group)

structure BufferedLocalObservation where
  target : String
  observed : LeanIn.Task.Local

def runSh2LocalKind (kind : BufferedRouteKind) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [11000, 11042, 11100, 11142]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let observations ← IO.mkRef (#[] : Array BufferedLocalObservation)
  let templateOne : Http.Telemetry.RouteTemplate := { text := "/local/{id}/first" }
  let templateTwo : Http.Telemetry.RouteTemplate := { text := "/local/{id}/second" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/loc/first" then some templateOne
    else if head.target == "/loc/second" then some templateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let bodyOne : ByteArray := "one".toUTF8
  let bodyTwo : ByteArray := "two".toUTF8
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let target := request.head.target
    let recordHandler : IO Unit := do
      observations.modify fun xs => xs.push { target := target, observed := ctxLocal }
      rec.events.modify fun xs => xs.push "handler"
    monadLift recordHandler
    if target == "/loc/first" then
      pure { status := { code := 200 }, body := some (finiteSource bodyOne) }
    else if target == "/loc/second" then
      pure { status := { code := 200 }, body := some (finiteSource bodyTwo) }
    else
      pure { status := { code := 404 } }
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let requestOne := requestWithBody "GET" "/loc/first" fields
  let requestTwo := requestWithBody "GET" "/loc/second" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      let first ← readOneOrThrow client
      LeanIn.Net.Tcp.send client requestTwo
      let second ← readOneOrThrow client
      pure #[first, second]
  let run ← withBufferedRoute kind 1 handler client (mode := .explicit (some telemetry))
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let mut ok := true
      match responses[0]?, responses[1]? with
      | some first, some second => do
          ok := (← checkThat
            s!"{labelPrefix}: the first keep-alive response is 200 with the first handler body"
            s!"observed status {first.statusCode} and body {describeBytes first.body}"
            (first.statusCode == 200 && first.body == bodyOne)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the second keep-alive response is 200 with the second handler body"
            s!"observed status {second.statusCode} and body {describeBytes second.body}"
            (second.statusCode == 200 && second.body == bodyTwo)) && ok
      | _, _ => do
          reportFailure s!"{labelPrefix}: both keep-alive responses arrive"
            "fewer than two responses were read"
          ok := false
      let obsArr ← observations.get
      let supArr ← supplied.get
      let targets := obsArr.map fun observation => observation.target
      ok := (← checkEq
        s!"{labelPrefix}: the handler runs once per keep-alive request in order"
        #["/loc/first", "/loc/second"] targets) && ok
      match obsArr[0]?, obsArr[1]?, supArr[0]?, supArr[1]? with
      | some o0, some o1, some s0, some s1 => do
          ok := (← checkThat
            s!"{labelPrefix}: the two supplied locals are distinct and carry non-absent TraceContexts"
            "the supplied locals were equal or absent"
            (!localsEqual s0 s1 && !s0.traceContext.isAbsent && !s1.traceContext.isAbsent)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the first handler observes the first request's supplied TraceContext and request id"
            s!"expected {reprStr s0.traceContext} id {s0.requestId}, observed {reprStr o0.observed.traceContext} id {o0.observed.requestId}"
            (localsEqual o0.observed s0 &&
              o0.observed.traceContext == s0.traceContext)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the second handler observes the second request's distinct TraceContext and request id"
            s!"expected {reprStr s1.traceContext} id {s1.requestId}, observed {reprStr o1.observed.traceContext} id {o1.observed.requestId}"
            (localsEqual o1.observed s1 &&
              o1.observed.traceContext == s1.traceContext &&
              o1.observed.traceContext != o0.observed.traceContext)) && ok
      | _, _, _, _ => do
          reportFailure s!"{labelPrefix}: the handler and localContext observations are recorded"
            s!"observed {obsArr.size} handler observations and {supArr.size} supplied locals"
          ok := false
      let localStartOne : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some templateOne, headers := fields.toArray }
      let localStartTwo : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .get,
          routeTemplate := some templateTwo, headers := fields.toArray }
      let localLifecycleOne : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateOne,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyOne.size },
          durationMs := some 42 }
      let localLifecycleTwo : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateTwo,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyTwo.size },
          durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[localStartOne, localStartTwo]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[localLifecycleOne, localLifecycleTwo]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := localStartOne, lifecycle := localLifecycleOne },
           { start := localStartTwo, lifecycle := localLifecycleTwo } ]
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: the two ServerStart records pair each request with its route template",
         s!"{labelPrefix}: the two ServerComplete records pair each request with its own lifecycle",
         s!"{labelPrefix}: the observer receives exactly two matching lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{labelPrefix}: both keep-alive requests run start, handler, complete, and one observer call in order"
        #["onStart", "handler", "onComplete", "observer.onServerComplete",
          "onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw request targets are absent from the telemetry records"
        ["/loc/first", "/loc/second"] rec) && ok
      pure ok

def runSh2Local : IO Bool := do
  let single ← runSh2LocalKind .single "SH2-LOCAL(serveH1SinglePinnedBuffered)"
  let group ← runSh2LocalKind .group "SH2-LOCAL(serveH1CarrierGroupPinnedBuffered)"
  pure (single && group)

structure InertBufferedObservation where
  target : String
  taskLocal : LeanIn.Task.Local
  bodyBytes : ByteArray

structure InertBufferedResult where
  normalFirst : ParsedResponse
  normalSecond : ParsedResponse
  malformedWire : ByteArray
  refusal400 : ParsedResponse
  refusal501 : ParsedResponse
  refusal413 : ParsedResponse
  refusal431 : ParsedResponse
  bodyPost : ParsedResponse

def sh2InertLimits : RequestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 }

def sh2InertHelloBody : ByteArray := "hello".toUTF8
def sh2InertPayloadBody : ByteArray := "payload".toUTF8
def sh2InertPostBody : ByteArray := "data".toUTF8

def sh2InertNormalOne : ByteArray :=
  requestWithBody "GET" "/inert/ok" [("Host", "127.0.0.1")]

def sh2InertNormalTwo : ByteArray :=
  requestWithBody "GET" "/inert/ok2" [("Host", "127.0.0.1")]

def sh2InertMalformedRequest : ByteArray :=
  "GET /inert/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def sh2InertRefusal400 : ByteArray :=
  requestWithBody "POST" "/inert/400"
    [("Host", "127.0.0.1"), ("Content-Length", "0"), ("Content-Length", "1")]

def sh2InertRefusal501 : ByteArray :=
  requestWithBody "POST" "/inert/501"
    [("Host", "127.0.0.1"), ("Transfer-Encoding", "gzip, chunked")]

def sh2InertRefusal413 : ByteArray :=
  requestWithBody "POST" "/inert/413"
    [("Host", "127.0.0.1"), ("Content-Length", "5")] "12345".toUTF8

def sh2InertRefusal431 : ByteArray :=
  requestWithBody "GET" "/inert/431"
    [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]

def sh2InertBodyPost : ByteArray :=
  requestWithBody "POST" "/inert/body"
    [("Host", "127.0.0.1"), ("Content-Length", toString sh2InertPostBody.size)]
    sh2InertPostBody

def sh2InertHandler (observations : IO.Ref (Array InertBufferedObservation)) :
    HttpServerLeanin.BufferedHandler Unit :=
  fun () request => do
    let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let bodyBytes ← drainBufferedBodyAsync request.body
    let target := request.head.target
    let recordObservation : IO Unit :=
      observations.modify fun xs => xs.push
        { target := target, taskLocal := ctxLocal, bodyBytes := bodyBytes }
    monadLift recordObservation
    if target == "/inert/body" then
      pure { status := { code := 200 }, body := some (finiteSource sh2InertPayloadBody) }
    else
      pure { status := { code := 200 }, body := some (finiteSource sh2InertHelloBody) }

def sh2InertClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error InertBufferedResult := do
  let normalPair ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh2InertNormalOne
    let first ← readOneOrThrow client
    LeanIn.Net.Tcp.send client sh2InertNormalTwo
    let second ← readOneOrThrow client
    pure (first, second)
  let malformedWire ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh2InertMalformedRequest
    readToClose client
  let refusal400 ← exchangeOne port sh2InertRefusal400
  let refusal501 ← exchangeOne port sh2InertRefusal501
  let refusal413 ← exchangeOne port sh2InertRefusal413
  let refusal431 ← exchangeOne port sh2InertRefusal431
  let bodyPost ← exchangeOne port sh2InertBodyPost
  pure
    { normalFirst := normalPair.1
      normalSecond := normalPair.2
      malformedWire := malformedWire
      refusal400 := refusal400
      refusal501 := refusal501
      refusal413 := refusal413
      refusal431 := refusal431
      bodyPost := bodyPost }

def checkInertBufferedMode (modeLabel : String) (run : GroupRun InertBufferedResult)
    (observations : Array InertBufferedObservation) :
    IO (Option InertBufferedResult × Bool) := do
  match run.clientResult with
  | .error error => do
      reportFailure s!"{modeLabel}: the inert buffered exchanges complete"
        s!"the client failed: {error}"
      pure (none, false)
  | .ok result => do
      let mut ok := true
      let normalOk (response : ParsedResponse) : Bool :=
        response.statusCode == 200 && response.body == sh2InertHelloBody &&
        headerValues response.headers "Connection" == #[] &&
        headerValues response.headers "Content-Length" == #[toString sh2InertHelloBody.size]
      ok := (← checkThat
        s!"{modeLabel}: the keep-alive normal response keeps its 200 exact-body baseline"
        s!"status {result.normalFirst.statusCode}, body {describeBytes result.normalFirst.body}, headers {reprStr result.normalFirst.headers}"
        (normalOk result.normalFirst)) && ok
      ok := (← checkThat
        s!"{modeLabel}: the second keep-alive request on the same connection is served from the handler"
        s!"status {result.normalSecond.statusCode}, body {describeBytes result.normalSecond.body}, headers {reprStr result.normalSecond.headers}"
        (normalOk result.normalSecond)) && ok
      ok := (← checkEqBytes
        s!"{modeLabel}: the malformed head closes with no response bytes"
        ByteArray.empty result.malformedWire) && ok
      let refusalOk (response : ParsedResponse) (code : Nat) : Bool :=
        response.statusCode == code && response.body.isEmpty &&
        headerValues response.headers "Connection" == #["close"]
      ok := (← checkThat s!"{modeLabel}: the framed 400 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal400.statusCode}, body {describeBytes result.refusal400.body}, headers {reprStr result.refusal400.headers}"
        (refusalOk result.refusal400 400)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 501 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal501.statusCode}, body {describeBytes result.refusal501.body}, headers {reprStr result.refusal501.headers}"
        (refusalOk result.refusal501 501)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 413 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal413.statusCode}, body {describeBytes result.refusal413.body}, headers {reprStr result.refusal413.headers}"
        (refusalOk result.refusal413 413)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 431 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal431.statusCode}, body {describeBytes result.refusal431.body}, headers {reprStr result.refusal431.headers}"
        (refusalOk result.refusal431 431)) && ok
      let bodyPostBaseline : Bool :=
        result.bodyPost.statusCode == 200 && result.bodyPost.body == sh2InertPayloadBody &&
        headerValues result.bodyPost.headers "Connection" == #[] &&
        headerValues result.bodyPost.headers "Content-Length" == #["7"]
      ok := (← checkThat
        s!"{modeLabel}: the normal buffered body request keeps its 200 exact-body baseline"
        s!"status {result.bodyPost.statusCode}, body {describeBytes result.bodyPost.body}, headers {reprStr result.bodyPost.headers}"
        bodyPostBaseline) && ok
      let targets := observations.map fun observation => observation.target
      ok := (← checkEq
        s!"{modeLabel}: the handler runs for the two normal requests and the body request in order"
        #["/inert/ok", "/inert/ok2", "/inert/body"] targets) && ok
      match observations[0]?, observations[1]?, observations[2]? with
      | some o0, some o1, some o2 => do
          let defaultLocalOk (observation : InertBufferedObservation) : Bool :=
            observation.taskLocal.requestId == 0 && observation.taskLocal.traceContext.isAbsent &&
            observation.taskLocal.deadline == none && observation.taskLocal.trace == ""
          let describeLocals := String.intercalate ", "
            (observations.toList.map fun observation =>
              s!"id={observation.taskLocal.requestId} trace={reprStr observation.taskLocal.traceContext}")
          ok := (← checkThat
            s!"{modeLabel}: every handler observes the default Task.Local with absent TraceContext and request id 0"
            s!"observed locals [{describeLocals}]"
            (observations.all defaultLocalOk)) && ok
          ok := (← checkThat
            s!"{modeLabel}: the buffered handlers read the expected request bodies"
            s!"observed bodies {o0.bodyBytes.size}, {o1.bodyBytes.size}, {o2.bodyBytes.size}"
            (o0.bodyBytes.isEmpty && o1.bodyBytes.isEmpty &&
              o2.bodyBytes == sh2InertPostBody)) && ok
      | _, _, _ => do
          reportFailure s!"{modeLabel}: the handler observations are recorded"
            s!"observed {observations.size} handler observations"
          ok := false
      pure (some result, ok)

def runSh2InertKind (kind : BufferedRouteKind) (labelPrefix : String) : IO Bool := do
  let mut ok := true
  let obsOmitted ← IO.mkRef (#[] : Array InertBufferedObservation)
  let runOmitted ← withBufferedRoute kind 7 (sh2InertHandler obsOmitted) sh2InertClient
    (requestLimits := sh2InertLimits) (mode := .omitted)
  let obsOmittedArr ← obsOmitted.get
  let checkOmitted ← checkInertBufferedMode s!"{labelPrefix}(omitted)" runOmitted obsOmittedArr
  ok := checkOmitted.2 && ok
  let obsNone ← IO.mkRef (#[] : Array InertBufferedObservation)
  let runNone ← withBufferedRoute kind 7 (sh2InertHandler obsNone) sh2InertClient
    (requestLimits := sh2InertLimits) (mode := .explicit none)
  let obsNoneArr ← obsNone.get
  let checkNone ← checkInertBufferedMode s!"{labelPrefix}(explicit none)" runNone obsNoneArr
  ok := checkNone.2 && ok
  match checkOmitted.1, checkNone.1 with
  | some left, some right => do
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the keep-alive normal exchanges"
        "the normal response wire bytes differ between omitted and explicit none"
        (left.normalFirst.wire == right.normalFirst.wire &&
          left.normalSecond.wire == right.normalSecond.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the malformed head"
        "the malformed-head wire bytes differ between omitted and explicit none"
        (left.malformedWire == right.malformedWire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 400 refusal"
        "the 400 refusal wire bytes differ between omitted and explicit none"
        (left.refusal400.wire == right.refusal400.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 501 refusal"
        "the 501 refusal wire bytes differ between omitted and explicit none"
        (left.refusal501.wire == right.refusal501.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 413 refusal"
        "the 413 refusal wire bytes differ between omitted and explicit none"
        (left.refusal413.wire == right.refusal413.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 431 refusal"
        "the 431 refusal wire bytes differ between omitted and explicit none"
        (left.refusal431.wire == right.refusal431.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the body request"
        "the body request wire bytes differ between omitted and explicit none"
        (left.bodyPost.wire == right.bodyPost.wire)) && ok
      let sameObservations : Bool :=
        obsOmittedArr.size == obsNoneArr.size &&
        (List.range obsOmittedArr.size).all fun index =>
          match obsOmittedArr[index]?, obsNoneArr[index]? with
          | some leftObs, some rightObs =>
              leftObs.target == rightObs.target &&
              localsEqual leftObs.taskLocal rightObs.taskLocal &&
              leftObs.bodyBytes == rightObs.bodyBytes
          | _, _ => false
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical handler observations"
        "the handler observations differ between omitted and explicit none"
        sameObservations) && ok
  | _, _ => do
      reportFailure
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes and handler observations"
        "at least one inert mode did not complete its exchanges"
      ok := false
  pure ok

def runSh2Inert : IO Bool := do
  let single ← runSh2InertKind .single "SH2-INERT(serveH1SinglePinnedBuffered)"
  let group ← runSh2InertKind .group "SH2-INERT(serveH1CarrierGroupPinnedBuffered)"
  pure (single && group)

/-! ## Slice 3 — dispatch route telemetry scenarios -/

partial def drainDispatchBody (body : DispatchBody)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match body with
  | .live next =>
      match ← next with
      | .piece piece => drainDispatchBody body (acc ++ piece)
      | .end => pure acc
      | .error detail => throw (.userError detail)
  | .buffered bytes => pure (acc ++ bytes)

structure DispatchRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome : Except IO.Error Unit
  report? : Option DispatchReport

def withDispatchRoute {α : Type} (executor : LeanIn.Runtime.Executor 256)
    (connections : Nat) (selection : DispatchSelection Unit) (options : DispatchOptions)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (DispatchRun α) := do
  let announce ← Announce.new
  let servedRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let reportRef ← IO.mkRef (none : Option DispatchReport)
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome, report) ←
          HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport executor () 1
            (LeanIn.Runtime.loopback 0) selection (options := options)
            (requestLimits := requestLimits) (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
        reportRef.set (some report)
        servedRef.set (some outcome)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error, report? := none }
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
          try executor.stop catch _ => pure ()
          let _ ← IO.wait server
          let served ← match ← servedRef.get with
            | some outcome => pure outcome
            | none => pure (.error (.userError "the dispatch route returned no serving result"))
          let report? ← reportRef.get
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeOutcome := served, report? := report? }
      | .ok value => do
          let _ ← IO.wait server
          let served ← match ← servedRef.get with
            | some outcome => pure outcome
            | none => pure (.error (.userError "the dispatch route returned no serving result"))
          let report? ← reportRef.get
          try executor.stop catch _ => pure ()
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeOutcome := served, report? := report? }

def sh3HandlerCountsMatch (counts : HandlerCounts) (completed failed cancelledBeforeStart
    cancelledRunning refused : Nat) : Bool :=
  counts.completed == completed && counts.failed == failed
    && counts.cancelledBeforeStart == cancelledBeforeStart
    && counts.cancelledRunning == cancelledRunning && counts.refused == refused

def sh3DescribeHandlerCounts (counts : HandlerCounts) : String :=
  s!"completed={counts.completed}, failed={counts.failed}, \
    cancelledBeforeStart={counts.cancelledBeforeStart}, \
    cancelledRunning={counts.cancelledRunning}, refused={counts.refused}"

def sh3HandlerCountsTuple (counts : HandlerCounts) : Nat × Nat × Nat × Nat × Nat :=
  (counts.completed, counts.failed, counts.cancelledBeforeStart,
    counts.cancelledRunning, counts.refused)

def sh3MailboxTuple (m? : Option MailboxCloseReport) : Option (Nat × Nat) :=
  m?.map fun report => (report.loopsStopped, report.withheldDrained)

def sh3DescribeMailbox (m? : Option MailboxCloseReport) : String :=
  match m? with
  | none => "none"
  | some report => s!"loopsStopped={report.loopsStopped}, withheldDrained={report.withheldDrained}"

structure Sh3Gate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Sh3Gate.new : IO Sh3Gate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Sh3Gate.signal (gate : Sh3Gate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def Sh3Gate.wait (gate : Sh3Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do pure (← get)) (k := pure ())

def Sh3Gate.isSet (gate : Sh3Gate) : IO Bool :=
  gate.state.atomically do pure (← get)

def runSh3NormalKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [12000, 12042]
  let template : Http.Telemetry.RouteTemplate := { text := "/dispatch/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/dispatch/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let requestBody : ByteArray := "abcdef".toUTF8
  let responseBody : ByteArray := "replied".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/dispatch/123" fields requestBody
  let handlerObs ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selection : DispatchSelection Unit ←
    if isMailbox then do
      let handler : MailboxHandler Unit := fun () request => do
        let bodyBytes := request.body
        let target := request.head.target
        let recordHandler : IO Unit := do
          handlerObs.modify fun xs => xs.push { target := target, bodyBytes := bodyBytes }
          rec.events.modify fun xs => xs.push "handler"
        monadLift recordHandler
        pure { status := { code := 200 }, body := some (finiteSource responseBody) }
      let mailbox ← RequestMailbox.new Unit executor handler (fun _ : IO.Error => pure ()) 1 64
      pure (.mailbox mailbox)
    else do
      let handler : DispatchHandler Unit := fun () request => do
        let bodyBytes ← drainDispatchBody request.body
        let target := request.head.target
        let recordHandler : IO Unit := do
          handlerObs.modify fun xs => xs.push { target := target, bodyBytes := bodyBytes }
          rec.events.modify fun xs => xs.push "handler"
        pinnedIO recordHandler
        pure { status := { code := 200 }, body := some (finiteSource responseBody) }
      pure (.inline handler)
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let run ← withDispatchRoute executor 1 selection
    ({ telemetry? := some telemetry } : DispatchOptions) client
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq s!"{labelPrefix}: the wire response status is 200"
        200 parsed.statusCode) && ok
      ok := (← checkEqBytes
        s!"{labelPrefix}: the wire response body is the handler's exact seven octets"
        responseBody parsed.body) && ok
      ok := (← checkThat
        s!"{labelPrefix}: the wire body carries the exact finite response body"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      let starts ← rec.starts.get
      let completes ← rec.completes.get
      let lifecycles ← rec.lifecycles.get
      let expectedStart : ServerStart :=
        { requestId := 0
          parseRefusal := false
          method := some .post
          routeTemplate := some template
          headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post
          routeTemplate := some template
          outcome := .response { code := 200 }
          bytes := { requestBytes := requestBody.size, responseBytes := responseBody.size }
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: one ServerStart records the parsed request and its headers",
         s!"{labelPrefix}: one ServerComplete pairs the start with the exact lifecycle",
         s!"{labelPrefix}: the observer receives exactly one matching lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{labelPrefix}: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      let obsArr ← handlerObs.get
      match obsArr[0]? with
      | some observation => do
          ok := (← checkEqBytes
            s!"{labelPrefix}: the handler reads the request's exact six body octets"
            requestBody observation.bodyBytes) && ok
      | none => do
          reportFailure
            s!"{labelPrefix}: the handler reads the request's exact six body octets"
            "the handler recorded no observation"
          ok := false
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw request target is absent from the telemetry records"
        ["/dispatch/123"] rec) && ok
      match run.report? with
      | some report => do
          ok := (← checkThat
            s!"{labelPrefix}: the DispatchReport records one completed handler"
            s!"observed {sh3DescribeHandlerCounts report.handlerOutcomes}"
            (sh3HandlerCountsMatch report.handlerOutcomes 1 0 0 0 0)) && ok
      | none => do
          reportFailure s!"{labelPrefix}: the DispatchReport records one completed handler"
            "no DispatchReport was returned"
          ok := false
      pure ok

def runSh3Normal : IO Bool := do
  let inline ← runSh3NormalKind false "SH3-NORMAL(inline)"
  let mailbox ← runSh3NormalKind true "SH3-NORMAL(mailbox)"
  pure (inline && mailbox)

def sh3RefuseClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array ReadOutcome) := do
  let r0 ← exchangeOutcome port sh2HeadLimitRequest
  let r1 ← exchangeOutcome port sh2DupRequest
  let r2 ← exchangeOutcome port sh2TeRequest
  let r3 ← exchangeOutcome port sh2FixedRequest
  let r4 ← exchangeOutcome port sh2ChunkRequest
  let r5 ← exchangeOutcome port sh2TrailerRequest
  let r6 ← exchangeOutcome port sh2MalformedRequest
  pure #[r0, r1, r2, r3, r4, r5, r6]

def runSh3RefuseKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new
    [12000, 12042, 12100, 12142, 12200, 12242, 12300, 12342,
     12400, 12442, 12500, 12542, 12600, 12642]
  let templateDup : Http.Telemetry.RouteTemplate := { text := "/dr/{k}/dup" }
  let templateTe : Http.Telemetry.RouteTemplate := { text := "/dr/{k}/te" }
  let templateFixed : Http.Telemetry.RouteTemplate := { text := "/dr/{k}/fixed" }
  let templateChunk : Http.Telemetry.RouteTemplate := { text := "/dr/{k}/chunk" }
  let templateTrailer : Http.Telemetry.RouteTemplate := { text := "/dr/{k}/trailer" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/refuse/dup" then some templateDup
    else if head.target == "/refuse/te" then some templateTe
    else if head.target == "/refuse/fixed" then some templateFixed
    else if head.target == "/refuse/chunk" then some templateChunk
    else if head.target == "/refuse/trailer" then some templateTrailer
    else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let handlerCalls ← IO.mkRef 0
  let handlerTargets ← IO.mkRef (#[] : Array String)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selection : DispatchSelection Unit ←
    if isMailbox then do
      let handler : MailboxHandler Unit := fun () request => do
        let target := request.head.target
        let recordCall : IO Unit := do
          handlerCalls.modify fun n => n + 1
          handlerTargets.modify fun xs => xs.push target
        monadLift recordCall
        pure { status := { code := 200 } }
      let mailbox ← RequestMailbox.new Unit executor handler (fun _ : IO.Error => pure ()) 1 64
      pure (.mailbox mailbox)
    else do
      let handler : DispatchHandler Unit := fun () request => do
        let target := request.head.target
        let recordCall : IO Unit := do
          handlerCalls.modify fun n => n + 1
          handlerTargets.modify fun xs => xs.push target
        pinnedIO recordCall
        pure { status := { code := 200 } }
      pure (.inline handler)
  let run ← withDispatchRoute executor 7 selection
    ({ telemetry? := some telemetry } : DispatchOptions) sh3RefuseClient
    (requestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 })
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the refusal exchanges produce their wire outcomes"
        s!"the client failed: {error}"
      pure false
  | .ok outcomes => do
      let mut ok := true
      match outcomes[0]?, outcomes[1]?, outcomes[2]?, outcomes[3]?, outcomes[4]?,
          outcomes[5]?, outcomes[6]? with
      | some r0, some r1, some r2, some r3, some r4, some r5, some r6 => do
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the head over maxHeaderFields receives the existing 431 close"
            r0 431) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the duplicate Content-Length fields receive the existing 400 close"
            r1 400) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the unsupported final transfer coding receives the existing 501 close"
            r2 501) && ok
          ok := (← checkRefusalResponse
            s!"{labelPrefix}: the fixed body over maxBodyBytes receives the existing 413 close"
            r3 413) && ok
          ok := (← checkClosedEmpty
            s!"{labelPrefix}: the chunked body over maxBodyBytes closes with no numeric response"
            r4) && ok
          ok := (← checkClosedEmpty
            s!"{labelPrefix}: the trailer section over maxHeaderFields closes with no numeric response"
            r5) && ok
          ok := (← checkClosedEmpty
            s!"{labelPrefix}: the malformed head closes with no response bytes" r6) && ok
      | _, _, _, _, _, _, _ => do
          reportFailure s!"{labelPrefix}: the seven refusal exchanges arrive"
            s!"observed {outcomes.size} outcomes"
          ok := false
      let start0 : ServerStart :=
        { requestId := 0, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start1 : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .post,
          routeTemplate := some templateDup, headers := sh2DupFields.toArray }
      let start2 : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .post,
          routeTemplate := some templateTe, headers := sh2TeFields.toArray }
      let start3 : ServerStart :=
        { requestId := 3, parseRefusal := false, method := some .post,
          routeTemplate := some templateFixed, headers := sh2FixedFields.toArray }
      let start4 : ServerStart :=
        { requestId := 4, parseRefusal := false, method := some .post,
          routeTemplate := some templateChunk, headers := sh2ChunkFields.toArray }
      let start5 : ServerStart :=
        { requestId := 5, parseRefusal := false, method := some .post,
          routeTemplate := some templateTrailer, headers := sh2TrailerFields.toArray }
      let start6 : ServerStart :=
        { requestId := 6, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let lifecycle0 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle1 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateDup,
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle2 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateTe,
          outcome := .response { code := 501 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle3 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateFixed,
          outcome := .response { code := 413 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle4 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateChunk,
          outcome := .failure .bodyTooLarge,
          bytes := { requestBytes := 4, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle5 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some templateTrailer,
          outcome := .failure .refused,
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle6 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .failure .parse,
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedStarts : Array ServerStart :=
        #[start0, start1, start2, start3, start4, start5, start6]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[lifecycle0, lifecycle1, lifecycle2, lifecycle3, lifecycle4, lifecycle5, lifecycle6]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := start0, lifecycle := lifecycle0 },
           { start := start1, lifecycle := lifecycle1 },
           { start := start2, lifecycle := lifecycle2 },
           { start := start3, lifecycle := lifecycle3 },
           { start := start4, lifecycle := lifecycle4 },
           { start := start5, lifecycle := lifecycle5 },
           { start := start6, lifecycle := lifecycle6 } ]
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: the seven ServerStart records capture the parsed and parse-refusal rows",
         s!"{labelPrefix}: the seven ServerComplete records pair each start with its lifecycle",
         s!"{labelPrefix}: the observer receives exactly the seven refusal lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      let triple := #["onStart", "onComplete", "observer.onServerComplete"]
      let expectedEvents := (List.range 7).foldl (fun acc _ => acc ++ triple) (#[] : Array String)
      ok := (← checkEventSequence
        s!"{labelPrefix}: the refusal callbacks run start, complete, and one observer call per request"
        expectedEvents rec) && ok
      let calls ← handlerCalls.get
      let targets ← handlerTargets.get
      if isMailbox then
        ok := (← checkEq
          s!"{labelPrefix}: the handler is never invoked for any dispatch refusal" 0 calls) && ok
      else do
        let allowedTargets := ["/refuse/chunk", "/refuse/trailer"]
        let unexpected := targets.filter fun target => !allowedTargets.contains target
        ok := (← checkThat
          s!"{labelPrefix}: the handler is never invoked for refusal rows (i)-(iv) and only runs for inline rows (v)/(vi)"
          s!"observed handler targets {reprStr targets} (calls {calls})"
          unexpected.isEmpty) && ok
      let lifecycles ← rec.lifecycles.get
      match lifecycles[4]?, lifecycles[5]? with
      | some chunkLc, some trailerLc => do
          ok := (← checkEq
            s!"{labelPrefix}: the chunked body cap counts only admitted request octets"
            4 chunkLc.bytes.requestBytes) && ok
          ok := (← checkEq
            s!"{labelPrefix}: the trailer-limit refusal counts zero request body octets"
            0 trailerLc.bytes.requestBytes) && ok
      | _, _ => do
          reportFailure s!"{labelPrefix}: the chunk-cap and trailer-limit lifecycles are recorded"
            "fewer than seven lifecycles were recorded"
          ok := false
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw refusal targets and bytes are absent from the telemetry records"
        ["/refuse/malformed", "HTTP/1.x", "/refuse/head-limit", "/refuse/dup",
         "/refuse/te", "/refuse/fixed", "/refuse/chunk", "/refuse/trailer"] rec) && ok
      pure ok

def runSh3StopRefuseKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [12000, 12042]
  let template : Http.Telemetry.RouteTemplate := { text := "/dispatch/{id}/refused" }
  let telemetry := rec.telemetry (fun _ => some template) clock.nowMs
  let handlerCalls ← IO.mkRef 0
  let stopToken ← LeanIn.Task.Cancel.new
  LeanIn.Task.Cancel.cancel stopToken
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selection : DispatchSelection Unit ←
    if isMailbox then do
      let handler : MailboxHandler Unit := fun () _ => do
        monadLift (handlerCalls.modify fun n => n + 1 : IO Unit)
        pure { status := { code := 200 } }
      let mailbox ← RequestMailbox.new Unit executor handler (fun _ : IO.Error => pure ()) 1 64
      pure (.mailbox mailbox)
    else do
      let handler : DispatchHandler Unit := fun () _ => do
        pinnedIO (handlerCalls.modify fun n => n + 1 : IO Unit)
        pure { status := { code := 200 } }
      pure (.inline handler)
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => readToClose client
  let run ← withDispatchRoute executor 1 selection
    ({ stop? := some stopToken, telemetry? := some telemetry } : DispatchOptions) client
  let mut ok := true
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the stop-refused connection closes with no response bytes"
        s!"the client failed: {error}"
      ok := false
  | .ok wire => do
      ok := (← checkEqBytes
        s!"{labelPrefix}: the stop-refused connection closes with no response bytes"
        ByteArray.empty wire) && ok
  let calls ← handlerCalls.get
  ok := (← checkEq
    s!"{labelPrefix}: the stop refusal invokes no handler" 0 calls) && ok
  let starts ← rec.starts.get
  let completes ← rec.completes.get
  let lifecycles ← rec.lifecycles.get
  let events ← rec.events.get
  ok := (← checkEq
    s!"{labelPrefix}: the stop refusal records no request lifecycle"
    (0 : Nat) (starts.size + completes.size + lifecycles.size + events.size)) && ok
  match run.report? with
  | some report => do
      ok := (← checkThat
        s!"{labelPrefix}: the DispatchReport records a refused connection and zero handler outcomes"
        s!"refusedConnections {report.refusedConnections}, counts {sh3DescribeHandlerCounts report.handlerOutcomes}"
        (report.refusedConnections >= 1 &&
          sh3HandlerCountsMatch report.handlerOutcomes 0 0 0 0 0)) && ok
  | none => do
      reportFailure
        s!"{labelPrefix}: the DispatchReport records a refused connection and zero handler outcomes"
        "no DispatchReport was returned"
      ok := false
  pure ok

def runSh3Refuse : IO Bool := do
  let inline ← runSh3RefuseKind false "SH3-REFUSE(inline)"
  let mailbox ← runSh3RefuseKind true "SH3-REFUSE(mailbox)"
  let inlineStop ← runSh3StopRefuseKind false "SH3-REFUSE-stop(inline)"
  let mailboxStop ← runSh3StopRefuseKind true "SH3-REFUSE-stop(mailbox)"
  pure (inline && mailbox && inlineStop && mailboxStop)

structure CancelContact where
  started : Sh3Gate
  cancelObserved : Sh3Gate
  waitChannel : LeanIn.Task.Sync.Channel Unit
  startedCount : IO.Ref Nat
  bodyBytes : IO.Ref (Option ByteArray)
  observedIsSet : IO.Ref (Option Bool)

def CancelContact.new : IO CancelContact := do
  let started ← Sh3Gate.new
  let cancelObserved ← Sh3Gate.new
  let waitChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let startedCount ← IO.mkRef 0
  let bodyBytes ← IO.mkRef (none : Option ByteArray)
  let observedIsSet ← IO.mkRef (none : Option Bool)
  pure
    { started := started
      cancelObserved := cancelObserved
      waitChannel := waitChannel
      startedCount := startedCount
      bodyBytes := bodyBytes
      observedIsSet := observedIsSet }

def startCancelWatchdog (contact : CancelContact) :
    IO (_root_.Task (Except IO.Error Unit)) :=
  IO.asTask (do
      IO.sleep 5000
      contact.started.signal
      contact.cancelObserved.signal
      try
        LeanIn.Task.Sync.Channel.close contact.waitChannel
      catch _ => pure ())
    _root_.Task.Priority.dedicated

def sh3InlineCancelHandler (rec : Recorder) (contact : CancelContact)
    (push : LeanIn.Task.Item → BaseIO Unit) (responseBody : ByteArray) :
    DispatchHandler Unit :=
  fun () request => do
    let body ← drainDispatchBody request.body
    let cancel ← match request.cancel? with
      | some cancel => pure cancel
      | none => throw (.userError "the inline cancel request carried no cancellation token")
    let watchAction : IO Unit := do
      contact.cancelObserved.signal
      let isSet ← LeanIn.Task.Cancel.isSet cancel
      contact.observedIsSet.set (some isSet)
      match ← LeanIn.Task.Sync.Channel.trySend contact.waitChannel () push with
      | .sent => pure ()
      | .full => pure ()
      | .closed => pure ()
    let _ ← pinnedIO (LeanIn.Task.Cancel.watch cancel watchAction)
    let recordStart : IO Unit := do
      contact.bodyBytes.set (some body)
      contact.startedCount.modify fun n => n + 1
      rec.events.modify fun xs => xs.push "handler"
      contact.started.signal
    pinnedIO recordStart
    let _ ← LeanIn.Runtime.Pinned.awaitShared
      (LeanIn.Runtime.Shared.ofEAsync
        (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv contact.waitChannel)))
    let readIsSet : IO Bool := do
      let value ← LeanIn.Task.Cancel.isSet cancel
      pure value
    let isSet ← pinnedIO readIsSet
    pinnedIO (contact.observedIsSet.set (some isSet) : IO Unit)
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }

def sh3MailboxCancelHandler (rec : Recorder) (contact : CancelContact)
    (push : LeanIn.Task.Item → BaseIO Unit) (responseBody : ByteArray) :
    MailboxHandler Unit :=
  fun () request => do
    let cancel ← match request.cancel? with
      | some cancel => pure cancel
      | none => throw (.userError "the mailbox cancel request carried no cancellation token")
    let watchAction : IO Unit := do
      contact.cancelObserved.signal
      let isSet ← LeanIn.Task.Cancel.isSet cancel
      contact.observedIsSet.set (some isSet)
      match ← LeanIn.Task.Sync.Channel.trySend contact.waitChannel () push with
      | .sent => pure ()
      | .full => pure ()
      | .closed => pure ()
    let _ ← monadLift (LeanIn.Task.Cancel.watch cancel watchAction : IO (Option Nat))
    let recordStart : IO Unit := do
      contact.bodyBytes.set (some request.body)
      contact.startedCount.modify fun n => n + 1
      rec.events.modify fun xs => xs.push "handler"
      contact.started.signal
    monadLift recordStart
    let _ ← LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Sync.Channel.recv contact.waitChannel)
    let readIsSet : IO Bool := do
      let value ← LeanIn.Task.Cancel.isSet cancel
      pure value
    let isSet ← monadLift readIsSet
    monadLift (contact.observedIsSet.set (some isSet) : IO Unit)
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }

def sh3CancelBody : ByteArray := "abcdef".toUTF8

def sh3CancelFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Connection", "close"),
   ("Content-Length", toString sh3CancelBody.size)]

def sh3CancelRequest : ByteArray :=
  requestWithBody "POST" "/dispatch/cancel" sh3CancelFields sh3CancelBody

def sh3CancelClient (contact : CancelContact) (stopToken : LeanIn.Task.Cancel)
    (request : ByteArray) (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => do
    LeanIn.Net.Tcp.send client request
    monadLift (contact.started.wait : IO Unit)
    monadLift (LeanIn.Task.Cancel.cancel stopToken : IO Unit)
    monadLift (contact.cancelObserved.wait : IO Unit)
    readToClose client

def runSh3CancelKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [12000, 12042]
  let template : Http.Telemetry.RouteTemplate := { text := "/dispatch/{id}/cancel" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/dispatch/cancel" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let responseBody : ByteArray := "replied".toUTF8
  let contact ← CancelContact.new
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let push := LeanIn.Runtime.sharedPush executor
  let _watchdog ← startCancelWatchdog contact
  let selection : DispatchSelection Unit ←
    if isMailbox then do
      let handler := sh3MailboxCancelHandler rec contact push responseBody
      let mailbox ← RequestMailbox.new Unit executor handler (fun _ : IO.Error => pure ()) 1 64
      pure (.mailbox mailbox)
    else
      pure (.inline (sh3InlineCancelHandler rec contact push responseBody))
  let options : DispatchOptions :=
    { teardown := .abort, stop? := some stopToken, telemetry? := some telemetry }
  let run ← withDispatchRoute executor 1 selection options
    (sh3CancelClient contact stopToken sh3CancelRequest)
  let mut ok := true
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the cancelled connection closes with zero response bytes"
        s!"the client failed: {error}"
      ok := false
  | .ok wire => do
      ok := (← checkEqBytes
        s!"{labelPrefix}: the cancelled connection closes with zero response bytes"
        ByteArray.empty wire) && ok
  let startedValue ← contact.startedCount.get
  ok := (← checkEq
    s!"{labelPrefix}: the handler starts once" 1 startedValue) && ok
  let startedSet ← contact.started.isSet
  let cancelObservedSet ← contact.cancelObserved.isSet
  let observedSet ← contact.observedIsSet.get
  ok := (← checkThat
    s!"{labelPrefix}: the handler observes the request cancellation token"
    s!"started {startedSet}, cancelObserved {cancelObservedSet}, observedIsSet {reprStr observedSet}"
    (startedSet && cancelObservedSet && observedSet == some true)) && ok
  let bodyBytes? ← contact.bodyBytes.get
  match bodyBytes? with
  | some bytes => do
      ok := (← checkEqBytes
        s!"{labelPrefix}: the handler reads the request's exact six body octets"
        sh3CancelBody bytes) && ok
  | none => do
      reportFailure s!"{labelPrefix}: the handler reads the request's exact six body octets"
        "the handler recorded no body bytes"
      ok := false
  let expectedStart : ServerStart :=
    { requestId := 0
      parseRefusal := false
      method := some .post
      routeTemplate := some template
      headers := sh3CancelFields.toArray }
  let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post
      routeTemplate := some template
      outcome := .failure .cancelled
      bytes := { requestBytes := sh3CancelBody.size, responseBytes := 0 }
      durationMs := some 42 }
  let expectedComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedLifecycle }
  let recOk ← checkTelemetryRecords
    (s!"{labelPrefix}: one ServerStart records the parsed cancelled request",
     s!"{labelPrefix}: one ServerComplete pairs the start with the cancelled lifecycle",
     s!"{labelPrefix}: the observer receives exactly one cancelled lifecycle",
     "")
    #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
  ok := recOk && ok
  ok := (← checkEventSequence
    s!"{labelPrefix}: the cancellation callbacks run start, handler, complete, and one observer call"
    #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
  ok := (← checkTargetsAbsent
    s!"{labelPrefix}: the raw request target is absent from the telemetry records"
    ["/dispatch/cancel"] rec) && ok
  match run.report? with
  | some report => do
      let counts := report.handlerOutcomes
      let cancelledTotal := counts.cancelledRunning + counts.cancelledBeforeStart
      ok := (← checkThat
        s!"{labelPrefix}: the DispatchReport records the cancelled handler outcome"
        s!"counts {sh3DescribeHandlerCounts counts}"
        (cancelledTotal == 1 && counts.completed == 0 && counts.failed == 0
          && counts.refused == 0)) && ok
  | none => do
      reportFailure s!"{labelPrefix}: the DispatchReport records the cancelled handler outcome"
        "no DispatchReport was returned"
      ok := false
  pure ok

def runSh3Cancel : IO Bool := do
  let inline ← runSh3CancelKind false "SH3-CANCEL(inline)"
  let mailbox ← runSh3CancelKind true "SH3-CANCEL(mailbox)"
  pure (inline && mailbox)

def runSh3LocalKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [12000, 12042, 12100, 12142]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let observations ← IO.mkRef (#[] : Array BufferedLocalObservation)
  let templateOne : Http.Telemetry.RouteTemplate := { text := "/dispatch/loc/{id}/first" }
  let templateTwo : Http.Telemetry.RouteTemplate := { text := "/dispatch/loc/{id}/second" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/dispatch/loc/first" then some templateOne
    else if head.target == "/dispatch/loc/second" then some templateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let bodyOne : ByteArray := "one".toUTF8
  let bodyTwo : ByteArray := "two".toUTF8
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selection : DispatchSelection Unit ←
    if isMailbox then do
      let handler : MailboxHandler Unit := fun () request => do
        let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
        let target := request.head.target
        let recordHandler : IO Unit := do
          observations.modify fun xs => xs.push { target := target, observed := ctxLocal }
          rec.events.modify fun xs => xs.push "handler"
        monadLift recordHandler
        if target == "/dispatch/loc/first" then
          pure { status := { code := 200 }, body := some (finiteSource bodyOne) }
        else if target == "/dispatch/loc/second" then
          pure { status := { code := 200 }, body := some (finiteSource bodyTwo) }
        else
          pure { status := { code := 404 } }
      let mailbox ← RequestMailbox.new Unit executor handler (fun _ : IO.Error => pure ()) 1 64
      pure (.mailbox mailbox)
    else do
      let handler : DispatchHandler Unit := fun () request => do
        let ctxLocal ← LeanIn.Runtime.Pinned.«local»
        let target := request.head.target
        let recordHandler : IO Unit := do
          observations.modify fun xs => xs.push { target := target, observed := ctxLocal }
          rec.events.modify fun xs => xs.push "handler"
        pinnedIO recordHandler
        if target == "/dispatch/loc/first" then
          pure { status := { code := 200 }, body := some (finiteSource bodyOne) }
        else if target == "/dispatch/loc/second" then
          pure { status := { code := 200 }, body := some (finiteSource bodyTwo) }
        else
          pure { status := { code := 404 } }
      pure (.inline handler)
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let requestOne := requestWithBody "GET" "/dispatch/loc/first" fields
  let requestTwo := requestWithBody "GET" "/dispatch/loc/second" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      let first ← readOneOrThrow client
      LeanIn.Net.Tcp.send client requestTwo
      let second ← readOneOrThrow client
      pure #[first, second]
  let run ← withDispatchRoute executor 1 selection
    ({ telemetry? := some telemetry } : DispatchOptions) client
  match run.clientResult with
  | .error error => do
      reportFailure s!"{labelPrefix}: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let mut ok := true
      match responses[0]?, responses[1]? with
      | some first, some second => do
          ok := (← checkThat
            s!"{labelPrefix}: the first keep-alive response is 200 with the first handler body"
            s!"observed status {first.statusCode} and body {describeBytes first.body}"
            (first.statusCode == 200 && first.body == bodyOne)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the second keep-alive response is 200 with the second handler body"
            s!"observed status {second.statusCode} and body {describeBytes second.body}"
            (second.statusCode == 200 && second.body == bodyTwo)) && ok
      | _, _ => do
          reportFailure s!"{labelPrefix}: both keep-alive responses arrive"
            "fewer than two responses were read"
          ok := false
      let obsArr ← observations.get
      let supArr ← supplied.get
      let targets := obsArr.map fun observation => observation.target
      ok := (← checkEq
        s!"{labelPrefix}: the handler runs once per keep-alive request in order"
        #["/dispatch/loc/first", "/dispatch/loc/second"] targets) && ok
      match obsArr[0]?, obsArr[1]?, supArr[0]?, supArr[1]? with
      | some o0, some o1, some s0, some s1 => do
          ok := (← checkThat
            s!"{labelPrefix}: the two supplied locals are distinct and carry non-absent TraceContexts"
            "the supplied locals were equal or absent"
            (!localsEqual s0 s1 && !s0.traceContext.isAbsent && !s1.traceContext.isAbsent)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the first handler observes the first request's supplied TraceContext and request id"
            s!"expected {reprStr s0.traceContext} id {s0.requestId}, observed {reprStr o0.observed.traceContext} id {o0.observed.requestId}"
            (localsEqual o0.observed s0 &&
              o0.observed.traceContext == s0.traceContext)) && ok
          ok := (← checkThat
            s!"{labelPrefix}: the second handler observes the second request's distinct TraceContext and request id"
            s!"expected {reprStr s1.traceContext} id {s1.requestId}, observed {reprStr o1.observed.traceContext} id {o1.observed.requestId}"
            (localsEqual o1.observed s1 &&
              o1.observed.traceContext == s1.traceContext &&
              o1.observed.traceContext != o0.observed.traceContext)) && ok
      | _, _, _, _ => do
          reportFailure s!"{labelPrefix}: the handler and localContext observations are recorded"
            s!"observed {obsArr.size} handler observations and {supArr.size} supplied locals"
          ok := false
      let localStartOne : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some templateOne, headers := fields.toArray }
      let localStartTwo : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .get,
          routeTemplate := some templateTwo, headers := fields.toArray }
      let localLifecycleOne : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateOne,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyOne.size },
          durationMs := some 42 }
      let localLifecycleTwo : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some templateTwo,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := bodyTwo.size },
          durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[localStartOne, localStartTwo]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[localLifecycleOne, localLifecycleTwo]
      let expectedCompletes : Array ServerComplete :=
        #[ { start := localStartOne, lifecycle := localLifecycleOne },
           { start := localStartTwo, lifecycle := localLifecycleTwo } ]
      let recOk ← checkTelemetryRecords
        (s!"{labelPrefix}: the two ServerStart records pair each request with its route template",
         s!"{labelPrefix}: the two ServerComplete records pair each request with its own lifecycle",
         s!"{labelPrefix}: the observer receives exactly two matching lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{labelPrefix}: both keep-alive requests run start, handler, complete, and one observer call in order"
        #["onStart", "handler", "onComplete", "observer.onServerComplete",
          "onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        s!"{labelPrefix}: the raw request targets are absent from the telemetry records"
        ["/dispatch/loc/first", "/dispatch/loc/second"] rec) && ok
      pure ok

def runSh3Local : IO Bool := do
  let inline ← runSh3LocalKind false "SH3-LOCAL(inline)"
  let mailbox ← runSh3LocalKind true "SH3-LOCAL(mailbox)"
  pure (inline && mailbox)

structure InertDispatchResult where
  bodyPost : ParsedResponse
  normalGet : ParsedResponse
  malformedWire : ByteArray
  refusal400 : ParsedResponse
  refusal501 : ParsedResponse
  refusal413 : ParsedResponse
  refusal431 : ParsedResponse

def sh3InertInlineHandler (observations : IO.Ref (Array InertBufferedObservation)) :
    DispatchHandler Unit :=
  fun () request => do
    let ctxLocal ← LeanIn.Runtime.Pinned.«local»
    let bodyBytes ← drainDispatchBody request.body
    let target := request.head.target
    let recordObservation : IO Unit :=
      observations.modify fun xs => xs.push
        { target := target, taskLocal := ctxLocal, bodyBytes := bodyBytes }
    pinnedIO recordObservation
    if target == "/inert/body" then
      pure { status := { code := 200 }, body := some (finiteSource sh2InertPayloadBody) }
    else
      pure { status := { code := 200 }, body := some (finiteSource sh2InertHelloBody) }

def sh3InertMailboxHandler (observations : IO.Ref (Array InertBufferedObservation)) :
    MailboxHandler Unit :=
  fun () request => do
    let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let target := request.head.target
    let bodyBytes := request.body
    let recordObservation : IO Unit :=
      observations.modify fun xs => xs.push
        { target := target, taskLocal := ctxLocal, bodyBytes := bodyBytes }
    monadLift recordObservation
    if target == "/inert/body" then
      pure { status := { code := 200 }, body := some (finiteSource sh2InertPayloadBody) }
    else
      pure { status := { code := 200 }, body := some (finiteSource sh2InertHelloBody) }

def sh3InertSelection (isMailbox : Bool)
    (observations : IO.Ref (Array InertBufferedObservation))
    (executor : LeanIn.Runtime.Executor 256) : IO (DispatchSelection Unit) := do
  if isMailbox then do
    let mailbox ← RequestMailbox.new Unit executor (sh3InertMailboxHandler observations)
      (fun _ : IO.Error => pure ()) 1 64
    pure (.mailbox mailbox)
  else
    pure (.inline (sh3InertInlineHandler observations))

def sh3InertClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error InertDispatchResult := do
  let keepAlive ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh2InertBodyPost
    let post ← readOneOrThrow client
    LeanIn.Net.Tcp.send client sh2InertNormalOne
    let get ← readOneOrThrow client
    pure (post, get)
  let refusal400 ← exchangeOne port sh2InertRefusal400
  let refusal501 ← exchangeOne port sh2InertRefusal501
  let refusal413 ← exchangeOne port sh2InertRefusal413
  let refusal431 ← exchangeOne port sh2InertRefusal431
  let malformedWire ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh2InertMalformedRequest
    readToClose client
  pure
    { bodyPost := keepAlive.1
      normalGet := keepAlive.2
      malformedWire := malformedWire
      refusal400 := refusal400
      refusal501 := refusal501
      refusal413 := refusal413
      refusal431 := refusal431 }

def sh3ReportSummary (report : DispatchReport) :
    (Nat × Nat × Nat × Nat × Nat) × Nat × (Nat × Nat) × Option (Nat × Nat) :=
  (sh3HandlerCountsTuple report.handlerOutcomes, report.refusedConnections,
    (report.group.accepted, report.group.settled), sh3MailboxTuple report.mailbox?)

def checkInertDispatchMode (modeLabel : String) (isMailbox : Bool)
    (run : DispatchRun InertDispatchResult)
    (observations : Array InertBufferedObservation) :
    IO (Option ((InertDispatchResult × DispatchReport)) × Bool) := do
  match run.clientResult, run.report? with
  | .error error, _ => do
      reportFailure s!"{modeLabel}: the inert dispatch exchanges complete"
        s!"the client failed: {error}"
      pure (none, false)
  | .ok result, none => do
      reportFailure s!"{modeLabel}: the inert dispatch exchanges complete"
        "no DispatchReport was returned"
      pure (none, false)
  | .ok result, some report => do
      let mut ok := true
      let bodyPostOk : Bool :=
        result.bodyPost.statusCode == 200 && result.bodyPost.body == sh2InertPayloadBody &&
        headerValues result.bodyPost.headers "Connection" == #[] &&
        headerValues result.bodyPost.headers "Content-Length" == #["7"]
      ok := (← checkThat
        s!"{modeLabel}: the keep-alive body response keeps its 200 exact-body baseline"
        s!"status {result.bodyPost.statusCode}, body {describeBytes result.bodyPost.body}, headers {reprStr result.bodyPost.headers}"
        bodyPostOk) && ok
      let normalGetOk : Bool :=
        result.normalGet.statusCode == 200 && result.normalGet.body == sh2InertHelloBody &&
        headerValues result.normalGet.headers "Connection" == #[] &&
        headerValues result.normalGet.headers "Content-Length" == #["5"]
      ok := (← checkThat
        s!"{modeLabel}: the second keep-alive request is served from the handler"
        s!"status {result.normalGet.statusCode}, body {describeBytes result.normalGet.body}, headers {reprStr result.normalGet.headers}"
        normalGetOk) && ok
      ok := (← checkEqBytes
        s!"{modeLabel}: the malformed head closes with no response bytes"
        ByteArray.empty result.malformedWire) && ok
      let refusalOk (response : ParsedResponse) (code : Nat) : Bool :=
        response.statusCode == code && response.body.isEmpty &&
        headerValues response.headers "Connection" == #["close"]
      ok := (← checkThat s!"{modeLabel}: the framed 400 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal400.statusCode}, body {describeBytes result.refusal400.body}, headers {reprStr result.refusal400.headers}"
        (refusalOk result.refusal400 400)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 501 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal501.statusCode}, body {describeBytes result.refusal501.body}, headers {reprStr result.refusal501.headers}"
        (refusalOk result.refusal501 501)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 413 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal413.statusCode}, body {describeBytes result.refusal413.body}, headers {reprStr result.refusal413.headers}"
        (refusalOk result.refusal413 413)) && ok
      ok := (← checkThat s!"{modeLabel}: the framed 431 refusal keeps its close and zero-body baseline"
        s!"status {result.refusal431.statusCode}, body {describeBytes result.refusal431.body}, headers {reprStr result.refusal431.headers}"
        (refusalOk result.refusal431 431)) && ok
      let targets := observations.map fun observation => observation.target
      ok := (← checkEq
        s!"{modeLabel}: the handler runs for the body request and the keep-alive normal request in order"
        #["/inert/body", "/inert/ok"] targets) && ok
      match observations[0]?, observations[1]? with
      | some o0, some o1 => do
          let defaultLocalOk (observation : InertBufferedObservation) : Bool :=
            observation.taskLocal.requestId == 0 && observation.taskLocal.traceContext.isAbsent &&
            observation.taskLocal.deadline == none && observation.taskLocal.trace == ""
          let describeLocals := String.intercalate ", "
            (observations.toList.map fun observation =>
              s!"id={observation.taskLocal.requestId} trace={reprStr observation.taskLocal.traceContext}")
          ok := (← checkThat
            s!"{modeLabel}: every handler observes the default Task.Local with absent TraceContext and request id 0"
            s!"observed locals [{describeLocals}]"
            (observations.all defaultLocalOk)) && ok
          ok := (← checkThat
            s!"{modeLabel}: the dispatch handlers read the expected request bodies"
            s!"observed bodies {o0.bodyBytes.size}, {o1.bodyBytes.size}"
            (o0.bodyBytes == sh2InertPostBody && o1.bodyBytes.isEmpty)) && ok
      | _, _ => do
          reportFailure s!"{modeLabel}: the handler observations are recorded"
            s!"observed {observations.size} handler observations"
          ok := false
      let counts := report.handlerOutcomes
      ok := (← checkThat
        s!"{modeLabel}: the DispatchReport counts two completed handlers and no refusals"
        s!"counts {sh3DescribeHandlerCounts counts}, refusedConnections {report.refusedConnections}"
        (sh3HandlerCountsMatch counts 2 0 0 0 0 && report.refusedConnections == 0)) && ok
      let mailboxOk : Bool :=
        if isMailbox then
          match report.mailbox? with
          | some mailbox => mailbox.loopsStopped == 1 && mailbox.withheldDrained == 0
          | none => false
        else
          report.mailbox?.isNone
      ok := (← checkThat
        s!"{modeLabel}: the DispatchReport mailbox behavior matches the selection"
        s!"mailbox {sh3DescribeMailbox report.mailbox?}"
        mailboxOk) && ok
      pure (some (result, report), ok)

def runSh3InertKind (isMailbox : Bool) (labelPrefix : String) : IO Bool := do
  let mut ok := true
  let obsOmitted ← IO.mkRef (#[] : Array InertBufferedObservation)
  let executorOmitted ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selectionOmitted ← sh3InertSelection isMailbox obsOmitted executorOmitted
  let runOmitted ← withDispatchRoute executorOmitted 6 selectionOmitted
    ({} : DispatchOptions) sh3InertClient (requestLimits := sh2InertLimits)
  let obsOmittedArr ← obsOmitted.get
  let checkOmitted ← checkInertDispatchMode
    s!"{labelPrefix}(omitted)" isMailbox runOmitted obsOmittedArr
  ok := checkOmitted.2 && ok
  let obsNone ← IO.mkRef (#[] : Array InertBufferedObservation)
  let executorNone ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let selectionNone ← sh3InertSelection isMailbox obsNone executorNone
  let runNone ← withDispatchRoute executorNone 6 selectionNone
    ({ telemetry? := none } : DispatchOptions) sh3InertClient
    (requestLimits := sh2InertLimits)
  let obsNoneArr ← obsNone.get
  let checkNone ← checkInertDispatchMode
    s!"{labelPrefix}(explicit none)" isMailbox runNone obsNoneArr
  ok := checkNone.2 && ok
  match checkOmitted.1, checkNone.1 with
  | some (left, leftReport), some (right, rightReport) => do
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the keep-alive normal exchanges"
        "the keep-alive normal wire bytes differ between omitted and explicit none"
        (left.bodyPost.wire == right.bodyPost.wire &&
          left.normalGet.wire == right.normalGet.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the malformed head"
        "the malformed-head wire bytes differ between omitted and explicit none"
        (left.malformedWire == right.malformedWire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 400 refusal"
        "the 400 refusal wire bytes differ between omitted and explicit none"
        (left.refusal400.wire == right.refusal400.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 501 refusal"
        "the 501 refusal wire bytes differ between omitted and explicit none"
        (left.refusal501.wire == right.refusal501.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 413 refusal"
        "the 413 refusal wire bytes differ between omitted and explicit none"
        (left.refusal413.wire == right.refusal413.wire)) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes for the 431 refusal"
        "the 431 refusal wire bytes differ between omitted and explicit none"
        (left.refusal431.wire == right.refusal431.wire)) && ok
      let sameObservations : Bool :=
        obsOmittedArr.size == obsNoneArr.size &&
        (List.range obsOmittedArr.size).all fun index =>
          match obsOmittedArr[index]?, obsNoneArr[index]? with
          | some leftObs, some rightObs =>
              leftObs.target == rightObs.target &&
              localsEqual leftObs.taskLocal rightObs.taskLocal &&
              leftObs.bodyBytes == rightObs.bodyBytes
          | _, _ => false
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical handler observations"
        "the handler observations differ between omitted and explicit none"
        sameObservations) && ok
      ok := (← checkThat
        s!"{labelPrefix}: omitted and explicit none produce identical DispatchReport counts and mailbox behavior"
        s!"omitted {reprStr (sh3ReportSummary leftReport)}, explicit none {reprStr (sh3ReportSummary rightReport)}"
        (sh3ReportSummary leftReport == sh3ReportSummary rightReport)) && ok
  | _, _ => do
      reportFailure
        s!"{labelPrefix}: omitted and explicit none produce identical wire bytes, handler observations, and DispatchReport counts"
        "at least one inert mode did not complete its exchanges"
      ok := false
  pure ok

def runSh3Inert : IO Bool := do
  let inline ← runSh3InertKind false "SH3-INERT(inline)"
  let mailbox ← runSh3InertKind true "SH3-INERT(mailbox)"
  pure (inline && mailbox)

/-! ## Slice 4 — StdHandler and Compat route telemetry scenarios -/

def sh4StdTemplate : Http.Telemetry.RouteTemplate := { text := "/std/{id}" }
def sh4CompatTemplate : Http.Telemetry.RouteTemplate := { text := "/compat/{id}" }

def sh4StdRequestBody : ByteArray := "abcde".toUTF8
def sh4StdResponseBody : ByteArray := "reply!".toUTF8
def sh4CompatRequestBody : ByteArray := "abcde".toUTF8
def sh4CompatResponseBody : ByteArray := "reply!".toUTF8

partial def sh4DrainStdBody (body : HttpServerLeanin.H1.BodyReader)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.VM ByteArray := do
  match ← body.recv 65536 with
  | some piece => sh4DrainStdBody body (acc ++ piece)
  | none => pure acc

partial def sh4DrainStockBody (body : Std.Http.Body.Stream) :
    Std.Async.Async ByteArray := do
  let mut received := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Http.Body.recv body with
    | some chunk => received := received ++ chunk.data
    | none => reading := false
  pure received

def sh4StdResponse (status : Std.Http.Status) (body : ByteArray) :
    Std.Http.Response HttpServerLeanin.StdHandler.ResponseBody :=
  { line := { status := status, headers := Std.Http.Headers.empty }, body := .bytes body }

/-! ### One served StdHandler or Compat route on a caller-owned loop -/

def withStdRoute {α : Type} (handler : HttpServerLeanin.StdHandler.Handler)
    (config : HttpServerLeanin.StdHandler.Config)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port := portOfAddress address
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn
        (HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming context listener handler config)
      let outcome : Except IO.Error α ← try
          let value ← client port
          pure (.ok value)
        catch error =>
          pure (.error error)
      monadLift executor.stop
      let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
      match outcome with
      | .ok value => pure value
      | .error error => throw error
    LeanIn.Runtime.runOn loop executor program

def withCompatRoute {α : Type} {σ : Type} [Std.Http.Server.Handler σ]
    (state : σ) (config : HttpServerLeanin.Compat.Config)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port := portOfAddress address
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn
        (HttpServerLeanin.Compat.serveH1SinglePinnedBuffered context listener state config)
      let outcome : Except IO.Error α ← try
          let value ← client port
          pure (.ok value)
        catch error =>
          pure (.error error)
      monadLift executor.stop
      let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
      match outcome with
      | .ok value => pure value
      | .error error => throw error
    LeanIn.Runtime.runOn loop executor program

def checkSh4FixedRefusal (label : String) (response : ParsedResponse) (code : Nat)
    (expectClose : Bool) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: the wire response status is {code}"
    code response.statusCode) && ok
  ok := (← checkEqBytes s!"{label}: the wire response body is empty"
    ByteArray.empty response.body) && ok
  if expectClose then do
    let connections := headerValues response.headers "Connection"
    ok := (← checkThat s!"{label}: the refusal carries Connection: close"
      s!"Connection fields: {reprStr connections}"
      (!connections.isEmpty &&
        connections.all fun value => value.toLower == "close")) && ok
  else
    pure ()
  pure ok

/-! ### SH4-STD-NORMAL — StdHandler active telemetry and explicit local handler -/

structure Sh4StdObservation where
  target : String
  bodyBytes : ByteArray
  taskLocal : LeanIn.Task.Local

def runSh4StdNormal : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [13000, 13042]
  let template := sh4StdTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/std/123" then some template else none
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let requestBody := sh4StdRequestBody
  let responseBody := sh4StdResponseBody
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/std/123" fields requestBody
  let observations ← IO.mkRef (#[] : Array Sh4StdObservation)
  let onRequestCalls ← IO.mkRef (0 : Nat)
  let handler : HttpServerLeanin.StdHandler.Handler :=
    { onRequest := fun _ => do
        let record : IO Unit := onRequestCalls.modify fun n => n + 1
        monadLift record
        pure (sh4StdResponse .notFound ByteArray.empty)
      onRequestWithLocal := some fun ctxLocal request => do
        let body ← sh4DrainStdBody request.body
        let target := toString request.line.uri
        let record : IO Unit := do
          observations.modify fun xs => xs.push
            { target := target, bodyBytes := body, taskLocal := ctxLocal }
          rec.events.modify fun xs => xs.push "handler"
        monadLift record
        pure (sh4StdResponse .ok responseBody) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let config : HttpServerLeanin.StdHandler.Config :=
    { date? := none, telemetry? := some telemetry }
  match ← withStdRoute handler config client with
  | .error error => do
      reportFailure "SH4-STD-NORMAL: the client receives the 200 response"
        s!"the route or client failed: {error}"
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq "SH4-STD-NORMAL: the wire response status is 200"
        200 parsed.statusCode) && ok
      ok := (← checkEqBytes "SH4-STD-NORMAL: the wire response body is the handler's exact octets"
        responseBody parsed.body) && ok
      ok := (← checkThat "SH4-STD-NORMAL: the finite response body is framed with the exact octets"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      let contentLengths := headerValues parsed.headers "Content-Length"
      ok := (← checkThat "SH4-STD-NORMAL: the response declares the exact body length"
        s!"Content-Length fields: {reprStr contentLengths}"
        (contentLengths == #[toString responseBody.size])) && ok
      let obsArr ← observations.get
      let supArr ← supplied.get
      match obsArr[0]?, supArr[0]? with
      | some observation, some suppliedLocal => do
          ok := (← checkThat
            "SH4-STD-NORMAL: the handler receives the exact supplied Task.Local and TraceContext"
            s!"supplied {reprStr suppliedLocal.traceContext}, observed {reprStr observation.taskLocal.traceContext}"
            (localsEqual observation.taskLocal suppliedLocal &&
              observation.taskLocal.traceContext == suppliedLocal.traceContext &&
              !observation.taskLocal.traceContext.isAbsent)) && ok
          let targets := obsArr.map fun o => o.target
          ok := (← checkEq "SH4-STD-NORMAL: the handler runs once for the request"
            #["/std/123"] targets) && ok
          ok := (← checkEqBytes
            "SH4-STD-NORMAL: the handler reads the exact five request body octets"
            requestBody observation.bodyBytes) && ok
      | _, _ => do
          reportFailure "SH4-STD-NORMAL: the handler observation and supplied local are recorded"
            s!"observed {obsArr.size} handler observations and {supArr.size} supplied locals"
          ok := false
      let calls ← onRequestCalls.get
      ok := (← checkEq
        "SH4-STD-NORMAL: onRequestWithLocal runs instead of onRequest" 0 calls) && ok
      let expectedStart : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .post,
          routeTemplate := some template, headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some template,
          outcome := .response { code := 200 },
          bytes := { requestBytes := requestBody.size, responseBytes := responseBody.size },
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        ("SH4-STD-NORMAL: one ServerStart records the parsed request, template, and headers",
         "SH4-STD-NORMAL: one ServerComplete pairs the start with the exact lifecycle",
         "SH4-STD-NORMAL: the observer receives exactly one matching lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH4-STD-NORMAL: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH4-STD-NORMAL: the raw request target is absent from the telemetry records"
        ["/std/123"] rec) && ok
      pure ok

/-! ### SH4-STD-REFUSE — StdHandler parse/limit/handler refusal lifecycles -/

def sh4StdContinueFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Expect", "100-continue"), ("Content-Length", "5")]
def sh4StdConvertFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Connection", "close")]

def sh4StdMalformedRequest : ByteArray :=
  "GET /std/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def sh4StdHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/std/431"
    [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]

def sh4StdContinueRequest : ByteArray :=
  ("POST /std/continue HTTP/1.1\r\n" ++ headerLines sh4StdContinueFields ++ "\r\n").toUTF8

def sh4StdConvertRequest : ByteArray :=
  requestWithBody "GET" "/std#bad" sh4StdConvertFields

def runSh4StdRefuse : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new
    [13000, 13042, 13200, 13242, 13400, 13442, 13600, 13642]
  let template := sh4StdTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun _ =>
    some template
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let handlerCalls ← IO.mkRef (0 : Nat)
  let handler : HttpServerLeanin.StdHandler.Handler :=
    { onRequest := fun _ => do
        let record : IO Unit := do
          handlerCalls.modify fun n => n + 1
          rec.events.modify fun xs => xs.push "handler"
        monadLift record
        pure (sh4StdResponse .ok ByteArray.empty)
      onRequestWithLocal := some fun _ _ => do
        let record : IO Unit := do
          handlerCalls.modify fun n => n + 1
          rec.events.modify fun xs => xs.push "handler"
        monadLift record
        pure (sh4StdResponse .ok ByteArray.empty)
      onContinue := fun _ => pure false }
  let config : HttpServerLeanin.StdHandler.Config :=
    { date? := none
      limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits)
      telemetry? := some telemetry }
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port => do
    let r0 ← exchangeOne port sh4StdMalformedRequest
    let r1 ← exchangeOne port sh4StdHeadLimitRequest
    let r2 ← exchangeOne port sh4StdContinueRequest
    let r3 ← exchangeOne port sh4StdConvertRequest
    pure #[r0, r1, r2, r3]
  match ← withStdRoute handler config client with
  | .error error => do
      reportFailure "SH4-STD-REFUSE: the refusal exchanges complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok responses => do
      let mut ok := true
      match responses[0]?, responses[1]?, responses[2]?, responses[3]? with
      | some r0, some r1, some r2, some r3 => do
          ok := (← checkSh4FixedRefusal "SH4-STD-REFUSE [malformed]" r0 400 true) && ok
          ok := (← checkSh4FixedRefusal "SH4-STD-REFUSE [head limit]" r1 431 true) && ok
          ok := (← checkSh4FixedRefusal "SH4-STD-REFUSE [continue refusal]" r2 417 true) && ok
          ok := (← checkSh4FixedRefusal "SH4-STD-REFUSE [conversion refusal]" r3 400 false) && ok
      | _, _, _, _ => do
          reportFailure "SH4-STD-REFUSE: all four refusal exchanges arrive"
            s!"observed {responses.size} responses"
          ok := false
      let calls ← handlerCalls.get
      ok := (← checkEq "SH4-STD-REFUSE: no refusal exchange invokes the handler" 0 calls) && ok
      let start0 : ServerStart :=
        { requestId := 0, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start1 : ServerStart :=
        { requestId := 1, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start2 : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .post,
          routeTemplate := some template, headers := sh4StdContinueFields.toArray }
      let start3 : ServerStart :=
        { requestId := 3, parseRefusal := false, method := some .get,
          routeTemplate := some template, headers := sh4StdConvertFields.toArray }
      let lifecycle0 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle1 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle2 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some template,
          outcome := .response { code := 417 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle3 : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some template,
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[start0, start1, start2, start3]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[lifecycle0, lifecycle1, lifecycle2, lifecycle3]
      let expectedCompletes : Array ServerComplete := #[
        { start := start0, lifecycle := lifecycle0 },
        { start := start1, lifecycle := lifecycle1 },
        { start := start2, lifecycle := lifecycle2 },
        { start := start3, lifecycle := lifecycle3 } ]
      let recOk ← checkTelemetryRecords
        ("SH4-STD-REFUSE: the four ServerStart records match the refusal/parse boundaries",
         "SH4-STD-REFUSE: the four ServerComplete records pair each start with its lifecycle",
         "SH4-STD-REFUSE: the observer receives the four matching lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH4-STD-REFUSE: every refusal completes start, complete, and one observer call in order"
        #["onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH4-STD-REFUSE: the raw request targets are absent from the telemetry records"
        ["/std/malformed", "/std/431", "/std/continue", "/std#bad"] rec) && ok
      pure ok

/-! ### SH4-COMPAT-NORMAL — Compat buffered active telemetry lifecycle -/

structure Sh4CompatObservation where
  target : String
  bodyBytes : ByteArray

structure Sh4CompatState where
  observations : IO.Ref (Array Sh4CompatObservation)
  events : IO.Ref (Array String)
  calls : IO.Ref Nat

instance : Std.Http.Server.Handler Sh4CompatState where
  ResponseBody := Std.Http.Body.Stream
  responseBodyInstance := Std.Http.Body.instStream
  onRequest := fun state request => do
    let recordCall : IO Unit := do
      state.calls.modify fun n => n + 1
      state.events.modify fun xs => xs.push "handler"
    (monadLift recordCall : Std.Async.ContextAsync Unit)
    let received ← sh4DrainStockBody request.body
    let target := toString request.line.uri
    (monadLift (state.observations.modify fun xs => xs.push
        { target := target, bodyBytes := received } : IO Unit) :
      Std.Async.ContextAsync Unit)
    let body ← (monadLift (show Std.Async.Async Std.Http.Body.Stream from
      Std.Http.Body.stream fun stream => do
        unless sh4CompatResponseBody.isEmpty do
          stream.send ⟨sh4CompatResponseBody, #[]⟩
        stream.close) : Std.Async.ContextAsync Std.Http.Body.Stream)
    pure { line := { status := .ok, headers := Std.Http.Headers.empty }, body := body }

def runSh4CompatNormal : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [13000, 13042]
  let template := sh4CompatTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/compat/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array Sh4CompatObservation)
  let calls ← IO.mkRef (0 : Nat)
  let state : Sh4CompatState :=
    { observations := observations, events := rec.events, calls := calls }
  let requestBody := sh4CompatRequestBody
  let responseBody := sh4CompatResponseBody
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/compat/123" fields requestBody
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let config : HttpServerLeanin.Compat.Config := { telemetry? := some telemetry }
  match ← withCompatRoute state config client with
  | .error error => do
      reportFailure "SH4-COMPAT-NORMAL: the client receives the 200 response"
        s!"the route or client failed: {error}"
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq "SH4-COMPAT-NORMAL: the wire response status is 200"
        200 parsed.statusCode) && ok
      ok := (← checkEqBytes
        "SH4-COMPAT-NORMAL: the wire response body is the handler's exact octets"
        responseBody parsed.body) && ok
      ok := (← checkThat
        "SH4-COMPAT-NORMAL: the finite buffered response body is framed with the exact octets"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      let contentLengths := headerValues parsed.headers "Content-Length"
      ok := (← checkThat "SH4-COMPAT-NORMAL: the response declares the exact body length"
        s!"Content-Length fields: {reprStr contentLengths}"
        (contentLengths == #[toString responseBody.size])) && ok
      let obsArr ← observations.get
      let callCount ← calls.get
      ok := (← checkEq "SH4-COMPAT-NORMAL: the stock handler runs once" 1 callCount) && ok
      match obsArr[0]? with
      | some observation => do
          let targets := obsArr.map fun o => o.target
          ok := (← checkEq "SH4-COMPAT-NORMAL: the stock handler records the response target"
            #["/compat/123"] targets) && ok
          ok := (← checkEqBytes
            "SH4-COMPAT-NORMAL: the stock handler reads the exact five buffered body octets"
            requestBody observation.bodyBytes) && ok
      | none => do
          reportFailure "SH4-COMPAT-NORMAL: the stock handler observation is recorded"
            s!"observed {obsArr.size} observations"
          ok := false
      let expectedStart : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .post,
          routeTemplate := some template, headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some template,
          outcome := .response { code := 200 },
          bytes := { requestBytes := requestBody.size, responseBytes := responseBody.size },
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        ("SH4-COMPAT-NORMAL: one ServerStart records the parsed request, template, and headers",
         "SH4-COMPAT-NORMAL: one ServerComplete pairs the start with the exact lifecycle",
         "SH4-COMPAT-NORMAL: the observer receives exactly one matching lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH4-COMPAT-NORMAL: the callbacks bracket the handler in order and the observer fires once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH4-COMPAT-NORMAL: the raw request target is absent from the telemetry records"
        ["/compat/123"] rec) && ok
      pure ok

/-! ### SH4-COMPAT-REFUSE — Compat parse-refusal and conversion-failure lifecycles -/

def sh4CompatMalformedRequest : ByteArray :=
  "GET /compat/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def sh4CompatHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/compat/431"
    [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]

def sh4CompatConvertFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Connection", "close")]

def sh4CompatConvertRequest : ByteArray :=
  requestWithBody "GET" "/compat#bad" sh4CompatConvertFields

def runSh4CompatRefuse : IO Bool := do
  let rec ← Recorder.new
  let clock ← DeterministicClock.new
    [13000, 13042, 13200, 13242, 13400, 13442]
  let template := sh4CompatTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun _ =>
    some template
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array Sh4CompatObservation)
  let calls ← IO.mkRef (0 : Nat)
  let state : Sh4CompatState :=
    { observations := observations, events := rec.events, calls := calls }
  let config : HttpServerLeanin.Compat.Config :=
    { limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits)
      telemetry? := some telemetry }
  let client : Nat → LeanIn.Task.EAsync IO.Error
      (ParsedResponse × ParsedResponse × ByteArray) := fun port => do
    let r0 ← exchangeOne port sh4CompatMalformedRequest
    let r1 ← exchangeOne port sh4CompatHeadLimitRequest
    let conversionWire ← withClient port fun client => do
      LeanIn.Net.Tcp.send client sh4CompatConvertRequest
      readToClose client
    pure (r0, r1, conversionWire)
  match ← withCompatRoute state config client with
  | .error error => do
      reportFailure "SH4-COMPAT-REFUSE: the refusal exchanges complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok (r0, r1, conversionWire) => do
      let mut ok := true
      ok := (← checkSh4FixedRefusal "SH4-COMPAT-REFUSE [malformed]" r0 400 true) && ok
      ok := (← checkSh4FixedRefusal "SH4-COMPAT-REFUSE [head limit]" r1 431 true) && ok
      ok := (← checkEqBytes
        "SH4-COMPAT-REFUSE [conversion refusal]: the H1 exchange answers with the fixed 500 empty-body response"
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n".toUTF8
        conversionWire) && ok
      let callCount ← calls.get
      ok := (← checkEq "SH4-COMPAT-REFUSE: no refusal exchange invokes the stock handler"
        0 callCount) && ok
      let start0 : ServerStart :=
        { requestId := 0, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start1 : ServerStart :=
        { requestId := 1, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start2 : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .get,
          routeTemplate := some template, headers := sh4CompatConvertFields.toArray }
      let lifecycle0 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle1 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle2 : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some template,
          outcome := .failure .handler,
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedStarts : Array ServerStart := #[start0, start1, start2]
      let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
        #[lifecycle0, lifecycle1, lifecycle2]
      let expectedCompletes : Array ServerComplete := #[
        { start := start0, lifecycle := lifecycle0 },
        { start := start1, lifecycle := lifecycle1 },
        { start := start2, lifecycle := lifecycle2 } ]
      let recOk ← checkTelemetryRecords
        ("SH4-COMPAT-REFUSE: the three ServerStart records match the refusal/parse boundaries",
         "SH4-COMPAT-REFUSE: the three ServerComplete records pair each start with its lifecycle",
         "SH4-COMPAT-REFUSE: the observer receives the three matching lifecycles in order",
         "")
        expectedStarts expectedCompletes expectedLifecycles rec
      ok := recOk && ok
      ok := (← checkEventSequence
        "SH4-COMPAT-REFUSE: every refusal completes start, complete, and one observer call in order"
        #["onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        "SH4-COMPAT-REFUSE: the raw request targets are absent from the telemetry records"
        ["/compat/malformed", "/compat/431", "/compat#bad"] rec) && ok
      pure ok

/-! ### SH4-INERT — omitted and explicit none preserve StdHandler/Compat wire behavior -/

def sh4InertResponseBody : ByteArray := "hello".toUTF8
def sh4InertPostBody : ByteArray := "data".toUTF8

structure Sh4InertObservation where
  hook : String
  target : String
  bodyBytes : ByteArray
  taskLocal? : Option LeanIn.Task.Local := none

structure Sh4InertResult where
  normalGet : ParsedResponse
  bodyPost : ParsedResponse
  malformed : ParsedResponse
  headLimit : ParsedResponse

def sh4InertGetRequest : ByteArray :=
  requestWithBody "GET" "/inert/ok" [("Host", "127.0.0.1")]

def sh4InertPostRequest : ByteArray :=
  requestWithBody "POST" "/inert/body"
    [("Host", "127.0.0.1"), ("Content-Length", toString sh4InertPostBody.size)]
    sh4InertPostBody

def sh4InertMalformedRequest : ByteArray :=
  "GET /inert/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

def sh4InertHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/inert/431"
    [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]

def sh4InertClient (port : Nat) : LeanIn.Task.EAsync IO.Error Sh4InertResult := do
  let pair ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh4InertGetRequest
    let normal ← readOneOrThrow client
    LeanIn.Net.Tcp.send client sh4InertPostRequest
    let bodyPost ← readOneOrThrow client
    pure (normal, bodyPost)
  let malformed ← exchangeOne port sh4InertMalformedRequest
  let headLimit ← exchangeOne port sh4InertHeadLimitRequest
  pure
    { normalGet := pair.1
      bodyPost := pair.2
      malformed := malformed
      headLimit := headLimit }

def sh4InertWireEqual (a b : Sh4InertResult) : Bool :=
  a.normalGet.wire == b.normalGet.wire && a.bodyPost.wire == b.bodyPost.wire &&
  a.malformed.wire == b.malformed.wire && a.headLimit.wire == b.headLimit.wire

def checkSh4InertBaseline (label : String) (result : Sh4InertResult)
    (expectedBody : ByteArray) : IO Bool := do
  let mut ok := true
  let normalOk (response : ParsedResponse) : Bool :=
    response.statusCode == 200 && response.body == expectedBody &&
    headerValues response.headers "Content-Length" ==
      #[toString expectedBody.size] &&
    headerValues response.headers "Connection" == #[]
  ok := (← checkThat
    s!"{label}: the keep-alive normal GET keeps its 200 exact-body baseline"
    s!"status {result.normalGet.statusCode}, body {describeBytes result.normalGet.body}, headers {reprStr result.normalGet.headers}"
    (normalOk result.normalGet)) && ok
  ok := (← checkThat
    s!"{label}: the body-bearing POST keeps its 200 exact-body baseline"
    s!"status {result.bodyPost.statusCode}, body {describeBytes result.bodyPost.body}, headers {reprStr result.bodyPost.headers}"
    (normalOk result.bodyPost)) && ok
  ok := (← checkSh4FixedRefusal s!"{label} malformed" result.malformed 400 true) && ok
  ok := (← checkSh4FixedRefusal s!"{label} head limit" result.headLimit 431 true) && ok
  pure ok

/-! #### SH4-INERT StdHandler -/

def sh4InertStdHandler (withLocal : Bool) (rec : Recorder)
    (observations : IO.Ref (Array Sh4InertObservation)) :
    HttpServerLeanin.StdHandler.Handler :=
  let record (hook : String) (target : String) (body : ByteArray)
      (taskLocal? : Option LeanIn.Task.Local) : IO Unit := do
    observations.modify fun xs => xs.push
      { hook := hook, target := target, bodyBytes := body, taskLocal? := taskLocal? }
    rec.events.modify fun xs => xs.push "handler"
  { onRequest := fun request => do
      let body ← sh4DrainStdBody request.body
      let target := toString request.line.uri
      monadLift (record "onRequest" target body none)
      pure (sh4StdResponse .ok sh4InertResponseBody)
    onRequestWithLocal :=
      if withLocal then
        some fun ctxLocal request => do
          let body ← sh4DrainStdBody request.body
          let target := toString request.line.uri
          monadLift (record "onRequestWithLocal" target body (some ctxLocal))
          pure (sh4StdResponse .ok sh4InertResponseBody)
      else none }

def sh4InertStdConfig (mode : TelemetryMode) : HttpServerLeanin.StdHandler.Config :=
  match mode with
  | .omitted =>
      { date? := none
        limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits) }
  | .explicit telemetry? =>
      { date? := none
        limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits)
        telemetry? := telemetry? }

structure Sh4InertStdRun where
  result : Sh4InertResult
  observations : Array Sh4InertObservation

def runSh4InertStdOnce (withLocal : Bool) (mode : TelemetryMode) :
    IO (Option Sh4InertStdRun) := do
  let rec ← Recorder.new
  let observations ← IO.mkRef (#[] : Array Sh4InertObservation)
  let handler := sh4InertStdHandler withLocal rec observations
  let config := sh4InertStdConfig mode
  match ← withStdRoute handler config sh4InertClient with
  | .error error => do
      reportFailure "SH4-INERT(StdHandler): the inert exchanges complete"
        s!"the route or client failed: {error}"
      pure none
  | .ok result => do
      let obs ← observations.get
      pure (some { result := result, observations := obs })

def checkSh4InertStdObservations (label : String) (withLocal : Bool)
    (observations : Array Sh4InertObservation) : IO Bool := do
  let mut ok := true
  let expectedHook := if withLocal then "onRequestWithLocal" else "onRequest"
  let targets := observations.map fun o => o.target
  ok := (← checkEq s!"{label}: the handler runs for the two normal requests in order"
    #["/inert/ok", "/inert/body"] targets) && ok
  let hooks := observations.map fun o => o.hook
  ok := (← checkThat s!"{label}: the configured handler path serves both normal requests"
    s!"observed hooks {reprStr hooks}"
    (observations.all fun o => o.hook == expectedHook)) && ok
  match observations[0]?, observations[1]? with
  | some o0, some o1 => do
      ok := (← checkThat s!"{label}: the handlers read the expected request bodies"
        s!"observed bodies {o0.bodyBytes.size}, {o1.bodyBytes.size}"
        (o0.bodyBytes.isEmpty && o1.bodyBytes == sh4InertPostBody)) && ok
      if withLocal then do
        let defaultLocalOk (taskLocal : LeanIn.Task.Local) : Bool :=
          taskLocal.requestId == 0 && taskLocal.traceContext.isAbsent &&
          taskLocal.deadline == none && taskLocal.trace == ""
        let localOk (o : Sh4InertObservation) : Bool :=
          match o.taskLocal? with
          | some taskLocal => defaultLocalOk taskLocal
          | none => false
        let describeLocals := String.intercalate ", "
          (observations.toList.map fun o =>
            match o.taskLocal? with
            | some taskLocal =>
                s!"id={taskLocal.requestId} trace={reprStr taskLocal.traceContext}"
            | none => "none")
        ok := (← checkThat
          s!"{label}: onRequestWithLocal receives the default Task.Local with absent TraceContext and request id 0"
          s!"observed locals [{describeLocals}]"
          (observations.all localOk)) && ok
      else do
        ok := (← checkThat
          s!"{label}: a handler without onRequestWithLocal leaves its onRequest local unset"
          "an observation carried a local without onRequestWithLocal"
          (observations.all fun o => o.taskLocal?.isNone)) && ok
  | _, _ => do
      reportFailure s!"{label}: the two normal handler observations are recorded"
        s!"observed {observations.size} observations"
      ok := false
  pure ok

def runSh4InertStdKind (withLocal : Bool) (labelPrefix : String) : IO Bool := do
  match ← runSh4InertStdOnce withLocal .omitted with
  | none => pure false
  | some omitted => do
      let mut ok := true
      let omittedLabel := s!"{labelPrefix}(omitted)"
      ok := (← checkSh4InertBaseline omittedLabel omitted.result sh4InertResponseBody) && ok
      ok := (← checkSh4InertStdObservations omittedLabel withLocal omitted.observations) && ok
      match ← runSh4InertStdOnce withLocal (.explicit none) with
      | none => pure false
      | some noneRun => do
          let noneLabel := s!"{labelPrefix}(explicit none)"
          ok := (← checkSh4InertBaseline noneLabel noneRun.result sh4InertResponseBody) && ok
          ok := (← checkSh4InertStdObservations noneLabel withLocal noneRun.observations) && ok
          ok := (← checkThat
            s!"{labelPrefix}: omitted and explicit none produce identical wire bytes"
            "the inert wire bytes differ between omitted and explicit none"
            (sh4InertWireEqual omitted.result noneRun.result)) && ok
          let sameObs := omitted.observations.size == noneRun.observations.size &&
            (List.range omitted.observations.size).all fun index =>
              match omitted.observations[index]?, noneRun.observations[index]? with
              | some a, some b =>
                  a.hook == b.hook && a.target == b.target && a.bodyBytes == b.bodyBytes &&
                  (match a.taskLocal?, b.taskLocal? with
                    | none, none => true
                    | some x, some y => localsEqual x y
                    | _, _ => false)
              | _, _ => false
          ok := (← checkThat
            s!"{labelPrefix}: omitted and explicit none produce identical handler observations"
            "the handler observations differ between omitted and explicit none"
            sameObs) && ok
          pure ok

/-! #### SH4-INERT Compat -/

def sh4InertCompatConfig (mode : TelemetryMode) : HttpServerLeanin.Compat.Config :=
  match mode with
  | .omitted => { limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits) }
  | .explicit telemetry? =>
      { limits := ({ maxHeaders := 3 } : HttpServerLeanin.H1.Limits)
        telemetry? := telemetry? }

structure Sh4InertCompatRun where
  result : Sh4InertResult
  observations : Array Sh4CompatObservation
  calls : Nat

def runSh4InertCompatOnce (mode : TelemetryMode) :
    IO (Option Sh4InertCompatRun) := do
  let rec ← Recorder.new
  let observations ← IO.mkRef (#[] : Array Sh4CompatObservation)
  let calls ← IO.mkRef (0 : Nat)
  let state : Sh4CompatState :=
    { observations := observations, events := rec.events, calls := calls }
  let config := sh4InertCompatConfig mode
  match ← withCompatRoute state config sh4InertClient with
  | .error error => do
      reportFailure "SH4-INERT(Compat): the inert exchanges complete"
        s!"the route or client failed: {error}"
      pure none
  | .ok result => do
      let obs ← observations.get
      let callCount ← calls.get
      pure (some { result := result, observations := obs, calls := callCount })

def checkSh4InertCompatObservations (label : String)
    (observations : Array Sh4CompatObservation) (calls : Nat) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: the stock handler runs for the two normal requests"
    2 calls) && ok
  let targets := observations.map fun o => o.target
  ok := (← checkEq s!"{label}: the stock handler observes the two normal targets in order"
    #["/inert/ok", "/inert/body"] targets) && ok
  match observations[0]?, observations[1]? with
  | some o0, some o1 => do
      ok := (← checkThat s!"{label}: the stock handlers read the expected request bodies"
        s!"observed bodies {o0.bodyBytes.size}, {o1.bodyBytes.size}"
        (o0.bodyBytes.isEmpty && o1.bodyBytes == sh4InertPostBody)) && ok
  | _, _ => do
      reportFailure s!"{label}: the two stock handler observations are recorded"
        s!"observed {observations.size} observations"
      ok := false
  pure ok

def runSh4InertCompatKind : IO Bool := do
  match ← runSh4InertCompatOnce .omitted with
  | none => pure false
  | some omitted => do
      let mut ok := true
      let omittedLabel := "SH4-INERT(Compat)(omitted)"
      ok := (← checkSh4InertBaseline omittedLabel omitted.result sh4CompatResponseBody) && ok
      ok := (← checkSh4InertCompatObservations omittedLabel
        omitted.observations omitted.calls) && ok
      match ← runSh4InertCompatOnce (.explicit none) with
      | none => pure false
      | some noneRun => do
          let noneLabel := "SH4-INERT(Compat)(explicit none)"
          ok := (← checkSh4InertBaseline noneLabel noneRun.result sh4CompatResponseBody) && ok
          ok := (← checkSh4InertCompatObservations noneLabel
            noneRun.observations noneRun.calls) && ok
          ok := (← checkThat
            "SH4-INERT(Compat): omitted and explicit none produce identical wire bytes"
            "the inert wire bytes differ between omitted and explicit none"
            (sh4InertWireEqual omitted.result noneRun.result)) && ok
          let sameObs := omitted.observations.size == noneRun.observations.size &&
            (List.range omitted.observations.size).all fun index =>
              match omitted.observations[index]?, noneRun.observations[index]? with
              | some a, some b =>
                  a.target == b.target && a.bodyBytes == b.bodyBytes
              | _, _ => false
          ok := (← checkThat
            "SH4-INERT(Compat): omitted and explicit none produce identical handler observations"
            "the handler observations differ between omitted and explicit none"
            sameObs) && ok
          pure ok

def runSh4Inert : IO Bool := do
  let stdLocal ← runSh4InertStdKind true "SH4-INERT(StdHandler onRequestWithLocal)"
  let stdPlain ← runSh4InertStdKind false "SH4-INERT(StdHandler onRequest)"
  let compat ← runSh4InertCompatKind
  pure (stdLocal && stdPlain && compat)

/-! ## Slice 5 — single pinned streaming and single pinned streaming sink telemetry -/

partial def sh5DrainPinned (body : PinnedBodyReader)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← body.next with
  | .piece piece => sh5DrainPinned body (acc ++ piece)
  | .end => pure acc
  | .error _ => pure acc

partial def sh5DrainStreaming (request : PinnedStreamingRequest)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← request.body.next with
  | .piece piece => sh5DrainStreaming request (acc ++ piece)
  | .trailers _ => sh5DrainStreaming request acc
  | .end => pure acc
  | .error _ => pure acc

def sh5MutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def sh5MutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

structure SingleRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  failures : Array IO.Error

def checkSh5RouteOk (label : String) (run : SingleRun α) : IO Bool :=
  match run.routeOutcome? with
  | some (.ok ()) => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | some (.error failure) => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed .error ({reprStr failure})"
      pure false
  | none => do
      reportFailure s!"{label}: the route returns .ok ()"
        (match run.outerError? with
         | some error => s!"no route outcome; outer error {error}"
         | none => "no route outcome was recorded")
      pure false

def withSingleStreamRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (SingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let onBodyFailure : IO.Error → IO Unit := fun error =>
    sh5MutexPush failuresMutex error
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let result ←
            match mode with
            | .omitted =>
                serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
                  handler (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := onBodyFailure)
            | .explicit telemetry? =>
                serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
                  handler (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := onBodyFailure) (telemetry? := telemetry?)
          routeOutcomeRef.set (some result)
          match result with
          | .ok () => pure (.ok ())
          | .error failure => pure (.error (.userError (reprStr failure)))
      catch error => do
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
      let failures ← sh5MutexRead failuresMutex
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }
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
      let failures ← sh5MutexRead failuresMutex
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }

def withSingleSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted)
    (autoContinue : Bool := true) : IO (SingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let onBodyFailure : IO.Error → IO Unit := fun error =>
    sh5MutexPush failuresMutex error
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let result ←
            match mode with
            | .omitted =>
                serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
                  handler (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := onBodyFailure) (autoContinue := autoContinue)
            | .explicit telemetry? =>
                serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
                  handler (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := onBodyFailure) (autoContinue := autoContinue)
                  (telemetry? := telemetry?)
          routeOutcomeRef.set (some result)
          match result with
          | .ok () => pure (.ok ())
          | .error failure => pure (.error (.userError (reprStr failure)))
      catch error => do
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
      let failures ← sh5MutexRead failuresMutex
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }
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
      let failures ← sh5MutexRead failuresMutex
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }

/-! ### SH5-SINGLE-NORMAL — normal lifecycles on both single pinned routes -/

def sh5SingleTemplate : Http.Telemetry.RouteTemplate := { text := "/single/{id}" }
def sh5SingleRequestBody : ByteArray := "abcde".toUTF8
def sh5SingleResponseBody : ByteArray := "reply!".toUTF8
def sh5SingleFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Content-Length", toString sh5SingleRequestBody.size)]
def sh5SingleNormalRequest : ByteArray :=
  requestWithBody "POST" "/single/123" sh5SingleFields sh5SingleRequestBody

def checkSh5Normalish (label : String) (parsed : ParsedResponse)
    (observations : Array BufferedNormalObservation) (rec : Recorder)
    (template : Http.Telemetry.RouteTemplate) (fields : List (String × String))
    (requestBody responseBody : ByteArray) (expectedRequestBytes expectedResponseBytes : Nat)
    (target : String) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: the wire response status is 200" 200 parsed.statusCode) && ok
  ok := (← checkEqBytes s!"{label}: the wire response body is the handler's exact octets"
    responseBody parsed.body) && ok
  match observations[0]? with
  | some observation => do
      let targets := observations.map fun o => o.target
      ok := (← checkEq s!"{label}: the handler runs once for the request"
        #[target] targets) && ok
      ok := (← checkEqBytes s!"{label}: the handler reads the exact request body octets"
        requestBody observation.bodyBytes) && ok
  | none => do
      reportFailure s!"{label}: the handler observation is recorded"
        s!"observed {observations.size} handler observations"
      ok := false
  let expectedStart : ServerStart :=
    { requestId := 0, parseRefusal := false, method := some .post,
      routeTemplate := some template, headers := fields.toArray }
  let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some template,
      outcome := .response { code := 200 },
      bytes := { requestBytes := expectedRequestBytes, responseBytes := expectedResponseBytes },
      durationMs := some 42 }
  let expectedComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedLifecycle }
  let recOk ← checkTelemetryRecords
    (s!"{label}: one ServerStart records the parsed request, template, and headers",
     s!"{label}: one ServerComplete pairs the start with the exact lifecycle",
     s!"{label}: the observer receives exactly one matching lifecycle",
     "")
    #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
  ok := recOk && ok
  ok := (← checkEventSequence
    s!"{label}: the callbacks bracket the handler in order and the observer fires once"
    #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
  ok := (← checkTargetsAbsent
    s!"{label}: the raw request target is absent from the telemetry records"
    [target] rec) && ok
  pure ok

def runSh5SingleNormalStream : IO Bool := do
  let label := "SH5-SINGLE-NORMAL(streaming)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042]
  let template := sh5SingleTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let body ← sh5DrainPinned request.body
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 }, body := some (finiteSource sh5SingleResponseBody) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client sh5SingleNormalRequest
      readOneOrThrow client
  let run ← withSingleStreamRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      ok := (← checkThat s!"{label}: the finite response carries the exact body framing"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some sh5SingleResponseBody)) && ok
      let obs ← observations.get
      ok := (← checkSh5Normalish label parsed obs rec template sh5SingleFields
        sh5SingleRequestBody sh5SingleResponseBody sh5SingleRequestBody.size
        sh5SingleResponseBody.size "/single/123") && ok
      pure ok

def runSh5SingleNormalSink : IO Bool := do
  let label := "SH5-SINGLE-NORMAL(sink)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042]
  let template := sh5SingleTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let body ← sh5DrainStreaming request
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      rec.events.modify fun xs => xs.push "handler")
    pure (.finite { status := { code := 200 }, body := some (finiteSource sh5SingleResponseBody) })
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client sh5SingleNormalRequest
      readOneOrThrow client
  let run ← withSingleSinkRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      ok := (← checkThat s!"{label}: the finite plan carries the exact body framing"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some sh5SingleResponseBody)) && ok
      let obs ← observations.get
      ok := (← checkSh5Normalish label parsed obs rec template sh5SingleFields
        sh5SingleRequestBody sh5SingleResponseBody sh5SingleRequestBody.size
        sh5SingleResponseBody.size "/single/123") && ok
      pure ok

def runSh5SingleNormal : IO Bool := do
  let stream ← runSh5SingleNormalStream
  let sink ← runSh5SingleNormalSink
  pure (stream && sink)

/-! ### SH5-SINGLE-REFUSE — refusals on both single pinned routes -/

def sh5RefuseTemplate : Http.Telemetry.RouteTemplate := { text := "/single/refuse/{kind}" }
def sh5RefuseLimits : RequestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 }
def sh5RefuseMalformedRequest : ByteArray :=
  "GET /single/refuse/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8
def sh5RefuseHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/single/refuse/head-limit" sh2HeadLimitFields
def sh5RefuseDupRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/dup" sh2DupFields
def sh5RefuseTeRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/te" sh2TeFields
def sh5RefuseFixedRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/fixed" sh2FixedFields sh2FixedBody
def sh5RefuseExpectFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Expect", "100-continue"), ("Content-Length", "1")]
def sh5RefuseExpectRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/expect" sh5RefuseExpectFields "x".toUTF8
def sh5RefuseChunkRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/chunk" sh2ChunkFields (chunkedFraming sh2ChunkPieces)
def sh5RefuseTrailerRequest : ByteArray :=
  requestWithBody "POST" "/single/refuse/trailer" sh2TrailerFields sh2TrailerBody

def sh5RefuseRequests (isSink : Bool) : List ByteArray :=
  if isSink then
    [sh5RefuseMalformedRequest, sh5RefuseHeadLimitRequest, sh5RefuseDupRequest,
     sh5RefuseTeRequest, sh5RefuseFixedRequest, sh5RefuseExpectRequest,
     sh5RefuseChunkRequest, sh5RefuseTrailerRequest]
  else
    [sh5RefuseMalformedRequest, sh5RefuseHeadLimitRequest, sh5RefuseDupRequest,
     sh5RefuseTeRequest, sh5RefuseFixedRequest, sh5RefuseChunkRequest,
     sh5RefuseTrailerRequest]

def sh5RefuseClient (isSink : Bool) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array ReadOutcome) := do
  let requests := sh5RefuseRequests isSink
  let mut outcomes : Array ReadOutcome := #[]
  for request in requests do
    let outcome ← exchangeOutcome port request
    outcomes := outcomes.push outcome
  pure outcomes

def sh5ClockList (pairs : Nat) : List Nat :=
  (List.range pairs).foldl (fun acc _ => acc ++ [14000, 14042]) []

def runSh5SingleRefuseKind (isSink : Bool) (labelPrefix : String) : IO Bool := do
  let rows := if isSink then 8 else 7
  let rec ← Recorder.new
  let clock ← DeterministicClock.new (sh5ClockList rows)
  let template := sh5RefuseTemplate
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun _ =>
    some template
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let handlerCalls ← IO.mkRef (#[] : Array String)
  let run : SingleRun (Array ReadOutcome) ←
    if isSink then do
      let handler : PinnedResponsePlanHandler Unit := fun () request => do
        let target := request.head.target
        let _ ← sh5DrainStreaming request
        pinnedIO (handlerCalls.modify fun xs => xs.push target)
        pure (.finite { status := { code := 200 }, body := some (finiteSource sh5SingleResponseBody) })
      let client : Nat → LeanIn.Task.EAsync IO.Error (Array ReadOutcome) :=
        fun port => sh5RefuseClient true port
      withSingleSinkRoute 8 handler client (requestLimits := sh5RefuseLimits)
        (mode := .explicit (some telemetry)) (autoContinue := false)
    else do
      let handler : PinnedStreamingHandler Unit := fun () request => do
        let target := request.head.target
        let _ ← sh5DrainPinned request.body
        pinnedIO (handlerCalls.modify fun xs => xs.push target)
        pure { status := { code := 200 }, body := some (finiteSource sh5SingleResponseBody) }
      let client : Nat → LeanIn.Task.EAsync IO.Error (Array ReadOutcome) :=
        fun port => sh5RefuseClient false port
      withSingleStreamRoute 7 handler client (requestLimits := sh5RefuseLimits)
        (mode := .explicit (some telemetry))
  let label := labelPrefix
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: onBodyFailure receives the expected contained failures"
    (if isSink then 0 else 1) run.failures.size) && ok
  let startMalformed : ServerStart :=
    { requestId := 0, parseRefusal := true, method := none,
      routeTemplate := none, headers := #[] }
  let startHeadLimit : ServerStart :=
    { requestId := 1, parseRefusal := true, method := none,
      routeTemplate := none, headers := #[] }
  let startParsed (id : Nat) (fields : List (String × String)) : ServerStart :=
    { requestId := id, parseRefusal := false, method := some .post,
      routeTemplate := some template, headers := fields.toArray }
  let lifecycleRefusal (method : Option Http.Method)
      (routeTemplate : Option Http.Telemetry.RouteTemplate) (outcome : Http.Telemetry.Outcome) :
      Http.Telemetry.ServerLifecycle :=
    { method := method, routeTemplate := routeTemplate, outcome := outcome,
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
  let startDup := startParsed 2 sh2DupFields
  let startTe := startParsed 3 sh2TeFields
  let startFixed := startParsed 4 sh2FixedFields
  let startChunk := startParsed 5 sh2ChunkFields
  let startTrailer := startParsed 6 sh2TrailerFields
  let lifecycleMalformed : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal none none (if isSink then .response { code := 400 } else .failure .parse)
  let lifecycleHeadLimit : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal none none (.response { code := 431 })
  let lifecycleDup : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal (some .post) (some template) (.response { code := 400 })
  let lifecycleTe : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal (some .post) (some template) (.response { code := 501 })
  let lifecycleFixed : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal (some .post) (some template) (.response { code := 413 })
  let lifecycleChunk : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some template,
      outcome := .failure .bodyTooLarge,
      bytes := { requestBytes := 4, responseBytes := 0 }, durationMs := some 42 }
  let lifecycleTrailer : Http.Telemetry.ServerLifecycle :=
    lifecycleRefusal (some .post) (some template) (.failure .refused)
  let expectedStarts : Array ServerStart :=
    if isSink then
      let startExpect := startParsed 5 sh5RefuseExpectFields
      let startChunkS := startParsed 6 sh2ChunkFields
      let startTrailerS := startParsed 7 sh2TrailerFields
      #[startMalformed, startHeadLimit, startDup, startTe, startFixed, startExpect,
        startChunkS, startTrailerS]
    else
      #[startMalformed, startHeadLimit, startDup, startTe, startFixed, startChunk, startTrailer]
  let expectedLifecycles : Array Http.Telemetry.ServerLifecycle :=
    if isSink then
      #[lifecycleMalformed, lifecycleHeadLimit, lifecycleDup, lifecycleTe, lifecycleFixed,
        lifecycleRefusal (some .post) (some template) (.response { code := 417 }),
        lifecycleChunk, lifecycleTrailer]
    else
      #[lifecycleMalformed, lifecycleHeadLimit, lifecycleDup, lifecycleTe, lifecycleFixed,
        lifecycleChunk, lifecycleTrailer]
  let expectedCompletes : Array ServerComplete :=
    ((expectedStarts.toList.zip expectedLifecycles.toList).map fun pair =>
      { start := pair.1, lifecycle := pair.2 }).toArray
  let recOk ← checkTelemetryRecords
    (s!"{label}: the ServerStart records capture the parse-refusal and parsed-head rows",
     s!"{label}: the ServerComplete records pair each start with its lifecycle",
     s!"{label}: the observer receives the refusal lifecycles in order",
     "")
    expectedStarts expectedCompletes expectedLifecycles rec
  ok := recOk && ok
  let triple := #["onStart", "onComplete", "observer.onServerComplete"]
  let expectedEvents := (List.range rows).foldl (fun acc _ => acc ++ triple) (#[] : Array String)
  ok := (← checkEventSequence
    s!"{label}: every refusal completes start, complete, and one observer call in order"
    expectedEvents rec) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the refusal exchanges produce their wire outcomes"
        s!"the client failed: {error}"
      ok := false
  | .ok outcomes => do
      let expectedCount := if isSink then 8 else 7
      ok := (← checkEq s!"{label}: all refusal exchanges arrive"
        expectedCount outcomes.size) && ok
      if isSink then
        match outcomes[0]?, outcomes[1]?, outcomes[2]?, outcomes[3]?, outcomes[4]?,
            outcomes[5]?, outcomes[6]?, outcomes[7]? with
        | some r0, some r1, some r2, some r3, some r4, some r5, some r6, some r7 => do
            ok := (← checkRefusalResponse
              s!"{label}: the malformed head receives the sink fixed 400 close" r0 400) && ok
            ok := (← checkRefusalResponse
              s!"{label}: the head over maxHeaderFields receives the existing 431 close" r1 431) && ok
            ok := (← checkRefusalResponse
              s!"{label}: duplicate Content-Length receives the existing 400 close" r2 400) && ok
            ok := (← checkRefusalResponse
              s!"{label}: unsupported final transfer coding receives the existing 501 close" r3 501) && ok
            ok := (← checkRefusalResponse
              s!"{label}: fixed body over maxBodyBytes receives the existing 413 close" r4 413) && ok
            ok := (← checkRefusalResponse
              s!"{label}: refused Expect receives the existing 417 close" r5 417) && ok
            ok := (← checkClosedEmpty
              s!"{label}: the chunked body over maxBodyBytes closes with no numeric response" r6) && ok
            ok := (← checkClosedEmpty
              s!"{label}: the trailer section over maxHeaderFields closes with no numeric response" r7) && ok
        | _, _, _, _, _, _, _, _ => do
            reportFailure s!"{label}: all eight sink refusal outcomes are present"
              s!"observed {outcomes.size}"
            ok := false
      else
        match outcomes[0]?, outcomes[1]?, outcomes[2]?, outcomes[3]?, outcomes[4]?,
            outcomes[5]?, outcomes[6]? with
        | some r0, some r1, some r2, some r3, some r4, some r5, some r6 => do
            ok := (← checkClosedEmpty
              s!"{label}: the malformed head closes with no response bytes" r0) && ok
            ok := (← checkRefusalResponse
              s!"{label}: the head over maxHeaderFields receives the existing 431 close" r1 431) && ok
            ok := (← checkRefusalResponse
              s!"{label}: duplicate Content-Length receives the existing 400 close" r2 400) && ok
            ok := (← checkRefusalResponse
              s!"{label}: unsupported final transfer coding receives the existing 501 close" r3 501) && ok
            ok := (← checkRefusalResponse
              s!"{label}: fixed body over maxBodyBytes receives the existing 413 close" r4 413) && ok
            ok := (← checkClosedEmpty
              s!"{label}: the chunked body over maxBodyBytes closes with no numeric response" r5) && ok
            ok := (← checkClosedEmpty
              s!"{label}: the trailer section over maxHeaderFields closes with no numeric response" r6) && ok
        | _, _, _, _, _, _, _ => do
            reportFailure s!"{label}: all seven streaming refusal outcomes are present"
              s!"observed {outcomes.size}"
            ok := false
  let calls ← handlerCalls.get
  let allowedTargets := ["/single/refuse/chunk", "/single/refuse/trailer"]
  let unexpected := calls.filter fun target => !allowedTargets.contains target
  ok := (← checkThat
    s!"{label}: no pre-dispatch refusal invokes the handler"
    s!"observed handler targets {reprStr calls}"
    unexpected.isEmpty) && ok
  pure ok

def runSh5SingleRefuse : IO Bool := do
  let stream ← runSh5SingleRefuseKind false "SH5-SINGLE-REFUSE(streaming)"
  let sink ← runSh5SingleRefuseKind true "SH5-SINGLE-REFUSE(sink)"
  pure (stream && sink)

/-! ### SH5-SINGLE-STREAM — streamed payload byte accounting on both single routes -/

def sh5StreamRequestPieces : List ByteArray := ["abcd".toUTF8, "efghij".toUTF8]
def sh5StreamRequestBody : ByteArray :=
  sh5StreamRequestPieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
def sh5StreamFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Transfer-Encoding", "chunked")]
def sh5StreamRequest : ByteArray :=
  requestWithBody "POST" "/single/stream" sh5StreamFields (chunkedFraming sh5StreamRequestPieces)
def sh5StreamResponsePieces : List ByteArray := ["ab".toUTF8, "cde".toUTF8]
def sh5StreamSinkPieces : List ByteArray := ["sha".toUTF8, "ke".toUTF8]

def runSh5SingleStreamStreaming : IO Bool := do
  let label := "SH5-SINGLE-STREAM(streaming)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042]
  let template : Http.Telemetry.RouteTemplate := { text := "/s5/stream/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single/stream" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let body ← sh5DrainPinned request.body
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 }, body := some (unknownLengthSource sh5StreamResponsePieces) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client sh5StreamRequest
      readOneOrThrow client
  let run ← withSingleStreamRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the streamed response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      let expectedBody := sh5StreamResponsePieces.foldl (fun acc p => acc ++ p) ByteArray.empty
      let expectedFraming := chunkedFraming sh5StreamResponsePieces
      ok := (← checkEq s!"{label}: the response carries chunked Transfer-Encoding"
        #["chunked"] (headerValues parsed.headers "Transfer-Encoding")) && ok
      ok := (← checkThat s!"{label}: the wire framing excludes chunk lines and terminal chunk"
        "the wire bytes after the head are not the exact chunked payload framing"
        (bytesAfterHead parsed.wire == some expectedFraming)) && ok
      let obs ← observations.get
      ok := (← checkSh5Normalish label parsed obs rec template sh5StreamFields
        sh5StreamRequestBody expectedBody sh5StreamRequestBody.size expectedBody.size
        "/single/stream") && ok
      pure ok

def runSh5SingleStreamSink : IO Bool := do
  let label := "SH5-SINGLE-STREAM(sink)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042]
  let template : Http.Telemetry.RouteTemplate := { text := "/s5/stream/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single/stream" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let sinkWrites ← IO.mkRef (#[] : Array Http.Server.ResponseSinkStatus)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let body ← sh5DrainStreaming request
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      rec.events.modify fun xs => xs.push "handler")
    let head : Http.Server.StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
      let status1 ← ResponseSink.write sink sh5StreamSinkPieces[0]!
      let status2 ← ResponseSink.write sink sh5StreamSinkPieces[1]!
      let status3 ← ResponseSink.end sink
      pinnedIO (sinkWrites.modify fun xs => ((xs.push status1).push status2).push status3)
    pure (.streaming head { trailers := #[], produce := producer })
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client sh5StreamRequest
      readOneOrThrow client
  let run ← withSingleSinkRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the streamed response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      let expectedBody := sh5StreamSinkPieces.foldl (fun acc p => acc ++ p) ByteArray.empty
      let expectedFraming := chunkedFraming sh5StreamSinkPieces
      ok := (← checkEq s!"{label}: the response carries chunked Transfer-Encoding"
        #["chunked"] (headerValues parsed.headers "Transfer-Encoding")) && ok
      ok := (← checkThat s!"{label}: the wire framing excludes chunk lines and terminal chunk"
        "the wire bytes after the head are not the exact chunked payload framing"
        (bytesAfterHead parsed.wire == some expectedFraming)) && ok
      let writes ← sinkWrites.get
      ok := (← checkEq s!"{label}: the sink producer's two writes and its end succeed"
        #[ResponseSinkStatus.ok, ResponseSinkStatus.ok, ResponseSinkStatus.ok] writes) && ok
      let obs ← observations.get
      ok := (← checkSh5Normalish label parsed obs rec template sh5StreamFields
        sh5StreamRequestBody expectedBody sh5StreamRequestBody.size expectedBody.size
        "/single/stream") && ok
      pure ok

def runSh5SingleStream : IO Bool := do
  let stream ← runSh5SingleStreamStreaming
  let sink ← runSh5SingleStreamSink
  pure (stream && sink)

/-! ### SH5-SINGLE-LOCAL — handler Pinned.withLocal local on both single routes -/

def sh5LocalTemplateOne : Http.Telemetry.RouteTemplate := { text := "/single/local/{id}/first" }
def sh5LocalTemplateTwo : Http.Telemetry.RouteTemplate := { text := "/single/local/{id}/second" }
def sh5LocalFields : List (String × String) := [("Host", "127.0.0.1")]
def sh5LocalRequestOne : ByteArray := requestWithBody "GET" "/single/local/first" sh5LocalFields
def sh5LocalRequestTwo : ByteArray := requestWithBody "GET" "/single/local/second" sh5LocalFields
def sh5LocalBodyOne : ByteArray := "one".toUTF8
def sh5LocalBodyTwo : ByteArray := "two".toUTF8

def sh5LocalTelemetry (rec : Recorder) (clock : DeterministicClock)
    (supplied : IO.Ref (Array LeanIn.Task.Local)) : ServerTelemetry :=
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single/local/first" then some sh5LocalTemplateOne
    else if head.target == "/single/local/second" then some sh5LocalTemplateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  rec.telemetry routeTemplate clock.nowMs localContext

def sh5LocalClient : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
  withClient port fun client => do
    LeanIn.Net.Tcp.send client sh5LocalRequestOne
    let first ← readOneOrThrow client
    LeanIn.Net.Tcp.send client sh5LocalRequestTwo
    let second ← readOneOrThrow client
    pure #[first, second]

def checkSh5Local (label : String) (rec : Recorder)
    (responses : Array ParsedResponse) (observations : Array LocalObservation)
    (supplied : Array LeanIn.Task.Local) : IO Bool := do
  let mut ok := true
  match responses[0]?, responses[1]? with
  | some first, some second => do
      ok := (← checkThat
        s!"{label}: the first keep-alive response is 200 with the first handler body"
        s!"observed status {first.statusCode} and body {describeBytes first.body}"
        (first.statusCode == 200 && first.body == sh5LocalBodyOne)) && ok
      ok := (← checkThat
        s!"{label}: the second keep-alive response is 200 with the second handler body"
        s!"observed status {second.statusCode} and body {describeBytes second.body}"
        (second.statusCode == 200 && second.body == sh5LocalBodyTwo)) && ok
  | _, _ => do
      reportFailure s!"{label}: both keep-alive responses arrive"
        "fewer than two responses were read"
      ok := false
  let targets := observations.map fun o => o.target
  ok := (← checkEq s!"{label}: the handler runs once per keep-alive request in order"
    #["/single/local/first", "/single/local/second"] targets) && ok
  match observations[0]?, observations[1]?, supplied[0]?, supplied[1]? with
  | some o0, some o1, some s0, some s1 => do
      ok := (← checkThat
        s!"{label}: the two supplied locals are distinct and carry non-absent TraceContexts"
        "the supplied locals were equal or absent"
        (!localsEqual s0 s1 && !s0.traceContext.isAbsent && !s1.traceContext.isAbsent)) && ok
      ok := (← checkThat
        s!"{label}: the first handler observes the first request's supplied TraceContext and request id"
        s!"expected {reprStr s0.traceContext} id {s0.requestId}, observed {reprStr o0.beforeNested.traceContext} id {o0.beforeNested.requestId}"
        (localsEqual o0.beforeNested s0 &&
          o0.beforeNested.traceContext == s0.traceContext)) && ok
      ok := (← checkThat
        s!"{label}: the second handler observes the second request's distinct TraceContext and request id"
        s!"expected {reprStr s1.traceContext} id {s1.requestId}, observed {reprStr o1.beforeNested.traceContext} id {o1.beforeNested.requestId}"
        (localsEqual o1.beforeNested s1 &&
          o1.beforeNested.traceContext == s1.traceContext &&
          o1.beforeNested.traceContext != o0.beforeNested.traceContext)) && ok
      ok := (← checkThat
        s!"{label}: a nested Pinned.withLocal computation observes its own lexical local"
        "the nested computation did not observe the nested local"
        (localsEqual o0.nested nestedLocal && localsEqual o1.nested nestedLocal)) && ok
      ok := (← checkThat
        s!"{label}: the request local is restored after the nested Pinned.withLocal scope"
        "the local after the nested scope did not equal the request local"
        (localsEqual o0.afterNested o0.beforeNested &&
          localsEqual o1.afterNested o1.beforeNested)) && ok
  | _, _, _, _ => do
      reportFailure s!"{label}: the handler and localContext observations are recorded"
        s!"observed {observations.size} handler observations and {supplied.size} supplied locals"
      ok := false
  let startOne : ServerStart :=
    { requestId := 0, parseRefusal := false, method := some .get,
      routeTemplate := some sh5LocalTemplateOne, headers := sh5LocalFields.toArray }
  let startTwo : ServerStart :=
    { requestId := 1, parseRefusal := false, method := some .get,
      routeTemplate := some sh5LocalTemplateTwo, headers := sh5LocalFields.toArray }
  let lifecycleOne : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some sh5LocalTemplateOne,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := sh5LocalBodyOne.size },
      durationMs := some 42 }
  let lifecycleTwo : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some sh5LocalTemplateTwo,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := sh5LocalBodyTwo.size },
      durationMs := some 42 }
  let recOk ← checkTelemetryRecords
    (s!"{label}: the two ServerStart records pair each request with its route template",
     s!"{label}: the two ServerComplete records pair each request with its own lifecycle",
     s!"{label}: the observer receives exactly two matching lifecycles in order",
     "")
    #[startOne, startTwo]
    #[{ start := startOne, lifecycle := lifecycleOne },
      { start := startTwo, lifecycle := lifecycleTwo }]
    #[lifecycleOne, lifecycleTwo] rec
  ok := recOk && ok
  ok := (← checkEventSequence
    s!"{label}: both keep-alive requests run start, handler, complete, and one observer call in order"
    #["onStart", "handler", "onComplete", "observer.onServerComplete",
      "onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
  ok := (← checkTargetsAbsent
    s!"{label}: the raw request targets are absent from the telemetry records"
    ["/single/local/first", "/single/local/second"] rec) && ok
  pure ok

def runSh5SingleLocalStream : IO Bool := do
  let label := "SH5-SINGLE-LOCAL(streaming)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042, 14000, 14042]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let telemetry := sh5LocalTelemetry rec clock supplied
  let observations ← IO.mkRef (#[] : Array LocalObservation)
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let before ← LeanIn.Runtime.Pinned.«local»
    let nested ← LeanIn.Runtime.Pinned.withLocal nestedLocal LeanIn.Runtime.Pinned.«local»
    let after ← LeanIn.Runtime.Pinned.«local»
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push
        { target := target, beforeNested := before, nested := nested, afterNested := after }
      rec.events.modify fun xs => xs.push "handler")
    if target == "/single/local/first" then
      pure { status := { code := 200 }, body := some (finiteSource sh5LocalBodyOne) }
    else if target == "/single/local/second" then
      pure { status := { code := 200 }, body := some (finiteSource sh5LocalBodyTwo) }
    else
      pure { status := { code := 404 } }
  let run ← withSingleStreamRoute 1 handler sh5LocalClient (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let obsArr ← observations.get
      let supArr ← supplied.get
      ok := (← checkSh5Local label rec responses obsArr supArr) && ok
      pure ok

def runSh5SingleLocalSink : IO Bool := do
  let label := "SH5-SINGLE-LOCAL(sink)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [14000, 14042, 14000, 14042]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let telemetry := sh5LocalTelemetry rec clock supplied
  let observations ← IO.mkRef (#[] : Array LocalObservation)
  let handler : PinnedResponsePlanHandler Unit := fun () request => do
    let before ← LeanIn.Runtime.Pinned.«local»
    let nested ← LeanIn.Runtime.Pinned.withLocal nestedLocal LeanIn.Runtime.Pinned.«local»
    let after ← LeanIn.Runtime.Pinned.«local»
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push
        { target := target, beforeNested := before, nested := nested, afterNested := after }
      rec.events.modify fun xs => xs.push "handler")
    if target == "/single/local/first" then
      pure (.finite { status := { code := 200 }, body := some (finiteSource sh5LocalBodyOne) })
    else if target == "/single/local/second" then
      pure (.finite { status := { code := 200 }, body := some (finiteSource sh5LocalBodyTwo) })
    else
      pure (.finite { status := { code := 404 } })
  let run ← withSingleSinkRoute 1 handler sh5LocalClient (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: the route reports no connection failure" 0 run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      let obsArr ← observations.get
      let supArr ← supplied.get
      ok := (← checkSh5Local label rec responses obsArr supArr) && ok
      pure ok

def runSh5SingleLocal : IO Bool := do
  let stream ← runSh5SingleLocalStream
  let sink ← runSh5SingleLocalSink
  pure (stream && sink)

/-! ### SH5-SINGLE-INERT — omitted and explicit none preserve both single routes -/

def sh5InertResponseBody : ByteArray := "hello".toUTF8
def sh5InertStreamPieces : List ByteArray := ["ab".toUTF8, "cde".toUTF8]
def sh5InertStreamBody : ByteArray :=
  sh5InertStreamPieces.foldl (fun acc p => acc ++ p) ByteArray.empty
def sh5InertLimits : RequestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 }
def sh5InertGetOne : ByteArray :=
  requestWithBody "GET" "/single/inert/ok" [("Host", "127.0.0.1")]
def sh5InertGetTwo : ByteArray :=
  requestWithBody "GET" "/single/inert/ok2" [("Host", "127.0.0.1")]
def sh5InertMalformedRequest : ByteArray :=
  "GET /single/inert/malformed HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8
def sh5InertHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/single/inert/431" sh2HeadLimitFields
def sh5InertFixedRequest : ByteArray :=
  requestWithBody "POST" "/single/inert/413" sh2FixedFields sh2FixedBody
def sh5InertDupRequest : ByteArray :=
  requestWithBody "POST" "/single/inert/400" sh2DupFields
def sh5InertTeRequest : ByteArray :=
  requestWithBody "POST" "/single/inert/501" sh2TeFields
def sh5InertStreamRequest : ByteArray :=
  requestWithBody "GET" "/single/inert/stream" [("Host", "127.0.0.1")]

structure Sh5InertResult where
  normalOne : ParsedResponse
  normalTwo : ParsedResponse
  malformed : ReadOutcome
  refusal431 : ReadOutcome
  refusal413 : ReadOutcome
  refusal400 : ReadOutcome
  refusal501 : ReadOutcome
  streamed : ParsedResponse

def sh5OutcomeWire : ReadOutcome → ByteArray
  | .complete response => response.wire
  | .closed _ _ => ByteArray.empty
  | .failed _ => ByteArray.empty

def sh5InertWireEqual (a b : Sh5InertResult) : Bool :=
  a.normalOne.wire == b.normalOne.wire && a.normalTwo.wire == b.normalTwo.wire &&
  sh5OutcomeWire a.malformed == sh5OutcomeWire b.malformed &&
  sh5OutcomeWire a.refusal431 == sh5OutcomeWire b.refusal431 &&
  sh5OutcomeWire a.refusal413 == sh5OutcomeWire b.refusal413 &&
  sh5OutcomeWire a.refusal400 == sh5OutcomeWire b.refusal400 &&
  sh5OutcomeWire a.refusal501 == sh5OutcomeWire b.refusal501 &&
  a.streamed.wire == b.streamed.wire

def sh5InertClient : Nat → LeanIn.Task.EAsync IO.Error Sh5InertResult := fun port => do
  let pair ← withClient port fun client => do
    LeanIn.Net.Tcp.send client sh5InertGetOne
    let one ← readOneOrThrow client
    LeanIn.Net.Tcp.send client sh5InertGetTwo
    let two ← readOneOrThrow client
    pure (one, two)
  let malformed ← exchangeOutcome port sh5InertMalformedRequest
  let refusal431 ← exchangeOutcome port sh5InertHeadLimitRequest
  let refusal413 ← exchangeOutcome port sh5InertFixedRequest
  let refusal400 ← exchangeOutcome port sh5InertDupRequest
  let refusal501 ← exchangeOutcome port sh5InertTeRequest
  let streamed ← exchangeOne port sh5InertStreamRequest
  pure
    { normalOne := pair.1
      normalTwo := pair.2
      malformed := malformed
      refusal431 := refusal431
      refusal413 := refusal413
      refusal400 := refusal400
      refusal501 := refusal501
      streamed := streamed }

def checkSh5InertMode (isSink : Bool) (label : String)
    (run : SingleRun Sh5InertResult) (observations : Array InertObservation) :
    IO (Option Sh5InertResult × Bool) := do
  let mut ok := true
  ok := (← checkSh5RouteOk label run) && ok
  ok := (← checkEq s!"{label}: onBodyFailure receives the expected contained failures"
    (if isSink then 0 else 1) run.failures.size) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inert exchanges complete"
        s!"the client failed: {error}"
      pure (none, false)
  | .ok result => do
      let normalOk (response : ParsedResponse) : Bool :=
        response.statusCode == 200 && response.body == sh5InertResponseBody &&
        headerValues response.headers "Content-Length" ==
          #[toString sh5InertResponseBody.size] &&
        headerValues response.headers "Connection" == #[]
      ok := (← checkThat
        s!"{label}: the keep-alive normal GET keeps its 200 exact-body baseline"
        s!"status {result.normalOne.statusCode}, body {describeBytes result.normalOne.body}, headers {reprStr result.normalOne.headers}"
        (normalOk result.normalOne)) && ok
      ok := (← checkThat
        s!"{label}: the second keep-alive request keeps its 200 exact-body baseline"
        s!"status {result.normalTwo.statusCode}, body {describeBytes result.normalTwo.body}, headers {reprStr result.normalTwo.headers}"
        (normalOk result.normalTwo)) && ok
      let streamedOk : Bool :=
        result.streamed.statusCode == 200 && result.streamed.body == sh5InertStreamBody &&
        headerValues result.streamed.headers "Transfer-Encoding" == #["chunked"] &&
        bytesAfterHead result.streamed.wire == some (chunkedFraming sh5InertStreamPieces)
      ok := (← checkThat
        s!"{label}: the streamed response keeps its exact decoded body and chunked framing"
        s!"status {result.streamed.statusCode}, body {describeBytes result.streamed.body}, headers {reprStr result.streamed.headers}"
        streamedOk) && ok
      if isSink then
        ok := (← checkRefusalResponse
          s!"{label}: the malformed head receives the sink fixed 400 close" result.malformed 400) && ok
      else
        ok := (← checkClosedEmpty
          s!"{label}: the malformed head closes with no response bytes" result.malformed) && ok
      ok := (← checkRefusalResponse
        s!"{label}: the head over maxHeaderFields receives the existing 431 close"
        result.refusal431 431) && ok
      ok := (← checkRefusalResponse
        s!"{label}: fixed body over maxBodyBytes receives the existing 413 close"
        result.refusal413 413) && ok
      ok := (← checkRefusalResponse
        s!"{label}: duplicate Content-Length receives the existing 400 close"
        result.refusal400 400) && ok
      ok := (← checkRefusalResponse
        s!"{label}: unsupported final transfer coding receives the existing 501 close"
        result.refusal501 501) && ok
      let targets := observations.map fun o => o.target
      ok := (← checkEq s!"{label}: the handler runs for the two normal requests and streamed request in order"
        #["/single/inert/ok", "/single/inert/ok2", "/single/inert/stream"] targets) && ok
      let defaultLocalOk (observation : InertObservation) : Bool :=
        observation.taskLocal.requestId == 0 && observation.taskLocal.traceContext.isAbsent &&
        observation.taskLocal.deadline == none && observation.taskLocal.trace == ""
      let describeLocals := String.intercalate ", "
        (observations.toList.map fun observation =>
          s!"id={observation.taskLocal.requestId} trace={reprStr observation.taskLocal.traceContext}")
      ok := (← checkThat
        s!"{label}: every handler observes the default Task.Local with absent TraceContext and request id 0"
        s!"observed locals [{describeLocals}]"
        (observations.all defaultLocalOk)) && ok
      pure (some result, ok)

structure Sh5InertModeRun where
  run : SingleRun Sh5InertResult
  observations : Array InertObservation

def runSh5InertMode (isSink : Bool) (mode : TelemetryMode) :
    IO (Option Sh5InertModeRun) := do
  let observations ← IO.mkRef (#[] : Array InertObservation)
  let run : SingleRun Sh5InertResult ←
    if isSink then do
      let handler : PinnedResponsePlanHandler Unit := fun () request => do
        let ctxLocal ← LeanIn.Runtime.Pinned.«local»
        let _ ← sh5DrainStreaming request
        let target := request.head.target
        pinnedIO (observations.modify fun xs => xs.push { target := target, taskLocal := ctxLocal })
        if target == "/single/inert/stream" then do
          let head : Http.Server.StreamingResponseHead :=
            { version := Version.http11, status := { code := 200 }, headers := #[] }
          let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
            let _ ← ResponseSink.write sink sh5InertStreamPieces[0]!
            let _ ← ResponseSink.write sink sh5InertStreamPieces[1]!
            let _ ← ResponseSink.end sink
            pure ()
          pure (.streaming head { trailers := #[], produce := producer })
        else
          pure (.finite { status := { code := 200 },
                          body := some (finiteSource sh5InertResponseBody) })
      withSingleSinkRoute 7 handler sh5InertClient (requestLimits := sh5InertLimits) (mode := mode)
    else do
      let handler : PinnedStreamingHandler Unit := fun () request => do
        let ctxLocal ← LeanIn.Runtime.Pinned.«local»
        let _ ← sh5DrainPinned request.body
        let target := request.head.target
        pinnedIO (observations.modify fun xs => xs.push { target := target, taskLocal := ctxLocal })
        if target == "/single/inert/stream" then
          pure { status := { code := 200 }, body := some (unknownLengthSource sh5InertStreamPieces) }
        else
          pure { status := { code := 200 }, body := some (finiteSource sh5InertResponseBody) }
      withSingleStreamRoute 7 handler sh5InertClient (requestLimits := sh5InertLimits) (mode := mode)
  let obs ← observations.get
  pure (some { run := run, observations := obs })

def runSh5InertKind (isSink : Bool) (labelPrefix : String) : IO Bool := do
  match ← runSh5InertMode isSink .omitted with
  | none => pure false
  | some omitted => do
      let mut ok := true
      let omittedLabel := s!"{labelPrefix}(omitted)"
      let omittedCheck ← checkSh5InertMode isSink omittedLabel omitted.run omitted.observations
      ok := omittedCheck.2 && ok
      match ← runSh5InertMode isSink (.explicit none) with
      | none => pure false
      | some noneRun => do
          let noneLabel := s!"{labelPrefix}(explicit none)"
          let noneCheck ← checkSh5InertMode isSink noneLabel noneRun.run noneRun.observations
          ok := noneCheck.2 && ok
          match omittedCheck.1, noneCheck.1 with
          | some left, some right => do
              ok := (← checkThat
                s!"{labelPrefix}: omitted and explicit none produce identical wire bytes"
                "the inert wire bytes differ between omitted and explicit none"
                (sh5InertWireEqual left right)) && ok
              let sameObs := omitted.observations.size == noneRun.observations.size &&
                (List.range omitted.observations.size).all fun index =>
                  match omitted.observations[index]?, noneRun.observations[index]? with
                  | some a, some b =>
                      a.target == b.target && localsEqual a.taskLocal b.taskLocal
                  | _, _ => false
              ok := (← checkThat
                s!"{labelPrefix}: omitted and explicit none produce identical handler observations"
                "the handler observations differ between omitted and explicit none"
                sameObs) && ok
          | _, _ => do
              reportFailure
                s!"{labelPrefix}: omitted and explicit none produce identical wire bytes and handler observations"
                "at least one inert mode did not complete its exchanges"
              ok := false
          pure ok

def runSh5SingleInert : IO Bool := do
  let stream ← runSh5InertKind false "SH5-SINGLE-INERT(streaming)"
  let sink ← runSh5InertKind true "SH5-SINGLE-INERT(sink)"
  pure (stream && sink)

/-! ## Slice 6 — pass-2 completeness regression guards -/

def sh6BytesHex (bytes : ByteArray) : String :=
  String.join (bytes.toList.map fun byte =>
    let n := byte.toNat
    String.ofList [hexDigitLower (n / 16), hexDigitLower (n % 16)])

def sh6DescribeLocal (ctx : LeanIn.Task.Local) : String :=
  s!"id={ctx.requestId} trace={reprStr ctx.traceContext}"

def sh6CheckGroupOk {α : Type} (label : String) (run : GroupRun α) : IO Bool :=
  match run.routeOutcome with
  | .ok () => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | .error error => do
      reportFailure s!"{label}: the route returns .ok ()" s!"observed .error {error}"
      pure false

def sh6ParseFiniteResponse (wire : ByteArray) : Except String ParsedResponse := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => throw s!"the response head does not parse: {reprStr error}"
  | .ok (head, rest) =>
      pure { version := head.version, statusCode := head.status.code,
             headers := head.headers, body := rest, wire := wire }

def sh6CheckHeadRest (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedRest : ByteArray) : IO Bool := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure label s!"the response head does not parse: {reprStr error}"
      pure false
  | .ok (head, rest) => do
      let statusOk ← checkEq s!"{label}: the response status is {expectedStatus}"
        expectedStatus head.status.code
      let restOk ← checkEqBytes
        s!"{label}: the bytes after the head are the exact expected payload"
        expectedRest rest
      pure (statusOk && restOk)

def sh6RetireTcpConnection (port : Nat) : IO Unit := do
  try
    let _ ← IO.Process.output
      { cmd := "timeout", args := #["2s", "bash", "-c", s!"exec 3<>/dev/tcp/127.0.0.1/{port}"] }
    pure ()
  catch _ => pure ()

def sh6CheckLocalPair (label : String) (rec : Recorder)
    (responses : Array ParsedResponse) (observations : Array LocalObservation)
    (supplied : Array LeanIn.Task.Local)
    (templateOne templateTwo : Http.Telemetry.RouteTemplate)
    (fields : List (String × String))
    (targetOne targetTwo : String) (bodyOne bodyTwo : ByteArray) : IO Bool := do
  let mut ok := true
  match responses[0]?, responses[1]? with
  | some first, some second => do
      ok := (← checkThat
        s!"{label}: the first response is 200 with the first handler body"
        s!"observed status {first.statusCode} and body {describeBytes first.body}"
        (first.statusCode == 200 && first.body == bodyOne)) && ok
      ok := (← checkThat
        s!"{label}: the second response is 200 with the second handler body"
        s!"observed status {second.statusCode} and body {describeBytes second.body}"
        (second.statusCode == 200 && second.body == bodyTwo)) && ok
  | _, _ => do
      reportFailure s!"{label}: both responses arrive"
        "fewer than two responses were read"
      ok := false
  let targets := observations.map fun o => o.target
  ok := (← checkEq s!"{label}: the handler runs once per request in order"
    #[targetOne, targetTwo] targets) && ok
  match observations[0]?, observations[1]?, supplied[0]?, supplied[1]? with
  | some o0, some o1, some s0, some s1 => do
      ok := (← checkThat
        s!"{label}: the two supplied locals are distinct and carry non-absent TraceContexts"
        "the supplied locals were equal or absent"
        (!localsEqual s0 s1 && !s0.traceContext.isAbsent && !s1.traceContext.isAbsent)) && ok
      ok := (← checkThat
        s!"{label}: the first handler observes the first request's supplied TraceContext and request id"
        s!"expected {reprStr s0.traceContext} id {s0.requestId}, observed {reprStr o0.beforeNested.traceContext} id {o0.beforeNested.requestId}"
        (localsEqual o0.beforeNested s0 &&
          o0.beforeNested.traceContext == s0.traceContext)) && ok
      ok := (← checkThat
        s!"{label}: the second handler observes the second request's distinct TraceContext and request id"
        s!"expected {reprStr s1.traceContext} id {s1.requestId}, observed {reprStr o1.beforeNested.traceContext} id {o1.beforeNested.requestId}"
        (localsEqual o1.beforeNested s1 &&
          o1.beforeNested.traceContext == s1.traceContext &&
          o1.beforeNested.traceContext != o0.beforeNested.traceContext)) && ok
  | _, _, _, _ => do
      reportFailure s!"{label}: the handler and localContext observations are recorded"
        s!"observed {observations.size} handler observations and {supplied.size} supplied locals"
      ok := false
  let startOne : ServerStart :=
    { requestId := 0, parseRefusal := false, method := some .get,
      routeTemplate := some templateOne, headers := fields.toArray }
  let startTwo : ServerStart :=
    { requestId := 1, parseRefusal := false, method := some .get,
      routeTemplate := some templateTwo, headers := fields.toArray }
  let lifecycleOne : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some templateOne,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := bodyOne.size },
      durationMs := some 42 }
  let lifecycleTwo : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some templateTwo,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := bodyTwo.size },
      durationMs := some 42 }
  let recOk ← checkTelemetryRecords
    (s!"{label}: the two ServerStart records pair each request with its route template",
     s!"{label}: the two ServerComplete records pair each request with its own lifecycle",
     s!"{label}: the observer receives exactly two matching lifecycles in order",
     "")
    #[startOne, startTwo]
    #[{ start := startOne, lifecycle := lifecycleOne },
      { start := startTwo, lifecycle := lifecycleTwo }]
    #[lifecycleOne, lifecycleTwo] rec
  ok := recOk && ok
  ok := (← checkEventSequence
    s!"{label}: both requests run start, handler, complete, and one observer call in order"
    #["onStart", "handler", "onComplete", "observer.onServerComplete",
      "onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
  ok := (← checkTargetsAbsent
    s!"{label}: the raw request targets are absent from the telemetry records"
    [targetOne, targetTwo] rec) && ok
  pure ok

/-! ### SH6-CONTROL — same-run affirmative control for target-absence detector -/

def runSh6Control : IO Bool := do
  let rawTarget := "/sh6-control/raw-target-42"
  let dirtyTemplate : Http.Telemetry.RouteTemplate := { text := rawTarget }
  let dirtyStart : ServerStart :=
    { requestId := 3, parseRefusal := false, method := some .get,
      routeTemplate := some dirtyTemplate, headers := #[] }
  let dirtyLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some dirtyTemplate,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
  let dirtyComplete : ServerComplete := { start := dirtyStart, lifecycle := dirtyLifecycle }
  let cleanTemplate : Http.Telemetry.RouteTemplate := { text := "/sh6-control/{id}" }
  let cleanStart : ServerStart :=
    { requestId := 0, parseRefusal := false, method := some .get,
      routeTemplate := some cleanTemplate, headers := #[] }
  let cleanLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some cleanTemplate,
      outcome := .response { code := 200 },
      bytes := { requestBytes := 0, responseBytes := 5 }, durationMs := some 42 }
  let cleanComplete : ServerComplete := { start := cleanStart, lifecycle := cleanLifecycle }
  let mut ok := true
  ok := (← checkThat
    "SH6-CONTROL: recordContainsTarget flags a synthetic ServerStart whose template carries the raw target"
    "the detector did not flag the synthetic target-carrying ServerStart"
    (recordContainsTarget rawTarget #[dirtyStart] #[] #[])) && ok
  ok := (← checkThat
    "SH6-CONTROL: recordContainsTarget flags a synthetic complete and lifecycle carrying the raw target"
    "the detector did not flag the synthetic target-carrying complete/lifecycle"
    (recordContainsTarget rawTarget #[cleanStart] #[dirtyComplete] #[dirtyLifecycle])) && ok
  ok := (← checkThat
    "SH6-CONTROL: targetsAbsent rejects a synthetic record containing the raw target"
    "targetsAbsent accepted the target-carrying record"
    (!targetsAbsent [rawTarget] #[dirtyStart] #[dirtyComplete] #[dirtyLifecycle])) && ok
  ok := (← checkThat
    "SH6-CONTROL: recordContainsTarget does not flag a clean synthetic record"
    "the detector flagged a clean synthetic record"
    (!recordContainsTarget rawTarget #[cleanStart] #[cleanComplete] #[cleanLifecycle])) && ok
  ok := (← checkThat
    "SH6-CONTROL: targetsAbsent accepts a clean synthetic record"
    "targetsAbsent rejected a clean synthetic record"
    (targetsAbsent [rawTarget] #[cleanStart] #[cleanComplete] #[cleanLifecycle])) && ok
  pure ok

/-! ### SH6-UPGRADE — upgrade route active telemetry -/

def withSh6UpgradeRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256))
    (onRefusal : HandoverRefusal → IO Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match mode with
          | .omitted =>
              serveH1CarrierGroupPinnedStreamingUpgrade executor () 1
                (LeanIn.Runtime.loopback 0) handler onRefusal
                (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
          | .explicit telemetry? =>
              serveH1CarrierGroupPinnedStreamingUpgrade executor () 1
                (LeanIn.Runtime.loopback 0) handler onRefusal
                (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (telemetry? := telemetry?)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      finishGroupRun outcome server executor

def runSh6UpgradeNormal : IO Bool := do
  let label := "SH6-UPGRADE(normal)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [15000, 15042]
  let template : Http.Telemetry.RouteTemplate := { text := "/upgrade/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/upgrade/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let requestBody := "abcde".toUTF8
  let responseBody := "reply!".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size),
     ("Connection", "close")]
  let request := requestWithBody "POST" "/upgrade/123" fields requestBody
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () request => do
    let body ← sh5DrainPinned request.body
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      rec.events.modify fun xs => xs.push "handler")
    pure (.response { status := { code := 200 }, body := some (finiteSource responseBody) })
  let onRefusal : HandoverRefusal → IO Unit := fun _ => pure ()
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readToClose client
  let run ← withSh6UpgradeRoute 1 handler onRefusal client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the ordinary 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok wire => do
      match sh6ParseFiniteResponse wire with
      | .error detail => do
          reportFailure s!"{label}: the ordinary response parses" detail
          pure false
      | .ok parsed => do
          let obs ← observations.get
          ok := (← checkSh5Normalish label parsed obs rec template fields
            requestBody responseBody requestBody.size responseBody.size "/upgrade/123") && ok
          pure ok

def sh6HandoverBytes : ByteArray := "handover-ok".toUTF8

def runSh6UpgradeHandover : IO Bool := do
  let label := "SH6-UPGRADE(handover)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [15100, 15142]
  let template : Http.Telemetry.RouteTemplate := { text := "/upgrade/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/upgrade/handover" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Connection", "Upgrade"), ("Upgrade", "sh6-upgrade")]
  let request := requestWithBody "GET" "/upgrade/handover" fields
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () _ => do
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure (.handover
      { response := { status := { code := 101 } }
        continuation := fun _ channel => UpgradeChannel.send channel sh6HandoverBytes })
  let onRefusal : HandoverRefusal → IO Unit := fun _ => pure ()
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readToClose client
  let run ← withSh6UpgradeRoute 1 handler onRefusal client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the 101 head and continuation bytes"
        s!"the client failed: {error}"
      pure false
  | .ok wire => do
      ok := (← sh6CheckHeadRest label wire 101 sh6HandoverBytes) && ok
      let expectedStart : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some template, headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some template,
          outcome := .response { code := 101 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        (s!"{label}: one ServerStart records the parsed handover request",
         s!"{label}: one ServerComplete pairs the handover with its 101 lifecycle",
         s!"{label}: the observer receives exactly one 101 lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{label}: the handover callbacks bracket the handler and fire once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        s!"{label}: the raw handover target is absent from the telemetry records"
        ["/upgrade/handover"] rec) && ok
      pure ok

def runSh6UpgradeRefused : IO Bool := do
  let label := "SH6-UPGRADE(refused)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [15200, 15242]
  let template : Http.Telemetry.RouteTemplate := { text := "/upgrade/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/upgrade/refuse" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let request := requestWithBody "GET" "/upgrade/refuse" fields
  let refusalStatus : Http.Status := { code := 409 }
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () _ => do
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure (.handover
      { response := { status := refusalStatus }
        continuation := fun _ _ => pure () })
  let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
  let onRefusal : HandoverRefusal → IO Unit := fun refusal => sh5MutexPush refusals refusal
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readToClose client
  let run ← withSh6UpgradeRoute 1 handler onRefusal client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  let seen ← sh5MutexRead refusals
  ok := (← checkEq
    s!"{label}: onRefusal receives exactly the status-not-switching refusal"
    #[HandoverRefusal.statusNotSwitching refusalStatus] seen) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the refused connection closes with zero response bytes"
        s!"the client failed: {error}"
      pure false
  | .ok wire => do
      ok := (← checkEqBytes
        s!"{label}: the refused connection closes with zero response bytes"
        ByteArray.empty wire) && ok
      let expectedStart : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some template, headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some template,
          outcome := .failure .refused,
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        (s!"{label}: one ServerStart records the parsed refused request",
         s!"{label}: one ServerComplete pairs the start with the refused lifecycle",
         s!"{label}: the observer receives exactly one refused lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{label}: the refused handover runs start, handler, complete, and one observer call"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        s!"{label}: the raw refused target is absent from the telemetry records"
        ["/upgrade/refuse"] rec) && ok
      pure ok

def runSh6UpgradeLocal : IO Bool := do
  let label := "SH6-UPGRADE(local)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [15300, 15342, 15400, 15442]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let templateOne : Http.Telemetry.RouteTemplate := { text := "/upgrade/local/{op}/one" }
  let templateTwo : Http.Telemetry.RouteTemplate := { text := "/upgrade/local/{op}/two" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/upgrade/local/one" then some templateOne
    else if head.target == "/upgrade/local/two" then some templateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let observations ← IO.mkRef (#[] : Array LocalObservation)
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () request => do
    let before ← LeanIn.Runtime.Pinned.local
    let nested ← LeanIn.Runtime.Pinned.withLocal nestedLocal LeanIn.Runtime.Pinned.local
    let after ← LeanIn.Runtime.Pinned.local
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push
        { target := target, beforeNested := before, nested := nested, afterNested := after }
      rec.events.modify fun xs => xs.push "handler")
    if target == "/upgrade/local/one" then
      pure (.response { status := { code := 200 }, body := some (finiteSource "one".toUTF8) })
    else if target == "/upgrade/local/two" then
      pure (.response { status := { code := 200 }, body := some (finiteSource "two".toUTF8) })
    else
      pure (.response { status := { code := 404 } })
  let onRefusal : HandoverRefusal → IO Unit := fun _ => pure ()
  let fields : List (String × String) := [("Host", "127.0.0.1"), ("Connection", "close")]
  let requestOne := requestWithBody "GET" "/upgrade/local/one" fields
  let requestTwo := requestWithBody "GET" "/upgrade/local/two" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port => do
    let firstWire ← withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      readToClose client
    let secondWire ← withClient port fun client => do
      LeanIn.Net.Tcp.send client requestTwo
      readToClose client
    let first ← match sh6ParseFiniteResponse firstWire with
      | .ok parsed => pure parsed
      | .error detail => throw (.userError detail)
    let second ← match sh6ParseFiniteResponse secondWire with
      | .ok parsed => pure parsed
      | .error detail => throw (.userError detail)
    pure #[first, second]
  let run ← withSh6UpgradeRoute 2 handler onRefusal client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the two requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      ok := (← sh6CheckLocalPair label rec responses (← observations.get) (← supplied.get)
        templateOne templateTwo fields
        "/upgrade/local/one" "/upgrade/local/two" "one".toUTF8 "two".toUTF8) && ok
      pure ok

def runSh6Upgrade : IO Bool := do
  let normal ← runSh6UpgradeNormal
  let handover ← runSh6UpgradeHandover
  let refused ← runSh6UpgradeRefused
  let localOk ← runSh6UpgradeLocal
  pure (normal && handover && refused && localOk)

/-! ### SH6-TRANSPORT — deterministic transport failure terminal row -/

def sh6GatedSource (first second : ByteArray) (parked release : Sh3Gate) : BodySource :=
  { length := none
    openReader := do
      let pulls ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← pulls.modifyGet fun n => (n, n + 1)
        if index == 0 then pure (.piece first)
        else if index == 1 then do
          parked.signal
          release.wait
          pure (.piece second)
        else pure .end } }

def runSh6Transport : IO Bool := do
  let label := "SH6-TRANSPORT"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [18000, 18042]
  let template : Http.Telemetry.RouteTemplate := { text := "/transport/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/transport/fail" then some template else none
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let firstPiece := "AB".toUTF8
  let secondPiece : ByteArray := ByteArray.mk (Array.replicate 1048576 (120 : UInt8))
  let parked ← Sh3Gate.new
  let release ← Sh3Gate.new
  let handlerObservations ← IO.mkRef (#[] : Array InertObservation)
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let taskLocal ← LeanIn.Runtime.Pinned.local
    let target := request.head.target
    pinnedIO (do
      handlerObservations.modify fun xs => xs.push { target := target, taskLocal := taskLocal }
      rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 },
           body := some (sh6GatedSource firstPiece secondPiece parked release) }
  let fields : List (String × String) := [("Host", "127.0.0.1"), ("Connection", "close")]
  let request := requestWithBody "GET" "/transport/fail" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port => do
    let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    let outcome : Except IO.Error ByteArray ← try
        LeanIn.Net.Tcp.send client request
        let mut wire := ByteArray.empty
        let mut reading := true
        while reading do
          match ← LeanIn.Net.Tcp.recv client 65536 (some 5000) with
          | none => reading := false
          | some bytes =>
              wire := wire ++ bytes
              if (findSubBytes firstPiece wire).isSome then reading := false
        monadLift parked.wait
        let _ : Except IO.Error Unit ← try
            LeanIn.Net.Tcp.close client
            pure (.ok ())
          catch error => pure (.error error)
        monadLift release.signal
        pure (.ok wire)
      catch error => pure (.error error)
    match outcome with
    | .ok value => pure value
    | .error error => do
        let _ : Except IO.Error Unit ← try
            LeanIn.Net.Tcp.close client
            pure (.ok ())
          catch closeError => pure (.error closeError)
        throw error
  let run ← withStreamingRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client reads the first response piece before failure"
        s!"the client failed: {error}"
      pure false
  | .ok wire => do
      let firstChunkFraming :=
        (toHexLower firstPiece.size).toUTF8 ++ "\r\n".toUTF8 ++ firstPiece ++ "\r\n".toUTF8
      ok := (← sh6CheckHeadRest label wire 200 firstChunkFraming) && ok
      ok := (← checkThat
        s!"{label}: the client receives no bytes of the second response piece"
        "the second response piece appeared in the client wire bytes"
        (findSubBytes secondPiece wire).isNone) && ok
      let expectedStart : ServerStart :=
        { requestId := 0, parseRefusal := false, method := some .get,
          routeTemplate := some template, headers := fields.toArray }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some template,
          outcome := .failure .transport,
          bytes := { requestBytes := 0, responseBytes := firstPiece.size },
          durationMs := some 42 }
      let expectedComplete : ServerComplete :=
        { start := expectedStart, lifecycle := expectedLifecycle }
      let recOk ← checkTelemetryRecords
        (s!"{label}: one ServerStart records the parsed request",
         s!"{label}: one ServerComplete reports the transport failure with only the sent payload bytes",
         s!"{label}: the observer receives exactly one transport-failure lifecycle",
         "")
        #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{label}: the callbacks bracket the handler and fire the observer once"
        #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkTargetsAbsent
        s!"{label}: the raw request target is absent from the telemetry records"
        ["/transport/fail"] rec) && ok
      let obs ← handlerObservations.get
      match obs[0]?, (← supplied.get)[0]? with
      | some observation, some expectedLocal =>
          ok := (← checkThat
            s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
            s!"expected {sh6DescribeLocal expectedLocal}, observed {sh6DescribeLocal observation.taskLocal}"
            (localsEqual observation.taskLocal expectedLocal &&
              !observation.taskLocal.traceContext.isAbsent)) && ok
      | _, _ => do
          reportFailure s!"{label}: the handler observation and supplied local are recorded"
            "no handler observation or supplied local was recorded"
          ok := false
      pure ok

/-! ### SH6-DEADLINE — deterministic read-deadline terminal row -/

def withSh6StreamingRouteControls {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (readControls : ReadControls := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match mode with
          | .omitted =>
              serveH1CarrierGroupPinnedStreaming executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (readControls := readControls)
          | .explicit telemetry? =>
              serveH1CarrierGroupPinnedStreaming executor () 1
                (LeanIn.Runtime.loopback 0) handler
                (requestLimits := requestLimits) (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
                (readControls := readControls) (telemetry? := telemetry?)
        pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      finishGroupRun outcome server executor

def runSh6Deadline : IO Bool := do
  let label := "SH6-DEADLINE"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [19000, 19042]
  let telemetry := rec.telemetry (fun _ => none) clock.nowMs
  let handlerCalls ← IO.mkRef (0 : Nat)
  let handler : PinnedStreamingHandler Unit := fun () _ => do
    pinnedIO (handlerCalls.modify fun n => n + 1)
    pure { status := { code := 200 } }
  let partialHead : ByteArray :=
    "GET /deadline/partial HTTP/1.1\r\nHost: 127.0.0.1\r\n".toUTF8
  let client : Nat → LeanIn.Task.EAsync IO.Error ByteArray := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client partialHead
      readToClose client
  let readControls : ReadControls :=
    { readDeadline? := some (Std.Time.Millisecond.Offset.ofNat 80) }
  let run ← withSh6StreamingRouteControls 1 handler client
    (readControls := readControls) (mode := .explicit (some telemetry))
  let mut ok := true
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the expired head read closes with zero response bytes"
        s!"the client failed: {error}"
      ok := false
  | .ok wire => do
      ok := (← checkEqBytes
        s!"{label}: the expired head read closes with zero response bytes"
        ByteArray.empty wire) && ok
  let expectedStart : ServerStart :=
    { requestId := 0, parseRefusal := true, method := none, routeTemplate := none, headers := #[] }
  let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := none, routeTemplate := none, outcome := .failure .deadline,
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
  let expectedComplete : ServerComplete :=
    { start := expectedStart, lifecycle := expectedLifecycle }
  let recOk ← checkTelemetryRecords
    (s!"{label}: one parse-refusal ServerStart records the stalled head",
     s!"{label}: one ServerComplete pairs the stalled head with the deadline lifecycle",
     s!"{label}: the observer receives exactly one deadline lifecycle",
     "")
    #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
  ok := recOk && ok
  ok := (← checkEventSequence
    s!"{label}: the deadline lifecycle runs start, complete, and one observer call"
    #["onStart", "onComplete", "observer.onServerComplete"] rec) && ok
  ok := (← checkTargetsAbsent
    s!"{label}: the raw partial-head target and bytes are absent from the telemetry records"
    ["/deadline/partial", "GET /deadline"] rec) && ok
  ok := (← checkEq
    s!"{label}: the expired head read invokes no handler" 0 (← handlerCalls.get)) && ok
  pure ok

/-! ### SH6-TLS — TLS pinned group routes active telemetry -/

def sh6RunOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii}")

def sh6GenerateTlsFixtures (dir : String) : IO Unit := do
  let serverCaCert := dir ++ "/server-ca.crt"
  let serverCaKey := dir ++ "/server-ca.key"
  let serverCert := dir ++ "/server.crt"
  let serverKey := dir ++ "/server.key"
  let serverExt := dir ++ "/server.ext"
  sh6RunOpenSsl "server CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverCaKey, "-out", serverCaCert, "-days", "2",
    "-subj", "/CN=server-telemetry contract server CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile serverExt
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  sh6RunOpenSsl "server key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", dir ++ "/server.csr", "-subj", "/CN=localhost"]
  sh6RunOpenSsl "server certificate signing" #[
    "x509", "-req", "-in", dir ++ "/server.csr", "-CA", serverCaCert, "-CAkey", serverCaKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256", "-extfile", serverExt]

def sh6TlsConfig (dir : String) : ServerTlsConfig :=
  { serverCertFile := dir ++ "/server.crt"
    serverKeyFile := dir ++ "/server.key"
    alpn := #["http/1.1"]
    alpnPolicy := .require
    handshakeDeadline? := some (Std.Time.Millisecond.Offset.ofNat 3000) }

def sh6WithTlsContext {α : Type} (label : String) (dir : String)
    (k : ServerTlsContext → IO α) : IO α := do
  match ← ServerTlsContext.new (sh6TlsConfig dir) with
  | .error error =>
      throw (IO.userError s!"{label}: ServerTlsContext.new refused with {repr error}")
  | .ok ctx =>
      try
        let result ← k ctx
        try ServerTlsContext.free ctx catch _ => pure ()
        pure result
      catch error =>
        try ServerTlsContext.free ctx catch _ => pure ()
        throw error

def sh6TlsRequest (dir : String) (port : Nat) (request : ByteArray) : IO ByteArray := do
  let script :=
    "printf %s " ++ sh6BytesHex request
      ++ " | perl -e 'print pack(q{H*}, do { local $/; <STDIN> })'"
      ++ " | timeout 15s openssl s_client -quiet -ign_eof -tls1_3 -alpn http/1.1"
      ++ " -servername localhost -connect 127.0.0.1:" ++ toString port
      ++ " -CAfile '" ++ dir ++ "/server-ca.crt'"
      ++ " -verify_hostname localhost -verify_return_error 2>/dev/null"
  let output ← IO.Process.output { cmd := "bash", args := #["-c", script] }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"openssl s_client exited {output.exitCode}: {output.stderr.trimAscii}")
  pure output.stdout.toUTF8

structure Sh6TlsRouteSetup where
  executor : LeanIn.Runtime.Executor 256
  task : _root_.Task (Except IO.Error (Except IO.Error Unit))

structure Sh6TlsRun (α : Type) where
  clientResult : Except String α
  routeOutcome : Except String Unit

def sh6RunTlsRoute {α : Type} (label : String)
    (start : Announce → IO Sh6TlsRouteSetup)
    (client : Nat → IO α) : IO (Sh6TlsRun α) := do
  let announce ← Announce.new
  let setup ← start announce
  Announce.watch announce setup.task
  match ← Announce.wait announce with
  | .error error => do
      let _ ← IO.wait setup.task
      try setup.executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error s!"{label}: route startup failed: {error}",
             routeOutcome := .error s!"{label}: route startup failed: {error}" }
  | .ok address => do
      let port := portOfAddress address
      let clientResult ← try
          pure (.ok (← client port))
        catch error =>
          sh6RetireTcpConnection port
          pure (.error s!"{label}: TLS client failed: {error}")
      let outcome ← IO.wait setup.task
      try setup.executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let routeOutcome : Except String Unit :=
        match outcome with
        | .ok (.ok ()) => .ok ()
        | .ok (.error error) => .error s!"{label}: route inner failed: {error}"
        | .error error => .error s!"{label}: route task failed: {error}"
      pure { clientResult := clientResult, routeOutcome := routeOutcome }

def sh6StartTlsStreamingRoute (ctx : ServerTlsContext)
    (onFailure : ServerTlsFailure → IO Unit)
    (handler : PinnedStreamingHandler Unit)
    (telemetry : ServerTelemetry)
    (announce : Announce) : IO Sh6TlsRouteSetup := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let task : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        match ← serveTlsH1CarrierGroupPinnedStreaming executor () 1
            (LeanIn.Runtime.loopback 0) ctx onFailure handler
            (count? := some 1)
            (announce := fun address _ => Announce.publish announce address)
            (telemetry? := some telemetry) with
        | .error tlsError =>
            pure (.error (.userError s!"the TLS route refused: {repr tlsError}"))
        | .ok (_carriers, inner) => pure inner
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  pure { executor := executor, task := task }

def sh6StartTlsUpgradeRoute (ctx : ServerTlsContext)
    (onFailure : ServerTlsFailure → IO Unit)
    (handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256))
    (onRefusal : HandoverRefusal → IO Unit)
    (telemetry : ServerTelemetry)
    (announce : Announce) : IO Sh6TlsRouteSetup := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let task : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        match ← serveTlsH1CarrierGroupPinnedStreamingUpgrade executor () 1
            (LeanIn.Runtime.loopback 0) ctx onFailure handler onRefusal
            (count? := some 1)
            (announce := fun address _ => Announce.publish announce address)
            (telemetry? := some telemetry) with
        | .error tlsError =>
            pure (.error (.userError s!"the TLS route refused: {repr tlsError}"))
        | .ok (_carriers, inner) => pure inner
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  pure { executor := executor, task := task }

def runSh6TlsNormal (dir : String) : IO Bool := do
  let label := "SH6-TLS(H1 normal)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [16000, 16042]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let template : Http.Telemetry.RouteTemplate := { text := "/tls/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/tls/123" then some template else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let requestBody := "abcde".toUTF8
  let responseBody := "reply!".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size),
     ("Connection", "close")]
  let request := requestWithBody "POST" "/tls/123" fields requestBody
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let localObs ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let ctxLocal ← LeanIn.Runtime.Pinned.local
    let body ← sh5DrainPinned request.body
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      localObs.modify fun xs => xs.push ctxLocal
      rec.events.modify fun xs => xs.push "handler")
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }
  let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let onFailure : ServerTlsFailure → IO Unit := fun failure => sh5MutexPush failures failure
  sh6WithTlsContext label dir fun ctx => do
    let mut ok := true
    let run ← sh6RunTlsRoute label
      (fun announce => sh6StartTlsStreamingRoute ctx onFailure handler telemetry announce)
      (fun port => sh6TlsRequest dir port request)
    match run.routeOutcome with
    | .ok () => do
        reportPass s!"{label}: the route returns .ok ()"
        pure ()
    | .error detail => do
        reportFailure s!"{label}: the route returns .ok ()" detail
        ok := false
    ok := (← checkEq s!"{label}: no onTlsFailure is reported"
      (#[] : Array ServerTlsFailure) (← sh5MutexRead failures)) && ok
    match run.clientResult with
    | .error detail => do
        reportFailure s!"{label}: the TLS client receives the 200 response" detail
        ok := false
    | .ok wire => do
        match sh6ParseFiniteResponse wire with
        | .error detail => do
            reportFailure s!"{label}: the TLS response parses" detail
            ok := false
        | .ok parsed => do
            ok := (← checkSh5Normalish label parsed (← observations.get) rec template fields
              requestBody responseBody requestBody.size responseBody.size "/tls/123") && ok
            match (← localObs.get)[0]?, (← supplied.get)[0]? with
            | some observed, some expected =>
                ok := (← checkThat
                  s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
                  s!"expected {sh6DescribeLocal expected}, observed {sh6DescribeLocal observed}"
                  (localsEqual observed expected &&
                    !observed.traceContext.isAbsent)) && ok
            | _, _ => do
                reportFailure
                  s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
                  "no handler local observation or supplied local was recorded"
                ok := false
    pure ok

def runSh6TlsUpgradeNormal (dir : String) : IO Bool := do
  let label := "SH6-TLS(upgrade normal)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [16050, 16092]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let template : Http.Telemetry.RouteTemplate := { text := "/tls/upgrade/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/tls/upgrade/plain" then some template else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let requestBody := "abcd".toUTF8
  let responseBody := "tlsup".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size),
     ("Connection", "close")]
  let request := requestWithBody "POST" "/tls/upgrade/plain" fields requestBody
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let localObs ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () request => do
    let ctxLocal ← LeanIn.Runtime.Pinned.local
    let body ← sh5DrainPinned request.body
    let target := request.head.target
    pinnedIO (do
      observations.modify fun xs => xs.push { target := target, bodyBytes := body }
      localObs.modify fun xs => xs.push ctxLocal
      rec.events.modify fun xs => xs.push "handler")
    pure (.response { status := { code := 200 }, body := some (finiteSource responseBody) })
  let onRefusal : HandoverRefusal → IO Unit := fun _ => pure ()
  let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let onFailure : ServerTlsFailure → IO Unit := fun failure => sh5MutexPush failures failure
  sh6WithTlsContext label dir fun ctx => do
    let mut ok := true
    let run ← sh6RunTlsRoute label
      (fun announce => sh6StartTlsUpgradeRoute ctx onFailure handler onRefusal telemetry announce)
      (fun port => sh6TlsRequest dir port request)
    match run.routeOutcome with
    | .ok () => do
        reportPass s!"{label}: the route returns .ok ()"
        pure ()
    | .error detail => do
        reportFailure s!"{label}: the route returns .ok ()" detail
        ok := false
    ok := (← checkEq s!"{label}: no onTlsFailure is reported"
      (#[] : Array ServerTlsFailure) (← sh5MutexRead failures)) && ok
    match run.clientResult with
    | .error detail => do
        reportFailure s!"{label}: the TLS client receives the 200 response" detail
        ok := false
    | .ok wire => do
        match sh6ParseFiniteResponse wire with
        | .error detail => do
            reportFailure s!"{label}: the TLS response parses" detail
            ok := false
        | .ok parsed => do
            ok := (← checkSh5Normalish label parsed (← observations.get) rec template fields
              requestBody responseBody requestBody.size responseBody.size
              "/tls/upgrade/plain") && ok
            match (← localObs.get)[0]?, (← supplied.get)[0]? with
            | some observed, some expected =>
                ok := (← checkThat
                  s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
                  s!"expected {sh6DescribeLocal expected}, observed {sh6DescribeLocal observed}"
                  (localsEqual observed expected &&
                    !observed.traceContext.isAbsent)) && ok
            | _, _ => do
                reportFailure
                  s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
                  "no handler local observation or supplied local was recorded"
                ok := false
    pure ok

def runSh6TlsUpgradeHandover (dir : String) : IO Bool := do
  let label := "SH6-TLS(upgrade handover)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [16100, 16142]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let template : Http.Telemetry.RouteTemplate := { text := "/tls/upgrade/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/tls/upgrade/handover" then some template else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Connection", "Upgrade"), ("Upgrade", "sh6-tls")]
  let request := requestWithBody "GET" "/tls/upgrade/handover" fields
  let continuationBytes := "tls-handover-ok".toUTF8
  let localObs ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () _ => do
    let ctxLocal ← LeanIn.Runtime.Pinned.local
    pinnedIO (do
      localObs.modify fun xs => xs.push ctxLocal
      rec.events.modify fun xs => xs.push "handler")
    pure (.handover
      { response := { status := { code := 101 } }
        continuation := fun _ channel => UpgradeChannel.send channel continuationBytes })
  let onRefusal : HandoverRefusal → IO Unit := fun _ => pure ()
  let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let onFailure : ServerTlsFailure → IO Unit := fun failure => sh5MutexPush failures failure
  sh6WithTlsContext label dir fun ctx => do
    let mut ok := true
    let run ← sh6RunTlsRoute label
      (fun announce => sh6StartTlsUpgradeRoute ctx onFailure handler onRefusal telemetry announce)
      (fun port => sh6TlsRequest dir port request)
    match run.routeOutcome with
    | .ok () => do
        reportPass s!"{label}: the route returns .ok ()"
        pure ()
    | .error detail => do
        reportFailure s!"{label}: the route returns .ok ()" detail
        ok := false
    ok := (← checkEq s!"{label}: no onTlsFailure is reported"
      (#[] : Array ServerTlsFailure) (← sh5MutexRead failures)) && ok
    match run.clientResult with
    | .error detail => do
        reportFailure s!"{label}: the TLS client receives the 101 head and continuation bytes" detail
        ok := false
    | .ok wire => do
        ok := (← sh6CheckHeadRest label wire 101 continuationBytes) && ok
        let expectedStart : ServerStart :=
          { requestId := 0, parseRefusal := false, method := some .get,
            routeTemplate := some template, headers := fields.toArray }
        let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
          { method := some .get, routeTemplate := some template,
            outcome := .response { code := 101 },
            bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
        let expectedComplete : ServerComplete :=
          { start := expectedStart, lifecycle := expectedLifecycle }
        let recOk ← checkTelemetryRecords
          (s!"{label}: one ServerStart records the parsed TLS handover request",
           s!"{label}: one ServerComplete pairs the TLS handover with its 101 lifecycle",
           s!"{label}: the observer receives exactly one TLS 101 lifecycle",
           "")
          #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
        ok := recOk && ok
        ok := (← checkEventSequence
          s!"{label}: the TLS handover callbacks bracket the handler and fire once"
          #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
        ok := (← checkTargetsAbsent
          s!"{label}: the raw TLS handover target is absent from the telemetry records"
          ["/tls/upgrade/handover"] rec) && ok
        match (← localObs.get)[0]?, (← supplied.get)[0]? with
        | some observed, some expected =>
            ok := (← checkThat
              s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
              s!"expected {sh6DescribeLocal expected}, observed {sh6DescribeLocal observed}"
              (localsEqual observed expected &&
                !observed.traceContext.isAbsent)) && ok
        | _, _ => do
            reportFailure
              s!"{label}: the handler observes the supplied Task.Local through Pinned.local"
              "no handler local observation or supplied local was recorded"
            ok := false
    pure ok

def runSh6TlsUpgradeRefused (dir : String) : IO Bool := do
  let label := "SH6-TLS(upgrade refused)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [16200, 16242]
  let template : Http.Telemetry.RouteTemplate := { text := "/tls/upgrade/{op}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/tls/upgrade/refuse" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Connection", "Upgrade"), ("Upgrade", "sh6-tls")]
  let request := requestWithBody "GET" "/tls/upgrade/refuse" fields
  let refusalStatus : Http.Status := { code := 409 }
  let handler : PinnedStreamingUpgradeHandler Unit (UpgradeChannel 256) := fun () _ => do
    pinnedIO (rec.events.modify fun xs => xs.push "handler")
    pure (.handover
      { response := { status := refusalStatus }
        continuation := fun _ _ => pure () })
  let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
  let onRefusal : HandoverRefusal → IO Unit := fun refusal => sh5MutexPush refusals refusal
  let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let onFailure : ServerTlsFailure → IO Unit := fun failure => sh5MutexPush failures failure
  sh6WithTlsContext label dir fun ctx => do
    let mut ok := true
    let run ← sh6RunTlsRoute label
      (fun announce => sh6StartTlsUpgradeRoute ctx onFailure handler onRefusal telemetry announce)
      (fun port => sh6TlsRequest dir port request)
    match run.routeOutcome with
    | .ok () => do
        reportPass s!"{label}: the route returns .ok ()"
        pure ()
    | .error detail => do
        reportFailure s!"{label}: the route returns .ok ()" detail
        ok := false
    ok := (← checkEq
      s!"{label}: onRefusal receives exactly the status-not-switching refusal"
      #[HandoverRefusal.statusNotSwitching refusalStatus] (← sh5MutexRead refusals)) && ok
    ok := (← checkEq s!"{label}: no onTlsFailure is reported"
      (#[] : Array ServerTlsFailure) (← sh5MutexRead failures)) && ok
    match run.clientResult with
    | .error detail => do
        reportFailure s!"{label}: the refused TLS connection closes with zero response bytes" detail
        ok := false
    | .ok wire => do
        ok := (← checkEqBytes
          s!"{label}: the refused TLS connection closes with zero response bytes"
          ByteArray.empty wire) && ok
        let expectedStart : ServerStart :=
          { requestId := 0, parseRefusal := false, method := some .get,
            routeTemplate := some template, headers := fields.toArray }
        let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
          { method := some .get, routeTemplate := some template,
            outcome := .failure .refused,
            bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
        let expectedComplete : ServerComplete :=
          { start := expectedStart, lifecycle := expectedLifecycle }
        let recOk ← checkTelemetryRecords
          (s!"{label}: one ServerStart records the parsed refused TLS request",
           s!"{label}: one ServerComplete pairs the start with the refused lifecycle",
           s!"{label}: the observer receives exactly one refused TLS lifecycle",
           "")
          #[expectedStart] #[expectedComplete] #[expectedLifecycle] rec
        ok := recOk && ok
        ok := (← checkEventSequence
          s!"{label}: the refused TLS handover runs start, handler, complete, and one observer call"
          #["onStart", "handler", "onComplete", "observer.onServerComplete"] rec) && ok
        ok := (← checkTargetsAbsent
          s!"{label}: the raw refused TLS target is absent from the telemetry records"
          ["/tls/upgrade/refuse"] rec) && ok
    pure ok

def runSh6Tls : IO Bool := do
  let tmpBase ← match ← IO.getEnv "TMPDIR" with
    | some value => if value.isEmpty then pure "/tmp" else pure value
    | none => pure "/tmp"
  let pid ← IO.Process.getPID
  let dir := tmpBase ++ "/n238-server-telemetry-sh6-tls-" ++ toString pid
  let cleanup : IO Unit := do
    try
      IO.FS.removeDirAll dir
    catch _ =>
      pure ()
  try
    cleanup
    IO.FS.createDirAll dir
    sh6GenerateTlsFixtures dir
    let normal ← runSh6TlsNormal dir
    let upgradeNormal ← runSh6TlsUpgradeNormal dir
    let upgradeHandover ← runSh6TlsUpgradeHandover dir
    let upgradeRefused ← runSh6TlsUpgradeRefused dir
    cleanup
    pure (normal && upgradeNormal && upgradeHandover && upgradeRefused)
  catch error =>
    cleanup
    reportFailure "SH6-TLS: the TLS fixtures and rows complete without a setup failure" s!"{error}"
    pure false

/-! ### SH6-SINGLE-QUEUED — single-acceptor queued buffered route active telemetry/inert -/

def withSh6SingleQueuedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (mode : TelemetryMode := .omitted) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error (Except IO.Error Unit)) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let (_carriers, outcome) ←
            match mode with
            | .omitted =>
                serveH1SingleQueuedBuffered loop executor () 1
                  (LeanIn.Runtime.loopback 0) handler
                  (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := fun _ => pure ())
            | .explicit telemetry? =>
                serveH1SingleQueuedBuffered loop executor () 1
                  (LeanIn.Runtime.loopback 0) handler
                  (requestLimits := requestLimits) (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := fun _ => pure ())
                  (telemetry? := telemetry?)
          pure outcome
      catch error => do
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      let _ ← IO.wait server
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome := .error error }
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
                  catch _ => pure (.error (.userError "retire probe failed"))
                pure ()
            try
              let _ ← LeanIn.Runtime.runOn loop clientExecutor retire
              pure ()
            catch _ => pure ()
            clientExecutor.stop
            pure (.error error)
      let served : Except IO.Error (Except IO.Error Unit) ←
        match ← IO.wait server with
        | .ok inner => pure (.ok inner)
        | .error error => pure (.error error)
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let routeOutcome : Except IO.Error Unit :=
        match served with
        | .ok inner => inner
        | .error error => .error error
      pure { clientResult := outcome, routeOutcome := routeOutcome }

def runSh6SingleQueuedNormal : IO Bool := do
  let label := "SH6-SINGLE-QUEUED(normal)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [17000, 17042]
  let template : Http.Telemetry.RouteTemplate := { text := "/single-queued/{id}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single-queued/123" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let requestBody := "abcdef".toUTF8
  let responseBody := "replied".toUTF8
  let fields : List (String × String) :=
    [("Host", "127.0.0.1"), ("Content-Length", toString requestBody.size)]
  let request := requestWithBody "POST" "/single-queued/123" fields requestBody
  let observations ← IO.mkRef (#[] : Array BufferedNormalObservation)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let bodyBytes ← drainBufferedBodyAsync request.body
    let target := request.head.target
    let recordHandler : IO Unit := do
      observations.modify fun xs => xs.push { target := target, bodyBytes := bodyBytes }
      rec.events.modify fun xs => xs.push "handler"
    monadLift recordHandler
    pure { status := { code := 200 }, body := some (finiteSource responseBody) }
  let client : Nat → LeanIn.Task.EAsync IO.Error ParsedResponse := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client request
      readOneOrThrow client
  let run ← withSh6SingleQueuedRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the client receives the 200 response"
        s!"the client failed: {error}"
      pure false
  | .ok parsed => do
      ok := (← checkThat
        s!"{label}: the buffered wire body carries the exact finite body"
        "the wire bytes after the head do not equal the finite body"
        (bytesAfterHead parsed.wire == some responseBody)) && ok
      ok := (← checkSh5Normalish label parsed (← observations.get) rec template fields
        requestBody responseBody requestBody.size responseBody.size "/single-queued/123") && ok
      pure ok

def runSh6SingleQueuedLocal : IO Bool := do
  let label := "SH6-SINGLE-QUEUED(local)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [17100, 17142, 17200, 17242]
  let supplied ← IO.mkRef (#[] : Array LeanIn.Task.Local)
  let templateOne : Http.Telemetry.RouteTemplate := { text := "/single-queued/local/{op}/first" }
  let templateTwo : Http.Telemetry.RouteTemplate := { text := "/single-queued/local/{op}/second" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single-queued/local/first" then some templateOne
    else if head.target == "/single-queued/local/second" then some templateTwo
    else none
  let localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun start => do
    let ctxLocal := localForStart start
    supplied.modify fun xs => xs.push ctxLocal
    pure (some ctxLocal)
  let telemetry := rec.telemetry routeTemplate clock.nowMs localContext
  let bodyOne := "one".toUTF8
  let bodyTwo := "two".toUTF8
  let observations ← IO.mkRef (#[] : Array LocalObservation)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let target := request.head.target
    let recordHandler : IO Unit := do
      observations.modify fun xs => xs.push
        { target := target, beforeNested := ctxLocal, nested := ctxLocal, afterNested := ctxLocal }
      rec.events.modify fun xs => xs.push "handler"
    monadLift recordHandler
    if target == "/single-queued/local/first" then
      pure { status := { code := 200 }, body := some (finiteSource bodyOne) }
    else if target == "/single-queued/local/second" then
      pure { status := { code := 200 }, body := some (finiteSource bodyTwo) }
    else
      pure { status := { code := 404 } }
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let requestOne := requestWithBody "GET" "/single-queued/local/first" fields
  let requestTwo := requestWithBody "GET" "/single-queued/local/second" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      let first ← readOneOrThrow client
      LeanIn.Net.Tcp.send client requestTwo
      let second ← readOneOrThrow client
      pure #[first, second]
  let run ← withSh6SingleQueuedRoute 1 handler client (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the two keep-alive requests produce their responses"
        s!"the client failed: {error}"
      pure false
  | .ok responses => do
      ok := (← sh6CheckLocalPair label rec responses (← observations.get) (← supplied.get)
        templateOne templateTwo fields
        "/single-queued/local/first" "/single-queued/local/second" bodyOne bodyTwo) && ok
      pure ok

def sh6SqLimits : RequestLimits := { maxHeaderFields := 3, maxBodyBytes := some 4 }
def sh6SqHeadLimitFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("X-A", "1"), ("X-B", "2"), ("X-C", "3")]
def sh6SqHeadLimitRequest : ByteArray :=
  requestWithBody "GET" "/single-queued/refuse/431" sh6SqHeadLimitFields
def sh6SqDupFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Content-Length", "0"), ("Content-Length", "1")]
def sh6SqDupRequest : ByteArray :=
  requestWithBody "POST" "/single-queued/refuse/dup" sh6SqDupFields
def sh6SqFixedBody : ByteArray := "12345".toUTF8
def sh6SqFixedFields : List (String × String) :=
  [("Host", "127.0.0.1"), ("Content-Length", toString sh6SqFixedBody.size)]
def sh6SqFixedRequest : ByteArray :=
  requestWithBody "POST" "/single-queued/refuse/fixed" sh6SqFixedFields sh6SqFixedBody

def runSh6SingleQueuedRefuse : IO Bool := do
  let label := "SH6-SINGLE-QUEUED(refuse)"
  let rec ← Recorder.new
  let clock ← DeterministicClock.new [17300, 17342, 17400, 17442, 17500, 17542]
  let template : Http.Telemetry.RouteTemplate := { text := "/single-queued/refuse/{kind}" }
  let routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target == "/single-queued/refuse/dup" ||
        head.target == "/single-queued/refuse/fixed" then some template else none
  let telemetry := rec.telemetry routeTemplate clock.nowMs
  let handlerCalls ← IO.mkRef (0 : Nat)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () _ => do
    let recordHandler : IO Unit := handlerCalls.modify fun n => n + 1
    monadLift recordHandler
    pure { status := { code := 200 } }
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ReadOutcome) := fun port => do
    let r0 ← exchangeOutcome port sh6SqHeadLimitRequest
    let r1 ← exchangeOutcome port sh6SqDupRequest
    let r2 ← exchangeOutcome port sh6SqFixedRequest
    pure #[r0, r1, r2]
  let run ← withSh6SingleQueuedRoute 3 handler client
    (requestLimits := sh6SqLimits) (mode := .explicit (some telemetry))
  let mut ok := true
  ok := (← sh6CheckGroupOk label run) && ok
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the refusal exchanges produce their wire outcomes"
        s!"the client failed: {error}"
      pure false
  | .ok outcomes => do
      match outcomes[0]?, outcomes[1]?, outcomes[2]? with
      | some r0, some r1, some r2 => do
          ok := (← checkRefusalResponse
            s!"{label}: the head over maxHeaderFields receives the existing 431 close" r0 431) && ok
          ok := (← checkRefusalResponse
            s!"{label}: duplicate Content-Length receives the existing 400 close" r1 400) && ok
          ok := (← checkRefusalResponse
            s!"{label}: fixed body over maxBodyBytes receives the existing 413 close" r2 413) && ok
      | _, _, _ => do
          reportFailure s!"{label}: all three refusal outcomes are present"
            s!"observed {outcomes.size}"
          ok := false
      let start0 : ServerStart :=
        { requestId := 0, parseRefusal := true, method := none,
          routeTemplate := none, headers := #[] }
      let start1 : ServerStart :=
        { requestId := 1, parseRefusal := false, method := some .post,
          routeTemplate := some template, headers := sh6SqDupFields.toArray }
      let start2 : ServerStart :=
        { requestId := 2, parseRefusal := false, method := some .post,
          routeTemplate := some template, headers := sh6SqFixedFields.toArray }
      let lifecycle0 : Http.Telemetry.ServerLifecycle :=
        { method := none, routeTemplate := none, outcome := .response { code := 431 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle1 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some template,
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let lifecycle2 : Http.Telemetry.ServerLifecycle :=
        { method := some .post, routeTemplate := some template,
          outcome := .response { code := 413 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 42 }
      let recOk ← checkTelemetryRecords
        (s!"{label}: the three ServerStart records capture the refused requests",
         s!"{label}: the three ServerComplete records pair each start with its lifecycle",
         s!"{label}: the observer receives exactly the three refusal lifecycles in order",
         "")
        #[start0, start1, start2]
        #[{ start := start0, lifecycle := lifecycle0 },
          { start := start1, lifecycle := lifecycle1 },
          { start := start2, lifecycle := lifecycle2 }]
        #[lifecycle0, lifecycle1, lifecycle2] rec
      ok := recOk && ok
      ok := (← checkEventSequence
        s!"{label}: the refusal callbacks run start, complete, and one observer call per request"
        #["onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete",
          "onStart", "onComplete", "observer.onServerComplete"] rec) && ok
      ok := (← checkEq s!"{label}: the handler is never invoked for any refusal"
        0 (← handlerCalls.get)) && ok
      ok := (← checkTargetsAbsent
        s!"{label}: the raw refusal targets and bytes are absent from the telemetry records"
        ["/single-queued/refuse/431", "/single-queued/refuse/dup",
         "/single-queued/refuse/fixed", "12345"] rec) && ok
      pure ok

structure Sh6QueuedInertRun where
  responses : Array ParsedResponse
  observations : Array InertObservation
  routeOutcome : Except IO.Error Unit

def sh6RunQueuedInertMode (mode : TelemetryMode) :
    IO (Except String Sh6QueuedInertRun) := do
  let observations ← IO.mkRef (#[] : Array InertObservation)
  let handler : HttpServerLeanin.BufferedHandler Unit := fun () request => do
    let ctxLocal ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    let target := request.head.target
    let recordHandler : IO Unit :=
      observations.modify fun xs => xs.push { target := target, taskLocal := ctxLocal }
    monadLift recordHandler
    pure { status := { code := 200 }, body := some (finiteSource "ok".toUTF8) }
  let fields : List (String × String) := [("Host", "127.0.0.1")]
  let requestOne := requestWithBody "GET" "/single-queued/inert/one" fields
  let requestTwo := requestWithBody "GET" "/single-queued/inert/two" fields
  let client : Nat → LeanIn.Task.EAsync IO.Error (Array ParsedResponse) := fun port =>
    withClient port fun client => do
      LeanIn.Net.Tcp.send client requestOne
      let first ← readOneOrThrow client
      LeanIn.Net.Tcp.send client requestTwo
      let second ← readOneOrThrow client
      pure #[first, second]
  let run ← withSh6SingleQueuedRoute 1 handler client (mode := mode)
  let obs ← observations.get
  match run.clientResult with
  | .error error => pure (.error s!"the client failed: {error}")
  | .ok responses => pure (.ok { responses := responses, observations := obs,
                                   routeOutcome := run.routeOutcome })

def sh6CheckQueuedInertMode (label : String) (run : Sh6QueuedInertRun) : IO Bool := do
  let mut ok := true
  ok := (← checkThat
    s!"{label}: the route returns .ok ()" "the route did not return .ok ()"
    (match run.routeOutcome with | .ok () => true | .error _ => false)) && ok
  match run.responses[0]?, run.responses[1]? with
  | some first, some second => do
      let bodyOk (response : ParsedResponse) : Bool :=
        response.statusCode == 200 && response.body == "ok".toUTF8
      ok := (← checkThat
        s!"{label}: both keep-alive responses are 200 with the exact body"
        s!"observed first {first.statusCode} {describeBytes first.body}, second {second.statusCode} {describeBytes second.body}"
        (bodyOk first && bodyOk second)) && ok
  | _, _ => do
      reportFailure s!"{label}: both keep-alive responses arrive"
        s!"observed {run.responses.size} responses"
      ok := false
  let targets := run.observations.map fun observation => observation.target
  ok := (← checkEq s!"{label}: the handler runs for both inert requests in order"
    #["/single-queued/inert/one", "/single-queued/inert/two"] targets) && ok
  let defaultLocalOk (observation : InertObservation) : Bool :=
    observation.taskLocal.requestId == 0 && observation.taskLocal.traceContext.isAbsent &&
    observation.taskLocal.deadline == none && observation.taskLocal.trace == ""
  let describeLocals := String.intercalate ", "
    (run.observations.toList.map fun o =>
      s!"id={o.taskLocal.requestId} trace={reprStr o.taskLocal.traceContext}")
  ok := (← checkThat
    s!"{label}: every handler observes the default Task.Local with absent TraceContext and request id 0"
    s!"observed locals [{describeLocals}]"
    (run.observations.all defaultLocalOk)) && ok
  pure ok

def runSh6SingleQueuedInert : IO Bool := do
  let mut ok := true
  match ← sh6RunQueuedInertMode .omitted with
  | .error detail => do
      reportFailure "SH6-SINGLE-QUEUED(inert omitted): the exchanges complete" detail
      pure false
  | .ok omitted => do
      ok := (← sh6CheckQueuedInertMode "SH6-SINGLE-QUEUED(inert omitted)" omitted) && ok
      match ← sh6RunQueuedInertMode (.explicit none) with
      | .error detail => do
          reportFailure "SH6-SINGLE-QUEUED(inert explicit none): the exchanges complete" detail
          pure false
      | .ok noneRun => do
          ok := (← sh6CheckQueuedInertMode "SH6-SINGLE-QUEUED(inert explicit none)" noneRun) && ok
          let wireOk := omitted.responses.size == noneRun.responses.size &&
            (List.range omitted.responses.size).all fun index =>
              match omitted.responses[index]?, noneRun.responses[index]? with
              | some left, some right => left.wire == right.wire
              | _, _ => false
          ok := (← checkThat
            "SH6-SINGLE-QUEUED(inert): omitted and explicit none produce identical wire bytes"
            "the inert wire bytes differ between omitted and explicit none"
            wireOk) && ok
          let sameObs := omitted.observations.size == noneRun.observations.size &&
            (List.range omitted.observations.size).all fun index =>
              match omitted.observations[index]?, noneRun.observations[index]? with
              | some left, some right =>
                  left.target == right.target && localsEqual left.taskLocal right.taskLocal
              | _, _ => false
          ok := (← checkThat
            "SH6-SINGLE-QUEUED(inert): omitted and explicit none produce identical handler observations"
            "the handler observations differ between omitted and explicit none"
            sameObs) && ok
          pure ok

/-! ## Entry point -/

def runAll : IO UInt32 := do
  let normal ← runNormal
  let parse ← runParse
  let limits ← runLimits
  let framing ← runFraming
  let stream ← runStream
  let localOk ← runLocal
  let inert ← runInert
  let sh2Normal ← runSh2Normal
  let sh2Refuse ← runSh2Refuse
  let sh2Local ← runSh2Local
  let sh2Inert ← runSh2Inert
  let sh3Normal ← runSh3Normal
  let sh3Refuse ← runSh3Refuse
  let sh3Cancel ← runSh3Cancel
  let sh3Local ← runSh3Local
  let sh3Inert ← runSh3Inert
  let sh4StdNormal ← runSh4StdNormal
  let sh4StdRefuse ← runSh4StdRefuse
  let sh4CompatNormal ← runSh4CompatNormal
  let sh4CompatRefuse ← runSh4CompatRefuse
  let sh4Inert ← runSh4Inert
  let sh5SingleNormal ← runSh5SingleNormal
  let sh5SingleRefuse ← runSh5SingleRefuse
  let sh5SingleStream ← runSh5SingleStream
  let sh5SingleLocal ← runSh5SingleLocal
  let sh5SingleInert ← runSh5SingleInert
  let sh6Upgrade ← runSh6Upgrade
  let sh6Tls ← runSh6Tls
  let sh6SingleQueuedNormal ← runSh6SingleQueuedNormal
  let sh6SingleQueuedLocal ← runSh6SingleQueuedLocal
  let sh6SingleQueuedRefuse ← runSh6SingleQueuedRefuse
  let sh6SingleQueuedInert ← runSh6SingleQueuedInert
  let sh6Transport ← runSh6Transport
  let sh6Deadline ← runSh6Deadline
  let sh6Control ← runSh6Control
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  let allOk := normal && parse && limits && framing && stream && localOk && inert
    && sh2Normal && sh2Refuse && sh2Local && sh2Inert
    && sh3Normal && sh3Refuse && sh3Cancel && sh3Local && sh3Inert
    && sh4StdNormal && sh4StdRefuse && sh4CompatNormal && sh4CompatRefuse && sh4Inert
    && sh5SingleNormal && sh5SingleRefuse && sh5SingleStream && sh5SingleLocal
    && sh5SingleInert
    && sh6Upgrade && sh6Tls && sh6SingleQueuedNormal && sh6SingleQueuedLocal
    && sh6SingleQueuedRefuse && sh6SingleQueuedInert && sh6Transport && sh6Deadline
    && sh6Control
  if allOk && failures == 0 then do
    IO.println s!"Server telemetry contract: all assertions passed ({passes} PASS, {failures} FAIL)"
    pure 0
  else do
    IO.println s!"Server telemetry contract: assertion failures ({passes} PASS, {failures} FAIL)"
    pure 1

end ServerTelemetryContract

def main : IO UInt32 := ServerTelemetryContract.runAll
