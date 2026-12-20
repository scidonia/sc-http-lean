/-
  C7: the pinned `serveH1CarrierGroupPinnedStreaming` route and the caller-owned `serveH1SinglePinnedBuffered` route reuse one HTTP/1.1
  connection for successive requests, the
  caller-owned route refuses a malformed handler Content-Length before writing, and a handler
  response that names HTTP/1.0 ends its connection instead of being kept alive.

  Actor: a package consumer that owns the pinned group-carrier executor for `serveH1CarrierGroupPinnedStreaming`, and the
  caller's loop, executor, and `ServerContext` for `serveH1SinglePinnedBuffered`, together with a
  repository-local loopback client.

  Boundary: the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route on its own carrier group, and the public
  `HttpServerLeanin.serveH1SinglePinnedBuffered` route called on the owning thread of the same
  `Runtime.withCarrierLoop` continuation that created its context, with a harness recorder passed
  as `onBodyFailure`. The route binds and announces its listener; the check's client runs on a
  carrier loop of its own. Every observation is of a real TCP exchange on `127.0.0.1`; no
  internal adapter call, external network, model, or file is used. A `HarnessClock` supplies the
  shared route's pool controls with a fixed instant, so no assertion here observes elapsed time;
  the route binds and accepts on the caller's loop and these exchanges never measure it.

  Given: each pinned scenario builds its own executor, carrier group, and handler responses; each
  caller-owned scenario builds its own loop, executor, context, and handler responses, and the
  route binds its own listener. The route's `onBodyFailure` reporter is recorded, so a scenario
  asserts it fired for the refusals that contain their failure and stayed quiet otherwise. The
  first request of a reuse exchange is a fixed-length, non-empty `POST` whose body the handler
  never pulls; the `serveH1CarrierGroupPinnedStreaming` route must complete that body's framing and the `serveH1SinglePinnedBuffered` route
  must buffer it before dispatch, so the close of response 1 is never mistaken for the framing
  end of the request. A distinct second request follows on the same socket only after response 1
  has been parsed to its framed end. The consumer owns every client it opens: it closes the
  persistent client after response 2 and each control and framing client before the route
  returns, so server teardown cannot wait on a live peer.

  When: the check-owned loopback client sends the two reuse requests on one connection and then
  closes it; separately it sends an explicit request-close control and a handler-response-close
  control, and after each close-marked response sends a distinct valid follow-up on that same
  socket. The caller-owned framing case sends one request per handler response for two valid
  controls and three malformed results; the HTTP/1.0 case on each route sends one HTTP/1.1 request
  whose handler result names HTTP/1.0 and then a distinct follow-up on that same socket after its
  response; the 204 case sends one close-requested request per handler result on the
  caller-owned route: a 200 control, a 204 with no supplied framing, a 204 whose supplied
  length is exactly zero, and a 204 supplying a transfer coding.

  Then:
    Reuse — the parsed status and body of each response equal the status of the exact handler
            result built for that request target and the bytes its body source yields. Because
            the first handler result advertises `Connection: keep-alive`, the reusable responses
            carrying no `Connection` field is an absence the route itself produced.
    Close controls — the same parsed-header detector that asserts that absence finds exactly one
            `Connection: close` in both the request-close response and the response whose
            handler asked to close, and a distinct valid follow-up written on that same socket
            afterward is served no response: the connection ends, with end-of-stream or with the
            reset a write into a closed socket draws. The same follow-up written on the
            still-reusable connection after the ordinary second response is served with the
            handler's 404, which is that detector's affirmative control.
    Framing — a handler response carrying two identical `Content-Length` fields, a non-decimal
            value, or a decimal value unequal to the bytes its source emits is refused before
            any response byte, while two valid responses on the same route — one whose handler
            result declares no length and one whose handler result declares exactly one decimal
            length equal to its source's byte count — carry bytes through the same wire-presence
            detector and bind to their own handler results' status and body.
    HTTP/1.0 close — the parsed version, status, and body of the response equal the exact
            handler result's version, status, and body bytes; the same detector finds exactly
            one `Connection: close`; and a distinct follow-up sent on that same socket afterward
            is served no response, the connection ending instead. Persistence is supported only
            for HTTP/1.1 response versions.
    204 framing — the 204 response with no supplied framing parses with its handler result's
            status and an empty body, and its parsed head carries no `Content-Length` or
            `Transfer-Encoding` field; the same combined detector finds the 200 control's
            `Content-Length`, whose parsed body binds to the control source's bytes. A 204 whose
            supplied `Content-Length` is zero and a 204 supplying `Transfer-Encoding: chunked`
            are refused before any response byte, and the 200 control's wire bytes are the
            same-run affirmative control for that presence detector.

  Why: reuse is only safe when each request body is complete and each response is self-delimited,
  and the buffered route must not commit a handler-declared length that disagrees with the bytes
  it writes.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c7-check && lake exe http-server-leanin-c7-check'
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server

namespace C7KeepAliveContract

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

/-- The contained per-connection body failures: exactly `expected` of them, each the adapter's
`userError` refusal. Reaching the `.ok` branch of the served-route helper already shows the route
result stayed `.ok`; this is the pair that shows the reporter fired for a refusal and stayed quiet
for a run whose connections all succeeded. -/
def checkBodyFailures (label : String) (expected : Nat) (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label expected failures.size
  let typedOk := !failures.any fun failure =>
    match failure with
    | .userError _ => false
    | _ => true
  if typedOk then
    pure countOk
  else do
    reportFailure s!"{label}: every contained failure is a userError"
      (String.intercalate "; " (failures.toList.map fun failure =>
        match failure with
        | .userError message => message
        | other => toString other))
    pure false

/-- A readable rendering of body bytes for failure messages. -/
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

/-! ## In-memory bodies -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- Drain a body source the way the adapter does, returning exactly the bytes its reader yields.
A reader that reports an error fails here rather than yielding a partial body. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

/-! ## The wire response -/

/-- The status, parsed fields, and body bytes one served response carries. -/
structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- One complete response parsed from all of its wire bytes, with its framing ended exactly where
the decoder says it ends. -/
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

/-! ## Reading one response from an open connection

  A reusable connection has no read-to-close boundary: the client must stop at exactly the framed
  end of response 1 before it sends request 2. The decoder transitions over each received piece
  and reports completion through its `.complete` phase, so the next request is never written over
  a half-parsed response. A peer's end-of-stream, or a transport failure, before the response
  completes is returned as an explicit outcome rather than thrown during setup; only an observed
  end-of-stream with no response octets counts as a closed peer, so neither a transport failure
  nor a partial response can satisfy a closure assertion on a response read. A follow-up written
  after a close-marked response is a different question — did any response byte follow — and
  `FollowUpOutcome` carries it: an end or a reset is no answer, bytes are. -/

/-- What one read of a response from an open connection produced. -/
inductive ReadOutcome where
  /-- A complete response, parsed to its framed end. -/
  | complete (response : ParsedResponse)
  /-- A receive on this connection reported end-of-stream (`none`) before any response octet
  arrived. This is the only observation that makes a response read closed; end-of-stream after a
  partial response is a failed read, not a close. -/
  | closed (detail : String)
  /-- A transport error, or bytes that are not a response this framing accepts. -/
  | failed (detail : String)

/-- One step of the response reader. `pending` holds bytes already received from the connection
before the read starts: the follow-up classification consumes a first chunk to decide it is an
answer, and the response is then parsed from that same chunk. -/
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
      if received == 0 then
        pure (.closed s!"the peer closed before a complete response ({received} bytes arrived)")
      else
        pure (.failed
          s!"the peer closed after a partial response ({received} bytes arrived)")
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

/-- Read one response from an already-connected client, stopping at its framed end. -/
def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0 none

/-- Read once to establish that the peer ended the stream: only a `Tcp.recv` that returns `none`
is a closed connection. Bytes or an error on that read leave closure unestablished, so they are
reported as a failure rather than as a close. -/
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
  | .ok none => pure (.closed detail)
  | .ok (some bytes) =>
      pure (.failed
        s!"{detail}; the confirming receive returned {bytes.size} bytes instead of ending")

/-- Send one request and read exactly one response. A send the peer refuses does not by itself
establish closure: a subsequent receive must report end-of-stream before the outcome is closed. -/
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

/-- What a follow-up written on a socket whose response already ended the connection observed.
A server that closed the connection answers a late write with a reset, and a reset ends the
connection exactly as end-of-stream does; neither delivers a response. Only bytes the decoder
accepts as a complete response mean the route was still serving the connection. -/
inductive FollowUpOutcome where
  /-- The connection ended without answering: end-of-stream, or a write or receive that failed
  because the peer had already closed. -/
  | ended (detail : String)
  /-- A complete response arrived: the connection was still serving the follow-up. -/
  | answered (response : ParsedResponse)
  /-- Bytes arrived that are not a complete response. -/
  | malformed (detail : String)

/-- Send one follow-up request on a socket whose response already ended it, and classify what
follows: no bytes is an ended connection, a complete response is an answer, and anything else is
a malformed answer. An answer is parsed to its framed end, so the client leaves no unread
response behind for the route's close. -/
def readCloseFollowUp (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error FollowUpOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error => pure (.ended s!"the request write ended the connection: {error}")
  | .ok () => do
      let incoming : Except IO.Error (Option ByteArray) ← try
          let bytes? ← LeanIn.Net.Tcp.recv client 65536
          pure (.ok bytes?)
        catch error =>
          pure (.error error)
      match incoming with
      | .error error => pure (.ended s!"the receive ended the connection: {error}")
      | .ok none => pure (.ended "the receive reported end-of-stream")
      | .ok (some bytes) =>
          match ← readResponseLoop client (Http.Wire.DecoderState.initialFor .get)
              ByteArray.empty 0 (some bytes) with
          | .complete response => pure (.answered response)
          | .closed detail => pure (.ended detail)
          | .failed detail => pure (.malformed detail)

/-! ## The connection fields, parsed once -/

/-- The one detector both the reusable-response absence assertion and the close controls use: the
`Connection` fields of a parsed response, matched case-insensitively by name. -/
def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeConnectionFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

/-- A reusable response carries no `Connection` field at all: the route removed whatever the
handler supplied and kept the connection open. -/
def checkNoConnectionField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"{fields.size} Connection field(s) were served: {describeConnectionFields fields}"
    pure false

/-- A response that ends its connection carries exactly one `Connection: close`, found by the
same detector. This is the affirmative control for the absence assertion above. -/
def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one Connection field, got {fields.size}: {describeConnectionFields fields}"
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

/-! ## The loopback client -/

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Read every byte the server sends until the connection ends. -/
def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- One fresh connection and one request, read until the server ends the connection. The consumer
owns this client and closes it before returning, so the serving connection task is never left
waiting on a live peer. -/
def exchange (port : Nat) (request : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let result : Except IO.Error ByteArray ← try
      LeanIn.Net.Tcp.send client request
      let wire ← readToEnd client
      pure (.ok wire)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match result with
  | .error error => throw error
  | .ok wire =>
      match closed with
      | .ok () => pure wire
      | .error error => throw error

/-! ## The pinned group-carrier route -/

/-- The route's published address, or the outcome of the task that was starting it. The state is
written once under this lock, so a waiter sees either the address or the terminal outcome. -/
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

/-- Record the route task's terminal outcome when it ends before publishing an address, so a
waiter cannot block on a route that has already stopped. A published address wins; later outcomes
leave it untouched. -/
def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

/-- The message the startup handshake reports when the route task completes successfully without
publishing an address. -/
def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

/-- Observe the route task's own completion and settle the announcement when it stops before
publishing an address, so the startup wait wakes instead of blocking on a route that has already
stopped. A published address wins, so a late completion changes nothing. -/
def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            Announce.earlyCompletionError
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

/-- Wait for the route's bound address or the exact failure of a route that stopped first. -/
def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))


/-- Serve `handler` through the public group-carrier `serveH1CarrierGroupPinnedStreaming` route on a fresh executor, run the
client program on a carrier loop and executor of its own against the published address, and
return the client's result once the route and the client have both finished. `connections` bounds
the route's accepts, so every check-owned connection counts once. -/
def withPinnedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (Except.error error)
  | .ok address => do
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error =>
          pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error =>
        -- A client-side failure ends the run: the pinned route's own executor is the only thing
        -- that retires its listener, so stop it and await the route task before returning. The
        -- route's shutdown outcome is expected here and must not replace the client's error.
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (Except.error error)
        else
          pure (Except.error
            (.userError "the pinned route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (Except.ok value)
        | .error error => pure (Except.error error)

/-! ## One served route on a caller-owned loop -/

/-- Serve `handler` through the public `serveH1SinglePinnedBuffered` route on the calling thread's own
`withCarrierLoop` loop. The route binds and announces its listener, and a dedicated IO task runs
`client` on a carrier loop and executor of its own once that address is published. `connections`
bounds the route's accepts, so every check-owned connection counts once; the route returns once
it has admitted that many connections, and the client's result is returned once both sides have
finished. The returned pair is the client's value and the per-connection body failures the route
contained. `requestLimits` is passed to the route unchanged. -/
def withServedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : HttpServerLeanin.RequestLimits := {}) :
    IO (Except IO.Error (α × Array IO.Error)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let bodyFailures ← IO.mkRef (#[] : Array IO.Error)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    -- A `HarnessClock` gives the pool controls a fixed instant, so pool timing is deterministic;
    -- no assertion in this scenario reads elapsed time. The route binds and accepts on this
    -- caller-owned loop with its own hooks, not with the pool's harness clock.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let clientTask ← IO.asTask (do
        match ← Announce.wait announce with
        | .error error => throw error
        | .ok address => do
            let port :=
              match address with
              | .v4 bound => bound.port.toNat
              | .v6 bound => bound.port.toNat
            LeanIn.Runtime.withCarrierLoop fun clientLoop => do
              let result : Except IO.Error α ← try
                  LeanIn.Runtime.runOn clientLoop clientExecutor (client port)
                catch error => pure (.error error)
              match result with
              | .ok value => do
                  clientExecutor.stop
                  pure value
              | .error error => do
                  -- Best-effort cleanup only: a client that stopped early left fewer than
                  -- `connections` accepts, so the serving call would otherwise wait for
                  -- connections that never arrive. Throwaway loopback connect/close attempts
                  -- let a live route reach its bound; the original client error is rethrown
                  -- whatever the cleanup does.
                  let retire : LeanIn.Task.EAsync IO.Error Unit := do
                    for _ in List.range connections do
                      let attempt : LeanIn.Task.EAsync IO.Error Unit := do
                        let probe ← liftNet
                          (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
                        LeanIn.Net.Tcp.close probe
                      let _ : Except IO.Error Unit ← try
                          attempt
                          pure (.ok ())
                        catch error => pure (.error error)
                      pure ()
                  try
                    let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
                    pure ()
                  catch _ => pure ()
                  clientExecutor.stop
                  throw error)
      _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => Announce.publish announce address) handler requestLimits
          (fun error => bodyFailures.modify fun failures => failures.push error)
      catch error => pure (.error error)
    -- A route that stopped before announcing settles the wait with its own failure instead of
    -- leaving the client task blocked on an address that will never be published.
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let outcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    let failures ← bodyFailures.get
    match outcome, served with
    | .ok value, .ok () => pure (.ok (value, failures))
    | .error error, _ => pure (.error error)
    | .ok _, .error error => pure (.error error)

/-! ## A client error retires the published route -/

/-- The exact message the sentinel client's error carries. -/
def clientErrorSentinelMessage : String :=
  "the client failed before sending a request"

/-- The sentinel is a `userError`; this binds the constructor and its exact message, so a route
shutdown error or any other client failure is not mistaken for it. -/
def isClientErrorSentinel (error : IO.Error) : Bool :=
  match error with
  | .userError message => message == clientErrorSentinelMessage
  | _ => false

/-- The response the sentinel check's handler would serve if a request reached it. -/
def sentinelHandler : HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _ _ => pure { status := { code := 200 } }

/-- A valid request used only to complete a probe connection the route unexpectedly accepted. -/
def sentinelDrainRequest : ByteArray :=
  "GET /cleanup-drain HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- Read a probe connection to its end. -/
def sentinelReadToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Complete one valid exchange on a connection that should not have been accepted, so a bounded
route can finish its remaining accept before the check reports the refusal failure. -/
def drainSentinelProbe (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client sentinelDrainRequest
  let _ ← sentinelReadToEnd client
  LeanIn.Net.Tcp.close client

/-- Whether a fresh connection to the announced port is refused with the transport's
`ECONNREFUSED` cause after the helper returned. A connection that is unexpectedly accepted is
drained with one valid exchange before the refusal is reported false. -/
def probeRetired (port : Nat) : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let refused ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let connected ← LeanIn.Runtime.runOn loop executor
      (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    match connected with
    | .error (.connect message) => pure (message.contains "ECONNREFUSED")
    | .error _ => pure false
    | .ok client => do
        let _ ← LeanIn.Runtime.runOn loop executor (drainSentinelProbe client)
        pure false
  executor.stop
  pure refused

/-- A client error must retire the published route before it reaches the caller: the helper stops
the route's exact executor, awaits its task and asserts the task is finished, then returns the
sentinel unchanged, and no fresh connection to the announced port succeeds afterwards. -/
def runClientErrorCleanup : IO Bool := do
  let sentinelLabel :=
    "cleanup: a client error is returned unchanged after the published route is retired"
  let refusalLabel :=
    "cleanup: the published route refuses a new connection after the client error"
  let portRef ← IO.mkRef (none : Option Nat)
  let client : Nat → LeanIn.Task.EAsync IO.Error Unit := fun port => do
    monadLift (portRef.set (some port) : IO Unit)
    -- The announced route accepts this control connection before the client's error, so the
    -- refusal probe cannot pass merely because the route never became reachable.
    let control ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    LeanIn.Net.Tcp.close control
    throw (.userError clientErrorSentinelMessage)
  let outcome ← withPinnedRoute 2 sentinelHandler client
  let sentinelOk :=
    match outcome with
    | .error error => isClientErrorSentinel error
    | .ok _ => false
  if sentinelOk then
    IO.println s!"PASS {sentinelLabel}"
  else do
    reportFailure sentinelLabel
      (match outcome with
       | .error error => s!"the helper returned {error}"
       | .ok _ => "the helper returned a value instead of the client's error")
  let port? ← portRef.get
  let refusedOk ← match port? with
    | some port => probeRetired port
    | none => pure false
  if refusedOk then
    IO.println s!"PASS {refusalLabel}"
  else do
    reportFailure refusalLabel
      (match port? with
       | some _ => "the announced port still accepted a connection after the helper returned"
       | none => "the client never observed a published address")
  pure (sentinelOk && refusedOk)

/-! ## The reuse exchange and its close controls

  One run per route. The two reuse requests share one connection; the two close controls use
  fresh connections and, after each close-marked response, send a distinct valid follow-up on
  that same socket so the close is observed as connection behavior rather than only as a field.
  Every client the run opens is closed by the consumer. -/

/-- The four targets one route answers, one per exchange. -/
structure RouteCases where
  first : String
  second : String
  requestClose : String
  handlerClose : String

def c7aCases : RouteCases :=
  { first := "/c7a/first"
    second := "/c7a/second"
    requestClose := "/c7a/request-close"
    handlerClose := "/c7a/handler-close" }

def c7bCases : RouteCases :=
  { first := "/c7b/first"
    second := "/c7b/second"
    requestClose := "/c7b/request-close"
    handlerClose := "/c7b/handler-close" }

/-- The finite body a handler result carries for one request target: the target names the body,
so the assertion binds the parsed bytes to the response built for that same request. -/
def responseBody (target : String) : ByteArray :=
  ("C7-response-body:" ++ target).toUTF8

def buildResponse (statusCode : Nat) (headers : Array Header) (body : ByteArray) :
    Http.Server.Response :=
  { status := { code := statusCode }, headers, body := some (finiteSource body) }

def connectionHeader (value : String) : IO Header := do
  match Http.Header.of? "Connection" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the scenario's Connection field is invalid: {reprStr error}")

/-- The four exact handler results for one route: the first advertises keep-alive, the last asks
to close, and the two controls without a handler field rely on the request and the route. -/
def buildRouteResponses (cases : RouteCases) : IO (List (String × Http.Server.Response)) := do
  let keepAlive ← connectionHeader "keep-alive"
  let close ← connectionHeader "close"
  let first := buildResponse 201 #[keepAlive] (responseBody cases.first)
  let second := buildResponse 202 #[] (responseBody cases.second)
  let requestClose := buildResponse 203 #[] (responseBody cases.requestClose)
  let handlerClose := buildResponse 206 #[close] (responseBody cases.handlerClose)
  pure [
    (cases.first, first),
    (cases.second, second),
    (cases.requestClose, requestClose),
    (cases.handlerClose, handlerClose) ]

def lookupResponse (responses : List (String × Http.Server.Response)) (target : String) :
    Option Http.Server.Response :=
  responses.findSome? fun entry => if entry.1 == target then some entry.2 else none

/-- The first request carries a fixed-length non-empty body the handler never reads. -/
def reuseFirstRequest (cases : RouteCases) : ByteArray :=
  let body := ("C7-unread-first-request-body:" ++ cases.first).toUTF8
  ("POST " ++ cases.first ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body

/-- A distinct second request on the same connection, with no body of its own. -/
def reuseSecondRequest (cases : RouteCases) : ByteArray :=
  ("GET " ++ cases.second ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- The request-close control's request. -/
def requestCloseRequest (cases : RouteCases) : ByteArray :=
  ("GET " ++ cases.requestClose
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- The handler-response-close control's request, which carries no close directive itself. -/
def handlerCloseRequest (cases : RouteCases) : ByteArray :=
  ("GET " ++ cases.handlerClose ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- A distinct valid request naming another target. On a socket whose response already asked to
close it must not be served; on a still-reusable connection the handler answers it with its 404,
which is the follow-up detector's affirmative control. -/
def followUpRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ "-follow-up" ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- What one close control observed on its one fresh connection. -/
structure CloseControlOutcome where
  /-- The close-marked response, read to its framed end. -/
  response : ReadOutcome
  /-- The follow-up written afterward on the same socket: an ended connection, or an answer. -/
  followUp : FollowUpOutcome

/-- One fresh connection for a close control: send the close-marked request, read its response to
its framed end, then send a distinct valid follow-up on that same socket. The consumer owns this
client and closes it before returning. -/
def runCloseControl (port : Nat) (request : ByteArray)
    (target : String) : LeanIn.Task.EAsync IO.Error CloseControlOutcome := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error CloseControlOutcome ← try
      let response ← sendThenRead client request
      let followUp ← readCloseFollowUp client (followUpRequest target)
      pure (.ok { response, followUp })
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

/-- The outcomes of one route run, in exchange order. -/
structure RouteOutcomes where
  first : ReadOutcome
  second : ReadOutcome
  /-- The same follow-up on the still-reusable connection after response 2: an answer, the
  follow-up detector's affirmative control. -/
  followUp : FollowUpOutcome
  requestClose : CloseControlOutcome
  handlerClose : CloseControlOutcome

def runRouteClient (cases : RouteCases) (port : Nat) :
    LeanIn.Task.EAsync IO.Error RouteOutcomes := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let first ← sendThenRead client (reuseFirstRequest cases)
  let second ← sendThenRead client (reuseSecondRequest cases)
  -- The connection is still reusable after response 2, so the close controls' follow-up is
  -- answered here: the follow-up detector's affirmative control, read to its own framed end so
  -- the client leaves no unread response behind for the route's close.
  let followUp ← readCloseFollowUp client (followUpRequest cases.second)
  -- The consumer owns the reusable connection: close it after its last response so the route's
  -- body for that connection ends its request loop instead of waiting for another request.
  LeanIn.Net.Tcp.close client
  let requestClose ←
    runCloseControl port (requestCloseRequest cases) cases.requestClose
  let handlerClose ←
    runCloseControl port (handlerCloseRequest cases) cases.handlerClose
  pure { first, second, followUp, requestClose, handlerClose }

/-! ## Asserting one route's outcomes -/

/-- A reusable response: the parsed status and body are the exact handler result's status and the
bytes its source yields, and no `Connection` field reaches the wire. -/
def checkReusableResponse (scenario : String)
    (responses : List (String × Http.Server.Response))
    (phase target : String) (outcome : ReadOutcome) : IO Bool := do
  let parsedLabel :=
    s!"{scenario}: the {phase} response on the reused connection is parsed to its framed end"
  match outcome with
  | .closed detail => do
      reportFailure parsedLabel s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure parsedLabel detail
      pure false
  | .complete parsed => do
      IO.println s!"PASS {parsedLabel}"
      match lookupResponse responses target with
      | none => do
          reportFailure parsedLabel s!"the scenario has no handler result for {target}"
          pure false
      | some response => do
          let expectedBody ←
            match response.body with
            | none => pure ByteArray.empty
            | some source => drainSource source
          let statusOk ← checkEq
            s!"{scenario}: the {phase} response status is the status of the handler result for {target}"
            response.status.code parsed.statusCode
          let bodyOk ← checkEqBytes
            s!"{scenario}: the {phase} response body is the bytes the handler result for {target} yields"
            expectedBody parsed.body
          let absenceOk ← checkNoConnectionField
            s!"{scenario}: the {phase} reusable response carries no Connection field"
            parsed.headers
          pure (statusOk && bodyOk && absenceOk)

/-- A control response that ends its connection: the same detector finds exactly one
`Connection: close`, the status and body still bind to the exact handler result, and a distinct
valid follow-up sent on that same socket afterward is not served. -/
def checkCloseControl (scenario : String)
    (responses : List (String × Http.Server.Response))
    (kind target : String) (outcome : CloseControlOutcome) : IO Bool := do
  let parsedLabel := s!"{scenario}: the {kind} control yields a parsed response"
  match outcome.response with
  | .closed detail => do
      reportFailure parsedLabel s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure parsedLabel detail
      pure false
  | .complete parsed => do
      IO.println s!"PASS {parsedLabel}"
      let closeOk ← checkOneCloseField
        s!"{scenario}: the {kind} control response carries exactly one Connection: close"
        parsed.headers
      let followUpLabel :=
        s!"{scenario}: the {kind} control closes instead of serving a follow-up request on the same socket"
      let closedOk ←
        match outcome.followUp with
        | .ended _ => do
            IO.println s!"PASS {followUpLabel}"
            pure true
        | .answered second => do
            reportFailure followUpLabel
              s!"the follow-up was served a second response with status {second.statusCode}"
            pure false
        | .malformed detail => do
            reportFailure followUpLabel
              s!"the follow-up produced bytes that are not a complete response: {detail}"
            pure false
      match lookupResponse responses target with
      | none => do
          reportFailure parsedLabel s!"the scenario has no handler result for {target}"
          pure false
      | some response => do
          let expectedBody ←
            match response.body with
            | none => pure ByteArray.empty
            | some source => drainSource source
          let statusOk ← checkEq
            s!"{scenario}: the {kind} control status is the status of the handler result for {target}"
            response.status.code parsed.statusCode
          let bodyOk ← checkEqBytes
            s!"{scenario}: the {kind} control body is the bytes the handler result for {target} yields"
            expectedBody parsed.body
          pure (closeOk && closedOk && statusOk && bodyOk)

def checkRouteOutcomes (scenario : String)
    (responses : List (String × Http.Server.Response)) (cases : RouteCases)
    (outcomes : RouteOutcomes) : IO Bool := do
  let requestCloseOk ←
    checkCloseControl scenario responses "request-close" cases.requestClose outcomes.requestClose
  let handlerCloseOk ←
    checkCloseControl scenario responses "handler-response-close" cases.handlerClose
      outcomes.handlerClose
  let firstOk ← checkReusableResponse scenario responses "first" cases.first outcomes.first
  let secondOk ← checkReusableResponse scenario responses "second" cases.second outcomes.second
  let followUpLabel :=
    s!"{scenario}: the follow-up detector answers on the still-reusable connection after response 2"
  let detectorOk ←
    match outcomes.followUp with
    | .answered answer =>
        checkEq s!"{followUpLabel} with the handler's 404" 404 answer.statusCode
    | .ended detail => do
        reportFailure followUpLabel s!"the reusable connection had ended: {detail}"
        pure false
    | .malformed detail => do
        reportFailure followUpLabel
          s!"the follow-up produced bytes that are not a complete response: {detail}"
        pure false
  pure (firstOk && secondOk && requestCloseOk && handlerCloseOk && detectorOk)

/-! ## C7a — the pinned `serveH1CarrierGroupPinnedStreaming` route reuses one connection -/

def runC7a : IO Bool := do
  let responses ← buildRouteResponses c7aCases
  let handler : HttpServerLeanin.PinnedStreamingHandler Unit :=
    fun _context request =>
      match lookupResponse responses request.head.target with
      | some response => pure response
      | none => pure { status := { code := 404 } }
  match ← withPinnedRoute 3 handler (fun port => runRouteClient c7aCases port) with
  | .error error => do
      reportFailure "C7a: the serve route completes its reuse and close exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok outcomes =>
      checkRouteOutcomes "C7a" responses c7aCases outcomes

/-! ## C7b — the caller-owned `serveH1SinglePinnedBuffered` route reuses one connection -/

def runC7b : IO Bool := do
  let responses ← buildRouteResponses c7bCases
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      match lookupResponse responses request.head.target with
      | some response => pure response
      | none => pure { status := { code := 404 } }
  match ← withServedRoute 3 handler
      (fun port => runRouteClient c7bCases port) with
  | .error error => do
      reportFailure "C7b: the serveShared route completes its reuse and close exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (outcomes, failures) => do
      let failuresOk ← checkBodyFailures
        "C7b: no connection body failed on the shared route" 0 failures
      let outcomesOk ← checkRouteOutcomes "C7b" responses c7bCases outcomes
      pure (failuresOk && outcomesOk)

/-! ## C7c — the buffered route refuses a malformed handler Content-Length

  Each malformed handler result carries a finite source with a known byte count and is served
  alone on its own connection. Two valid controls are served on the same route in the same run:
  one whose handler result declares no `Content-Length`, so the route frames it from the drained
  bytes, and one whose handler result declares exactly one decimal `Content-Length` equal to the
  byte count its source emits. Each control's bytes are the affirmative control for the same
  wire-presence detector the refusals use, and each binds to its own handler result's status and
  body. -/

def c7cControlTarget : String := "/c7c/valid-control"
def c7cExactLengthTarget : String := "/c7c/exact-content-length-control"
def c7cDuplicateTarget : String := "/c7c/duplicate-content-length"
def c7cNonDecimalTarget : String := "/c7c/non-decimal-content-length"
def c7cMismatchTarget : String := "/c7c/mismatched-content-length"

def c7cBody (target : String) : ByteArray :=
  ("C7c-body:" ++ target).toUTF8

def contentLengthHeader (value : String) : IO Header := do
  match Http.Header.of? "Content-Length" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the scenario's Content-Length field is invalid: {reprStr error}")

/-- The two valid controls and the three malformed results. The no-length control leaves framing
to the route; the exact-length control supplies the body's actual length as its one field. The
duplicate value is the body's actual length supplied twice; the non-decimal value is not a count;
the mismatched value is one more than the bytes the source emits. -/
def buildC7cResponses : IO (List (String × Http.Server.Response)) := do
  let controlBody := c7cBody c7cControlTarget
  let exactLengthBody := c7cBody c7cExactLengthTarget
  let duplicateBody := c7cBody c7cDuplicateTarget
  let nonDecimalBody := c7cBody c7cNonDecimalTarget
  let mismatchBody := c7cBody c7cMismatchTarget
  let exactLengthHeader ← contentLengthHeader (toString exactLengthBody.size)
  let duplicateHeader ← contentLengthHeader (toString duplicateBody.size)
  let nonDecimalHeader ← contentLengthHeader "not-a-decimal"
  let mismatchHeader ← contentLengthHeader (toString (mismatchBody.size + 1))
  let control : Http.Server.Response :=
    { status := { code := 200 }, body := some (finiteSource controlBody) }
  let exactLength : Http.Server.Response :=
    { status := { code := 207 }, headers := #[exactLengthHeader],
      body := some (finiteSource exactLengthBody) }
  let duplicate : Http.Server.Response :=
    { status := { code := 200 }, headers := #[duplicateHeader, duplicateHeader],
      body := some (finiteSource duplicateBody) }
  let nonDecimal : Http.Server.Response :=
    { status := { code := 200 }, headers := #[nonDecimalHeader],
      body := some (finiteSource nonDecimalBody) }
  let mismatch : Http.Server.Response :=
    { status := { code := 200 }, headers := #[mismatchHeader],
      body := some (finiteSource mismatchBody) }
  pure [
    (c7cControlTarget, control),
    (c7cExactLengthTarget, exactLength),
    (c7cDuplicateTarget, duplicate),
    (c7cNonDecimalTarget, nonDecimal),
    (c7cMismatchTarget, mismatch) ]

def c7cRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- The five wire byte arrays from one run of the shared route. -/
structure C7cOutcomes where
  control : ByteArray
  exactLength : ByteArray
  duplicate : ByteArray
  nonDecimal : ByteArray
  mismatch : ByteArray

def c7cClient (port : Nat) : LeanIn.Task.EAsync IO.Error C7cOutcomes := do
  let control ← exchange port (c7cRequest c7cControlTarget)
  let exactLength ← exchange port (c7cRequest c7cExactLengthTarget)
  let duplicate ← exchange port (c7cRequest c7cDuplicateTarget)
  let nonDecimal ← exchange port (c7cRequest c7cNonDecimalTarget)
  let mismatch ← exchange port (c7cRequest c7cMismatchTarget)
  pure { control, exactLength, duplicate, nonDecimal, mismatch }

/-- Whether a target exchange produced response bytes at all. One detector judges both the
affirmative control and the exchanges that must be refused before commitment. -/
def wirePresent (wire : ByteArray) : Bool := wire.size > 0

def checkWirePresent (label : String) (wire : ByteArray) : IO Bool :=
  if wirePresent wire then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "no response bytes arrived"
    pure false

def checkWireAbsent (label : String) (wire : ByteArray) : IO Bool :=
  if wirePresent wire then do
    reportFailure label
      s!"{wire.size} response bytes arrived: {describeBytes (wire.extract 0 (min wire.size 160))}"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- One valid control response on the shared route: its bytes are the affirmative control for the
same wire-presence detector the refusals use, it parses to its framed end, and its parsed status
and body bind to the exact handler result built for the control's target. -/
def checkC7cValidControl (kind : String) (target : String)
    (responses : List (String × Http.Server.Response)) (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    s!"C7c: the {kind} valid control response on the shared route carries wire bytes" wire
  let boundLabel := s!"C7c: the {kind} valid control response parses and binds to its handler result"
  match parseWireResponse wire with
  | .error detail => do
      reportFailure boundLabel detail
      pure false
  | .ok parsed => do
      match lookupResponse responses target with
      | none => do
          reportFailure boundLabel
            "the scenario has no handler result for the control target"
          pure false
      | some response => do
          let expectedBody ←
            match response.body with
            | none => pure ByteArray.empty
            | some source => drainSource source
          let statusOk ← checkEq
            s!"C7c: the {kind} valid control response status is the status of its handler result"
            response.status.code parsed.statusCode
          let bodyOk ← checkEqBytes
            s!"C7c: the {kind} valid control response body is the bytes its handler result's source yields"
            expectedBody parsed.body
          pure (presentOk && statusOk && bodyOk)

def runC7c : IO Bool := do
  let responses ← buildC7cResponses
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      match lookupResponse responses request.head.target with
      | some response => pure response
      | none => pure { status := { code := 404 } }
  match ← withServedRoute 5 handler c7cClient with
  | .error error => do
      reportFailure "C7c: the shared route completes its framing exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (outcomes, failures) => do
      let failuresOk ← checkBodyFailures
        "C7c: exactly the three malformed handler Content-Lengths are contained" 3 failures
      let controlOk ←
        checkC7cValidControl "no-Content-Length" c7cControlTarget responses outcomes.control
      let exactLengthOk ←
        checkC7cValidControl "exact-Content-Length" c7cExactLengthTarget responses
          outcomes.exactLength
      let duplicateOk ← checkWireAbsent
        "C7c: a duplicate Content-Length response is refused before any response byte"
        outcomes.duplicate
      let nonDecimalOk ← checkWireAbsent
        "C7c: a non-decimal Content-Length response is refused before any response byte"
        outcomes.nonDecimal
      let mismatchOk ← checkWireAbsent
        "C7c: a Content-Length unequal to the emitted body is refused before any response byte"
        outcomes.mismatch
      pure (failuresOk && controlOk && exactLengthOk && duplicateOk && nonDecimalOk && mismatchOk)

/-! ## C7d — both served routes close a handler response that names HTTP/1.0

  Persistence is supported only for HTTP/1.1 response versions: an HTTP/1.0 response carries no
  keep-alive promise. Each route is driven on a fresh connection with one HTTP/1.1 request whose
  handler result names HTTP/1.0, has a finite body of known length, and carries no `Connection`
  field. The response must bind to that exact handler result and end the connection: the same
  detector as the C7 close controls finds exactly one `Connection: close`, and a distinct valid
  follow-up sent on the same socket observes only end-of-stream. The C7a/C7b reuse responses and
  their close controls are the same-run controls for that detector and that end-of-stream
  observation; this case asserts nothing about how any other response version would be encoded or
  refused. -/

def c7dServeTarget : String := "/c7d/serve/version-close"
def c7dSharedTarget : String := "/c7d/shared/version-close"

/-- The HTTP/1.0 version the C7d handler result names. -/
def c7dResponseVersion : Version := { major := 1, minor := some 0 }

/-- The one handler result a route serves for C7d: a finite body whose source knows its byte count,
a status distinct from the reuse controls, and no `Connection` field of its own. -/
def c7dResponse (target : String) : Http.Server.Response :=
  { version := c7dResponseVersion
    status := { code := 208 }
    body := some (finiteSource (responseBody target)) }

/-- The single HTTP/1.1 request a route receives for C7d. It carries no close directive, so the
connection's end is the route's answer to the HTTP/1.0 response rather than the request's. -/
def c7dRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- Compare the parsed response version with the handler result's version. -/
def checkVersion (label : String) (expected actual : Version) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

/-- One route's HTTP/1.0 close exchange: the parsed version, status, and body are the exact
handler result's; the same detector used by the close controls finds exactly one
`Connection: close`; and the follow-up sent on that same socket observes only a receive that
returns `none`. A transport error on the follow-up is a failure, never a close. -/
def checkVersionCloseControl (scenario : String) (response : Http.Server.Response)
    (outcome : CloseControlOutcome) : IO Bool := do
  let parsedLabel := s!"{scenario}: the HTTP/1.0 handler response yields a parsed response"
  match outcome.response with
  | .closed detail => do
      reportFailure parsedLabel s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure parsedLabel detail
      pure false
  | .complete parsed => do
      IO.println s!"PASS {parsedLabel}"
      let versionOk ← checkVersion
        s!"{scenario}: the parsed response version is the HTTP/1.0 version of the handler result"
        response.version parsed.version
      let statusOk ← checkEq
        s!"{scenario}: the response status is the status of the handler result"
        response.status.code parsed.statusCode
      let expectedBody ←
        match response.body with
        | none => pure ByteArray.empty
        | some source => drainSource source
      let bodyOk ← checkEqBytes
        s!"{scenario}: the response body is the bytes the handler result's source yields"
        expectedBody parsed.body
      let closeOk ← checkOneCloseField
        s!"{scenario}: the HTTP/1.0 response carries exactly one Connection: close"
        parsed.headers
      let followUpLabel :=
        s!"{scenario}: the connection closes instead of serving a follow-up request on the same socket"
      let closedOk ←
        match outcome.followUp with
        | .ended _ => do
            IO.println s!"PASS {followUpLabel}"
            pure true
        | .answered second => do
            reportFailure followUpLabel
              s!"the follow-up was served a second response with status {second.statusCode}"
            pure false
        | .malformed detail => do
            reportFailure followUpLabel
              s!"the follow-up produced bytes that are not a complete response: {detail}"
            pure false
      pure (versionOk && statusOk && bodyOk && closeOk && closedOk)

def runC7dServe : IO Bool := do
  let response := c7dResponse c7dServeTarget
  let handler : HttpServerLeanin.PinnedStreamingHandler Unit :=
    fun _context request =>
      if request.head.target == c7dServeTarget then pure response
      else pure { status := { code := 404 } }
  match ← withPinnedRoute 1 handler
      (fun port => runCloseControl port (c7dRequest c7dServeTarget) c7dServeTarget) with
  | .error error => do
      reportFailure "C7d-serve: the serve route completes its HTTP/1.0 close exchange"
        s!"the route failed: {error}"
      pure false
  | .ok outcome => checkVersionCloseControl "C7d-serve" response outcome

def runC7dShared : IO Bool := do
  let response := c7dResponse c7dSharedTarget
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      if request.head.target == c7dSharedTarget then pure response
      else pure { status := { code := 404 } }
  match ← withServedRoute 1 handler
      (fun port => runCloseControl port (c7dRequest c7dSharedTarget) c7dSharedTarget) with
  | .error error => do
      reportFailure "C7d-serveShared: the serveShared route completes its HTTP/1.0 close exchange"
        s!"the route failed: {error}"
      pure false
  | .ok (outcome, failures) => do
      let failuresOk ← checkBodyFailures
        "C7d-serveShared: no connection body failed on the shared route" 0 failures
      let outcomeOk ← checkVersionCloseControl "C7d-serveShared" response outcome
      pure (failuresOk && outcomeOk)

/-! ## C7e — the buffered route frames a 204 without body framing

  A 204 response carries no content. On the caller-owned route its head must therefore carry
  neither `Content-Length` nor `Transfer-Encoding`, its parsed body must be empty whatever the
  handler's source holds, and any handler-supplied framing field on a 204 must be refused before a
  response byte. The route's own framing of a 200 response is the same-run control for the
  wire-presence detector the refusals use and for the combined framing-field detector the 204
  assertions use. Each case is one close-requested exchange on its own connection. -/

def c7eControlTarget : String := "/c7e/control-200"
def c7eNoFramingTarget : String := "/c7e/204-no-framing"
def c7eDeclaredLengthTarget : String := "/c7e/204-declared-length"
def c7eTransferEncodingTarget : String := "/c7e/204-transfer-encoding"

def c7eBody (target : String) : ByteArray :=
  ("C7e-body:" ++ target).toUTF8

def transferEncodingHeader (value : String) : IO Header := do
  match Http.Header.of? "Transfer-Encoding" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the scenario's Transfer-Encoding field is invalid: {reprStr error}")

/-- The 200 control and the three 204 handler results. The no-framing 204 holds a marker body the
route must not frame; the declared-length 204 supplies exactly zero over an empty source; the
transfer-coding 204 supplies a coding the shared writer already refuses. -/
def buildC7eResponses : IO (List (String × Http.Server.Response)) := do
  let controlBody := c7eBody c7eControlTarget
  let noFramingBody := c7eBody c7eNoFramingTarget
  let zeroHeader ← contentLengthHeader "0"
  let chunkedHeader ← transferEncodingHeader "chunked"
  let control : Http.Server.Response :=
    { status := { code := 200 }, body := some (finiteSource controlBody) }
  let noFraming : Http.Server.Response :=
    { status := { code := 204 }, body := some (finiteSource noFramingBody) }
  let declaredLength : Http.Server.Response :=
    { status := { code := 204 }, headers := #[zeroHeader],
      body := some (finiteSource ByteArray.empty) }
  let transferEncoding : Http.Server.Response :=
    { status := { code := 204 }, headers := #[chunkedHeader],
      body := some (finiteSource ByteArray.empty) }
  pure [
    (c7eControlTarget, control),
    (c7eNoFramingTarget, noFraming),
    (c7eDeclaredLengthTarget, declaredLength),
    (c7eTransferEncodingTarget, transferEncoding) ]

def c7eRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- The four wire byte arrays from one run of the shared route, in exchange order. -/
structure C7eOutcomes where
  control : ByteArray
  noFraming : ByteArray
  declaredLength : ByteArray
  transferEncoding : ByteArray

def c7eClient (port : Nat) : LeanIn.Task.EAsync IO.Error C7eOutcomes := do
  let control ← exchange port (c7eRequest c7eControlTarget)
  let noFraming ← exchange port (c7eRequest c7eNoFramingTarget)
  let declaredLength ← exchange port (c7eRequest c7eDeclaredLengthTarget)
  let transferEncoding ← exchange port (c7eRequest c7eTransferEncodingTarget)
  pure { control, noFraming, declaredLength, transferEncoding }

/-- The combined framing-field detector: the 204 cases assert its emptiness, and the 200 control
affirmatively finds its route-added `Content-Length` through the same detector. -/
def framingFields (headers : Array Header) : Array Header :=
  headers.filter fun header =>
    header.nameEq "content-length" || header.nameEq "transfer-encoding"

def describeFramingFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", "
    (fields.toList.map fun field => reprStr (field.name ++ ": " ++ field.value))

def checkOneContentLength (label : String) (headers : Array Header) : IO Bool :=
  let fields := framingFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one framing field, got {fields.size}: {describeFramingFields fields}"
    pure false
  else
    match fields[0]? with
    | none => do
        reportFailure label "no framing field was served"
        pure false
    | some field =>
        if field.nameEq "content-length" then do
          IO.println s!"PASS {label}"
          pure true
        else do
          reportFailure label
            s!"expected a Content-Length field, got {reprStr (field.name ++ ": " ++ field.value)}"
          pure false

def checkNoFramingFields (label : String) (headers : Array Header) : IO Bool :=
  let fields := framingFields headers
  if fields.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"{fields.size} framing field(s) were served: {describeFramingFields fields}"
    pure false

/-- The 200 control: its wire bytes are the affirmative control for the refusal detector, it
parses to its framed end, and its status, body, and sole `Content-Length` bind to its handler
result and source. -/
def checkC7eControl (responses : List (String × Http.Server.Response))
    (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "C7e: the 200 control response on the shared route carries wire bytes" wire
  let parsedLabel := "C7e: the 200 control response parses to its framed end"
  match parseWireResponse wire with
  | .error detail => do
      reportFailure parsedLabel detail
      pure false
  | .ok parsed => do
      IO.println s!"PASS {parsedLabel}"
      match lookupResponse responses c7eControlTarget with
      | none => do
          reportFailure parsedLabel "the scenario has no handler result for the control target"
          pure false
      | some response => do
          let expectedBody ←
            match response.body with
            | none => pure ByteArray.empty
            | some source => drainSource source
          let statusOk ← checkEq
            "C7e: the 200 control status is the status of its handler result"
            response.status.code parsed.statusCode
          let bodyOk ← checkEqBytes
            "C7e: the 200 control body is the bytes its handler result's source yields"
            expectedBody parsed.body
          let framingOk ← checkOneContentLength
            "C7e: the combined framing-field detector finds the 200 control's Content-Length"
            parsed.headers
          pure (presentOk && statusOk && bodyOk && framingOk)

/-- The 204 with no supplied framing: it parses with its handler result's status, carries the
bodyless rule's empty body, and its parsed head carries no framing field at all. -/
def checkC7eNoFraming (responses : List (String × Http.Server.Response))
    (wire : ByteArray) : IO Bool := do
  let parsedLabel := "C7e: the 204 without supplied framing parses to its framed end"
  match parseWireResponse wire with
  | .error detail => do
      reportFailure parsedLabel detail
      pure false
  | .ok parsed => do
      IO.println s!"PASS {parsedLabel}"
      match lookupResponse responses c7eNoFramingTarget with
      | none => do
          reportFailure parsedLabel "the scenario has no handler result for the 204 target"
          pure false
      | some response => do
          let statusOk ← checkEq
            "C7e: the 204 status is the status of its handler result"
            response.status.code parsed.statusCode
          let sourceBody ←
            match response.body with
            | none => pure ByteArray.empty
            | some source => drainSource source
          -- The bodyless rule, not the handler's source bytes, decides how many body octets a
          -- 204 response carries.
          let expectedBody := if response.status.isNoBody then ByteArray.empty else sourceBody
          let bodyOk ← checkEqBytes
            "C7e: the 204 without supplied framing carries the bodyless rule's empty body"
            expectedBody parsed.body
          let framingOk ← checkNoFramingFields
            "C7e: the 204 without supplied framing carries no Content-Length or Transfer-Encoding"
            parsed.headers
          pure (statusOk && bodyOk && framingOk)

def runC7e : IO Bool := do
  let responses ← buildC7eResponses
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      match lookupResponse responses request.head.target with
      | some response => pure response
      | none => pure { status := { code := 404 } }
  match ← withServedRoute 4 handler c7eClient with
  | .error error => do
      reportFailure "C7e: the shared route completes its 204 exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (outcomes, failures) => do
      let failuresOk ← checkBodyFailures
        "C7e: exactly the two refused 204 framing results are contained" 2 failures
      let controlOk ← checkC7eControl responses outcomes.control
      let noFramingOk ← checkC7eNoFraming responses outcomes.noFraming
      let declaredLengthOk ← checkWireAbsent
        "C7e: a 204 with a supplied Content-Length is refused before any response byte"
        outcomes.declaredLength
      let transferEncodingOk ← checkWireAbsent
        "C7e: a 204 with a supplied Transfer-Encoding is refused before any response byte"
        outcomes.transferEncoding
      pure (failuresOk && controlOk && noFramingOk && declaredLengthOk && transferEncodingOk)

/-- Deterministic, socket-free checks of the startup handshake: a published address wins over a
later terminal outcome; a completed route task's failure reaches the waiter exactly; and a
completed success without an address reports the explicit early-completion failure. -/
def runStartupHandshake : IO Bool := do
  let address := LeanIn.Runtime.loopback 12345
  let publishedAnnounce ← Announce.new
  Announce.publish publishedAnnounce address
  Announce.fail publishedAnnounce (.userError "a later terminal outcome")
  let published ← Announce.wait publishedAnnounce
  let publishedOk ←
    match published with
    | .ok actual =>
        if actual == address then do
          IO.println "PASS startup handshake: a published address wins over a later failure"
          pure true
        else do
          reportFailure "startup handshake: a published address wins over a later failure"
            "wait returned a different address"
          pure false
    | .error error => do
        reportFailure "startup handshake: a published address wins over a later failure"
          s!"wait returned the error {error}"
        pure false
  let routeTask ← IO.asTask (do
      (throw (.userError "route startup failure") : IO Unit))
  let _ ← IO.wait routeTask
  let routeAnnounce ← Announce.new
  Announce.watch routeAnnounce routeTask
  let route ← Announce.wait routeAnnounce
  let routeOk ←
    match route with
    | .error (.userError message) =>
        if message == "route startup failure" then do
          IO.println "PASS startup handshake: a route task failure reaches the waiter exactly"
          pure true
        else do
          reportFailure "startup handshake: a route task failure reaches the waiter exactly"
            s!"wait returned the message {reprStr message}"
          pure false
    | .error error => do
        reportFailure "startup handshake: a route task failure reaches the waiter exactly"
          s!"wait returned {error}"
        pure false
    | .ok _ => do
        reportFailure "startup handshake: a route task failure reaches the waiter exactly"
          "wait returned an address"
        pure false
  let successTask ← IO.asTask (do (pure () : IO Unit))
  let _ ← IO.wait successTask
  let successAnnounce ← Announce.new
  Announce.watch successAnnounce successTask
  let completed ← Announce.wait successAnnounce
  let earlyOk ←
    match completed with
    | .error (.userError message) =>
        if message == Announce.earlyCompletionMessage then do
          IO.println "PASS startup handshake: a completed success without an address reports early completion"
          pure true
        else do
          reportFailure
            "startup handshake: a completed success without an address reports early completion"
            s!"wait returned the message {reprStr message}"
          pure false
    | .error error => do
        reportFailure
          "startup handshake: a completed success without an address reports early completion"
          s!"wait returned {error}"
        pure false
    | .ok _ => do
        reportFailure
          "startup handshake: a completed success without an address reports early completion"
          "wait returned an address"
        pure false
  pure (publishedOk && routeOk && earlyOk)

end C7KeepAliveContract

open C7KeepAliveContract

def main : IO UInt32 := do
  let a ← runC7a
  let b ← runC7b
  let c ← runC7c
  let d ← runC7dServe
  let e ← runC7dShared
  let f ← runC7e
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  if a && b && c && d && e && f && handshake && cleanup then do
    IO.println "C7 keep-alive contract: all assertions passed"
    pure 0
  else do
    IO.println "C7 keep-alive contract: at least one assertion failed"
    pure 1
