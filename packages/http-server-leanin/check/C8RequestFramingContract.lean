/-
  C8: the pinned `serveH1CarrierGroupPinnedStreaming` route and the caller-owned `serveH1SinglePinnedBuffered` route refuse a request whose
  framing fields are not ones they can process, before
  any handler dispatch, and end the connection after the refusal.

  Actor: a package consumer that supplies its own handler context for the pinned `serveH1CarrierGroupPinnedStreaming` route,
  and that owns the caller's loop, executor, and `ServerContext` created through
  `ServerContext.create` for the caller-owned route, together with a repository-local loopback
  client.

  Boundary: the public pinned `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route on its own carrier group, and the
  public `HttpServerLeanin.serveH1SinglePinnedBuffered` route called on the owning thread of the same
  `Runtime.withCarrierLoop` continuation that created the context, with a harness recorder passed
  as `onBodyFailure`. The route binds and announces its listener; the check's client runs on a
  carrier loop of its own. Every observation is of a real TCP exchange on `127.0.0.1`; no
  internal adapter call, external network, model, or file is used. A `HarnessClock` supplies the
  shared route's pool controls with a fixed instant, so no assertion here observes elapsed time;
  the route binds and accepts on the caller's loop.

  Given: each route run starts a fresh route with its own executor, handler, and handler results
  (the caller-owned run also builds its own loop and context, and the route binds its own
  listener). The route's `onBodyFailure` reporter is recorded, so the scenario asserts it stayed
  quiet: no connection body fails on this route's written refusals. The handler records the
  target of every request it is invoked for, so dispatch is observed separately from the wire
  response, and answers the valid control target with a finite, in-memory body. The valid control
  is one ordinary HTTP/1.1 request on a fresh socket. Each malformed request is sent on its own
  fresh socket; every HTTP/1.1 request carries no `Connection: close`, and the HTTP/1.0 case
  carries a complete valid chunked body. After the valid control's response and after each
  refusal response the consumer sends a distinct valid follow-up request naming another target on
  that same socket, and closes every client it opens before the route returns.

  When: send the valid control; conflicting duplicate `Content-Length: 0` and
  `Content-Length: 1` fields; a non-decimal `Content-Length`; a `Content-Length` together with
  `Transfer-Encoding`; the non-final coding list `chunked, gzip`; the unsupported coding `gzip`
  alone; the unsupported coding `gzip` followed by final `chunked`; `identity, chunked`; and an
  HTTP/1.0 request carrying `Transfer-Encoding: chunked` with a complete valid chunked body.

  Then:
    Valid control — the parsed status and body equal the status of the exact handler result built
                    for the control target and the bytes its body source yields, and the handler
                    recorded an invocation for that target.
    Conflicting duplicate Content-Length fields, non-decimal Content-Length, Content-Length with
    Transfer-Encoding, non-final `chunked`, and final non-`chunked` `gzip` — status 400, exactly
    one parsed `Connection: close`, the
    same-socket follow-up is served no response, and no handler invocation is recorded for
    the malformed target.
    `gzip, chunked` and `identity, chunked` — status 501 with the same close, follow-up, and
    no-dispatch assertions.
    HTTP/1.0 Transfer-Encoding — no status is asserted; no handler invocation is recorded, the
    same-socket follow-up is served no response, and a parsed response, when one was
    written, carries the route's single `Connection: close`.
    Both routes produce the same outcomes. The valid control is the same-run affirmation of the
    route/response detector, and the same follow-up written on the valid control's still-reusable
    connection is served, which is the follow-up detector's affirmative control; the close field
    is asserted only when a response was written.

  Why: a parsed request head is not a framed request unless its route-relevant framing is valid,
  and a refusal must precede handler dispatch and must not leave a reusable connection.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c8-check && lake exe http-server-leanin-c8-check'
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
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool

open Http

namespace C8RequestFramingContract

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

  A refusal response is followed by the connection's end, but the consumer must not read past a
  response the route kept reusable either: the decoder stops at exactly the framed end, and a
  peer's end-of-stream or a transport failure before a response completes is returned as an
  explicit outcome rather than thrown during setup. Only an observed end-of-stream counts as a
  closed peer, so a transport failure cannot satisfy a closure assertion on a response read.
  A follow-up written after a refusal is a different question — did any response byte follow —
  and `FollowUpOutcome` carries it: an end or a reset is no answer, bytes are. -/

/-- What one read of a response from an open connection produced. -/
inductive ReadOutcome where
  /-- A complete response, parsed to its framed end. -/
  | complete (response : ParsedResponse)
  /-- A receive on this connection reported end-of-stream (`none`) before a complete response
  arrived. This is the only observation that makes a response read closed. -/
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
      pure (.closed s!"the peer closed before a complete response ({received} bytes arrived)")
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

/-- What a follow-up written on a socket whose refusal response already ended the connection
observed. A server that closed the connection answers a late write with a reset, and a reset ends
the connection exactly as end-of-stream does; neither delivers a response. Only bytes the decoder
accepts as a complete response mean the route was still serving the connection. -/
inductive FollowUpOutcome where
  /-- The connection ended without answering: end-of-stream, or a write or receive that failed
  because the peer had already closed. -/
  | ended (detail : String)
  /-- A complete response arrived: the connection was still serving the follow-up. -/
  | answered (response : ParsedResponse)
  /-- Bytes arrived that are not a complete response. -/
  | malformed (detail : String)

/-- Send one follow-up request on a socket whose refusal response already ended it, and classify
what follows: no bytes is an ended connection, a complete response is an answer, and anything
else is a malformed answer. An answer is parsed to its framed end, so the client leaves no unread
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

/-- The `Connection` fields of a parsed response, matched case-insensitively by name. -/
def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeConnectionFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

/-- A response that ends its connection carries exactly one `Connection: close`. -/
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


/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. The pinned handler's invocation record is ordinary `IO`, so
it crosses to the shared side and back through the public crossings. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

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

/-! ## The framing cases

  Each case names one request target, the bytes a fresh client sends, and the status the route
  must answer with when it promises one. The target is unique per case, so the handler's
  invocation record can tell whether a request crossed the dispatch boundary. -/

structure C8Case where
  /-- The malformed framing this request exercises. -/
  name : String
  /-- The origin-form target the request names. -/
  target : String
  /-- The complete bytes the client sends, head and any body. -/
  request : ByteArray
  /-- The refusal status the route must answer with, or `none` when no status is promised. -/
  expectedStatus : Option Nat

/-- One HTTP/1.1 request carrying only the given framing fields, with no `Connection: close`. -/
def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

/-- The malformed requests one route receives, each on its own fresh connection. One request
carries two conflicting `Content-Length` fields; one `Content-Length` value is not a decimal
count; the `Content-Length` with `Transfer-Encoding` is contradictory; `chunked, gzip` puts
`chunked` before the final coding; `gzip` alone ends the list
with a coding this server does not decode; `gzip, chunked` and `identity, chunked` end with
`chunked` after an unsupported coding; and the HTTP/1.0 request carries `Transfer-Encoding` with a
complete valid chunked body. -/
def c8Cases (routePath : String) : List C8Case :=
  let target := fun slug => routePath ++ "/" ++ slug
  let http10Body := "5\r\nalpha\r\n0\r\n\r\n"
  [
    { name := "conflicting duplicate Content-Length"
      target := target "duplicate-content-length"
      request := h1Request (target "duplicate-content-length")
        "Content-Length: 0\r\nContent-Length: 1\r\n"
      expectedStatus := some 400 },
    { name := "non-decimal Content-Length"
      target := target "non-decimal-content-length"
      request := h1Request (target "non-decimal-content-length") "Content-Length: 5x\r\n"
      expectedStatus := some 400 },
    { name := "Content-Length with Transfer-Encoding"
      target := target "content-length-with-transfer-encoding"
      request := h1Request (target "content-length-with-transfer-encoding")
        "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n"
      expectedStatus := some 400 },
    { name := "non-final chunked coding"
      target := target "non-final-chunked"
      request := h1Request (target "non-final-chunked") "Transfer-Encoding: chunked, gzip\r\n"
      expectedStatus := some 400 },
    { name := "final non-chunked coding"
      target := target "final-non-chunked"
      request := h1Request (target "final-non-chunked") "Transfer-Encoding: gzip\r\n"
      expectedStatus := some 400 },
    { name := "unsupported coding before final chunked"
      target := target "unsupported-before-chunked"
      request := h1Request (target "unsupported-before-chunked")
        "Transfer-Encoding: gzip, chunked\r\n"
      expectedStatus := some 501 },
    { name := "identity before final chunked"
      target := target "identity-before-chunked"
      request := h1Request (target "identity-before-chunked")
        "Transfer-Encoding: identity, chunked\r\n"
      expectedStatus := some 501 },
    { name := "Transfer-Encoding on an HTTP/1.0 request"
      target := target "http10-transfer-encoding"
      request := (("POST " ++ target "http10-transfer-encoding"
        ++ " HTTP/1.0\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n")
        ++ http10Body).toUTF8
      expectedStatus := none }
  ]

/-- The valid control target and its one ordinary HTTP/1.1 request. -/
def c8ValidTarget (routePath : String) : String := routePath ++ "/valid-control"

def c8ValidRequest (routePath : String) : ByteArray :=
  ("GET " ++ c8ValidTarget routePath
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- A distinct valid request naming another target. On a socket whose refusal response already
ended the connection it must not be served; on the valid control's still-reusable connection the
handler answers it with its 404, which is the follow-up detector's affirmative control. -/
def followUpRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ "/follow-up HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- The finite body the valid control's handler result carries: the target names the body, so the
assertion binds the parsed bytes to the result built for that same request. -/
def c8ValidBody (target : String) : ByteArray :=
  ("C8-response-body:" ++ target).toUTF8

/-- The one handler result the valid control target receives. -/
def c8ValidResponse (target : String) : Http.Server.Response :=
  { status := { code := 200 }, body := some (finiteSource (c8ValidBody target)) }

/-- Any other target is answered with a distinct unexpected-target result, so a request that
reached the handler is visible in the wire response as well as in the invocation record. -/
def unexpectedResponse (target : String) : Http.Server.Response :=
  { status := { code := 404 }
    body := some (finiteSource (("C8-unexpected-target:" ++ target).toUTF8)) }

/-- The pinned handler: record the target it was invoked for, then answer. -/
def serveHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _context request => do
    let _ ← pinnedIO do
      let seen ← record.get
      record.set (seen.push request.head.target)
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request.head.target)

/-- The caller-owned handler's target record, lifted into the handler's task effect. -/
def recordTarget (record : IO.Ref (Array String)) (target : String) :
    LeanIn.Task.EAsync IO.Error Unit :=
  let action : IO Unit := do
    let seen ← record.get
    record.set (seen.push target)
  monadLift action

/-- The caller-owned handler: the same record and answer as the pinned one. -/
def sharedHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    recordTarget record request.head.target
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request.head.target)

/-! ## One route's exchanges -/

/-- What one malformed case observed on its own fresh connection. -/
structure CaseOutcome where
  /-- The one response the route wrote for the malformed request, or how the read ended. -/
  response : ReadOutcome
  /-- The distinct valid follow-up written on the same socket afterward: an ended connection, or
  an answer. -/
  followUp : FollowUpOutcome

/-- Send one malformed request on a fresh connection, read its response to its framed end, then
send a distinct valid follow-up on that same socket. The consumer owns this client and closes it
before returning. -/
def runFramingCase (c : C8Case) (port : Nat) :
    LeanIn.Task.EAsync IO.Error CaseOutcome := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error CaseOutcome ← try
      let response ← sendThenRead client c.request
      let followUp ← readCloseFollowUp client (followUpRequest c.target)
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

/-- One route run's observations: the valid control, the follow-up on its still-reusable
connection, and each malformed case in order. -/
structure RouteRun where
  valid : ReadOutcome
  /-- The same follow-up on the valid control's still-reusable connection: an answer, the
  follow-up detector's affirmative control. -/
  validFollowUp : FollowUpOutcome
  cases : List (C8Case × CaseOutcome)

/-- The client program one route serves: the valid control first, then each malformed case on its
own fresh connection. Every client is closed so each served body ends its request loop. -/
def runRouteClient (routePath : String) (port : Nat) :
    LeanIn.Task.EAsync IO.Error RouteRun := do
  let validClient ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let validOutcome : Except IO.Error (ReadOutcome × FollowUpOutcome) ← try
      let response ← sendThenRead validClient (c8ValidRequest routePath)
      -- The valid control's connection is still reusable, so the refusal cases' follow-up is
      -- answered here with the handler's 404: the follow-up detector's affirmative control,
      -- read to its own framed end so the client leaves no unread response behind.
      let followUp ← readCloseFollowUp validClient (followUpRequest (c8ValidTarget routePath))
      pure (.ok (response, followUp))
    catch error =>
      pure (.error error)
  let validClosed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close validClient
      pure (.ok ())
    catch error =>
      pure (.error error)
  let (valid, validFollowUp) ←
    match validOutcome with
    | .error error => throw error
    | .ok value =>
        match validClosed with
        | .ok () => pure value
        | .error error => throw error
  let mut outcomes : List (C8Case × CaseOutcome) := []
  for c in c8Cases routePath do
    let outcome ← runFramingCase c port
    outcomes := outcomes ++ [(c, outcome)]
  pure { valid, validFollowUp, cases := outcomes }

/-! ## Asserting one route's outcomes -/

/-- The valid control: its response parses to its framed end, its parsed status and body are the
exact handler result built for the control target, and the handler recorded an invocation for
that target. -/
def checkValidControl (routeName : String) (validTarget : String)
    (validResponse : Http.Server.Response) (outcome : ReadOutcome)
    (seen : Array String) : IO Bool := do
  let label := s!"{routeName}: the valid control response parses and binds to its handler result"
  match outcome with
  | .closed detail => do
      reportFailure label s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false
  | .complete parsed => do
      let expectedBody ←
        match validResponse.body with
        | none => pure ByteArray.empty
        | some source => drainSource source
      let statusOk ← checkEq
        s!"{routeName}: the valid control status is the status of its handler result"
        validResponse.status.code parsed.statusCode
      let bodyOk ← checkEqBytes
        s!"{routeName}: the valid control body is the bytes its handler result's source yields"
        expectedBody parsed.body
      let dispatchOk ←
        if seen.contains validTarget then do
          IO.println s!"PASS {routeName}: the handler recorded the valid control request"
          pure true
        else do
          reportFailure label "the handler recorded no invocation for the valid control target"
          pure false
      pure (statusOk && bodyOk && dispatchOk)

/-- A promised refusal status: the response parses and its status equals the promised one. -/
def checkRefusalStatus (routeName caseName : String) (expected : Nat)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} request is refused with status {expected}"
  match outcome with
  | .complete parsed => checkEq label expected parsed.statusCode
  | .closed detail => do
      reportFailure label s!"no refusal response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-- The refusal response carries exactly one `Connection: close`. -/
def checkCloseAfterRefusal (routeName caseName : String)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
  match outcome with
  | .complete parsed => checkOneCloseField label parsed.headers
  | .closed detail => do
      reportFailure label s!"no refusal response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-- The route's close indication is asserted only when a response was written: a parsed response
carries exactly one `Connection: close`, and an exchange that wrote no response leaves no close
field to assert. A transport failure is neither. -/
def checkCloseWhenPresent (routeName caseName : String)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} response carries the route's close indication"
  match outcome with
  | .complete parsed => checkOneCloseField label parsed.headers
  | .closed _ => do
      IO.println s!"PASS {label} (no response was written, so no close field is asserted)"
      pure true
  | .failed detail => do
      reportFailure label detail
      pure false

/-- A distinct valid follow-up on the refusal's socket is served no response. -/
def checkFollowUpClosed (routeName caseName : String) (outcome : FollowUpOutcome) : IO Bool := do
  let label :=
    s!"{routeName}: the {caseName} refusal closes instead of serving a follow-up on the same socket"
  match outcome with
  | .ended _ => do
      IO.println s!"PASS {label}"
      pure true
  | .answered second => do
      reportFailure label s!"the follow-up was served a second response with status {second.statusCode}"
      pure false
  | .malformed detail => do
      reportFailure label s!"the follow-up produced bytes that are not a complete response: {detail}"
      pure false

/-- The handler recorded no invocation for the refused request's target. -/
def checkNoDispatch (routeName caseName target : String) (seen : Array String) : IO Bool := do
  let label := s!"{routeName}: the {caseName} request never reaches the handler"
  if seen.contains target then do
    reportFailure label "the handler recorded an invocation for the refused request"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- One malformed case's assertions: the promised status when the case has one, the close field,
the closed follow-up, and the absence of any handler invocation for the malformed target. -/
def checkCase (routeName : String) (seen : Array String)
    (c : C8Case) (outcome : CaseOutcome) : IO Bool := do
  let followUpOk ← checkFollowUpClosed routeName c.name outcome.followUp
  let dispatchOk ← checkNoDispatch routeName c.name c.target seen
  match c.expectedStatus with
  | some expected => do
      let statusOk ← checkRefusalStatus routeName c.name expected outcome.response
      let closeOk ← checkCloseAfterRefusal routeName c.name outcome.response
      pure (statusOk && closeOk && followUpOk && dispatchOk)
  | none => do
      let closeOk ← checkCloseWhenPresent routeName c.name outcome.response
      pure (closeOk && followUpOk && dispatchOk)

/-- Assert one route run: the valid control, then every malformed case in the order it ran. -/
def checkRoute (routeName : String) (routePath validTarget : String)
    (validResponse : Http.Server.Response) (seen : Array String) (run : RouteRun) :
    IO Bool := do
  let validOk ← checkValidControl routeName validTarget validResponse run.valid seen
  let followUpLabel :=
    s!"{routeName}: the follow-up detector answers on the valid control's still-reusable connection"
  let followUpOk ←
    match run.validFollowUp with
    | .answered answer =>
        checkEq s!"{followUpLabel} with the handler's 404" 404 answer.statusCode
    | .ended detail => do
        reportFailure followUpLabel s!"the reusable connection had ended: {detail}"
        pure false
    | .malformed detail => do
        reportFailure followUpLabel
          s!"the follow-up produced bytes that are not a complete response: {detail}"
        pure false
  let mut allOk := validOk && followUpOk
  for (c, outcome) in run.cases do
    let ok ← checkCase routeName seen c outcome
    allOk := allOk && ok
  pure allOk

/-! ## C8a — the pinned `serveH1CarrierGroupPinnedStreaming` route refuses the malformed requests -/

def runC8a : IO Bool := do
  let routePath := "/c8a"
  let validTarget := c8ValidTarget routePath
  let validResponse := c8ValidResponse validTarget
  let record ← IO.mkRef (#[] : Array String)
  let handler := serveHandler record validTarget validResponse
  match ← withPinnedRoute 9 handler (runRouteClient routePath) with
  | .error error => do
      reportFailure "C8a: the serve route completes its framing exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      checkRoute "C8a" routePath validTarget validResponse seen run

/-! ## C8b — the caller-owned `serveH1SinglePinnedBuffered` route refuses the malformed requests -/

def runC8b : IO Bool := do
  let routePath := "/c8b"
  let validTarget := c8ValidTarget routePath
  let validResponse := c8ValidResponse validTarget
  let record ← IO.mkRef (#[] : Array String)
  let handler := sharedHandler record validTarget validResponse
  match ← withServedRoute 9 handler (runRouteClient routePath) with
  | .error error => do
      reportFailure "C8b: the serveShared route completes its framing exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        "C8b: no connection body failed on the shared route" 0 failures
      let seen ← record.get
      let runOk ← checkRoute "C8b" routePath validTarget validResponse seen run
      pure (failuresOk && runOk)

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

end C8RequestFramingContract

open C8RequestFramingContract

def main : IO UInt32 := do
  let a ← runC8a
  let b ← runC8b
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  if a && b && handshake && cleanup then do
    IO.println "C8 request-framing contract: all assertions passed"
    pure 0
  else do
    IO.println "C8 request-framing contract: at least one assertion failed"
    pure 1
